//! Sends archive lines to a syslog port, each router from its own source address.

use std::collections::{BTreeMap, HashMap};
use std::io::{BufWriter, ErrorKind, Write};
use std::net::{IpAddr, Shutdown, SocketAddr, TcpStream, UdpSocket};
use std::path::{Path, PathBuf};
use std::time::Instant;

use inventory::{PlatformSettings, load_inventory};
use isp_parse::input::{LineReader, collect_files, open_read_only};
use parser_core::admission::AdmissionLimits;
use parser_core::envelope::{HeaderTime, parse_header};
use parser_core::{NameField, ReportedNames};
use socket2::{Domain, Protocol, SockAddr, Socket, Type};

use crate::ReplayError;
use crate::pace::{Pacer, Rate};

/// Longest line sent. A longer line is cut here and counted.
pub const MAX_LINE_BYTES: usize = 64 * 1024;
/// Distinct source addresses, and so open connections, one run may use.
pub const MAX_SOURCES: usize = 4096;
const WRITE_BUFFER_BYTES: usize = 64 * 1024;

/// How lines travel.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Transport {
    /// One TCP connection per source, one line per LF.
    Tcp,
    /// One datagram per line. The network may lose these.
    Udp,
}

/// What to send and how.
#[derive(Debug, Clone)]
pub struct SendOptions {
    /// Receiver.
    pub target: SocketAddr,
    /// TCP or UDP.
    pub transport: Transport,
    /// Files or directories.
    pub inputs: Vec<PathBuf>,
    /// Send rate.
    pub rate: Rate,
    /// Inventory that maps a router name to its source address: each device by its own
    /// `identity.reported_name_field` (the tag, or the hostname for a BNG, ADR 0033).
    pub inventory: Option<PathBuf>,
    /// Source for a line with no known router. Unset means the system's choice.
    pub default_source: Option<IpAddr>,
    /// `<PRI>` added to a line that has none.
    pub pri: u8,
}

/// What a run sent.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct SendReport {
    /// Lines sent.
    pub lines: u64,
    /// Bytes sent, framing included.
    pub bytes: u64,
    /// Lines longer than the limit, sent cut.
    pub truncated: u64,
    /// UDP datagrams refused because nothing was listening.
    pub udp_refused: u64,
    /// Lines per source address.
    pub per_source: BTreeMap<String, u64>,
    /// Run time.
    pub seconds: f64,
}

impl SendReport {
    /// The report as JSON.
    #[must_use]
    pub fn to_json(&self) -> serde_json::Value {
        let seconds = self.seconds.max(0.001);
        serde_json::json!({
            "lines": self.lines,
            "bytes": self.bytes,
            "truncated": self.truncated,
            "udp_refused": self.udp_refused,
            "seconds": self.seconds,
            "lines_per_second": self.lines as f64 / seconds,
            "megabytes_per_minute": self.bytes as f64 * 60.0 / seconds / 1_000_000.0,
            "per_source": self.per_source,
        })
    }
}

enum Link {
    Tcp(BufWriter<TcpStream>),
    Udp(UdpSocket),
}

impl Link {
    fn open(
        target: SocketAddr,
        transport: Transport,
        source: Option<IpAddr>,
    ) -> Result<Self, ReplayError> {
        let failed = |e: std::io::Error| {
            ReplayError::Io(format!("cannot open a connection to {target}: {e}"))
        };
        let (kind, protocol) = match transport {
            Transport::Tcp => (Type::STREAM, Protocol::TCP),
            Transport::Udp => (Type::DGRAM, Protocol::UDP),
        };
        let socket =
            Socket::new(Domain::for_address(target), kind, Some(protocol)).map_err(failed)?;
        if let Some(address) = source {
            socket
                .bind(&SockAddr::from(SocketAddr::new(address, 0)))
                .map_err(|e| ReplayError::Io(format!("cannot bind source {address}: {e}")))?;
        }
        socket.connect(&SockAddr::from(target)).map_err(failed)?;
        Ok(match transport {
            Transport::Tcp => {
                let stream: TcpStream = socket.into();
                stream.set_nodelay(false).map_err(failed)?;
                Self::Tcp(BufWriter::with_capacity(WRITE_BUFFER_BYTES, stream))
            }
            Transport::Udp => Self::Udp(socket.into()),
        })
    }

    fn send(&mut self, frame: &[u8]) -> std::io::Result<()> {
        match self {
            Self::Tcp(writer) => writer.write_all(frame),
            Self::Udp(socket) => socket.send(frame).map(|_| ()),
        }
    }

    fn close(self) -> std::io::Result<()> {
        if let Self::Tcp(mut writer) = self {
            writer.flush()?;
            writer.get_ref().shutdown(Shutdown::Write)?;
        }
        Ok(())
    }
}

/// The longest valid UTF-8 start of a line. The header is ASCII, so a bad byte later in the line
/// does not stop the router being identified.
fn text_prefix(line: &[u8]) -> &str {
    match std::str::from_utf8(line) {
        Ok(text) => text,
        Err(e) => {
            std::str::from_utf8(line.get(..e.valid_up_to()).unwrap_or_default()).unwrap_or_default()
        }
    }
}

fn second_of_day(time: &HeaderTime<'_>) -> Option<u32> {
    match time {
        HeaderTime::Rfc3164 {
            hour,
            minute,
            second,
            ..
        } => Some(hour * 3600 + minute * 60 + second),
        HeaderTime::Rfc5424 { .. } => None,
    }
}

/// Names to source addresses, keyed by the field each device is identified by.
type Sources = HashMap<(NameField, String), IpAddr>;

/// The source of a line's names: a device matched by its tag or by its hostname. When the two name different
/// devices, neither is chosen, as the archive lookups decide (ADR 0033).
fn source_of(sources: &Sources, names: &ReportedNames<'_>) -> Option<IpAddr> {
    let find = |field| {
        let name = names.get(field);
        (!name.is_empty())
            .then(|| sources.get(&(field, name.to_owned())))
            .flatten()
    };
    match (find(NameField::Tag), find(NameField::Hostname)) {
        (Some(a), Some(b)) if a != b => None,
        (a, b) => a.or(b).copied(),
    }
}

fn load_sources(path: Option<&Path>) -> Result<Sources, ReplayError> {
    let mut sources = HashMap::new();
    let Some(path) = path else {
        return Ok(sources);
    };
    let inventory = load_inventory(path, &PlatformSettings::offline(AdmissionLimits::default()))
        .map_err(|e| ReplayError::Config(e.to_string()))?;
    for device in &inventory.devices {
        if let (Some(name), Some(address)) =
            (&device.reported_name, device.source_addresses.first())
        {
            let address: IpAddr = address
                .parse()
                .map_err(|_| ReplayError::Config(format!("invalid address {address}")))?;
            sources.insert((device.reported_name_field, name.clone()), address);
        }
    }
    Ok(sources)
}

fn frame_into(frame: &mut Vec<u8>, line: &[u8], pri: u8) {
    frame.clear();
    if line.first() != Some(&b'<') {
        frame.extend_from_slice(format!("<{pri}>").as_bytes());
    }
    frame.extend_from_slice(line);
    frame.push(b'\n');
}

/// Sends every line once, in file order within each source.
///
/// # Errors
/// Fails on an unreadable input or a broken connection, reporting how far it got.
pub fn send(options: &SendOptions) -> Result<SendReport, ReplayError> {
    let sources = load_sources(options.inventory.as_deref())?;
    let files = collect_files(&options.inputs).map_err(|e| ReplayError::Io(e.to_string()))?;
    let mut links: HashMap<Option<IpAddr>, Link> = HashMap::new();
    let mut report = SendReport::default();
    let mut pacer = Pacer::new(options.rate);
    let mut frame = Vec::with_capacity(MAX_LINE_BYTES + 16);
    let started = Instant::now();
    for path in &files {
        let read_failed =
            |e: std::io::Error| ReplayError::Io(format!("cannot read {}: {e}", path.display()));
        let file = open_read_only(path).map_err(read_failed)?;
        let length = file.metadata().map_err(read_failed)?.len();
        let mut reader = LineReader::new(&file, length, MAX_LINE_BYTES);
        while let Some(info) = reader.next_line().map_err(read_failed)? {
            let line = reader.line();
            let header = parse_header(text_prefix(line));
            let source = header
                .as_ref()
                .and_then(|h| source_of(&sources, &ReportedNames::from_header(h)))
                .or(options.default_source);
            if !links.contains_key(&source) {
                if links.len() >= MAX_SOURCES {
                    return Err(ReplayError::Refused(format!(
                        "more than {MAX_SOURCES} source addresses"
                    )));
                }
                let link = Link::open(options.target, options.transport, source)?;
                links.insert(source, link);
            }
            frame_into(&mut frame, line, options.pri);
            if let Some(link) = links.get_mut(&source) {
                match link.send(&frame) {
                    Ok(()) => {}
                    // UDP has no delivery promise: a listener that is restarting refuses datagrams.
                    Err(e)
                        if options.transport == Transport::Udp
                            && e.kind() == ErrorKind::ConnectionRefused =>
                    {
                        report.udp_refused += 1;
                    }
                    Err(e) => {
                        return Err(ReplayError::Io(format!(
                            "send failed after {} lines: {e}",
                            report.lines
                        )));
                    }
                }
            }
            report.lines += 1;
            report.bytes += frame.len() as u64;
            if info.total_len > line.len() as u64 {
                report.truncated += 1;
            }
            let key = source.map_or_else(|| "system".to_owned(), |a| a.to_string());
            *report.per_source.entry(key).or_insert(0) += 1;
            pacer.pace(
                frame.len() as u64,
                header.as_ref().and_then(|h| second_of_day(&h.time)),
            );
        }
    }
    for (_, link) in links.drain() {
        link.close()
            .map_err(|e| ReplayError::Io(format!("cannot finish sending: {e}")))?;
    }
    report.seconds = started.elapsed().as_secs_f64();
    Ok(report)
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::io::Read;
    use std::net::TcpListener;

    use super::*;

    #[test]
    fn a_pri_is_added_only_when_missing() {
        let mut frame = Vec::new();
        frame_into(&mut frame, b"Nov  1 00:00:00 h t: m", 134);
        assert_eq!(frame, b"<134>Nov  1 00:00:00 h t: m\n");
        frame_into(&mut frame, b"<13>Nov  1 00:00:00 h t: m", 134);
        assert_eq!(frame, b"<13>Nov  1 00:00:00 h t: m\n");
    }

    #[test]
    fn each_device_is_found_by_its_own_name_field() {
        let ip = |text: &str| text.parse::<IpAddr>().expect("ip");
        let sources: Sources = HashMap::from([
            ((NameField::Tag, "EXAMPLE-R1".to_owned()), ip("192.0.2.21")),
            (
                (NameField::Hostname, "example-bng-01".to_owned()),
                ip("192.0.2.23"),
            ),
        ]);
        let names = |tag, hostname| ReportedNames { tag, hostname };
        assert_eq!(
            source_of(&sources, &names("EXAMPLE-R1", "relay")),
            Some(ip("192.0.2.21"))
        );
        assert_eq!(
            source_of(&sources, &names("NAT", "example-bng-01")),
            Some(ip("192.0.2.23"))
        );
        // A BNG's hostname written in the tag, or a router's tag in the hostname, matches nothing.
        assert_eq!(source_of(&sources, &names("example-bng-01", "x")), None);
        assert_eq!(source_of(&sources, &names("NAT", "EXAMPLE-R1")), None);
        // Two names for two devices: neither.
        assert_eq!(
            source_of(&sources, &names("EXAMPLE-R1", "example-bng-01")),
            None
        );
    }

    #[test]
    fn a_bad_byte_after_the_header_keeps_the_header() {
        let line = b"Nov  1 00:00:00 relay EXAMPLE-R1: text \xff tail";
        let header = parse_header(text_prefix(line)).expect("header");
        assert_eq!(header.tag, "EXAMPLE-R1");
    }

    #[test]
    fn every_line_arrives_including_identical_ones() {
        let dir = Path::new(concat!(
            env!("CARGO_MANIFEST_DIR"),
            "/../../target/tmp/replay-tool"
        ))
        .join("send-lines");
        if dir.exists() {
            std::fs::remove_dir_all(&dir).expect("clean");
        }
        std::fs::create_dir_all(&dir).expect("dir");
        let input = dir.join("input.log");
        let lines =
            "Nov  1 00:00:00 relay R1: same\n".repeat(3) + "Nov  1 00:00:01 relay R2: other\n";
        std::fs::write(&input, &lines).expect("write");
        let listener = TcpListener::bind("127.0.0.1:0").expect("bind");
        let target = listener.local_addr().expect("addr");
        let receiver = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().expect("accept");
            let mut text = String::new();
            stream.read_to_string(&mut text).expect("read");
            text
        });
        let report = send(&SendOptions {
            target,
            transport: Transport::Tcp,
            inputs: vec![input],
            rate: Rate::Max,
            inventory: None,
            default_source: None,
            pri: 134,
        })
        .expect("send");
        let received = receiver.join().expect("join");
        assert_eq!(report.lines, 4);
        assert_eq!(received.lines().count(), 4);
        assert_eq!(received.matches("same").count(), 3);
        assert!(received.lines().all(|l| l.starts_with("<134>Nov")));
    }
}
