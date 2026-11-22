//! The `isp-replay` command line.

use std::ffi::OsString;
use std::net::{IpAddr, SocketAddr};
use std::path::PathBuf;

use crate::ReplayError;
use crate::pace::Rate;
use crate::send::{SendOptions, Transport, send};
use crate::synth::{SynthOptions, generate};

/// Help text.
pub const USAGE: &str = "isp-replay: test traffic for the rsyslog -> Vector -> Kafka path

USAGE:
  isp-replay send --target <ip:port> --input <file-or-dir> ... [OPTIONS]
  isp-replay synth --out <new-or-empty-dir> --lines <n> [OPTIONS]

SEND OPTIONS:
  --transport <tcp|udp>    [default: tcp]. UDP can lose lines, so it proves no counts.
  --rate <rate>            max, real, real:<speed>, 2gb-min, 4gb-min, 3x-peak (12 GB/min),
                           <n>mb-min or <n>gb-min [default: max]
  --inventory <file>       Send each router's lines from its inventory source address
  --default-source <ip>    Source address for a line with no known router
  --pri <0-191>            <PRI> added to lines that have none [default: 134]

SYNTH OPTIONS:
  --seed <n>               [default: 1]
  --routers <n>            [default: 5]
  --minutes <n>            [default: 1]
  --repeat-percent <n>     Lines that start a run of identical lines [default: 5]
  --unknown-lines <n>      Lines from a router outside the inventory [default: 0]

Input files are only read. Send real logs only to throwaway local containers.

EXIT CODES:
  0 ok   1 I/O error   2 usage or config error   4 refused
";

/// The parsed command.
#[derive(Debug, Clone)]
pub enum Command {
    /// Print help.
    Help,
    /// Print the version.
    Version,
    /// Send files.
    Send(SendOptions),
    /// Generate synthetic files.
    Synth(SynthOptions),
}

fn usage(message: impl Into<String>) -> ReplayError {
    ReplayError::Usage(message.into())
}

fn text(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String, ReplayError> {
    it.next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))?
        .into_string()
        .map_err(|_| usage(format!("{flag} is not valid UTF-8")))
}

fn number<T: std::str::FromStr>(
    it: &mut impl Iterator<Item = OsString>,
    flag: &str,
) -> Result<T, ReplayError> {
    text(it, flag)?
        .parse()
        .map_err(|_| usage(format!("{flag} has an invalid value")))
}

fn path(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<PathBuf, ReplayError> {
    it.next()
        .map(PathBuf::from)
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

fn parse_send(mut it: impl Iterator<Item = OsString>) -> Result<Command, ReplayError> {
    let (mut target, mut inventory, mut default_source): (
        Option<SocketAddr>,
        Option<PathBuf>,
        Option<IpAddr>,
    ) = (None, None, None);
    let (mut transport, mut rate, mut pri) = (Transport::Tcp, Rate::Max, 134u8);
    let mut inputs = Vec::new();
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        match flag.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--target" => target = Some(number(&mut it, &flag)?),
            "--input" => inputs.push(path(&mut it, &flag)?),
            "--inventory" => inventory = Some(path(&mut it, &flag)?),
            "--default-source" => default_source = Some(number(&mut it, &flag)?),
            "--rate" => rate = text(&mut it, &flag)?.parse()?,
            "--pri" => {
                pri = number(&mut it, &flag)?;
                if pri > 191 {
                    return Err(usage("--pri must be 0 to 191"));
                }
            }
            "--transport" => {
                transport = match text(&mut it, &flag)?.as_str() {
                    "tcp" => Transport::Tcp,
                    "udp" => Transport::Udp,
                    _ => return Err(usage("--transport must be tcp or udp")),
                };
            }
            other => return Err(usage(format!("unknown option {other} for send"))),
        }
    }
    if inputs.is_empty() {
        return Err(usage("at least one --input is required"));
    }
    Ok(Command::Send(SendOptions {
        target: target.ok_or_else(|| usage("--target is required"))?,
        transport,
        inputs,
        rate,
        inventory,
        default_source,
        pri,
    }))
}

fn parse_synth(mut it: impl Iterator<Item = OsString>) -> Result<Command, ReplayError> {
    let (mut out, mut lines) = (None, None);
    let (mut seed, mut routers, mut minutes, mut repeat_percent, mut unknown_lines) =
        (1u64, 5u32, 1u32, 5u8, 0u64);
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        match flag.as_str() {
            "-h" | "--help" => return Ok(Command::Help),
            "--out" => out = Some(path(&mut it, &flag)?),
            "--lines" => lines = Some(number(&mut it, &flag)?),
            "--seed" => seed = number(&mut it, &flag)?,
            "--routers" => routers = number(&mut it, &flag)?,
            "--minutes" => minutes = number(&mut it, &flag)?,
            "--repeat-percent" => repeat_percent = number(&mut it, &flag)?,
            "--unknown-lines" => unknown_lines = number(&mut it, &flag)?,
            other => return Err(usage(format!("unknown option {other} for synth"))),
        }
    }
    Ok(Command::Synth(SynthOptions {
        out: out.ok_or_else(|| usage("--out is required"))?,
        seed,
        routers,
        lines: lines.ok_or_else(|| usage("--lines is required"))?,
        minutes,
        repeat_percent,
        unknown_lines,
    }))
}

/// Parses the arguments after the program name.
///
/// # Errors
/// Fails on invalid usage.
pub fn parse(mut it: impl Iterator<Item = OsString>) -> Result<Command, ReplayError> {
    let Some(first) = it.next() else {
        return Err(usage("a command is required"));
    };
    match first.to_string_lossy().as_ref() {
        "-h" | "--help" => Ok(Command::Help),
        "-V" | "--version" => Ok(Command::Version),
        "send" => parse_send(it),
        "synth" => parse_synth(it),
        other => Err(usage(format!("unknown command {other}"))),
    }
}

/// Runs a command and prints its report as JSON.
///
/// # Errors
/// Fails if the command fails.
pub fn run(command: &Command) -> Result<(), ReplayError> {
    match command {
        Command::Help | Command::Version => {}
        Command::Send(options) => println!("{}", send(options)?.to_json()),
        Command::Synth(options) => println!("{}", generate(options)?.to_json()),
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Command, ReplayError> {
        parse(list.iter().map(OsString::from))
    }

    #[test]
    fn valid_commands() {
        assert!(matches!(
            args(&[
                "send",
                "--target",
                "127.0.0.1:514",
                "--input",
                "x",
                "--rate",
                "4gb-min"
            ]),
            Ok(Command::Send(SendOptions {
                rate: Rate::BytesPerMinute(4_000_000_000),
                ..
            }))
        ));
        assert!(matches!(
            args(&["synth", "--out", "x", "--lines", "10"]),
            Ok(Command::Synth(_))
        ));
    }

    #[test]
    fn invalid_usage_is_rejected() {
        for list in [
            &["nope"][..],
            &["send", "--input", "x"],
            &["send", "--target", "127.0.0.1:514"],
            &["send", "--target", "nope", "--input", "x"],
            &[
                "send",
                "--target",
                "127.0.0.1:514",
                "--input",
                "x",
                "--pri",
                "192",
            ],
            &[
                "send",
                "--target",
                "127.0.0.1:514",
                "--input",
                "x",
                "--transport",
                "ftp",
            ],
            &["synth", "--out", "x"],
            &["synth", "--lines", "1"],
        ] {
            assert!(matches!(args(list), Err(ReplayError::Usage(_))), "{list:?}");
        }
    }
}
