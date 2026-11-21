//! Read-only input: file discovery, archive paths and a bounded line reader.

use std::fs::{self, File, OpenOptions};
use std::io::{self, BufRead, BufReader, Read, Take};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Component, Path, PathBuf};

use jiff::civil::{Date, DateTime, Time};
use jiff::tz::TimeZone;

use crate::CliError;

/// `O_NOATIME` on Linux x86-64: reading does not even update the access time.
const O_NOATIME: i32 = 0o1_000_000;
const MAX_DEPTH: usize = 16;
const MAX_FILES: usize = 2_000_000;
const READ_BUFFER_BYTES: usize = 1 << 20;

/// Expands the inputs into regular files, in sorted order. Symlinks inside directories are skipped.
///
/// # Errors
/// Fails if an input does not exist, is not a file or directory, or there are too many files.
pub fn collect_files(inputs: &[PathBuf]) -> Result<Vec<PathBuf>, CliError> {
    let mut files = Vec::new();
    for input in inputs {
        let path = fs::canonicalize(input)
            .map_err(|e| CliError::Io(format!("cannot open input {}: {e}", input.display())))?;
        let meta = fs::metadata(&path)
            .map_err(|e| CliError::Io(format!("cannot read {}: {e}", path.display())))?;
        if meta.is_file() {
            files.push(path);
        } else if meta.is_dir() {
            walk(&path, 0, &mut files)?;
        } else {
            return Err(CliError::Usage(format!(
                "{} is not a regular file or directory",
                path.display()
            )));
        }
    }
    files.sort();
    files.dedup();
    if files.is_empty() {
        return Err(CliError::Usage("no input files found".to_owned()));
    }
    Ok(files)
}

fn walk(dir: &Path, depth: usize, files: &mut Vec<PathBuf>) -> Result<(), CliError> {
    if depth > MAX_DEPTH {
        return Err(CliError::Usage(format!(
            "{} is nested too deeply",
            dir.display()
        )));
    }
    let entries = fs::read_dir(dir)
        .map_err(|e| CliError::Io(format!("cannot list {}: {e}", dir.display())))?;
    for entry in entries {
        let entry =
            entry.map_err(|e| CliError::Io(format!("cannot list {}: {e}", dir.display())))?;
        let path = entry.path();
        let kind = entry
            .file_type()
            .map_err(|e| CliError::Io(format!("cannot read {}: {e}", path.display())))?;
        if kind.is_dir() {
            walk(&path, depth + 1, files)?;
        } else if kind.is_file() && path.extension().is_some_and(|x| x == "log") {
            if files.len() >= MAX_FILES {
                return Err(CliError::Usage("too many input files".to_owned()));
            }
            files.push(path);
        }
    }
    Ok(())
}

/// The minute and root of a path in the archive layout `<root>/YYYY/MM/DD/HH/MM.log`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchivePath {
    /// Directory that holds the `YYYY` directories.
    pub root: PathBuf,
    /// Local minute of the file.
    pub minute: DateTime,
}

fn component<'a>(c: Option<Component<'a>>, width: usize) -> Option<&'a str> {
    let text = c?.as_os_str().to_str()?;
    (text.len() == width && text.bytes().all(|b| b.is_ascii_digit())).then_some(text)
}

/// Recognizes the archive layout.
#[must_use]
pub fn archive_path(path: &Path) -> Option<ArchivePath> {
    if path.extension()? != "log" {
        return None;
    }
    let stem = path.file_stem()?.to_str()?;
    if stem.len() != 2 || !stem.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let mut parts = path.parent()?.components().rev();
    let hour = component(parts.next(), 2)?;
    let day = component(parts.next(), 2)?;
    let month = component(parts.next(), 2)?;
    let year = component(parts.next(), 4)?;
    let date = Date::new(year.parse().ok()?, month.parse().ok()?, day.parse().ok()?).ok()?;
    let time = Time::new(hour.parse().ok()?, stem.parse().ok()?, 0, 0).ok()?;
    Some(ArchivePath {
        root: path.ancestors().nth(5)?.to_path_buf(),
        minute: date.to_datetime(time),
    })
}

/// The latest moment a line in this minute file can have been received.
///
/// # Errors
/// Fails if the local time cannot be converted.
pub fn minute_receive_time(minute: DateTime, zone: &TimeZone) -> Result<jiff::Timestamp, CliError> {
    let last_second = minute
        .with()
        .second(59)
        .build()
        .map_err(|e| CliError::Usage(format!("invalid archive minute: {e}")))?;
    zone.to_ambiguous_timestamp(last_second)
        .compatible()
        .map_err(|e| CliError::Usage(format!("invalid archive minute: {e}")))
}

/// Opens a file read-only, without updating its access time where the OS allows that.
///
/// # Errors
/// Fails if the file cannot be opened.
pub fn open_read_only(path: &Path) -> io::Result<File> {
    match OpenOptions::new()
        .read(true)
        .custom_flags(O_NOATIME)
        .open(path)
    {
        Ok(file) => Ok(file),
        // O_NOATIME is only allowed for the file owner or root.
        Err(e) if e.kind() == io::ErrorKind::PermissionDenied => File::open(path),
        Err(e) => Err(e),
    }
}

/// Position and size of the current line.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct LineInfo {
    /// Byte offset of the line start.
    pub offset: u64,
    /// Full length of the line, without its terminator.
    pub total_len: u64,
    /// False for a last line with no newline.
    pub terminated: bool,
}

/// Reads lines with bounded memory: at most `keep` bytes of a line are held.
pub struct LineReader<R: Read> {
    inner: BufReader<Take<R>>,
    keep: usize,
    line: Vec<u8>,
    offset: u64,
}

impl<R: Read> LineReader<R> {
    /// Reads at most `limit` bytes from `reader`, so a file being appended to has a fixed end.
    pub fn new(reader: R, limit: u64, keep: usize) -> Self {
        Self {
            inner: BufReader::with_capacity(READ_BUFFER_BYTES, reader.take(limit)),
            keep,
            line: Vec::with_capacity(keep.min(64 * 1024)),
            offset: 0,
        }
    }

    /// The kept bytes of the current line.
    #[must_use]
    pub fn line(&self) -> &[u8] {
        &self.line
    }

    /// Advances to the next line.
    ///
    /// # Errors
    /// Returns read errors.
    pub fn next_line(&mut self) -> io::Result<Option<LineInfo>> {
        self.line.clear();
        let start = self.offset;
        let mut total = 0u64;
        let mut any = false;
        loop {
            let available = match self.inner.fill_buf() {
                Ok(bytes) => bytes,
                Err(e) if e.kind() == io::ErrorKind::Interrupted => continue,
                Err(e) => return Err(e),
            };
            if available.is_empty() {
                if !any {
                    return Ok(None);
                }
                return Ok(Some(LineInfo {
                    offset: start,
                    total_len: total,
                    terminated: false,
                }));
            }
            any = true;
            let newline = available.iter().position(|b| *b == b'\n');
            let content = newline.unwrap_or(available.len());
            let room = self.keep.saturating_sub(self.line.len());
            if let Some(part) = available.get(..content.min(room)) {
                self.line.extend_from_slice(part);
            }
            total += content as u64;
            let consumed = content + usize::from(newline.is_some());
            self.inner.consume(consumed);
            self.offset += consumed as u64;
            if newline.is_some() {
                return Ok(Some(LineInfo {
                    offset: start,
                    total_len: total,
                    terminated: true,
                }));
            }
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn lines(data: &[u8], keep: usize) -> Vec<(Vec<u8>, LineInfo)> {
        let mut r = LineReader::new(data, data.len() as u64, keep);
        let mut out = Vec::new();
        while let Some(info) = r.next_line().expect("read") {
            out.push((r.line().to_vec(), info));
        }
        out
    }

    #[test]
    fn offsets_empty_lines_and_missing_newline() {
        let got = lines(b"ab\n\ncd", 16);
        assert_eq!(got.len(), 3);
        assert_eq!(got[0].0, b"ab");
        assert_eq!(got[1].0, b"");
        assert_eq!(got[1].1.offset, 3);
        assert!(got[1].1.terminated);
        assert_eq!(got[2].0, b"cd");
        assert_eq!(got[2].1.offset, 4);
        assert!(!got[2].1.terminated);
        assert!(lines(b"", 16).is_empty());
    }

    #[test]
    fn long_lines_are_bounded_but_measured() {
        let mut data = vec![b'x'; 3 * READ_BUFFER_BYTES];
        data.extend_from_slice(b"\nnext\n");
        let got = lines(&data, 10);
        assert_eq!(got[0].0.len(), 10);
        assert_eq!(got[0].1.total_len, 3 * READ_BUFFER_BYTES as u64);
        assert_eq!(got[1].0, b"next");
        assert_eq!(got[1].1.offset, 3 * READ_BUFFER_BYTES as u64 + 1);
    }

    #[test]
    fn read_limit_gives_a_fixed_end() {
        let mut r = LineReader::new(&b"one\ntwo\n"[..], 4, 16);
        assert_eq!(r.next_line().expect("read").map(|i| i.total_len), Some(3));
        assert_eq!(r.next_line().expect("read"), None);
    }

    #[test]
    fn archive_layout() {
        let a = archive_path(Path::new("/srv/logs/2026/11/19/00/18.log")).expect("layout");
        assert_eq!(a.root, Path::new("/srv/logs"));
        assert_eq!(a.minute.to_string(), "2026-11-19T00:18:00");
        for bad in [
            "/srv/logs/18.log",
            "/srv/logs/2026/13/19/00/18.log",
            "/srv/logs/2026/11/31/00/18.log",
            "/srv/logs/2026/11/19/25/18.log",
            "/srv/logs/2026/11/19/00/60.log",
            "/srv/logs/2026/11/19/00/18.txt",
            "/srv/logs/2026/11/19/00/a.log",
        ] {
            assert!(archive_path(Path::new(bad)).is_none(), "{bad}");
        }
    }

    #[test]
    fn minute_receive_time_is_the_end_of_the_minute() {
        let zone = TimeZone::get("Asia/Karachi").expect("zone");
        let a = archive_path(Path::new("/srv/2026/11/19/00/18.log")).expect("layout");
        let t = minute_receive_time(a.minute, &zone).expect("time");
        assert_eq!(t.to_string(), "2026-11-18T19:18:59Z");
    }
}
