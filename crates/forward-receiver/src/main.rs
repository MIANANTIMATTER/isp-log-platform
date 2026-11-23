//! `isp-forward`: the loopback receiver for rsyslog's forward (ADR 0020).

use std::path::PathBuf;
use std::process::ExitCode;

use forward_receiver::ForwardError;
use forward_receiver::server::run;

const USAGE: &str = "isp-forward: receives rsyslog's forward and writes it to Kafka

USAGE:
  isp-forward --config platform.yaml --inventory devices.yaml

Listens on the loopback address in forward.listen. A batch is answered 200 only after Kafka has
acknowledged every record, so rsyslog keeps it queued until then. Retried lines are recognized by
their ingest id, never by content.

EXIT CODES:
  0 ok   1 I/O or broker error   2 usage or config error
";

fn parse() -> Result<Option<(PathBuf, PathBuf)>, ForwardError> {
    let mut it = std::env::args_os().skip(1);
    let (mut config, mut inventory) = (None, None);
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        let mut value = || {
            it.next()
                .map(PathBuf::from)
                .ok_or_else(|| ForwardError::Config(format!("{flag} needs a value")))
        };
        match flag.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("isp-forward {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => config = Some(value()?),
            "--inventory" => inventory = Some(value()?),
            other => return Err(ForwardError::Config(format!("unknown option {other}"))),
        }
    }
    Ok(Some((
        config.ok_or_else(|| ForwardError::Config("--config is required".to_owned()))?,
        inventory.ok_or_else(|| ForwardError::Config("--inventory is required".to_owned()))?,
    )))
}

fn main() -> ExitCode {
    let (config, inventory) = match parse() {
        Ok(Some(paths)) => paths,
        Ok(None) => return ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-forward --help for usage.");
            return ExitCode::from(error.exit_code());
        }
    };
    match run(&config, &inventory) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}
