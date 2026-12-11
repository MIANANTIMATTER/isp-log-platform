//! `isp-search`: the read-only search service on a Unix socket, for `isp-api` only (ADR 0030).

use std::path::PathBuf;
use std::process::ExitCode;
use std::sync::Arc;
use std::sync::atomic::AtomicBool;

use search_service::ServiceError;
use search_service::server::run;
use search_service::settings::SearchSettings;

const USAGE: &str = "isp-search: the read-only search service for isp-api (ADR 0030)

USAGE:
  isp-search run --config platform.yaml
  isp-search check-config --config platform.yaml

`run` serves POST /v1/lookup, GET /health and GET /ready as HTTP/1.1 with JSON on search.socket_path, to the
uids in search.allowed_uids only, until SIGTERM or SIGINT. It reads the catalog as search.user (a member of
search_reader) and the segments under storage.data_root, and never writes to either. /metrics, /health and
/ready for isp-monitor are on search.metrics_listen (loopback). In the background it checks every segment's
whole-file SHA-256 in paced passes (search.scrub) and stops reading a segment whose contents changed.
`check-config` loads and checks the search section and exits.

EXIT CODES:
  0 ok   1 I/O or database error   2 usage or config error
";

fn parse() -> Result<Option<(String, PathBuf)>, ServiceError> {
    let mut it = std::env::args_os().skip(1);
    let mut command = None;
    let mut config = None;
    while let Some(arg) = it.next() {
        let arg = arg.to_string_lossy().into_owned();
        match arg.as_str() {
            "-h" | "--help" => {
                print!("{USAGE}");
                return Ok(None);
            }
            "-V" | "--version" => {
                println!("isp-search {}", env!("CARGO_PKG_VERSION"));
                return Ok(None);
            }
            "--config" => {
                config = Some(PathBuf::from(it.next().ok_or_else(|| {
                    ServiceError::Config("--config needs a value".to_owned())
                })?));
            }
            "run" | "check-config" if command.is_none() => command = Some(arg),
            _ => return Err(ServiceError::Config(format!("unexpected argument {arg}"))),
        }
    }
    let command =
        command.ok_or_else(|| ServiceError::Config("give run or check-config".to_owned()))?;
    let config = config.ok_or_else(|| ServiceError::Config("--config is required".to_owned()))?;
    Ok(Some((command, config)))
}

fn main() -> ExitCode {
    let result = parse().and_then(|parsed| {
        let Some((command, config)) = parsed else {
            return Ok(());
        };
        let settings = SearchSettings::load(&config)?;
        if command == "check-config" {
            println!("search settings ok: {}", settings.socket_path.display());
            return Ok(());
        }
        let stop = Arc::new(AtomicBool::new(false));
        for signal in [signal_hook::consts::SIGTERM, signal_hook::consts::SIGINT] {
            signal_hook::flag::register(signal, Arc::clone(&stop))
                .map_err(|e| ServiceError::Io(format!("cannot handle signals: {e}")))?;
        }
        run(settings, &stop)
    });
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(e) => {
            eprintln!("isp-search: {e}");
            if matches!(e, ServiceError::Config(_)) {
                eprint!("\n{USAGE}");
                ExitCode::from(2)
            } else {
                ExitCode::from(1)
            }
        }
    }
}
