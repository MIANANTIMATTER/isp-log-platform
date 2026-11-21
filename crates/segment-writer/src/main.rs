//! Command-line entry point for `isp-segment`.

use std::process::ExitCode;

use segment_writer::SegmentError;
use segment_writer::cli::{Command, USAGE, parse, run};

fn main() -> ExitCode {
    let command = match parse(std::env::args_os().skip(1)) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-segment --help for usage.");
            return ExitCode::from(error.exit_code());
        }
    };
    let args = match command {
        Command::Help => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Command::Version => {
            println!("isp-segment {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Command::Run(args) => args,
    };
    match run(&args) {
        Ok(report) => {
            print!("{}", report.text());
            if report.reconciled {
                ExitCode::SUCCESS
            } else {
                let error = SegmentError::Verification(
                    "counts did not reconcile; do not trust this run".to_owned(),
                );
                eprintln!("error: {error}");
                ExitCode::from(error.exit_code())
            }
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}
