//! Command-line entry point for `isp-parse`.

use std::process::ExitCode;

use isp_parse::args::{Command, USAGE, parse};
use isp_parse::{CliError, run};

fn main() -> ExitCode {
    let command = match parse(std::env::args_os().skip(1)) {
        Ok(command) => command,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-parse --help for usage.");
            return ExitCode::from(error.exit_code());
        }
    };
    let args = match command {
        Command::Help => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Command::Version => {
            println!("isp-parse {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Command::Run(args) => args,
    };
    match run(&args) {
        Ok(report) => {
            print!("{}", report.summary());
            if !report.reconciled {
                let error = CliError::Reconciliation(
                    "counts did not reconcile; do not trust this run".to_owned(),
                );
                eprintln!("error: {error}");
                return ExitCode::from(error.exit_code());
            }
            if report.stopped_at_output_limit {
                let error = CliError::OutputLimit("output limit reached".to_owned());
                eprintln!("error: {error}");
                return ExitCode::from(error.exit_code());
            }
            ExitCode::SUCCESS
        }
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}
