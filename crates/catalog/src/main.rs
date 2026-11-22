//! Command-line entry point for `isp-catalog`.

use std::process::ExitCode;

use catalog::cli::{Command, USAGE, parse, run};

fn main() -> ExitCode {
    let args = match parse(std::env::args_os().skip(1)) {
        Ok(Command::Help) => {
            print!("{USAGE}");
            return ExitCode::SUCCESS;
        }
        Ok(Command::Version) => {
            println!("isp-catalog {}", env!("CARGO_PKG_VERSION"));
            return ExitCode::SUCCESS;
        }
        Ok(Command::Run(args)) => args,
        Err(error) => {
            eprintln!("error: {error}\n\nRun isp-catalog --help for usage.");
            return ExitCode::from(error.exit_code());
        }
    };
    match run(&args) {
        Ok(code) => ExitCode::from(code),
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(error.exit_code())
        }
    }
}
