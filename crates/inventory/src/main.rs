//! `isp-inventory`: validates an inventory and generates the files that must agree with it.

use std::path::PathBuf;
use std::process::ExitCode;

use inventory::generate::{AllowlistMode, generate, write_generated};
use inventory::{InventoryError, PlatformSettings, load_inventory};
use parser_core::admission::AdmissionLimits;

const USAGE: &str = "isp-inventory: validate devices.yaml and generate allowlists

USAGE:
  isp-inventory check    --inventory devices.yaml [--config platform.yaml]
  isp-inventory generate --inventory devices.yaml --out <new-or-empty-dir>
                         [--config platform.yaml] [--enforce --owner-approval <reference>]

GENERATE:
  Writes Vector's device table and the L1 (firewalld) and L2 (rsyslog) allowlists. It applies nothing.
  The default is MONITOR: unknown senders are reported and nothing is blocked.
  --enforce needs --owner-approval and refuses placeholder sender addresses.

EXIT CODES:
  0 ok   1 I/O error   2 usage or invalid file   4 refused
";

struct Args {
    command: String,
    inventory: PathBuf,
    config: Option<PathBuf>,
    out: Option<PathBuf>,
    enforce: bool,
    owner_approval: Option<String>,
}

fn parse() -> Result<Option<Args>, String> {
    let mut it = std::env::args_os().skip(1);
    let Some(command) = it.next().and_then(|c| c.into_string().ok()) else {
        return Err("a command is required".to_owned());
    };
    match command.as_str() {
        "-h" | "--help" => {
            print!("{USAGE}");
            return Ok(None);
        }
        "-V" | "--version" => {
            println!("isp-inventory {}", env!("CARGO_PKG_VERSION"));
            return Ok(None);
        }
        "check" | "generate" => {}
        other => return Err(format!("unknown command {other}")),
    }
    let (mut inventory, mut config, mut out, mut enforce, mut owner_approval) =
        (None, None, None, false, None);
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        let mut value = || it.next().ok_or_else(|| format!("{flag} needs a value"));
        match (flag.as_str(), command.as_str()) {
            ("--inventory", _) => inventory = Some(PathBuf::from(value()?)),
            ("--config", _) => config = Some(PathBuf::from(value()?)),
            ("--out", "generate") => out = Some(PathBuf::from(value()?)),
            ("--enforce", "generate") => enforce = true,
            ("--owner-approval", "generate") => {
                owner_approval = Some(
                    value()?
                        .into_string()
                        .map_err(|_| "--owner-approval is not valid UTF-8".to_owned())?,
                );
            }
            _ => return Err(format!("unknown option {flag} for {command}")),
        }
    }
    let inventory = inventory.ok_or("--inventory is required")?;
    if command == "generate" && out.is_none() {
        return Err("--out is required".to_owned());
    }
    if owner_approval.is_some() && !enforce {
        return Err("--owner-approval is only valid with --enforce".to_owned());
    }
    Ok(Some(Args {
        command,
        inventory,
        config,
        out,
        enforce,
        owner_approval,
    }))
}

fn run(args: &Args) -> Result<(), InventoryError> {
    let settings = match &args.config {
        Some(path) => PlatformSettings::load(path)?,
        None => PlatformSettings::offline(AdmissionLimits::default()),
    };
    let inventory = load_inventory(&args.inventory, &settings)?;
    if args.command == "check" {
        println!(
            "config_version={} devices={} enabled={}",
            inventory.config_version,
            inventory.devices.len(),
            inventory.devices.iter().filter(|d| d.enabled).count()
        );
        return Ok(());
    }
    let mode = if args.enforce {
        AllowlistMode::Enforce {
            owner_approval: args.owner_approval.clone().unwrap_or_default(),
        }
    } else {
        AllowlistMode::Monitor
    };
    let generated = generate(&inventory, &mode)?;
    if let Some(out) = &args.out {
        write_generated(out, &generated)?;
    }
    println!(
        "config_version={} mode={} senders={} placeholder_senders={} files={}",
        inventory.config_version,
        if args.enforce { "enforce" } else { "monitor" },
        generated.senders,
        generated.placeholders.len(),
        generated.files.len()
    );
    if !generated.placeholders.is_empty() {
        println!(
            "blocked on owner: replace the placeholder sender addresses before enforcing (D-30)"
        );
    }
    Ok(())
}

fn main() -> ExitCode {
    let args = match parse() {
        Ok(Some(args)) => args,
        Ok(None) => return ExitCode::SUCCESS,
        Err(message) => {
            eprintln!("error: {message}\n\nRun isp-inventory --help for usage.");
            return ExitCode::from(2);
        }
    };
    match run(&args) {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("error: {error}");
            ExitCode::from(match error {
                InventoryError::Io(_) => 1,
                InventoryError::Invalid(_) => 2,
                InventoryError::Refused(_) => 4,
            })
        }
    }
}
