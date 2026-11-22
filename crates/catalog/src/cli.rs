//! The `isp-catalog` command line.

use std::ffi::OsString;
use std::path::PathBuf;

use crate::{CatalogConfig, CatalogError, ReconcileOptions, migrate, reconcile};

/// Help text.
pub const USAGE: &str = "isp-catalog: PostgreSQL metadata catalog tools

USAGE:
  isp-catalog migrate    --config platform.yaml [--user <role> --password-file <path>]
  isp-catalog add-tenant --config platform.yaml --tenant <id> [--user <role> --password-file <path>]
  isp-catalog reconcile  --config platform.yaml [--data-root <dir>] [--apply]
                         [--verify-checksums] [--max-quarantine <n>]

RECONCILE:
  Without --apply it only reports. With --apply it registers verified segments, moves damaged
  segments out of search and restores them once they verify again.
  It NEVER deletes a file or a catalog row.
  --verify-checksums      Re-hash every catalogued file (slow on a large archive)
  --max-quarantine <n>    Refuse if more than n segments would leave search [default: 16]

OPTIONS:
  -h, --help              Show this help
  -V, --version           Show the version

EXIT CODES:
  0 ok   1 I/O or database error   2 usage or config error   3 findings need attention
  4 refused to protect evidence    5 invalid segment or migration
";

/// A catalog action.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Action {
    /// Apply migrations.
    Migrate,
    /// Add a tenant.
    AddTenant(String),
    /// Reconcile disk and catalog.
    Reconcile(ReconcileOptions),
}

/// Parsed arguments.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Args {
    /// What to do.
    pub action: Action,
    /// Platform configuration.
    pub config: PathBuf,
    /// Login role override.
    pub user: Option<String>,
    /// Password file override.
    pub password_file: Option<PathBuf>,
    /// Data root override.
    pub data_root: Option<PathBuf>,
}

/// The parsed command.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Command {
    /// Print help.
    Help,
    /// Print the version.
    Version,
    /// Run an action.
    Run(Args),
}

fn usage(message: impl Into<String>) -> CatalogError {
    CatalogError::Usage(message.into())
}

fn value(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<OsString, CatalogError> {
    it.next()
        .ok_or_else(|| usage(format!("{flag} needs a value")))
}

fn text(it: &mut impl Iterator<Item = OsString>, flag: &str) -> Result<String, CatalogError> {
    value(it, flag)?
        .into_string()
        .map_err(|_| usage(format!("{flag} value is not valid UTF-8")))
}

/// Parses the arguments after the program name.
///
/// # Errors
/// Fails on invalid usage.
pub fn parse(mut it: impl Iterator<Item = OsString>) -> Result<Command, CatalogError> {
    let Some(first) = it.next() else {
        return Err(usage("a command is required"));
    };
    let name = first.to_string_lossy().into_owned();
    match name.as_str() {
        "-h" | "--help" => return Ok(Command::Help),
        "-V" | "--version" => return Ok(Command::Version),
        "migrate" | "add-tenant" | "reconcile" => {}
        other => return Err(usage(format!("unknown command {other}"))),
    }
    let (mut config, mut user, mut password_file, mut data_root, mut tenant) =
        (None, None, None, None, None);
    let mut options = ReconcileOptions::default();
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        match (flag.as_str(), name.as_str()) {
            ("-h" | "--help", _) => return Ok(Command::Help),
            ("--config", _) => config = Some(PathBuf::from(value(&mut it, &flag)?)),
            ("--user", "migrate" | "add-tenant") => user = Some(text(&mut it, &flag)?),
            ("--password-file", "migrate" | "add-tenant") => {
                password_file = Some(PathBuf::from(value(&mut it, &flag)?));
            }
            ("--tenant", "add-tenant") => tenant = Some(text(&mut it, &flag)?),
            ("--data-root", "reconcile") => data_root = Some(PathBuf::from(value(&mut it, &flag)?)),
            ("--apply", "reconcile") => options.apply = true,
            ("--verify-checksums", "reconcile") => options.verify_checksums = true,
            ("--max-quarantine", "reconcile") => {
                options.max_quarantine = text(&mut it, &flag)?
                    .parse()
                    .map_err(|_| usage("--max-quarantine needs a number"))?;
            }
            _ => return Err(usage(format!("unknown option {flag} for {name}"))),
        }
    }
    let config = config.ok_or_else(|| usage("--config is required"))?;
    if user.is_some() != password_file.is_some() {
        return Err(usage("--user and --password-file must be given together"));
    }
    let action = match name.as_str() {
        "migrate" => Action::Migrate,
        "add-tenant" => Action::AddTenant(tenant.ok_or_else(|| usage("--tenant is required"))?),
        _ => Action::Reconcile(options),
    };
    Ok(Command::Run(Args {
        action,
        config,
        user,
        password_file,
        data_root,
    }))
}

/// Runs an action and returns its process exit code.
///
/// # Errors
/// Fails on configuration, database or file errors.
pub fn run(args: &Args) -> Result<u8, CatalogError> {
    let mut config = CatalogConfig::load(&args.config)?;
    if let (Some(user), Some(file)) = (&args.user, &args.password_file) {
        config.user.clone_from(user);
        config.password_file.clone_from(file);
    }
    if let Some(root) = &args.data_root {
        config.data_root.clone_from(root);
    }
    let mut client = config.connect()?;
    match &args.action {
        Action::Migrate => {
            let report = migrate(&mut client)?;
            println!(
                "schema_version={} applied={}",
                report.version, report.applied
            );
            Ok(0)
        }
        Action::AddTenant(tenant) => {
            let added = client.execute(
                "INSERT INTO isp_catalog.tenants (tenant_id) VALUES ($1) ON CONFLICT DO NOTHING",
                &[tenant],
            )?;
            println!("tenant={tenant} added={added}");
            Ok(0)
        }
        Action::Reconcile(options) => {
            let report = reconcile(&mut client, &config.data_root, options)?;
            print!("{}", report.text());
            Ok(if report.needs_attention() { 3 } else { 0 })
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn args(list: &[&str]) -> Result<Command, CatalogError> {
        parse(list.iter().map(OsString::from))
    }

    #[test]
    fn reconcile_only_reports_by_default() {
        let Command::Run(parsed) = args(&["reconcile", "--config", "p.yaml"]).expect("parse")
        else {
            unreachable!("expected a run command");
        };
        assert_eq!(
            parsed.action,
            Action::Reconcile(ReconcileOptions::default())
        );
        assert!(!ReconcileOptions::default().apply);
    }

    #[test]
    fn invalid_usage_is_rejected() {
        for bad in [
            vec![],
            vec!["delete"],
            vec!["migrate"],
            vec!["migrate", "--config", "p", "--apply"],
            vec!["reconcile", "--config", "p", "--tenant", "t"],
            vec!["add-tenant", "--config", "p"],
            vec!["migrate", "--config", "p", "--user", "u"],
            vec!["reconcile", "--config", "p", "--max-quarantine", "x"],
        ] {
            assert!(args(&bad).is_err(), "{bad:?}");
        }
    }
}
