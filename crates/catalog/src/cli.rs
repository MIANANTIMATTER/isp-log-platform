//! The `isp-catalog` command line.

use std::ffi::OsString;
use std::path::PathBuf;

use inventory::{PlatformSettings, load_inventory};

use crate::{CatalogConfig, CatalogError, ReconcileOptions, migrate, reconcile, sync_inventory};

/// Help text.
pub const USAGE: &str = "isp-catalog: PostgreSQL metadata catalog tools

USAGE:
  isp-catalog migrate    --config platform.yaml [--user <role> --password-file <path>]
  isp-catalog add-tenant --config platform.yaml --tenant <id> [--user <role> --password-file <path>]
  isp-catalog load-inventory --config platform.yaml --inventory devices.yaml --actor <name>
                         [--dry-run] [--user <role> --password-file <path>]
  isp-catalog reconcile  --config platform.yaml [--data-root <dir>] [--apply]
                         [--verify-checksums] [--max-quarantine <n>]
  isp-catalog quarantine-list   --config platform.yaml --user <admin role> --password-file <path>
  isp-catalog quarantine-export --config platform.yaml --user <admin role> --password-file <path>
                         --reason <REASON> [--device <id>] --limit <n> --out <new file>
                         [--quarantine-root <dir>]

LOAD-INVENTORY:
  Validates the file, then loads it in one transaction with an audit record of who changed what.
  A changed file needs a higher config_version. A device removed from the file is retired, never
  deleted. --dry-run shows the changes and writes nothing.

RECONCILE:
  Without --apply it only reports. With --apply it registers verified segments, moves damaged
  segments out of search and restores them once they verify again.
  It NEVER deletes a file or a catalog row.
  --verify-checksums      Re-hash every catalogued file (slow on a large archive)
  --max-quarantine <n>    Refuse if more than n segments would leave search [default: 16]

QUARANTINE (ADR 0023, admins only):
  quarantine-list prints counts by reason and by device, never content.
  quarantine-export writes at most 1000 records to a NEW file (mode 0600) as JSON lines, with the exact
  original bytes in base64, after verifying each quarantine file. These are real log lines: keep the file
  on the server, and never put it in a repository, a ticket or a report.
  Normal users' role (catalog_reader) cannot read quarantine at all.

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
    /// Load a device inventory.
    LoadInventory {
        /// Inventory file.
        inventory: PathBuf,
        /// Who is making the change.
        actor: String,
        /// Show the changes only.
        dry_run: bool,
    },
    /// Counts of the durable quarantine store.
    QuarantineList,
    /// A sample of stored quarantine records, to a new file.
    QuarantineExport {
        /// Reason name, for example `NO_PARSER`.
        reason: String,
        /// Only this device.
        device: Option<String>,
        /// Most records.
        limit: i64,
        /// New output file.
        out: PathBuf,
        /// Quarantine root override.
        root: Option<PathBuf>,
    },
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
        "migrate" | "add-tenant" | "reconcile" | "load-inventory" | "quarantine-list"
        | "quarantine-export" => {}
        other => return Err(usage(format!("unknown command {other}"))),
    }
    let (mut config, mut user, mut password_file, mut data_root, mut tenant) =
        (None, None, None, None, None);
    let (mut inventory, mut actor, mut dry_run) = (None, None, false);
    let (mut reason, mut device, mut limit, mut out, mut root) = (None, None, None, None, None);
    let mut options = ReconcileOptions::default();
    while let Some(flag) = it.next() {
        let flag = flag.to_string_lossy().into_owned();
        match (flag.as_str(), name.as_str()) {
            ("-h" | "--help", _) => return Ok(Command::Help),
            ("--config", _) => config = Some(PathBuf::from(value(&mut it, &flag)?)),
            (
                "--user",
                "migrate" | "add-tenant" | "load-inventory" | "quarantine-list"
                | "quarantine-export",
            ) => user = Some(text(&mut it, &flag)?),
            (
                "--password-file",
                "migrate" | "add-tenant" | "load-inventory" | "quarantine-list"
                | "quarantine-export",
            ) => {
                password_file = Some(PathBuf::from(value(&mut it, &flag)?));
            }
            ("--tenant", "add-tenant") => tenant = Some(text(&mut it, &flag)?),
            ("--inventory", "load-inventory") => {
                inventory = Some(PathBuf::from(value(&mut it, &flag)?));
            }
            ("--actor", "load-inventory") => actor = Some(text(&mut it, &flag)?),
            ("--dry-run", "load-inventory") => dry_run = true,
            ("--reason", "quarantine-export") => reason = Some(text(&mut it, &flag)?),
            ("--device", "quarantine-export") => device = Some(text(&mut it, &flag)?),
            ("--limit", "quarantine-export") => {
                limit = Some(
                    text(&mut it, &flag)?
                        .parse::<i64>()
                        .map_err(|_| usage("--limit needs a number"))?,
                );
            }
            ("--out", "quarantine-export") => out = Some(PathBuf::from(value(&mut it, &flag)?)),
            ("--quarantine-root", "quarantine-export") => {
                root = Some(PathBuf::from(value(&mut it, &flag)?));
            }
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
        "load-inventory" => Action::LoadInventory {
            inventory: inventory.ok_or_else(|| usage("--inventory is required"))?,
            actor: actor.ok_or_else(|| usage("--actor is required"))?,
            dry_run,
        },
        "quarantine-list" | "quarantine-export" if user.is_none() => {
            return Err(usage(
                "quarantine needs an admin login: --user and --password-file",
            ));
        }
        "quarantine-list" => Action::QuarantineList,
        "quarantine-export" => Action::QuarantineExport {
            reason: reason.ok_or_else(|| usage("--reason is required"))?,
            device,
            limit: limit.ok_or_else(|| usage("--limit is required"))?,
            out: out.ok_or_else(|| usage("--out is required"))?,
            root,
        },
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
    // Validate before connecting, so a bad file never touches the database.
    let loaded = if let Action::LoadInventory { inventory, .. } = &args.action {
        let settings = PlatformSettings::load(&args.config)
            .map_err(|e| CatalogError::Config(e.to_string()))?;
        Some(
            load_inventory(inventory, &settings)
                .map_err(|e| CatalogError::Config(e.to_string()))?,
        )
    } else {
        None
    };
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
        Action::LoadInventory { actor, dry_run, .. } => {
            let inventory = loaded
                .as_ref()
                .ok_or_else(|| CatalogError::Config("inventory was not loaded".to_owned()))?;
            let report = sync_inventory(&mut client, inventory, actor, *dry_run)?;
            print!("{}", report.text());
            Ok(0)
        }
        Action::Reconcile(options) => {
            let report = reconcile(&mut client, &config.data_root, options)?;
            print!("{}", report.text());
            Ok(if report.needs_attention() { 3 } else { 0 })
        }
        Action::QuarantineList => {
            print!("{}", crate::quarantine::list(&mut client)?.text());
            Ok(0)
        }
        Action::QuarantineExport {
            reason,
            device,
            limit,
            out,
            root,
        } => {
            let root = match root {
                Some(root) => root.clone(),
                None => quarantine_root(&args.config)?,
            };
            let written = crate::quarantine::export(
                &mut client,
                &root,
                reason,
                device.as_deref(),
                *limit,
                out,
            )?;
            println!("exported={written} out={}", out.display());
            Ok(0)
        }
    }
}

/// `storage.quarantine_root` from the platform configuration.
fn quarantine_root(config: &std::path::Path) -> Result<PathBuf, CatalogError> {
    #[derive(serde::Deserialize)]
    struct Doc {
        storage: Storage,
    }
    #[derive(serde::Deserialize)]
    struct Storage {
        quarantine_root: PathBuf,
    }
    let text = std::fs::read_to_string(config)
        .map_err(|e| CatalogError::Config(format!("cannot read {}: {e}", config.display())))?;
    let doc: Doc = serde_yaml_ng::from_str(&text)
        .map_err(|e| CatalogError::Config(format!("invalid {}: {e}", config.display())))?;
    Ok(doc.storage.quarantine_root)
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
            vec!["load-inventory", "--config", "p", "--actor", "a"],
            vec!["load-inventory", "--config", "p", "--inventory", "d"],
            vec!["reconcile", "--config", "p", "--dry-run"],
        ] {
            assert!(args(&bad).is_err(), "{bad:?}");
        }
    }
}
