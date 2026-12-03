//! Loads a validated inventory into the catalog in one transaction, with an audit trail.

use std::collections::BTreeMap;

use inventory::diff::{classify, document_changes};
use inventory::{ChangeAction, Device, DeviceChange, Inventory};
use postgres::{Client, Transaction};

use crate::CatalogError;

const SYNC_LOCK: i64 = 7_464_321_003;

/// What a load did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncReport {
    /// The inventory version in the file.
    pub config_version: u32,
    /// False if the catalog already held this exact file.
    pub applied: bool,
    /// True if the change was only previewed.
    pub dry_run: bool,
    /// Devices in the file.
    pub devices: usize,
    /// Enabled devices in the file.
    pub enabled: usize,
    /// What changed.
    pub changes: Vec<DeviceChange>,
}

impl SyncReport {
    /// A printable summary with ids and field names only.
    #[must_use]
    pub fn text(&self) -> String {
        let status = match (self.applied, self.dry_run) {
            (false, _) => "unchanged",
            (true, true) => "dry-run",
            (true, false) => "applied",
        };
        let mut out = format!(
            "config_version={} status={status} devices={} enabled={} changes={}\n",
            self.config_version,
            self.devices,
            self.enabled,
            self.changes.len()
        );
        for change in &self.changes {
            out.push_str(&format!(
                "  {} {} {}\n",
                change.device_id,
                change.action.as_str(),
                change.fields.join(",")
            ));
        }
        out
    }
}

struct Existing {
    enabled: bool,
    retired: bool,
    config: serde_json::Value,
}

fn load_existing(tx: &mut Transaction<'_>) -> Result<BTreeMap<String, Existing>, CatalogError> {
    let mut out = BTreeMap::new();
    for row in tx.query(
        "SELECT device_id, enabled, retired_at IS NOT NULL, config::text FROM isp_catalog.devices",
        &[],
    )? {
        let text: String = row.try_get(3)?;
        let config = serde_json::from_str(&text)
            .map_err(|e| CatalogError::Invalid(format!("stored device config is invalid: {e}")))?;
        out.insert(
            row.try_get(0)?,
            Existing {
                enabled: row.try_get(1)?,
                retired: row.try_get(2)?,
                config,
            },
        );
    }
    Ok(out)
}

fn changes(existing: &BTreeMap<String, Existing>, inventory: &Inventory) -> Vec<DeviceChange> {
    let mut out = Vec::new();
    for device in &inventory.devices {
        let id = &device.context.device_id;
        let change = match existing.get(id) {
            None => Some((ChangeAction::Added, Vec::new())),
            Some(old) => {
                let fields = document_changes(&old.config, &device.document);
                let was_enabled = old.enabled && !old.retired;
                classify(was_enabled, device.enabled, &fields)
                    .or_else(|| old.retired.then_some(ChangeAction::Changed))
                    .map(|action| (action, fields))
            }
        };
        if let Some((action, fields)) = change {
            out.push(DeviceChange {
                device_id: id.clone(),
                action,
                fields,
            });
        }
    }
    for (id, old) in existing {
        if !old.retired && !inventory.devices.iter().any(|d| d.context.device_id == *id) {
            out.push(DeviceChange {
                device_id: id.clone(),
                action: ChangeAction::Removed,
                fields: Vec::new(),
            });
        }
    }
    out.sort_by(|a, b| a.device_id.cmp(&b.device_id));
    out
}

fn to_i32(value: u32, field: &str) -> Result<i32, CatalogError> {
    i32::try_from(value).map_err(|_| CatalogError::Invalid(format!("{field} is out of range")))
}

fn upsert_device(tx: &mut Transaction<'_>, d: &Device) -> Result<(), CatalogError> {
    let c = &d.context;
    if !c.parser_id.is_empty() {
        tx.execute(
            "INSERT INTO isp_catalog.parser_versions (parser_id, parser_version, vendor, activation_state)
             VALUES ($1, $2, $3, 'active')
             ON CONFLICT (parser_id, parser_version) DO UPDATE SET
                activation_state = 'active',
                vendor = COALESCE(isp_catalog.parser_versions.vendor, EXCLUDED.vendor)",
            &[&c.parser_id, &c.parser_version, &d.vendor_name],
        )?;
    }
    let pools: Vec<String> = c
        .admission
        .nat_pools
        .iter()
        .map(ToString::to_string)
        .collect();
    let ranges: Vec<String> = c
        .admission
        .subscriber_ranges
        .iter()
        .map(ToString::to_string)
        .collect();
    let skew = i32::try_from(c.clock_skew_tolerance_seconds)
        .map_err(|_| CatalogError::Invalid("clock skew is out of range".to_owned()))?;
    let eps = d
        .expected_eps_max
        .map(i64::try_from)
        .transpose()
        .map_err(|_| CatalogError::Invalid("expected_eps_max is out of range".to_owned()))?;
    let port = i32::from(d.transport_port);
    let subscribers = to_i32(d.expected_subscribers, "expected_subscribers")?;
    let silence = i16::try_from(d.monitoring.silence_alert_minutes)
        .map_err(|_| CatalogError::Invalid("silence threshold is out of range".to_owned()))?;
    let muted = d.monitoring.muted_until.map(|t| t.to_string());
    let version = to_i32(d.config_version, "config_version")?;
    let config = d.document.to_string();
    tx.execute(
        "INSERT INTO isp_catalog.devices (
            device_id, tenant_id, hostname, vendor, model, source_addresses, reported_name,
            parser_id, parser_version, enabled, display_name, firmware, tls_identity, nat_pools,
            subscriber_ranges, clock_skew_tolerance_seconds, expected_eps_max, shared_nat_pool_group,
            transport_protocol, transport_port, timezone, expected_subscribers, silence_alert_minutes,
            alert_severity, notify_groups, expected_min_eps, muted_until, config_version, config,
            retired_at, updated_at
         ) VALUES (
            $1, $2, $3, $4, NULLIF($5::text, ''), $6::text[]::inet[], $7,
            NULLIF($8::text, ''), NULLIF($9::text, ''), $10, $11, $12, $13, $14::text[]::cidr[],
            $15::text[]::cidr[], $16, $17, $18, $19, $20, $21, $22, $23, $24, $25, $26,
            $27::text::timestamptz, $28, $29::text::jsonb, NULL, now()
         ) ON CONFLICT (device_id) DO UPDATE SET
            tenant_id = EXCLUDED.tenant_id, hostname = EXCLUDED.hostname, vendor = EXCLUDED.vendor,
            model = EXCLUDED.model, source_addresses = EXCLUDED.source_addresses,
            reported_name = EXCLUDED.reported_name, parser_id = EXCLUDED.parser_id,
            parser_version = EXCLUDED.parser_version, enabled = EXCLUDED.enabled,
            display_name = EXCLUDED.display_name, firmware = EXCLUDED.firmware,
            tls_identity = EXCLUDED.tls_identity, nat_pools = EXCLUDED.nat_pools,
            subscriber_ranges = EXCLUDED.subscriber_ranges,
            clock_skew_tolerance_seconds = EXCLUDED.clock_skew_tolerance_seconds,
            expected_eps_max = EXCLUDED.expected_eps_max,
            shared_nat_pool_group = EXCLUDED.shared_nat_pool_group,
            transport_protocol = EXCLUDED.transport_protocol,
            transport_port = EXCLUDED.transport_port, timezone = EXCLUDED.timezone,
            expected_subscribers = EXCLUDED.expected_subscribers,
            silence_alert_minutes = EXCLUDED.silence_alert_minutes,
            alert_severity = EXCLUDED.alert_severity, notify_groups = EXCLUDED.notify_groups,
            expected_min_eps = EXCLUDED.expected_min_eps, muted_until = EXCLUDED.muted_until,
            config_version = EXCLUDED.config_version, config = EXCLUDED.config,
            retired_at = NULL, updated_at = now()",
        &[
            &c.device_id,
            &c.tenant_id,
            &c.hostname,
            &d.vendor_name,
            &c.model,
            &d.source_addresses,
            &d.reported_name,
            &c.parser_id,
            &c.parser_version,
            &d.enabled,
            &d.display_name,
            &d.firmware,
            &d.tls_identity,
            &pools,
            &ranges,
            &skew,
            &eps,
            &d.shared_nat_pool_group,
            &d.transport_protocol,
            &port,
            &d.timezone_name,
            &subscribers,
            &silence,
            &d.monitoring.severity,
            &d.monitoring.notify,
            &d.monitoring.expected_min_eps,
            &muted,
            &version,
            &config,
        ],
    )?;
    Ok(())
}

/// Loads an inventory. A device missing from the file is retired, never deleted.
///
/// # Errors
/// Refuses a changed file without a higher `config_version`, and fails on database errors. On any
/// failure the catalog is unchanged.
pub fn sync_inventory(
    client: &mut Client,
    inventory: &Inventory,
    actor: &str,
    dry_run: bool,
) -> Result<SyncReport, CatalogError> {
    let valid_actor = !actor.is_empty()
        && actor.len() <= 128
        && actor
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'@' | b'-'));
    if !valid_actor {
        return Err(CatalogError::Usage(
            "--actor must be 1-128 letters, digits or . _ @ -".to_owned(),
        ));
    }
    let version = to_i32(inventory.config_version, "config_version")?;
    // The deployment self-test is not one of the operator's devices: it is out of the counts (owner, 3 Dec 2026).
    let operator: Vec<&inventory::Device> = inventory
        .devices
        .iter()
        .filter(|d| !d.is_selftest())
        .collect();
    let enabled = operator.iter().filter(|d| d.enabled).count();
    let mut report = SyncReport {
        config_version: inventory.config_version,
        applied: false,
        dry_run,
        devices: operator.len(),
        enabled,
        changes: Vec::new(),
    };

    let mut tx = client.transaction()?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SYNC_LOCK])?;
    // The deploy-owned self-test is kept in step at every load, whatever the operator's file and version: it comes
    // from selftest.yaml, which config_version does not cover. Its tenant comes first, for the device's key.
    for tenant in inventory
        .tenants
        .iter()
        .filter(|t| t.tenant_id == inventory::SELFTEST_ID)
    {
        tx.execute(
            "INSERT INTO isp_catalog.tenants (tenant_id, status, config_version) VALUES ($1, 'active', 1)
             ON CONFLICT (tenant_id) DO UPDATE SET status = 'active', updated_at = now()",
            &[&tenant.tenant_id],
        )?;
    }
    for device in inventory.devices.iter().filter(|d| d.is_selftest()) {
        upsert_device(&mut tx, device)?;
    }
    let latest = tx.query_opt(
        "SELECT config_version, sha256 FROM isp_catalog.inventory_versions
         ORDER BY config_version DESC LIMIT 1",
        &[],
    )?;
    if let Some(row) = latest {
        let (loaded, sha256): (i32, String) = (row.try_get(0)?, row.try_get(1)?);
        if sha256 == inventory.sha256 {
            // Unchanged; only the self-test may have been brought in step.
            if dry_run {
                tx.rollback()?;
            } else {
                tx.commit()?;
            }
            return Ok(report);
        }
        if version <= loaded {
            return Err(CatalogError::Refused(format!(
                "the inventory changed but config_version {version} is not above {loaded}"
            )));
        }
    }
    let existing = load_existing(&mut tx)?;
    report.changes = changes(&existing, inventory);
    report.applied = true;
    if dry_run {
        tx.rollback()?;
        return Ok(report);
    }

    for tenant in &inventory.tenants {
        let status = if tenant.enabled { "active" } else { "disabled" };
        tx.execute(
            "INSERT INTO isp_catalog.tenants (tenant_id, status, config_version) VALUES ($1, $2, $3)
             ON CONFLICT (tenant_id) DO UPDATE SET
                status = EXCLUDED.status, config_version = EXCLUDED.config_version, updated_at = now()",
            &[&tenant.tenant_id, &status, &version],
        )?;
    }
    for device in &inventory.devices {
        upsert_device(&mut tx, device)?;
    }
    let device_count = i32::try_from(operator.len())
        .map_err(|_| CatalogError::Invalid("too many devices".to_owned()))?;
    let enabled_count =
        i32::try_from(enabled).map_err(|_| CatalogError::Invalid("too many devices".to_owned()))?;
    tx.execute(
        "INSERT INTO isp_catalog.inventory_versions
            (config_version, sha256, device_count, enabled_count, loaded_by)
         VALUES ($1, $2, $3, $4, $5)",
        &[
            &version,
            &inventory.sha256,
            &device_count,
            &enabled_count,
            &actor,
        ],
    )?;
    for change in &report.changes {
        if change.action == ChangeAction::Removed {
            tx.execute(
                "UPDATE isp_catalog.devices
                 SET enabled = false, retired_at = now(), updated_at = now()
                 WHERE device_id = $1",
                &[&change.device_id],
            )?;
        }
        tx.execute(
            "INSERT INTO isp_catalog.device_audit
                (config_version, device_id, action, changed_fields, actor)
             VALUES ($1, $2, $3, $4, $5)",
            &[
                &version,
                &change.device_id,
                &change.action.as_str(),
                &change.fields,
                &actor,
            ],
        )?;
    }
    tx.commit()?;
    Ok(report)
}
