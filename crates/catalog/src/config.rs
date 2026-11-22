//! Connection settings. The password is read from a protected file and is never logged.

use std::fs::{self, File};
use std::io::Read;
use std::net::IpAddr;
use std::os::unix::fs::PermissionsExt;
use std::path::{Path, PathBuf};
use std::time::Duration;

use postgres::config::SslMode;
use postgres::{Client, NoTls};
use serde::Deserialize;

use crate::CatalogError;

const MAX_CONFIG_BYTES: u64 = 1024 * 1024;
const MAX_PASSWORD_BYTES: u64 = 1024;
const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const SESSION_LIMITS: &str = "SET statement_timeout = '60s'; SET lock_timeout = '10s'; \
                              SET idle_in_transaction_session_timeout = '60s';";

#[derive(Deserialize)]
struct PlatformFile {
    storage: StorageSection,
    catalog: CatalogSection,
}

#[derive(Deserialize)]
struct StorageSection {
    data_root: PathBuf,
}

#[derive(Deserialize)]
struct CatalogSection {
    host: String,
    port: u16,
    database: String,
    user: String,
    password_file: PathBuf,
    sslmode: String,
}

/// How to reach the catalog and where its segments live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CatalogConfig {
    /// Database host. Must be loopback until TLS is added.
    pub host: String,
    /// Database port.
    pub port: u16,
    /// Database name.
    pub database: String,
    /// Login role.
    pub user: String,
    /// File holding the password.
    pub password_file: PathBuf,
    /// Must be `disable` on loopback.
    pub sslmode: String,
    /// Root directory of published segments.
    pub data_root: PathBuf,
}

fn is_loopback(host: &str) -> bool {
    host == "localhost" || host.parse::<IpAddr>().is_ok_and(|ip| ip.is_loopback())
}

impl CatalogConfig {
    /// Loads the `catalog` and `storage` sections of the platform configuration.
    ///
    /// # Errors
    /// Fails if the file is unreadable, invalid or unsafe.
    pub fn load(path: &Path) -> Result<Self, CatalogError> {
        let unreadable = |e: std::io::Error| {
            CatalogError::Config(format!("cannot read {}: {e}", path.display()))
        };
        let file = File::open(path).map_err(unreadable)?;
        let mut text = String::new();
        file.take(MAX_CONFIG_BYTES + 1)
            .read_to_string(&mut text)
            .map_err(unreadable)?;
        if text.len() as u64 > MAX_CONFIG_BYTES {
            return Err(CatalogError::Config(format!(
                "{} is too large",
                path.display()
            )));
        }
        let parsed: PlatformFile = serde_yaml_ng::from_str(&text)
            .map_err(|e| CatalogError::Config(format!("invalid {}: {e}", path.display())))?;
        let config = Self {
            host: parsed.catalog.host,
            port: parsed.catalog.port,
            database: parsed.catalog.database,
            user: parsed.catalog.user,
            password_file: parsed.catalog.password_file,
            sslmode: parsed.catalog.sslmode,
            data_root: parsed.storage.data_root,
        };
        config.validate()?;
        Ok(config)
    }

    /// Rejects a connection that would send credentials over an unencrypted network path.
    ///
    /// # Errors
    /// Fails unless the host is loopback with `sslmode: disable`.
    pub fn validate(&self) -> Result<(), CatalogError> {
        if !is_loopback(&self.host) {
            return Err(CatalogError::Config(format!(
                "catalog host {} is not loopback; TLS is not implemented yet, so this is refused",
                self.host
            )));
        }
        if self.sslmode != "disable" {
            return Err(CatalogError::Config(
                "catalog sslmode must be disable on loopback until TLS is implemented".to_owned(),
            ));
        }
        Ok(())
    }

    /// Connects with bounded timeouts.
    ///
    /// # Errors
    /// Fails on unsafe settings, an unreadable password file or a database error.
    pub fn connect(&self) -> Result<Client, CatalogError> {
        self.validate()?;
        let password = read_password(&self.password_file)?;
        let mut client = postgres::Config::new()
            .host(&self.host)
            .port(self.port)
            .dbname(&self.database)
            .user(&self.user)
            .password(&password)
            .ssl_mode(SslMode::Disable)
            .application_name("isp-catalog")
            .connect_timeout(CONNECT_TIMEOUT)
            .connect(NoTls)?;
        client.batch_execute(SESSION_LIMITS)?;
        Ok(client)
    }
}

/// Reads a password file. It must be a small regular file with no access for "other".
///
/// # Errors
/// Fails if the file is missing, too open, too large or empty.
pub fn read_password(path: &Path) -> Result<String, CatalogError> {
    let unreadable = |e: std::io::Error| {
        CatalogError::Config(format!("cannot read password file {}: {e}", path.display()))
    };
    let meta = fs::metadata(path).map_err(unreadable)?;
    if !meta.is_file() {
        return Err(CatalogError::Config(format!(
            "password file {} is not a regular file",
            path.display()
        )));
    }
    if meta.permissions().mode() & 0o007 != 0 {
        return Err(CatalogError::Config(format!(
            "password file {} must not be accessible to other users",
            path.display()
        )));
    }
    if meta.len() > MAX_PASSWORD_BYTES {
        return Err(CatalogError::Config(format!(
            "password file {} is too large",
            path.display()
        )));
    }
    let text = fs::read_to_string(path).map_err(unreadable)?;
    let password = text.trim_end_matches(['\r', '\n']);
    if password.is_empty() {
        return Err(CatalogError::Config(format!(
            "password file {} is empty",
            path.display()
        )));
    }
    Ok(password.to_owned())
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    fn base() -> CatalogConfig {
        CatalogConfig {
            host: "127.0.0.1".to_owned(),
            port: 5432,
            database: "isp_log_catalog".to_owned(),
            user: "isp_log_writer".to_owned(),
            password_file: PathBuf::from("/nonexistent"),
            sslmode: "disable".to_owned(),
            data_root: PathBuf::from("/data/parquet"),
        }
    }

    #[test]
    fn only_loopback_without_tls_is_accepted() {
        for host in ["127.0.0.1", "::1", "localhost"] {
            let config = CatalogConfig {
                host: host.to_owned(),
                ..base()
            };
            assert!(config.validate().is_ok(), "{host}");
        }
        for host in ["192.0.2.10", "db.example", "0.0.0.0"] {
            let config = CatalogConfig {
                host: host.to_owned(),
                ..base()
            };
            assert!(config.validate().is_err(), "{host}");
        }
        let tls = CatalogConfig {
            sslmode: "verify-full".to_owned(),
            ..base()
        };
        assert!(tls.validate().is_err());
    }

    #[test]
    fn password_file_rules() {
        let dir = std::env::temp_dir().join(format!("catalog-pw-{}", std::process::id()));
        fs::create_dir_all(&dir).expect("dir");
        let file = dir.join("pw");
        fs::write(&file, "secret-value\n").expect("write");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).expect("chmod");
        assert_eq!(read_password(&file).expect("read"), "secret-value");
        fs::set_permissions(&file, fs::Permissions::from_mode(0o640)).expect("chmod");
        assert!(read_password(&file).is_ok());
        fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).expect("chmod");
        let error = read_password(&file).expect_err("too open");
        assert!(!error.to_string().contains("secret-value"));
        fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).expect("chmod");
        fs::write(&file, "\n").expect("write");
        assert!(read_password(&file).is_err());
        fs::remove_dir_all(dir).expect("clean");
    }
}
