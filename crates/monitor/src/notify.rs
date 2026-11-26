//! The systemd notify protocol (Step 1.10b4c, ADR 0022 decision 12): `READY=1` after the first poll,
//! `WATCHDOG=1` while the main loop runs, `STOPPING=1` on the way out. With `WatchdogSec` in the unit, a hung
//! loop stops pinging and systemd restarts the service.
//!
//! One datagram per message to `$NOTIFY_SOCKET`, which is a path or, with a leading `@`, an abstract
//! socket. Without `$NOTIFY_SOCKET`, for example outside systemd, nothing is sent. A failed send is ignored:
//! the watchdog is there to notice a loop that stopped, not a lost datagram.

use std::os::linux::net::SocketAddrExt;
use std::os::unix::net::{SocketAddr, UnixDatagram};

/// Sends notify messages, or nothing when not started by systemd.
pub struct Notifier {
    target: Option<(UnixDatagram, SocketAddr)>,
}

impl Notifier {
    /// The notifier for `$NOTIFY_SOCKET`, if it is set.
    #[must_use]
    pub fn from_env() -> Self {
        std::env::var("NOTIFY_SOCKET")
            .ok()
            .map_or(Self { target: None }, |path| Self::to(&path))
    }

    /// A notifier for one socket path. A leading `@` names an abstract socket.
    #[must_use]
    pub fn to(path: &str) -> Self {
        let address = match path.strip_prefix('@') {
            Some(name) => SocketAddr::from_abstract_name(name.as_bytes()),
            None => SocketAddr::from_pathname(path),
        };
        let target = address
            .ok()
            .and_then(|address| UnixDatagram::unbound().ok().map(|socket| (socket, address)));
        Self { target }
    }

    /// True if messages go anywhere.
    #[must_use]
    pub fn enabled(&self) -> bool {
        self.target.is_some()
    }

    /// Sends one message, such as `WATCHDOG=1`.
    pub fn send(&self, message: &str) {
        if let Some((socket, address)) = &self.target {
            let _ = socket.send_to_addr(message.as_bytes(), address);
        }
    }
}

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn messages_reach_a_path_socket_and_an_abstract_one() {
        let dir = std::env::temp_dir().join(format!("isp-monitor-notify-{}", std::process::id()));
        std::fs::create_dir_all(&dir).expect("dir");
        let path = dir.join("notify.sock");
        let receiver = UnixDatagram::bind(&path).expect("bind");
        receiver
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("timeout");
        let notifier = Notifier::to(path.to_str().expect("utf8"));
        assert!(notifier.enabled());
        notifier.send("READY=1");
        notifier.send("WATCHDOG=1");
        let mut buffer = [0u8; 64];
        for want in ["READY=1", "WATCHDOG=1"] {
            let n = receiver.recv(&mut buffer).expect("message");
            assert_eq!(&buffer[..n], want.as_bytes());
        }
        let name = format!("isp-monitor-test-{}", std::process::id());
        let abstract_receiver = UnixDatagram::bind_addr(
            &SocketAddr::from_abstract_name(name.as_bytes()).expect("name"),
        )
        .expect("bind abstract");
        abstract_receiver
            .set_read_timeout(Some(Duration::from_secs(2)))
            .expect("timeout");
        Notifier::to(&format!("@{name}")).send("STOPPING=1");
        let n = abstract_receiver
            .recv(&mut buffer)
            .expect("abstract message");
        assert_eq!(&buffer[..n], b"STOPPING=1");
        std::fs::remove_dir_all(&dir).expect("clean");
    }

    #[test]
    fn without_a_socket_nothing_is_sent_and_nothing_fails() {
        let nowhere = Notifier::to("/nonexistent/notify.sock");
        nowhere.send("WATCHDOG=1");
    }
}
