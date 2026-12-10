//! Test helpers other crates' tests share (`test-util`): a test node's config and what it logs.

use std::sync::Arc;

use crate::node::NodeConfig;

/// Where a test's log lines go.
#[derive(Clone, Default)]
pub struct Buf(Arc<std::sync::Mutex<Vec<u8>>>);

impl Buf {
    pub fn text(&self) -> String {
        String::from_utf8(self.0.lock().unwrap().clone()).unwrap()
    }
}

impl std::io::Write for Buf {
    fn write(&mut self, b: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(b);
        Ok(b.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl tracing_subscriber::fmt::MakeWriter<'_> for Buf {
    type Writer = Buf;
    fn make_writer(&self) -> Buf {
        self.clone()
    }
}

/// What `f` logs on this thread, as the node writes it.
pub fn logged<T>(f: impl FnOnce() -> T) -> (T, String) {
    let buf = Buf::default();
    let sub = tracing_subscriber::fmt()
        .with_ansi(false)
        .with_writer(buf.clone());
    let out = tracing::subscriber::with_default(sub.finish(), f);
    (out, buf.text())
}

/// The value of `field` in a log line (`field=7`, `field="index replay"`).
pub fn field<'a>(line: &'a str, field: &str) -> Option<&'a str> {
    let rest = &line[line.find(&format!(" {field}="))? + field.len() + 2..];
    Some(match rest.strip_prefix('"') {
        Some(quoted) => quoted.split('"').next()?,
        None => rest.split(' ').next()?,
    })
}

/// `NodeConfig::single` with the write gate open (`disk_reserve_bytes` and
/// `memory_reserve_bytes` 0): a test's node writes whatever the host's free disk and memory
/// (its default reserve, two 1 GiB segments, answered a test's writes `Unknown` on a host with
/// under 2 GiB free). A test of the gate sets its reserves itself.
pub fn single(id: u32, domain: &str, dir: std::path::PathBuf, token: String) -> NodeConfig {
    let mut c = NodeConfig::single(id, domain, dir, token);
    (c.disk_reserve_bytes, c.memory_reserve_bytes) = (Some(0), Some(0));
    c
}

/// A free port for a test's listener, held until the listener binds it: bound with
/// SO_REUSEADDR, as a node, a gateway and `std`'s listeners bind, and not listening, so a
/// connection to it is refused until then. A port bound and let go to be bound again later
/// could be taken in between by another test's reservation, whose listener then failed to
/// bind it ("address in use", an earlier change's test (4)). Drop the socket once the listener is bound.
pub fn reserve() -> (tokio::net::TcpSocket, std::net::SocketAddr) {
    let s = tokio::net::TcpSocket::new_v4().unwrap();
    s.set_reuseaddr(true).unwrap();
    s.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let at = s.local_addr().unwrap();
    (s, at)
}

#[cfg(test)]
mod props {
    /// Why: a held port is given to no other bind to port 0, refuses connections, and is
    /// bound by the listener it was held for.
    #[tokio::test]
    async fn a_reserved_port_is_given_to_no_one_else_and_bound_by_its_listener() {
        let (held, at) = super::reserve();
        for _ in 0..200 {
            let (_other, other) = super::reserve();
            assert_ne!(other, at);
            let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            assert_ne!(l.local_addr().unwrap(), at);
        }
        assert!(
            std::net::TcpStream::connect(at).is_err(),
            "refused until bound"
        );
        let l = tokio::net::TcpListener::bind(at).await.unwrap();
        drop(held);
        assert!(tokio::net::TcpStream::connect(at).await.is_ok());
        drop(l);
    }
}
