//! A TCP relay for the dead-connection tests (issue #311).
//!
//! It listens on `127.0.0.1:0` and forwards each connection to `upstream`. It
//! can stop passing bytes on the connections it holds without closing them,
//! which is how a connection whose far end died looks to the client. It can
//! also stop answering every connection, or slow every chunk down.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;

/// A relay in front of one upstream address. Dropping it aborts every task,
/// which closes the sockets it holds, frozen ones included.
pub struct Relay {
    address: SocketAddr,
    state: Arc<State>,
}

#[derive(Default)]
struct State {
    accepted: AtomicUsize,
    upstream_closed: AtomicUsize,
    /// Connections numbered below this stop passing bytes.
    frozen_below: AtomicUsize,
    frozen_all: AtomicBool,
    delay_millis: AtomicU64,
    tasks: Mutex<Vec<AbortHandle>>,
}

impl State {
    fn frozen(&self, number: usize) -> bool {
        self.frozen_all.load(Ordering::SeqCst) || number < self.frozen_below.load(Ordering::SeqCst)
    }

    fn keep(&self, handle: AbortHandle) {
        self.tasks.lock().expect("relay task list").push(handle);
    }
}

impl Relay {
    /// Starts a relay that forwards each connection to `upstream`.
    pub async fn start(upstream: SocketAddr) -> Relay {
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind the relay");
        let address = listener.local_addr().expect("relay address");
        let state = Arc::new(State::default());
        let accepting = state.clone();
        let accept = tokio::spawn(async move {
            loop {
                let Ok((client, _)) = listener.accept().await else {
                    return;
                };
                let number = accepting.accepted.fetch_add(1, Ordering::SeqCst);
                let Ok(server) = TcpStream::connect(upstream).await else {
                    continue;
                };
                let (client_read, client_write) = client.into_split();
                let (server_read, server_write) = server.into_split();
                let client_closed = Arc::new(AtomicBool::new(false));
                let outbound = tokio::spawn(pump(
                    client_read,
                    server_write,
                    number,
                    accepting.clone(),
                    Direction::ToUpstream(client_closed.clone()),
                ));
                accepting.keep(outbound.abort_handle());
                let inbound = tokio::spawn(pump(
                    server_read,
                    client_write,
                    number,
                    accepting.clone(),
                    Direction::FromUpstream(client_closed),
                ));
                accepting.keep(inbound.abort_handle());
            }
        });
        state.keep(accept.abort_handle());
        Relay { address, state }
    }

    /// The address clients connect to.
    pub fn address(&self) -> SocketAddr {
        self.address
    }

    /// The relay as an etcd endpoint.
    pub fn endpoint(&self) -> String {
        format!("http://{}", self.address)
    }

    /// Later reads forward at once again. A connection that already stopped
    /// passing bytes stays stopped.
    pub fn pass(&self) {
        self.state.frozen_all.store(false, Ordering::SeqCst);
        self.state.frozen_below.store(0, Ordering::SeqCst);
        self.state.delay_millis.store(0, Ordering::SeqCst);
    }

    /// The connections accepted so far stop passing bytes, both ways, and stay
    /// open. Later connections pass.
    pub fn freeze_existing(&self) {
        let accepted = self.state.accepted.load(Ordering::SeqCst);
        self.state.frozen_below.store(accepted, Ordering::SeqCst);
    }

    /// Every connection, held or new, is accepted and kept open, but passes
    /// nothing.
    pub fn freeze_all(&self) {
        self.state.frozen_all.store(true, Ordering::SeqCst);
    }

    /// Each chunk is forwarded `by` after it was read.
    pub fn delay(&self, by: Duration) {
        let millis = u64::try_from(by.as_millis()).unwrap_or(u64::MAX);
        self.state.delay_millis.store(millis, Ordering::SeqCst);
    }

    /// How many connections the relay has accepted.
    pub fn accepted(&self) -> usize {
        self.state.accepted.load(Ordering::SeqCst)
    }

    /// How many connections the upstream ended, by end of stream or error,
    /// while their client still held them open.
    pub fn upstream_closed(&self) -> usize {
        self.state.upstream_closed.load(Ordering::SeqCst)
    }
}

impl Drop for Relay {
    fn drop(&mut self) {
        if let Ok(tasks) = self.state.tasks.lock() {
            for task in tasks.iter() {
                task.abort();
            }
        }
    }
}

enum Direction {
    /// Client to upstream; marks the client closed when it ends.
    ToUpstream(Arc<AtomicBool>),
    /// Upstream to client; counts an upstream close unless the client went
    /// first.
    FromUpstream(Arc<AtomicBool>),
}

async fn pump(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    number: usize,
    state: Arc<State>,
    direction: Direction,
) {
    let mut buffer = vec![0_u8; 16 * 1024];
    loop {
        let read = from.read(&mut buffer).await.unwrap_or(0);
        if read == 0 {
            match &direction {
                Direction::ToUpstream(client_closed) => client_closed.store(true, Ordering::SeqCst),
                Direction::FromUpstream(client_closed) => {
                    if !client_closed.load(Ordering::SeqCst) {
                        state.upstream_closed.fetch_add(1, Ordering::SeqCst);
                    }
                }
            }
            let _ = to.shutdown().await;
            return;
        }
        if state.frozen(number) {
            // Hold both halves and never pass another byte: a far end that
            // died without closing.
            std::future::pending::<()>().await;
        }
        let delay = state.delay_millis.load(Ordering::SeqCst);
        if delay > 0 {
            tokio::time::sleep(Duration::from_millis(delay)).await;
        }
        if to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
    }
}
