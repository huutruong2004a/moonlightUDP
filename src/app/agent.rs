use std::{
    collections::HashMap,
    io,
    net::{Ipv4Addr, SocketAddr},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU32, Ordering},
    },
    time::Duration,
};

use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
    select,
    sync::{Notify, RwLock, Semaphore},
    time::timeout,
};
use tracing::{debug, warn};
use wtransport::{Connection, SendStream, VarInt};

use crate::{
    agent_proto::{
        AGENT_STREAM_TCP_HTTP, AGENT_STREAM_TCP_HTTPS, force_http_connection_close,
        rewrite_http_serverinfo_https_port,
    },
    app::{host::HostId, user::UserId},
};

const MAX_HTTP_REQ_BYTES: usize = 64 * 1024;
const MAX_HTTP_RESP_BYTES: usize = 4 * 1024 * 1024;
const HTTP_PROXY_TIMEOUT: Duration = Duration::from_secs(15);
const HTTPS_PROXY_TIMEOUT: Duration = Duration::from_secs(15);
const MAX_CONCURRENT_HTTPS_PROXIES: usize = 4;

pub struct ActiveBrowserRelay {
    pub session_id: u32,
    pub browser_conn: Connection,
    pub current_video_cancel: Mutex<Option<Arc<Notify>>>,
}

impl ActiveBrowserRelay {
    pub fn new(session_id: u32, browser_conn: Connection) -> Self {
        Self {
            session_id,
            browser_conn,
            current_video_cancel: Mutex::new(None),
        }
    }

    pub fn replace_video_cancel(&self, next: Arc<Notify>) {
        let mut guard = self
            .current_video_cancel
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = guard.replace(next) {
            prev.notify_waiters();
        }
    }

    pub fn cancel_active_video(&self) {
        let mut guard = self
            .current_video_cancel
            .lock()
            .unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = guard.take() {
            prev.notify_waiters();
        }
    }
}

pub struct LiveAgent {
    pub user_id: UserId,
    pub host_id: HostId,
    pub machine_id: String,
    pub local_addr: String,
    pub local_http_port: u16,
    pub local_https_port: u16,
    pub conn: Connection,
    pub active_relay: Mutex<Option<Arc<ActiveBrowserRelay>>>,
    cancel: Arc<Notify>,
}

impl LiveAgent {
    pub fn new(
        user_id: UserId,
        host_id: HostId,
        machine_id: String,
        local_addr: String,
        local_http_port: u16,
        local_https_port: u16,
        conn: Connection,
        cancel: Arc<Notify>,
    ) -> Self {
        Self {
            user_id,
            host_id,
            machine_id,
            local_addr,
            local_http_port,
            local_https_port,
            conn,
            active_relay: Mutex::new(None),
            cancel,
        }
    }

    pub fn set_active_relay(&self, relay: Option<Arc<ActiveBrowserRelay>>) {
        let mut guard = self.active_relay.lock().unwrap_or_else(|e| e.into_inner());
        if let Some(prev) = guard.take() {
            prev.cancel_active_video();
        }
        *guard = relay;
    }

    pub fn active_relay(&self) -> Option<Arc<ActiveBrowserRelay>> {
        let guard = self.active_relay.lock().unwrap_or_else(|e| e.into_inner());
        guard.clone()
    }

    pub fn shutdown(&self) {
        self.set_active_relay(None);
        self.cancel.notify_waiters();
        self.conn.close(VarInt::from_u32(0), b"agent replaced");
    }
}

#[derive(Default)]
pub struct AgentRegistry {
    agents: RwLock<HashMap<(UserId, String), Arc<LiveAgent>>>,
}

impl AgentRegistry {
    pub async fn register(&self, agent: Arc<LiveAgent>) -> Option<Arc<LiveAgent>> {
        let key = (agent.user_id, agent.machine_id.clone());
        let mut guard = self.agents.write().await;
        guard.insert(key, agent)
    }

    pub async fn unregister_if_same(&self, agent: &Arc<LiveAgent>) {
        let key = (agent.user_id, agent.machine_id.clone());
        let mut guard = self.agents.write().await;
        if let Some(current) = guard.get(&key)
            && Arc::ptr_eq(current, agent)
        {
            guard.remove(&key);
        }
    }

    pub async fn get(&self, user_id: UserId, machine_id: &str) -> Option<Arc<LiveAgent>> {
        let guard = self.agents.read().await;
        guard.get(&(user_id, machine_id.to_string())).cloned()
    }

    #[allow(dead_code)]
    pub async fn get_by_host_id(&self, host_id: HostId) -> Option<Arc<LiveAgent>> {
        let guard = self.agents.read().await;
        guard
            .values()
            .find(|agent| agent.host_id == host_id)
            .cloned()
    }
}

fn find_header_end(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn parse_content_length(header: &[u8]) -> usize {
    let text = String::from_utf8_lossy(header);
    for line in text.split("\r\n") {
        if let Some((name, val)) = line.split_once(':')
            && name.trim().eq_ignore_ascii_case("Content-Length")
            && let Ok(len) = val.trim().parse::<usize>()
        {
            return len;
        }
    }
    0
}

async fn read_http_request(socket: &mut TcpStream) -> io::Result<Vec<u8>> {
    let mut buf = Vec::with_capacity(2048);
    let mut tmp = [0u8; 4096];
    let header_end = loop {
        let n = socket.read(&mut tmp).await?;
        if n == 0 {
            return Ok(buf);
        }
        if buf.len() + n > MAX_HTTP_REQ_BYTES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "http request exceeded cap",
            ));
        }
        buf.extend_from_slice(&tmp[..n]);
        if let Some(pos) = find_header_end(&buf) {
            break pos;
        }
    };

    let content_len = parse_content_length(&buf[..header_end]);
    let total_needed = header_end + 4 + content_len;
    if total_needed > MAX_HTTP_REQ_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "http request body exceeded cap",
        ));
    }
    while buf.len() < total_needed {
        let n = socket.read(&mut tmp).await?;
        if n == 0 {
            break;
        }
        buf.extend_from_slice(&tmp[..n]);
    }
    Ok(buf)
}

async fn handle_http_proxy_conn(
    mut socket: TcpStream,
    conn: Connection,
    local_https_port: u16,
) -> Result<(), anyhow::Error> {
    let req_bytes = timeout(HTTP_PROXY_TIMEOUT, read_http_request(&mut socket)).await??;
    if req_bytes.is_empty() {
        return Ok(());
    }
    let req_bytes = force_http_connection_close(&req_bytes);

    let (mut quic_send, mut quic_recv) =
        timeout(HTTP_PROXY_TIMEOUT, conn.open_bi()).await??.await?;
    quic_send.write_all(&[AGENT_STREAM_TCP_HTTP]).await?;
    quic_send.write_all(&req_bytes).await?;
    quic_send.finish().await?;

    let mut resp_bytes = Vec::with_capacity(4096);
    let mut tmp = [0u8; 8192];
    timeout(HTTP_PROXY_TIMEOUT, async {
        loop {
            let n = quic_recv.read(&mut tmp).await?;
            if let Some(n) = n {
                if n == 0 {
                    break;
                }
                if resp_bytes.len() + n > MAX_HTTP_RESP_BYTES {
                    return Err(anyhow::anyhow!("agent http response exceeded cap"));
                }
                resp_bytes.extend_from_slice(&tmp[..n]);
            } else {
                break;
            }
        }
        Ok::<(), anyhow::Error>(())
    })
    .await??;

    let rewritten = rewrite_http_serverinfo_https_port(&resp_bytes, local_https_port);
    socket.write_all(&rewritten).await?;
    let _ = socket.shutdown().await;
    Ok(())
}

async fn handle_https_proxy_conn(
    socket: TcpStream,
    conn: Connection,
) -> Result<(), anyhow::Error> {
    let (mut quic_send, mut quic_recv) =
        timeout(HTTPS_PROXY_TIMEOUT, conn.open_bi()).await??.await?;
    quic_send.write_all(&[AGENT_STREAM_TCP_HTTPS]).await?;

    let (mut tcp_read, mut tcp_write) = socket.into_split();

    let c2s = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let n = tcp_read.read(&mut buf).await?;
            if n == 0 {
                let _ = quic_send.finish().await;
                break;
            }
            quic_send.write_all(&buf[..n]).await?;
        }
        Ok::<(), anyhow::Error>(())
    };

    let s2c = async {
        let mut buf = [0u8; 16 * 1024];
        loop {
            let Some(n) = quic_recv.read(&mut buf).await? else {
                let _ = tcp_write.shutdown().await;
                break;
            };
            if n == 0 {
                let _ = tcp_write.shutdown().await;
                break;
            }
            tcp_write.write_all(&buf[..n]).await?;
        }
        Ok::<(), anyhow::Error>(())
    };

    let _ = timeout(HTTPS_PROXY_TIMEOUT, async {
        select! {
            _ = c2s => {}
            _ = s2c => {}
        }
    })
    .await;
    Ok(())
}

static NEXT_AGENT_LOOPBACK: AtomicU32 = AtomicU32::new(0);

fn next_loopback_ip() -> Ipv4Addr {
    let idx = NEXT_AGENT_LOOPBACK.fetch_add(1, Ordering::Relaxed);
    let third = ((idx / 250) % 240) as u8 + 1;
    let fourth = (idx % 250) as u8 + 1;
    Ipv4Addr::new(127, 0, third, fourth)
}

async fn bind_agent_listeners(
    remote_https_port: u16,
) -> Result<(String, TcpListener, TcpListener), io::Error> {
    if remote_https_port != 0 {
        for _ in 0..32 {
            let ip = next_loopback_ip();
            let https_addr = SocketAddr::from((ip, remote_https_port));
            if let Ok(https_listener) = TcpListener::bind(https_addr).await {
                let http_addr = SocketAddr::from((ip, 0));
                if let Ok(http_listener) = TcpListener::bind(http_addr).await {
                    return Ok((ip.to_string(), http_listener, https_listener));
                }
            }
        }
        warn!(
            remote_https_port,
            "failed to bind dedicated loopback ip for agent https port, falling back to 127.0.0.1:0"
        );
    }

    let fallback_addr: SocketAddr = "127.0.0.1:0".parse().expect("valid loopback addr");
    let http_listener = TcpListener::bind(fallback_addr).await?;
    let https_listener = TcpListener::bind(fallback_addr).await?;
    Ok(("127.0.0.1".to_string(), http_listener, https_listener))
}

/// Binds loopback TCP listeners for Apollo HTTP & HTTPS traffic and forwards accepted
/// connections over QUIC bidirectional streams to the connected `ml-agent`.
pub async fn spawn_agent_tcp_proxies(
    conn: Connection,
    cancel: Arc<Notify>,
    remote_https_port: u16,
) -> Result<(String, u16, u16), io::Error> {
    let (local_addr, http_listener, https_listener) =
        bind_agent_listeners(remote_https_port).await?;
    let local_http_port = http_listener.local_addr()?.port();
    let local_https_port = https_listener.local_addr()?.port();

    let http_conn = conn.clone();
    let http_cancel = cancel.clone();
    tokio::spawn(async move {
        loop {
            select! {
                _ = http_cancel.notified() => break,
                accepted = http_listener.accept() => {
                    match accepted {
                        Ok((socket, _)) => {
                            let c = http_conn.clone();
                            tokio::spawn(async move {
                                if let Err(err) = handle_http_proxy_conn(socket, c, local_https_port).await {
                                    debug!(error = %err, "agent http proxy connection closed");
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "agent http listener error");
                            break;
                        }
                    }
                }
            }
        }
    });

    let https_semaphore = Arc::new(Semaphore::new(MAX_CONCURRENT_HTTPS_PROXIES));
    tokio::spawn(async move {
        loop {
            select! {
                _ = cancel.notified() => break,
                accepted = https_listener.accept() => {
                    match accepted {
                        Ok((socket, _)) => {
                            let c = conn.clone();
                            let sem = https_semaphore.clone();
                            tokio::spawn(async move {
                                let Ok(_permit) = sem.acquire_owned().await else {
                                    return;
                                };
                                if let Err(err) = handle_https_proxy_conn(socket, c).await {
                                    debug!(error = %err, "agent https proxy connection closed");
                                }
                            });
                        }
                        Err(err) => {
                            warn!(error = %err, "agent https listener error");
                            break;
                        }
                    }
                }
            }
        }
    });

    Ok((local_addr, local_http_port, local_https_port))
}

#[allow(dead_code)]
async fn _reset_send_stream(stream: &mut SendStream) {
    let _ = stream.reset(VarInt::from_u32(0));
}

#[cfg(test)]
mod tests {
    use super::next_loopback_ip;

    #[test]
    fn generates_distinct_non_default_loopback_ips() {
        for _ in 0..512 {
            let ip = next_loopback_ip();
            let [a, b, c, d] = ip.octets();
            assert_eq!(a, 127);
            assert_eq!(b, 0);
            assert!((1..=240).contains(&c));
            assert!((1..=250).contains(&d));
            assert_ne!(ip.to_string(), "127.0.0.1");
        }
    }
}
