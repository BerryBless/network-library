//! 소개 서버. 접속한 사람들의 공인 주소를 알고, 서로 부른 둘에게 상대의 주소를 함께 알려 준다.
//! 직접 길이 나지 않는 둘을 위해 암호화된 패킷을 그대로 넘겨 주는 중계도 켤 수 있다.

use crate::cert::{dev_pair, pem_pair};
use crate::p2p::{crypto, Allow, PeerId, Pin, RING};
use crate::{frame, read_frame, transport, Error};
use quinn::crypto::rustls::QuicServerConfig;
use quinn::rustls::pki_types::{CertificateDer, PrivateKeyDer};
use quinn::rustls::{self, version::TLS13};
use quinn::{Connection, Endpoint, ServerConfig};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{IpAddr, SocketAddr};
use std::ops::RangeInclusive;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering::Relaxed};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::net::UdpSocket;
use tokio::sync::mpsc;
use tokio::time::{timeout, timeout_at};

pub(crate) const VERSION: u32 = 1;
/// 같은 신원으로 다른 접속이 들어와 기존 접속을 밀어낼 때 쓰는 종료 코드
pub(crate) const REPLACED_CODE: u32 = 1;
pub(crate) const REPLACED_REASON: &[u8] = b"replaced";
/// 몰아서 부를 수 있는 횟수. 이후에는 초당 한 번이다.
const CALLS: f32 = 10.0;
/// 중계 토큰 버킷 최소 버스트. QUIC 초기 핸드셰이크 패킷(1200B 패딩)과 표준 MTU가 통과해야 한다.
const RELAY_MIN_BURST: f32 = 2048.0;

#[derive(Serialize, Deserialize)]
pub(crate) enum ToServer {
    Hello { version: u32, local: Vec<SocketAddr> },
    /// 나를 부른 상대에게 보내면 받는다는 뜻이다
    Call { to: PeerId },
    Refuse { to: PeerId },
    /// 부르기를 그만둔다
    Cancel { to: PeerId },
}

#[derive(Serialize, Deserialize)]
pub(crate) enum ToClient {
    Welcome { you: SocketAddr },
    Ring { from: PeerId },
    /// 부르던 상대가 그만두었다
    Gone { from: PeerId },
    /// 지금부터 서로 두드린다
    Go { peer: PeerId, addrs: Vec<SocketAddr>, relay: Option<SocketAddr> },
    No { peer: PeerId, found: bool },
}

#[derive(Clone, Debug)]
pub struct Relay {
    /// 이 서버의 공인 IP
    pub ip: IpAddr,
    /// 방화벽에서 열어 둘 UDP 포트. 한 쌍에 두 개씩 쓴다.
    pub ports: RangeInclusive<u16>,
    /// 한 쌍이 방향마다 쓸 수 있는 초당 바이트
    pub bytes_per_sec: u32,
}

struct Client {
    session: u64,
    conn: Connection,
    local: Vec<SocketAddr>,
    out: mpsc::Sender<ToClient>,
    /// 이 사람이 부르고 답을 기다리는 상대
    calling: HashMap<PeerId, Instant>,
}

impl Client {
    fn addr(&self) -> SocketAddr {
        let a = self.conn.remote_address();
        (a.ip().to_canonical(), a.port()).into()
    }

    /// 상대가 두드릴 주소. 공유기가 같을 때만 안쪽 주소도 준다.
    fn addrs_for(&self, other: &Client) -> Vec<SocketAddr> {
        let seen = self.addr();
        let near = seen.ip() == other.addr().ip();
        let local = self.local.iter().copied().filter(|l| near && *l != seen);
        std::iter::once(seen).chain(local).collect()
    }
}

#[derive(Default)]
pub struct Introducer {
    clients: Mutex<HashMap<PeerId, Client>>,
    sessions: AtomicU64,
    relay: Option<Relay>,
    next_port: AtomicUsize,
}

/// 정식 인증서(PEM)로 여는 소개 서버 설정. 접속자의 인증서를 신원으로 받는다.
pub fn server_config(files: &[PathBuf; 2]) -> Result<ServerConfig, Error> {
    with_identities(pem_pair(files)?)
}

/// 이름이 localhost인 개발용 인증서로 여는 소개 서버 설정. `dev_cert`와 같은 파일을 쓴다.
pub fn dev_server_config(cert_file: &Path, key_file: &Path) -> Result<ServerConfig, Error> {
    with_identities(dev_pair(cert_file, key_file)?)
}

/// 파일 없이 메모리에서 바로 만드는 일회용 소개 서버 설정과 DER 인증서. 시험·임시 로컬 서버용이다.
pub fn ephemeral_server_config() -> Result<(ServerConfig, Vec<u8>), Error> {
    let made = rcgen::generate_simple_self_signed(vec!["localhost".into()])?;
    let cert = made.cert.der().clone();
    let cert_bytes = cert.as_ref().to_vec();
    let key: PrivateKeyDer<'static> = made.signing_key.serialize_der().try_into()?;
    let config = with_identities((vec![cert], key))?;
    Ok((config, cert_bytes))
}

fn with_identities((chain, key): (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>)) -> Result<ServerConfig, Error> {
    let tls = rustls::ServerConfig::builder_with_provider(crypto())
        .with_protocol_versions(&[&TLS13])?
        .with_client_cert_verifier(Pin::new(Allow::Anyone))
        .with_single_cert(chain, key)?;
    let mut c = ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
    c.transport_config(transport());
    Ok(c)
}

impl Introducer {
    pub fn new(relay: Option<Relay>) -> Arc<Introducer> {
        Arc::new(Introducer { relay, ..Default::default() })
    }

    /// `endpoint`로 오는 모든 접속을 받는다. 끝점이 닫히면 돌아온다.
    pub async fn serve(self: Arc<Self>, endpoint: Endpoint) {
        while let Some(incoming) = endpoint.accept().await {
            let s = self.clone();
            tokio::spawn(async move {
                if let Ok(conn) = incoming.await {
                    let _ = s.handle(conn).await;
                }
            });
        }
    }

    /// 접속자 한 명. 끊길 때까지 돌아오지 않는다.
    pub async fn handle(&self, conn: Connection) -> Result<(), Error> {
        let me = PeerId::of_connection(&conn).ok_or("신원 인증서가 없습니다")?;
        let (mut tx, mut rx) = timeout(Duration::from_secs(5), conn.accept_bi()).await??;
        let hello = timeout(Duration::from_secs(5), read_frame(&mut rx, 4096)).await??;
        let ToServer::Hello { version: VERSION, mut local } = serde_json::from_slice(&hello)? else {
            return Err("모르는 인사".into());
        };
        let (out, mut outgoing) = mpsc::channel(64);
        let session = self.sessions.fetch_add(1, Relaxed);
        let mut client = Client { session, conn: conn.clone(), local: vec![], out, calling: HashMap::new() };
        // 아무 주소나 적어 내어 남을 두드리게 하지 못하도록, 사설 주소만 받는다
        let near = client.addr().ip();
        local.retain(|a| is_private(a.ip()) || (a.ip().is_loopback() && near.is_loopback()));
        local.truncate(4);
        client.local = local;
        let _ = client.out.try_send(ToClient::Welcome { you: client.addr() });
        if let Some(old) = self.clients.lock().unwrap().insert(me, client) {
            old.conn.close(REPLACED_CODE.into(), REPLACED_REASON);
        }
        let _leave = Leave(self, me, session);

        let write = async {
            while let Some(m) = outgoing.recv().await {
                tx.write_all(&frame(&m)).await?;
            }
            Ok::<_, Error>(())
        };
        let read = async {
            let (mut allowance, mut last) = (CALLS, Instant::now());
            loop {
                match serde_json::from_slice(&read_frame(&mut rx, 4096).await?)? {
                    ToServer::Call { to } => {
                        allowance = (allowance + last.elapsed().as_secs_f32()).min(CALLS);
                        last = Instant::now();
                        if allowance < 1.0 {
                            self.tell(me, ToClient::No { peer: to, found: true });
                            continue;
                        }
                        allowance -= 1.0;
                        self.call(me, to);
                    }
                    ToServer::Refuse { to } => {
                        let was = self.clients.lock().unwrap().get_mut(&to).and_then(|c| c.calling.remove(&me));
                        if was.is_some() {
                            self.tell(to, ToClient::No { peer: me, found: true });
                        }
                    }
                    ToServer::Cancel { to } => {
                        let was = self.clients.lock().unwrap().get_mut(&me).and_then(|c| c.calling.remove(&to));
                        if was.is_some() {
                            self.tell(to, ToClient::Gone { from: me });
                        }
                    }
                    ToServer::Hello { .. } => return Err("두 번째 인사".into()),
                }
            }
        };
        tokio::select! { r = write => r, r = read => r }
    }

    fn tell(&self, to: PeerId, m: ToClient) {
        if let Some(c) = self.clients.lock().unwrap().get(&to) {
            let _ = c.out.try_send(m);
        }
    }

    fn call(&self, me: PeerId, to: PeerId) {
        let matched = {
            let mut clients = self.clients.lock().unwrap();
            let now = Instant::now();
            let mutual = clients.get_mut(&to).and_then(|c| c.calling.remove(&me)).is_some_and(|t| now - t < RING);
            let Some(caller) = clients.get_mut(&me) else { return };
            caller.calling.retain(|_, t| now - *t < RING);
            if !mutual {
                let rang = me != to && clients.get(&to).is_some_and(|c| c.out.try_send(ToClient::Ring { from: me }).is_ok());
                if rang {
                    if let Some(caller) = clients.get_mut(&me) {
                        caller.calling.insert(to, now);
                    }
                } else if let Some(caller) = clients.get(&me) {
                    let _ = caller.out.try_send(ToClient::No { peer: to, found: false });
                }
                return;
            }
            let (a, b) = (&clients[&me], &clients[&to]);
            (a.out.clone(), b.out.clone(), a.addr().ip(), b.addr().ip(), b.addrs_for(a), a.addrs_for(b))
        };
        let (a_out, b_out, a_ip, b_ip, addrs_for_a, addrs_for_b) = matched;
        if a_out.is_closed() || b_out.is_closed() {
            let _ = a_out.try_send(ToClient::No { peer: to, found: false });
            let _ = b_out.try_send(ToClient::No { peer: me, found: false });
            return;
        }
        // UDP 포트 바인드는 전역 clients 락 밖에서 수행한다
        let relay = self.relay.as_ref().and_then(|r| self.open_relay(r, a_ip, b_ip));
        let sent_a = a_out.try_send(ToClient::Go { peer: to, addrs: addrs_for_a, relay: relay.map(|r| r[0]) }).is_ok();
        let sent_b = b_out.try_send(ToClient::Go { peer: me, addrs: addrs_for_b, relay: relay.map(|r| r[1]) }).is_ok();
        if !sent_a && sent_b {
            let _ = b_out.try_send(ToClient::No { peer: me, found: false });
        } else if sent_a && !sent_b {
            let _ = a_out.try_send(ToClient::No { peer: to, found: false });
        }
    }

    /// 두 사람이 각자 두드릴 주소. 포트가 없으면 중계 없이 간다.
    fn open_relay(&self, r: &Relay, a: IpAddr, b: IpAddr) -> Option<[SocketAddr; 2]> {
        let any: IpAddr = if r.ip.is_ipv4() { [0, 0, 0, 0].into() } else { [0u16; 8].into() };
        let ports = r.ports.len();
        let mut free = (0..ports).filter_map(|_| {
            let port = r.ports.start() + (self.next_port.fetch_add(1, Relaxed) % ports) as u16;
            let s = std::net::UdpSocket::bind((any, port)).ok()?;
            s.set_nonblocking(true).ok()?;
            Some((UdpSocket::from_std(s).ok()?, SocketAddr::new(r.ip, port)))
        });
        let ((sa, addr_a), (sb, addr_b)) = (free.next()?, free.next()?);
        tokio::spawn(carry(sa, a, sb, b, r.bytes_per_sec as f32));
        Some([addr_a, addr_b])
    }
}

struct Leave<'a>(&'a Introducer, PeerId, u64);
impl Drop for Leave<'_> {
    fn drop(&mut self) {
        let mut clients = self.0.clients.lock().unwrap();
        if clients.get(&self.1).is_some_and(|c| c.session == self.2) {
            clients.remove(&self.1);
        }
    }
}

fn is_private(ip: IpAddr) -> bool {
    match ip.to_canonical() {
        IpAddr::V4(ip) => ip.is_private() || ip.is_link_local(),
        IpAddr::V6(ip) => ip.is_unique_local() || ip.is_unicast_link_local(),
    }
}

/// 한 소켓으로 온 것을 다른 소켓으로 내보낸다. 소개받은 IP에서 처음 온 주소만 상대한다.
/// 둘이 다 오지 않으면 5초, 다 왔으면 어느 한쪽이라도 15초 조용할 때 끝난다. 남이 보낸 것은 치지 않는다.
async fn carry(sa: UdpSocket, a: IpAddr, sb: UdpSocket, b: IpAddr, rate: f32) {
    carry_with_timeouts(sa, a, sb, b, rate, Duration::from_secs(5), Duration::from_secs(15)).await;
}

async fn carry_with_timeouts(
    sa: UdpSocket,
    a: IpAddr,
    sb: UdpSocket,
    b: IpAddr,
    rate: f32,
    join_timeout: Duration,
    idle_timeout: Duration,
) {
    let sides = [(sa, a), (sb, b)];
    let mut addrs: [Option<SocketAddr>; 2] = [None; 2];
    let max_burst = (rate / 5.0).max(RELAY_MIN_BURST);
    let mut budget = [(max_burst, Instant::now()); 2];
    let mut bufs = [[0u8; 2048]; 2];
    let [buf_a, buf_b] = &mut bufs;
    let started = tokio::time::Instant::now();
    let mut last_heard: [Option<tokio::time::Instant>; 2] = [None; 2];
    loop {
        let deadline = match (last_heard[0], last_heard[1]) {
            (Some(t0), Some(t1)) => t0.min(t1) + idle_timeout,
            _ => started + join_timeout,
        };
        let got = timeout_at(deadline, async {
            tokio::select! {
                r = sides[0].0.recv_from(buf_a) => (0, r),
                r = sides[1].0.recv_from(buf_b) => (1, r),
            }
        });
        let Ok((i, got)) = got.await else { return };
        // 상대가 닫힌 포트로 보내면 윈도우가 수신 오류를 준다
        let Ok((n, from)) = got else { continue };
        if from.ip().to_canonical() != sides[i].1 || *addrs[i].get_or_insert(from) != from {
            continue;
        }
        last_heard[i] = Some(tokio::time::Instant::now());
        let (left, at) = &mut budget[i];
        *left = (*left + at.elapsed().as_secs_f32() * rate).min(max_burst);
        *at = Instant::now();
        if *left < n as f32 {
            continue;
        }
        *left -= n as f32;
        if let Some(to) = addrs[1 - i] {
            let data = if i == 0 { &buf_a[..n] } else { &buf_b[..n] };
            let _ = sides[1 - i].0.try_send_to(data, to);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn relay_allows_quic_sized_packet_even_at_low_rate_and_stops_when_one_side_goes_silent() {
        let lo: IpAddr = "127.0.0.1".parse().unwrap();
        let sa = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let sb = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let (addr_a, addr_b) = (sa.local_addr().unwrap(), sb.local_addr().unwrap());

        // 초당 4KB로 낮게 잡아도 1200B QUIC 초기 패킷이 최소 버스트(2048B)로 통과해야 한다
        let relay = tokio::spawn(carry_with_timeouts(
            sa,
            lo,
            sb,
            lo,
            4_096.0,
            Duration::from_millis(500),
            Duration::from_millis(250),
        ));

        let ca = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        let cb = UdpSocket::bind("127.0.0.1:0").await.unwrap();
        ca.send_to(b"init-a", addr_a).await.unwrap();
        tokio::time::sleep(Duration::from_millis(20)).await;
        cb.send_to(b"init-b", addr_b).await.unwrap();
        let mut buf = [0u8; 2048];
        let (n, _) = timeout(Duration::from_secs(1), ca.recv_from(&mut buf)).await.unwrap().unwrap();
        assert_eq!(&buf[..n], b"init-b");

        let quic_initial = vec![0x5Au8; 1200];
        ca.send_to(&quic_initial, addr_a).await.unwrap();
        let (n, _) = timeout(Duration::from_secs(1), cb.recv_from(&mut buf)).await.unwrap().unwrap();
        assert_eq!(n, 1200);

        // 한쪽(ca)만 계속 보내고 cb가 침묵하면 idle_timeout 뒤 중계가 종료되어야 한다
        let flood = tokio::spawn(async move {
            for _ in 0..20 {
                let _ = ca.send_to(b"ping", addr_a).await;
                tokio::time::sleep(Duration::from_millis(30)).await;
            }
        });
        timeout(Duration::from_secs(1), relay).await.expect("한쪽 침묵 시 중계 종료").unwrap();
        flood.abort();
    }
}
