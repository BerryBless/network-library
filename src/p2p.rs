//! 홀펀칭 P2P. 소개 서버(`introducer`)로 상대를 찾고, 양쪽이 동시에 서로에게 QUIC으로 접속한다.
//!
//! 접속 패킷 자체가 공유기에 구멍을 뚫는다. 소개 서버와 이야기하는 소켓을 그대로 쓰므로
//! 서버가 본 주소가 곧 상대가 두드릴 주소다. 상대는 인증서의 해시(`PeerId`)로 확인하며,
//! `PeerId`를 믿을 만한 길로 받았다면 소개 서버도 가운데에서 엿볼 수 없다.

use crate::introducer::{ToClient, ToServer, VERSION};
use crate::transport::game_transport;
use crate::{frame, read_frame, Config, Error, Peer};
use quinn::crypto::rustls::{QuicClientConfig, QuicServerConfig};
use quinn::rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use quinn::rustls::crypto::{verify_tls13_signature, CryptoProvider};
use quinn::rustls::pki_types::{pem::PemObject, CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use quinn::rustls::server::danger::{ClientCertVerified, ClientCertVerifier};
use quinn::rustls::{self, version::TLS13, DigitallySignedStruct, DistinguishedName, RootCertStore, SignatureScheme};
use quinn::{ClientConfig, Connection, Endpoint, EndpointConfig, ServerConfig, TokioRuntime};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot, watch};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

const ALPN: &[u8] = b"network-library/p2p/1";
/// 상대가 받아 줄 때까지 기다리는 시간
pub const RING: Duration = Duration::from_secs(30);
/// 서로 두드리기 시작한 뒤 포기할 때까지
const PUNCH: Duration = Duration::from_secs(12);
/// 직접 길에 먼저 기회를 주는 시간. 이만큼 지나도 안 되면 중계도 시도한다.
const RELAY_AFTER: Duration = Duration::from_millis(1500);

/// 인증서의 SHA-256
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct PeerId([u8; 32]);

impl PeerId {
    fn of(cert: &CertificateDer) -> PeerId {
        PeerId(ring::digest::digest(&ring::digest::SHA256, cert).as_ref().try_into().unwrap())
    }

    /// 상대가 내민 인증서로 만든 신원. 인증서가 없으면 None.
    pub fn of_connection(conn: &Connection) -> Option<PeerId> {
        let certs = conn.peer_identity()?.downcast::<Vec<CertificateDer>>().ok()?;
        Some(PeerId::of(certs.first()?))
    }
}

impl std::fmt::Display for PeerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.iter().try_for_each(|b| write!(f, "{b:02x}"))
    }
}
impl std::fmt::Debug for PeerId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{self}")
    }
}
impl From<PeerId> for String {
    fn from(id: PeerId) -> String {
        id.to_string()
    }
}
impl std::str::FromStr for PeerId {
    type Err = &'static str;
    fn from_str(s: &str) -> Result<PeerId, &'static str> {
        if s.len() != 64 || !s.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err("PeerId는 16진수 64자입니다");
        }
        Ok(PeerId(std::array::from_fn(|i| u8::from_str_radix(&s[i * 2..i * 2 + 2], 16).unwrap())))
    }
}
impl TryFrom<String> for PeerId {
    type Error = &'static str;
    fn try_from(s: String) -> Result<PeerId, &'static str> {
        s.parse()
    }
}

/// 내 인증서와 열쇠
pub struct Identity {
    cert: CertificateDer<'static>,
    key: PrivateKeyDer<'static>,
}

impl Identity {
    pub fn new() -> Result<Identity, Error> {
        Identity::from_pem(&Identity::make()?)
    }

    /// 파일이 있으면 읽고 없으면 만든다. 이 파일이 곧 신원이므로 남에게 주면 안 된다.
    pub fn load_or_create(file: &Path) -> Result<Identity, Error> {
        match std::fs::read(file) {
            Ok(pem) => Identity::from_pem(&pem),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                let pem = Identity::make()?;
                let mut open = std::fs::OpenOptions::new();
                open.write(true).create_new(true);
                #[cfg(unix)]
                std::os::unix::fs::OpenOptionsExt::mode(&mut open, 0o600);
                std::io::Write::write_all(&mut open.open(file)?, &pem)?;
                Identity::from_pem(&pem)
            }
            Err(e) => Err(e.into()),
        }
    }

    fn make() -> Result<Vec<u8>, Error> {
        let made = rcgen::generate_simple_self_signed(vec!["p2p".into()])?;
        Ok((made.cert.pem() + &made.signing_key.serialize_pem()).into_bytes())
    }

    fn from_pem(pem: &[u8]) -> Result<Identity, Error> {
        Ok(Identity { cert: CertificateDer::from_pem_slice(pem)?, key: PrivateKeyDer::from_pem_slice(pem)? })
    }

    pub fn id(&self) -> PeerId {
        PeerId::of(&self.cert)
    }
}

/// quinn이 스스로 쓰는 것과 같은 암호 모음. 양자 내성 키 교환은 없다.
#[allow(deprecated)]
pub(crate) fn crypto() -> Arc<CryptoProvider> {
    Arc::new(rustls::crypto::ring::default_provider())
}

/// 인증서를 발급자가 아니라 해시로 확인한다. 열쇠를 가졌는지는 TLS 서명으로 확인한다.
#[derive(Debug)]
pub(crate) struct Pin {
    allow: Allow,
    provider: Arc<CryptoProvider>,
}

#[derive(Debug)]
pub(crate) enum Allow {
    One(PeerId),
    /// 지금 연결하려는 상대만
    Waiting(Waiting),
    /// 누구나. 인증서가 없어도 된다.
    Anyone,
}

type Waiting = Arc<Mutex<HashMap<PeerId, mpsc::UnboundedSender<Connection>>>>;

impl Pin {
    pub(crate) fn new(allow: Allow) -> Arc<Pin> {
        Arc::new(Pin { allow, provider: crypto() })
    }

    fn check(&self, cert: &CertificateDer) -> Result<(), rustls::Error> {
        let id = PeerId::of(cert);
        let ok = match &self.allow {
            Allow::One(want) => *want == id,
            Allow::Waiting(w) => w.lock().unwrap().contains_key(&id),
            Allow::Anyone => true,
        };
        ok.then_some(()).ok_or(rustls::CertificateError::ApplicationVerificationFailure.into())
    }

    fn tls13(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(m, c, d, &self.provider.signature_verification_algorithms)
    }
}

/// QUIC은 TLS 1.3만 쓴다
fn no_tls12() -> Result<HandshakeSignatureValid, rustls::Error> {
    Err(rustls::PeerIncompatible::Tls13RequiredForQuic.into())
}

impl ServerCertVerifier for Pin {
    fn verify_server_cert(
        &self,
        cert: &CertificateDer,
        _: &[CertificateDer],
        _: &ServerName,
        _: &[u8],
        _: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        self.check(cert).map(|()| ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, _: &[u8], _: &CertificateDer, _: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        no_tls12()
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.tls13(m, c, d)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

impl ClientCertVerifier for Pin {
    fn client_auth_mandatory(&self) -> bool {
        !matches!(self.allow, Allow::Anyone)
    }
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }
    fn verify_client_cert(&self, cert: &CertificateDer, _: &[CertificateDer], _: UnixTime) -> Result<ClientCertVerified, rustls::Error> {
        self.check(cert).map(|()| ClientCertVerified::assertion())
    }
    fn verify_tls12_signature(&self, _: &[u8], _: &CertificateDer, _: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        no_tls12()
    }
    fn verify_tls13_signature(&self, m: &[u8], c: &CertificateDer, d: &DigitallySignedStruct) -> Result<HandshakeSignatureValid, rustls::Error> {
        self.tls13(m, c, d)
    }
    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum P2pError {
    /// 소개 서버에 붙어 있지 않다
    Offline,
    /// 상대가 소개 서버에 없다
    NotFound,
    /// 상대가 거절했거나, 너무 자주 불렀다
    Refused,
    /// 상대가 답하지 않았다
    NoAnswer,
    /// 양쪽 공유기 사이로 길이 나지 않는다. 소개 서버의 중계를 켜면 이어질 수 있다.
    Unreachable,
    /// 이 상대에게 이미 연결하는 중이다
    Busy,
}

impl std::fmt::Display for P2pError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            P2pError::Offline => "소개 서버에 연결되어 있지 않습니다",
            P2pError::NotFound => "상대가 접속해 있지 않습니다",
            P2pError::Refused => "상대가 거절했습니다",
            P2pError::NoAnswer => "상대가 답하지 않습니다",
            P2pError::Unreachable => "상대에게 가는 길을 뚫지 못했습니다",
            P2pError::Busy => "이미 연결하는 중입니다",
        })
    }
}
impl std::error::Error for P2pError {}

/// 이어진 상대
pub struct Link {
    pub peer: Peer,
    pub id: PeerId,
    /// 직접 가지 못하고 소개 서버를 거친다. 내용은 그대로 암호화되어 서버가 볼 수 없다.
    pub relayed: bool,
}

/// 소개 서버가 양쪽에 함께 보내는 출발 신호
struct Go {
    addrs: Vec<SocketAddr>,
    relay: Option<SocketAddr>,
}

struct Shared {
    endpoint: Endpoint,
    me: Identity,
    waiting: Waiting,
    calls: Mutex<HashMap<PeerId, oneshot::Sender<Result<Go, P2pError>>>>,
    /// 우리를 부른 상대와 그 시각
    rung: Mutex<HashMap<PeerId, Instant>>,
    out: Mutex<Option<mpsc::UnboundedSender<ToServer>>>,
    seen_as: watch::Sender<Option<SocketAddr>>,
}

/// 소개 서버에 붙어 있는 나. 버리면 새 상대를 받지 않지만, 이어진 연결은 살아 있다.
pub struct Node {
    shared: Arc<Shared>,
    rings: tokio::sync::Mutex<mpsc::UnboundedReceiver<PeerId>>,
    _tasks: JoinSet<()>,
}

impl Node {
    /// 소개 서버에 붙는다. 끊기면 스스로 다시 붙는다.
    /// `socket`은 서버와 같은 주소 종류(IPv4/IPv6)여야 하고, `roots`는 서버 인증서를 확인할 발급자들이다.
    pub fn start(socket: UdpSocket, me: Identity, server: SocketAddr, server_name: &str, roots: RootCertStore) -> Result<Node, Error> {
        let waiting = Waiting::default();
        let mut tls = rustls::ServerConfig::builder_with_provider(crypto())
            .with_protocol_versions(&[&TLS13])?
            .with_client_cert_verifier(Pin::new(Allow::Waiting(waiting.clone())))
            .with_single_cert(vec![me.cert.clone()], me.key.clone_key())?;
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut accept = ServerConfig::with_crypto(Arc::new(QuicServerConfig::try_from(tls)?));
        accept.transport_config(punch_transport());
        let endpoint = Endpoint::new(EndpointConfig::default(), Some(accept), socket, Arc::new(TokioRuntime))?;

        let to_server = rustls::ClientConfig::builder_with_provider(crypto())
            .with_protocol_versions(&[&TLS13])?
            .with_root_certificates(roots)
            .with_client_auth_cert(vec![me.cert.clone()], me.key.clone_key())?;
        let mut to_server = ClientConfig::new(Arc::new(QuicClientConfig::try_from(to_server)?));
        to_server.transport_config(crate::transport());

        let shared = Arc::new(Shared {
            endpoint,
            me,
            waiting,
            calls: Default::default(),
            rung: Default::default(),
            out: Default::default(),
            seen_as: watch::channel(None).0,
        });
        let (ring_tx, rings) = mpsc::unbounded_channel();
        let mut tasks = JoinSet::new();
        tasks.spawn(shared.clone().accept_loop());
        let (s, name) = (shared.clone(), server_name.to_string());
        tasks.spawn(async move {
            loop {
                let _ = s.talk(&to_server, server, &name, &ring_tx).await;
                *s.out.lock().unwrap() = None;
                s.seen_as.send_replace(None);
                for (_, c) in s.calls.lock().unwrap().drain() {
                    let _ = c.send(Err(P2pError::Offline));
                }
                sleep(Duration::from_secs(1)).await;
            }
        });
        Ok(Node { shared, rings: rings.into(), _tasks: tasks })
    }

    pub fn id(&self) -> PeerId {
        self.shared.me.id()
    }

    /// 소개 서버에 붙을 때까지 기다린다. 서버가 본 내 공인 주소를 준다.
    pub async fn online(&self) -> SocketAddr {
        self.shared.seen_as.subscribe().wait_for(Option::is_some).await.unwrap().unwrap()
    }

    /// 상대를 불러 잇는다. 상대가 받아 주어야 하며, 이어지면 서로의 IP 주소를 알게 된다.
    /// 양쪽이 동시에 불러도 연결은 하나만 생긴다.
    pub async fn connect(&self, to: PeerId, config: &Config) -> Result<Link, P2pError> {
        if to == self.id() {
            return Err(P2pError::NotFound);
        }
        let rx = {
            let mut calls = self.shared.calls.lock().unwrap();
            if calls.contains_key(&to) || self.shared.waiting.lock().unwrap().contains_key(&to) {
                return Err(P2pError::Busy);
            }
            let (tx, rx) = oneshot::channel();
            calls.insert(to, tx);
            rx
        };
        // 답을 받기 전에 그만두면 상대 쪽 벨도 멈춘다. 답을 받았으면 이미 빠져 있다.
        let _calling = Defer(|| {
            if self.shared.calls.lock().unwrap().remove(&to).is_some() {
                let _ = self.shared.tell(ToServer::Cancel { to });
            }
        });
        self.shared.tell(ToServer::Call { to })?;
        let go = match timeout(RING, rx).await {
            Ok(Ok(go)) => go?,
            Ok(Err(_)) => return Err(P2pError::Offline),
            Err(_) => return Err(P2pError::NoAnswer),
        };
        self.shared.punch(to, go, config).await
    }

    /// 나를 부르는 다음 상대. `connect(그 상대)`로 받고, `refuse(그 상대)`로 거절한다.
    /// 받기 전에는 상대에게 내 주소를 알리지 않는다. Node가 멈췄으면 None.
    pub async fn ring(&self) -> Option<PeerId> {
        let mut rings = self.rings.lock().await;
        loop {
            let from = rings.recv().await?;
            // 그사이 이미 이어졌거나 부른 쪽이 포기한 것은 건너뛴다
            if self.shared.rung.lock().unwrap().remove(&from).is_some_and(|t| t.elapsed() < RING) {
                return Some(from);
            }
        }
    }

    pub fn refuse(&self, from: PeerId) {
        let _ = self.shared.tell(ToServer::Refuse { to: from });
    }
}

struct Defer<F: FnMut()>(F);
impl<F: FnMut()> Drop for Defer<F> {
    fn drop(&mut self) {
        (self.0)()
    }
}

/// 첫 패킷이 상대 공유기에 막혔을 때 빨리 다시 두드리도록 첫 재전송을 당긴다
fn punch_transport() -> Arc<quinn::TransportConfig> {
    let mut t = game_transport();
    t.initial_rtt(Duration::from_millis(100));
    Arc::new(t)
}

impl Shared {
    fn tell(&self, m: ToServer) -> Result<(), P2pError> {
        self.out.lock().unwrap().as_ref().and_then(|o| o.send(m).ok()).ok_or(P2pError::Offline)
    }

    /// 소개 서버와의 대화. 끊기면 돌아온다.
    async fn talk(
        &self,
        config: &ClientConfig,
        server: SocketAddr,
        name: &str,
        rings: &mpsc::UnboundedSender<PeerId>,
    ) -> Result<(), Error> {
        let conn = self.endpoint.connect_with(config.clone(), server, name)?.await?;
        let (mut tx, mut rx) = conn.open_bi().await?;
        tx.write_all(&frame(&ToServer::Hello { version: VERSION, local: self.local_addr(server).into_iter().collect() })).await?;
        let (out, mut outgoing) = mpsc::unbounded_channel();
        let write = async {
            while let Some(m) = outgoing.recv().await {
                tx.write_all(&frame(&m)).await?;
            }
            Ok::<_, Error>(())
        };
        let read = async {
            loop {
                match serde_json::from_slice(&read_frame(&mut rx, 4096).await?)? {
                    ToClient::Welcome { you } => {
                        *self.out.lock().unwrap() = Some(out.clone());
                        self.seen_as.send_replace(Some(you));
                    }
                    ToClient::Ring { from } => {
                        self.rung.lock().unwrap().insert(from, Instant::now());
                        let _ = rings.send(from);
                    }
                    ToClient::Gone { from } => drop(self.rung.lock().unwrap().remove(&from)),
                    ToClient::Go { peer, addrs, relay } => {
                        self.rung.lock().unwrap().remove(&peer);
                        if let Some(c) = self.calls.lock().unwrap().remove(&peer) {
                            let _ = c.send(Ok(Go { addrs, relay }));
                        }
                    }
                    ToClient::No { peer, found } => {
                        if let Some(c) = self.calls.lock().unwrap().remove(&peer) {
                            let _ = c.send(Err(if found { P2pError::Refused } else { P2pError::NotFound }));
                        }
                    }
                }
            }
        };
        tokio::select! { r = write => r, r = read => r }
    }

    /// 같은 공유기 뒤의 상대에게 알려 줄 주소. 서버로 나가는 랜카드의 것이다.
    fn local_addr(&self, server: SocketAddr) -> Option<SocketAddr> {
        let mine = self.endpoint.local_addr().ok()?;
        if !mine.ip().is_unspecified() {
            return Some(mine);
        }
        let probe = UdpSocket::bind((mine.ip(), 0)).ok()?;
        probe.connect(server).ok()?;
        Some((probe.local_addr().ok()?.ip(), mine.port()).into())
    }

    async fn accept_loop(self: Arc<Self>) {
        while let Some(incoming) = self.endpoint.accept().await {
            // 연결하려는 상대가 없을 때 오는 것은 답하지 않는다
            if self.waiting.lock().unwrap().is_empty() {
                incoming.ignore();
                continue;
            }
            let s = self.clone();
            tokio::spawn(async move {
                let Ok(Ok(conn)) = timeout(PUNCH, async { incoming.await }).await else { return };
                let Some(id) = PeerId::of_connection(&conn) else { return };
                if let Some(tx) = s.waiting.lock().unwrap().get(&id) {
                    let _ = tx.send(conn);
                }
            });
        }
    }

    /// 상대의 모든 주소를 두드리고, 이어진 길 가운데 하나를 양쪽이 함께 고른다
    async fn punch(&self, to: PeerId, go: Go, config: &Config) -> Result<Link, P2pError> {
        let (found, mut paths) = mpsc::unbounded_channel();
        self.waiting.lock().unwrap().insert(to, found.clone());
        let _waiting = Defer(|| drop(self.waiting.lock().unwrap().remove(&to)));

        let mut dials = JoinSet::new();
        let direct = go.addrs.iter().map(|a| (*a, Duration::ZERO));
        for (addr, after) in direct.chain(go.relay.map(|a| (a, RELAY_AFTER))) {
            let (endpoint, config, found) = (self.endpoint.clone(), self.dial_config(to), found.clone());
            dials.spawn(async move {
                sleep(after).await;
                loop {
                    let Ok(dial) = endpoint.connect_with(config.clone(), addr, "p2p") else { return };
                    if let Ok(conn) = dial.await {
                        let _ = found.send(conn.clone());
                        conn.closed().await;
                    }
                    // 상대가 아직 준비되지 않아 거절했을 수 있다
                    sleep(Duration::from_millis(200)).await;
                }
            });
        }
        // PeerId가 작은 쪽이 고르고, 다른 쪽은 고른 연결로 신호가 오기를 기다린다
        let choose = self.me.id() < to;
        let pick = async {
            let mut hearing = JoinSet::new();
            loop {
                tokio::select! {
                    Some(conn) = paths.recv() => {
                        if !choose {
                            hearing.spawn(agree(conn));
                        } else if let Ok(Some(conn)) = timeout(Duration::from_secs(3), propose(conn)).await {
                            return conn;
                        }
                    }
                    Some(Ok(Some(conn))) = hearing.join_next() => return conn,
                }
            }
        };
        let conn = timeout(PUNCH, pick).await.map_err(|_| P2pError::Unreachable)?;
        let relayed = Some(conn.remote_address()) == go.relay;
        let peer = Peer::new(conn, config).map_err(|_| P2pError::Unreachable)?;
        Ok(Link { peer, id: to, relayed })
    }

    fn dial_config(&self, to: PeerId) -> ClientConfig {
        let mut tls = rustls::ClientConfig::builder_with_provider(crypto())
            .with_protocol_versions(&[&TLS13])
            .expect("ring은 TLS 1.3을 지원한다")
            .dangerous()
            .with_custom_certificate_verifier(Pin::new(Allow::One(to)))
            .with_client_auth_cert(vec![self.me.cert.clone()], self.me.key.clone_key())
            .expect("start에서 확인한 인증서");
        tls.alpn_protocols = vec![ALPN.to_vec()];
        let mut c = ClientConfig::new(Arc::new(QuicClientConfig::try_from(tls).expect("TLS 1.3")));
        c.transport_config(punch_transport());
        c
    }
}

async fn propose(conn: Connection) -> Option<Connection> {
    let (mut tx, mut rx) = conn.open_bi().await.ok()?;
    tx.write_all(&[1]).await.ok()?;
    rx.read_exact(&mut [0]).await.ok()?;
    Some(conn)
}

async fn agree(conn: Connection) -> Option<Connection> {
    let (mut tx, mut rx) = conn.accept_bi().await.ok()?;
    rx.read_exact(&mut [0]).await.ok()?;
    tx.write_all(&[1]).await.ok()?;
    // 버리면 reset되어 답이 사라질 수 있다
    tx.finish().ok()?;
    Some(conn)
}
