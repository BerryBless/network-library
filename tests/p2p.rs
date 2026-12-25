use network_library::introducer::{ephemeral_server_config, Introducer, Relay};
use network_library::p2p::{Identity, Link, Node, NodeState, P2pError, PeerId};
use network_library::quinn::rustls::RootCertStore;
use network_library::quinn::{Endpoint, EndpointConfig, ServerConfig, TokioRuntime};
use network_library::{roots_from_der, udp, Config, Event, Mode};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct World {
    server: Endpoint,
    addr: SocketAddr,
    roots: RootCertStore,
    config: ServerConfig,
}

fn world(_name: &str, relay: Option<Relay>) -> World {
    let (config, cert) = ephemeral_server_config().unwrap();
    let roots = roots_from_der(&cert).unwrap();
    let socket = udp("127.0.0.1:0".parse().unwrap()).unwrap();
    let server = Endpoint::new(EndpointConfig::default(), Some(config.clone()), socket, Arc::new(TokioRuntime)).unwrap();
    tokio::spawn(Introducer::new(relay).serve(server.clone()));
    World { addr: server.local_addr().unwrap(), server, roots, config }
}

impl World {
    async fn node(&self) -> Arc<Node> {
        let socket = udp("127.0.0.1:0".parse().unwrap()).unwrap();
        let node = Node::start(socket, Identity::new().unwrap(), self.addr, "localhost", self.roots.clone()).unwrap();
        tokio::time::timeout(Duration::from_secs(5), node.online()).await.expect("소개 서버 접속");
        Arc::new(node)
    }
}

async fn talk(a: &Link, b: &Link) {
    a.peer.send(0, "안녕", Mode::Reliable).unwrap();
    assert_eq!(b.peer.recv().await.unwrap().data, "안녕".as_bytes());
    b.peer.send(0, "반가워", Mode::Unreliable).unwrap();
    assert_eq!(a.peer.recv().await.unwrap().data, "반가워".as_bytes());
}

#[tokio::test(flavor = "multi_thread")]
async fn call_and_answer_both_ways() {
    let w = world("call", None);
    let (a, b) = (w.node().await, w.node().await);
    // PeerId의 크기에 따라 고르는 쪽이 달라지므로 양쪽에서 불러 본다
    for (caller, callee) in [(&a, &b), (&b, &a)] {
        let (config, start) = (Config::default(), Instant::now());
        let (x, y) = tokio::join!(caller.connect(callee.id(), &config), async {
            assert_eq!(callee.ring().await, Some(caller.id()));
            callee.connect(caller.id(), &config).await
        });
        let (x, y) = (x.unwrap(), y.unwrap());
        println!("{:?}만에 이어짐", start.elapsed());
        assert_eq!((x.id, y.id, x.relayed, y.relayed), (callee.id(), caller.id(), false, false));
        talk(&x, &y).await;
    }
    // 소개 서버가 사라져도 이어진 둘은 계속 말한다
    let config = Config::default();
    let (x, y) = tokio::join!(a.connect(b.id(), &config), b.connect(a.id(), &config));
    let (x, y) = (x.unwrap(), y.unwrap());
    w.server.close(0u32.into(), b"");
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(a.connect(b.id(), &config).await.err(), Some(P2pError::Offline));
    talk(&x, &y).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn comes_back_when_the_introducer_restarts() {
    let mut w = world("restart", None);
    let (a, b) = (w.node().await, w.node().await);
    let config = w.config.clone();
    w.server.close(0u32.into(), b"");
    w.server.wait_idle().await;
    w.server = Endpoint::new(EndpointConfig::default(), Some(config), udp("127.0.0.1:0".parse().unwrap()).unwrap(), Arc::new(TokioRuntime)).unwrap();
    // 앞 끝점이 소켓을 놓을 때까지 잠깐 걸린다
    let socket = loop {
        match udp(w.addr) {
            Ok(s) => break s,
            Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
        }
    };
    let server = Endpoint::new(EndpointConfig::default(), Some(w.config.clone()), socket, Arc::new(TokioRuntime)).unwrap();
    tokio::spawn(Introducer::new(None).serve(server));
    let config = Config::default();
    let linked = tokio::time::timeout(Duration::from_secs(15), async {
        loop {
            a.online().await;
            b.online().await;
            if let (Ok(x), Ok(y)) = tokio::join!(a.connect(b.id(), &config), b.connect(a.id(), &config)) {
                return (x, y);
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    });
    let (x, y) = linked.await.expect("다시 이어져야 한다");
    talk(&x, &y).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn relay_carries_when_enabled_without_replacing_the_direct_way() {
    let relay = Relay { ip: "127.0.0.1".parse().unwrap(), ports: 19_100..=19_107, bytes_per_sec: 1 << 20 };
    let w = world("relay", Some(relay));
    let (a, b) = (w.node().await, w.node().await);
    let config = Config::default();
    // 포트가 네 쌍뿐이어도 다섯 번째부터는 중계 없이 이어진다
    for _ in 0..6 {
        let (x, y) = tokio::join!(a.connect(b.id(), &config), b.connect(a.id(), &config));
        assert!(!x.unwrap().relayed && !y.unwrap().relayed);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn refusal_absence_and_strangers() {
    let w = world("refuse", None);
    let (a, b) = (w.node().await, w.node().await);
    let config = Config::default();
    let nobody: PeerId = "ab".repeat(32).parse().unwrap();
    assert_eq!(a.connect(nobody, &config).await.err(), Some(P2pError::NotFound));
    let (x, _) = tokio::join!(a.connect(b.id(), &config), async {
        let from = b.ring().await.unwrap();
        b.refuse(from);
    });
    assert_eq!(x.err(), Some(P2pError::Refused));

    // 부르다 그만두면 벨이 멈춘다
    let brief = Duration::from_millis(200);
    assert!(tokio::time::timeout(brief, a.connect(b.id(), &config)).await.is_err());
    tokio::time::sleep(brief).await;
    assert!(tokio::time::timeout(brief, b.ring()).await.is_err());

    // 부르지 않은 사람은 주소를 알아도 붙지 못한다
    let stranger = network_library::trust(rcgen_cert()).unwrap();
    let e = Endpoint::new(EndpointConfig::default(), None, udp("127.0.0.1:0".parse().unwrap()).unwrap(), Arc::new(TokioRuntime)).unwrap();
    let dial = e.connect_with(stranger, b.online().await, "localhost").unwrap();
    assert!(!matches!(tokio::time::timeout(Duration::from_secs(1), dial).await, Ok(Ok(_))));

    // 자꾸 부르면 막힌다
    let mut refused = 0;
    for _ in 0..15 {
        refused += (a.connect(nobody, &config).await.err() == Some(P2pError::Refused)) as u32;
    }
    assert!(refused >= 4, "{refused}");
}

fn rcgen_cert() -> Vec<u8> {
    let dir = std::env::temp_dir().join(format!("network-library-stranger-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    network_library::dev_cert(&dir.join("c"), &dir.join("k")).unwrap();
    let c = std::fs::read(dir.join("c")).unwrap();
    std::fs::remove_dir_all(dir).unwrap();
    c
}

#[test]
fn identity_file_is_kept_and_a_broken_one_is_not_replaced() {
    let file = std::env::temp_dir().join(format!("network-library-id-{}.pem", std::process::id()));
    let id = Identity::load_or_create(&file).unwrap().id();
    assert_eq!(Identity::load_or_create(&file).unwrap().id(), id);
    assert_eq!(id.to_string().parse(), Ok(id));
    std::fs::write(&file, "깨짐").unwrap();
    assert!(Identity::load_or_create(&file).is_err());
    assert_eq!(std::fs::read(&file).unwrap(), "깨짐".as_bytes());
    std::fs::remove_file(file).unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_call_does_not_leave_stale_calling_state() {
    let w = world("stale-call", None);
    let a = w.node().await;
    let b_id = Identity::new().unwrap();
    let b_peer_id = b_id.id();
    let config = Config::default();

    // B가 아직 없으므로 NotFound
    assert_eq!(a.connect(b_peer_id, &config).await.err(), Some(P2pError::NotFound));

    // 이제 B가 붙어 A를 부르면, 이전 실패 기록 때문에 상호 동의로 오판하지 않고 정상 Ring이 와야 한다
    let b = Node::start(udp("127.0.0.1:0".parse().unwrap()).unwrap(), b_id, w.addr, "localhost", w.roots.clone()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), b.online()).await.unwrap();
    let (ring, _) = tokio::join!(
        tokio::time::timeout(Duration::from_secs(3), a.ring()),
        async {
            let r = tokio::time::timeout(Duration::from_millis(300), b.connect(a.id(), &config)).await;
            assert!(r.is_err(), "A가 받기 전에 Go로 넘어가면 안 된다");
        }
    );
    assert_eq!(ring.unwrap(), Some(b_peer_id));
}

#[tokio::test(flavor = "multi_thread")]
async fn replaced_identity_stops_reconnecting_and_bad_cert_exposes_error() {
    let w = world("replaced", None);
    let file = std::env::temp_dir().join(format!("network-library-dup-{}.pem", std::process::id()));
    let id1 = Identity::load_or_create(&file).unwrap();
    let id2 = Identity::load_or_create(&file).unwrap();
    std::fs::remove_file(&file).unwrap();

    let n1 = Node::start(udp("127.0.0.1:0".parse().unwrap()).unwrap(), id1, w.addr, "localhost", w.roots.clone()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), n1.online()).await.unwrap();
    let mut watch1 = n1.watch_state();

    let n2 = Node::start(udp("127.0.0.1:0".parse().unwrap()).unwrap(), id2, w.addr, "localhost", w.roots.clone()).unwrap();
    tokio::time::timeout(Duration::from_secs(5), n2.online()).await.unwrap();

    // n1은 Replaced 상태가 되고 재접속 핑퐁을 멈춘다
    tokio::time::timeout(Duration::from_secs(3), watch1.wait_for(|s| *s == NodeState::Replaced))
        .await
        .expect("n1이 Replaced를 감지해야 한다")
        .unwrap();
    tokio::time::sleep(Duration::from_millis(1400)).await;
    assert_eq!(n1.state(), NodeState::Replaced);
    assert!(matches!(n2.state(), NodeState::Online(_)), "n2가 다시 밀려나면 안 된다");

    // 잘못된 인증서로 붙으면 last_error에 원인이 담긴다
    let (_, other_cert) = ephemeral_server_config().unwrap();
    let bad = Node::start(
        udp("127.0.0.1:0".parse().unwrap()).unwrap(),
        Identity::new().unwrap(),
        w.addr,
        "localhost",
        roots_from_der(&other_cert).unwrap(),
    )
    .unwrap();
    let mut bad_watch = bad.watch_state();
    let st = tokio::time::timeout(Duration::from_secs(5), bad_watch.wait_for(|s| matches!(s, NodeState::Offline { last_error: Some(_) })))
        .await
        .expect("인증서 불일치 오류가 보고되어야 한다")
        .unwrap()
        .clone();
    assert!(matches!(st, NodeState::Offline { last_error: Some(ref e) } if !e.is_empty()));
}

#[tokio::test(flavor = "multi_thread")]
async fn connect_grouped_and_direct_dial_work() {
    // 1) connect_grouped
    let w = world("grouped", None);
    let (a, b) = (w.node().await, w.node().await);
    let config = Config::default();
    let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
    let (x, y) = tokio::join!(
        a.connect(b.id(), &config),
        b.connect_grouped(a.id(), &config, 77, tx)
    );
    let (x, _y) = (x.unwrap(), y.unwrap());
    x.peer.send(0, "묶음", Mode::Reliable).unwrap();
    let Some(Event::Message(m)) = tokio::time::timeout(Duration::from_secs(3), rx.recv()).await.unwrap() else { panic!() };
    assert_eq!((m.from, &m.data[..]), (77, "묶음".as_bytes()));

    // 2) 소개 서버 없는 직접 접속(PeerId@주소)
    let host = Node::direct(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap()).unwrap();
    let guest = Node::direct(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap()).unwrap();
    let addr = host.local_addr().unwrap();
    let (g_link, h_link) = tokio::join!(
        guest.dial_direct(addr, host.id(), &config),
        host.accept_direct(&config)
    );
    let (g_link, h_link) = (g_link.unwrap(), h_link.unwrap().unwrap());
    assert_eq!((g_link.id, h_link.id, g_link.relayed, h_link.relayed), (host.id(), guest.id(), false, false));
    talk(&g_link, &h_link).await;

    // 잘못된 PeerId로 직접 접속하면 거부된다
    let wrong: PeerId = "cd".repeat(32).parse().unwrap();
    assert_eq!(guest.dial_direct(addr, wrong, &config).await.err(), Some(P2pError::Unreachable));
}
