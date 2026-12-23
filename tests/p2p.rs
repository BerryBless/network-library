use network_library::introducer::{dev_server_config, Introducer, Relay};
use network_library::p2p::{Identity, Link, Node, P2pError, PeerId};
use network_library::quinn::rustls::{pki_types::CertificateDer, RootCertStore};
use network_library::quinn::{Endpoint, EndpointConfig, ServerConfig, TokioRuntime};
use network_library::{udp, Config, Mode};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

struct World {
    server: Endpoint,
    addr: SocketAddr,
    roots: RootCertStore,
    config: ServerConfig,
}

fn world(name: &str, relay: Option<Relay>) -> World {
    let dir = std::env::temp_dir().join(format!("network-library-p2p-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.der"), dir.join("key.der"));
    let config = dev_server_config(&cert, &key).unwrap();
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(std::fs::read(&cert).unwrap())).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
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
