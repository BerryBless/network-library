//! 홀펀칭 P2P 써 보기. 서버는 공인 IP가 있는 곳에서, 두 사람은 서로 다른 인터넷에서 켠다.
//!
//!   p2p server 0.0.0.0:7000 [중계용 공인 IP]     cert.der를 만든다. 두 사람에게 준다.
//!   p2p wait <서버 주소> cert.der                 내 PeerId를 보여 주고 전화를 받는다
//!   p2p call <서버 주소> cert.der <PeerId>        전화를 건다

use network_library::introducer::{dev_server_config, Introducer, Relay};
use network_library::p2p::{Identity, Link, Node};
use network_library::quinn::rustls::{pki_types::CertificateDer, RootCertStore};
use network_library::quinn::{Endpoint, EndpointConfig, TokioRuntime};
use network_library::{udp, Config, Error, Mode};
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let args: Vec<String> = std::env::args().skip(1).collect();
    match args.iter().map(String::as_str).collect::<Vec<_>>()[..] {
        ["server", listen] => server(listen, None).await,
        ["server", listen, ip] => {
            server(listen, Some(Relay { ip: ip.parse()?, ports: 7100..=7199, bytes_per_sec: 1 << 20 })).await
        }
        ["wait", server, cert] => {
            let node = node(server, cert).await?;
            while let Some(from) = node.ring().await {
                println!("{from}의 전화를 받습니다");
                match node.connect(from, &Config::default()).await {
                    Ok(link) => drop(tokio::spawn(answer(link))),
                    Err(e) => println!("실패: {e}"),
                }
            }
            Ok(())
        }
        ["call", server, cert, to] => {
            let node = node(server, cert).await?;
            let start = Instant::now();
            let link = node.connect(to.parse()?, &Config::default()).await?;
            let took = start.elapsed();
            let way = if link.relayed { "중계" } else { "직접" };
            println!("이어짐: {way}, {}, {took:.0?}", link.peer.connection().remote_address());
            for i in 0..5u8 {
                let at = Instant::now();
                link.peer.send(0, vec![i], Mode::Reliable)?;
                link.peer.recv().await.ok_or("끊김")?;
                println!("왕복 {:.1?}", at.elapsed());
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            link.peer.finish(0, "끝", Duration::from_secs(3)).await;
            Ok(())
        }
        _ => Err("사용법: p2p server <주소> [중계 IP] | wait <서버> <cert.der> | call <서버> <cert.der> <PeerId>".into()),
    }
}

async fn server(listen: &str, relay: Option<Relay>) -> Result<(), Error> {
    let config = dev_server_config(Path::new("cert.der"), Path::new("key.der"))?;
    let endpoint = Endpoint::new(EndpointConfig::default(), Some(config), udp(listen.parse()?)?, Arc::new(TokioRuntime))?;
    println!("소개 서버 {}, 중계 {relay:?}", endpoint.local_addr()?);
    Introducer::new(relay).serve(endpoint).await;
    Ok(())
}

async fn node(server: &str, cert: &str) -> Result<Node, Error> {
    let mut roots = RootCertStore::empty();
    roots.add(CertificateDer::from(std::fs::read(cert)?))?;
    let server: SocketAddr = server.parse()?;
    let any = if server.is_ipv4() { "0.0.0.0:0" } else { "[::]:0" };
    let node = Node::start(udp(any.parse()?)?, Identity::new()?, server, "localhost", roots)?;
    println!("나: {}", node.id());
    println!("공인 주소: {}", node.online().await);
    Ok(node)
}

async fn answer(link: Link) {
    println!("이어짐: {}, {}", if link.relayed { "중계" } else { "직접" }, link.peer.connection().remote_address());
    while let Some(m) = link.peer.recv().await {
        let _ = link.peer.send(m.lane, m.data.clone(), Mode::Reliable);
    }
    println!("닫힘: {:?}", link.peer.closed());
}
