//! 서버와 클라이언트를 한 프로그램에서 켜고, 유실이 있는 중계기를 거쳐 데이터그램을 주고받는다.

use network_library::quinn::{Endpoint, EndpointConfig, TokioRuntime};
use network_library::{dev_cert, frame, read_frame, relay, trust, udp, Error};
use std::sync::Arc;
use std::time::{Duration, Instant};

#[tokio::main]
async fn main() -> Result<(), Error> {
    let dir = std::env::temp_dir();
    let (cert, key) = (dir.join("network-library-cert.der"), dir.join("network-library-key.der"));
    let endpoint = |server| -> Result<Endpoint, Error> {
        Ok(Endpoint::new(EndpointConfig::default(), server, udp("127.0.0.1:0".parse()?)?, Arc::new(TokioRuntime))?)
    };

    let server = endpoint(Some(dev_cert(&cert, &key)?))?;
    let to = server.local_addr()?;
    tokio::spawn(async move {
        while let Some(incoming) = server.accept().await {
            tokio::spawn(async move {
                let conn = incoming.await?;
                let (mut tx, mut rx) = conn.accept_bi().await?;
                let name: String = serde_json::from_slice(&read_frame(&mut rx, 1024).await?)?;
                tx.write_all(&frame(&format!("{name}님, 어서 오세요"))).await?;
                loop {
                    conn.send_datagram(conn.read_datagram().await?)?;
                }
                #[allow(unreachable_code)]
                Ok::<_, Error>(())
            });
        }
    });

    let through = "127.0.0.1:7999".parse()?;
    std::thread::spawn(move || relay::run(through, to, 20, 2.0, 0.0).unwrap());
    tokio::time::sleep(Duration::from_millis(200)).await;

    let client = endpoint(None)?;
    let conn = client.connect_with(trust(std::fs::read(&cert)?)?, through, "localhost")?.await?;
    let (mut tx, mut rx) = conn.open_bi().await?;
    tx.write_all(&frame(&"손님")).await?;
    println!("{}", String::from_utf8(read_frame(&mut rx, 1024).await?)?);

    let start = Instant::now();
    let (mut back, mut total) = (0, Duration::ZERO);
    let mut send = tokio::time::interval(Duration::from_millis(10));
    let mut sent = 0u32;
    while start.elapsed() < Duration::from_secs(5) {
        tokio::select! {
            _ = send.tick() => {
                conn.send_datagram(start.elapsed().as_micros().to_le_bytes().to_vec().into())?;
                sent += 1;
            }
            d = conn.read_datagram() => {
                total += start.elapsed() - Duration::from_micros(u128::from_le_bytes(d?[..].try_into()?) as u64);
                back += 1;
            }
        }
    }
    println!("보냄 {sent}, 돌아옴 {back}, 평균 왕복 {:.1}ms", total.as_secs_f32() * 1000.0 / back.max(1) as f32);
    Ok(())
}
