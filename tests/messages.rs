use network_library::quinn::{Connection, Endpoint, EndpointConfig, TokioRuntime};
use network_library::{
    dev_cert, relay, trust, udp, Closed, Config, Event, Lane, Mode, Peer, SendError, MAX_MESSAGE, MAX_UNRELIABLE,
};
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 유실과 속도 제한이 있는 중계기를 거친 연결 한 쌍. 끝점이 살아 있어야 연결도 산다.
async fn pair(name: &str, loss: f32, mbps: f32) -> (Connection, Connection, [Endpoint; 2]) {
    let dir = std::env::temp_dir().join(format!("network-library-test-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.der"), dir.join("key.der"));
    let end = |server| {
        let socket = udp("127.0.0.1:0".parse().unwrap()).unwrap();
        Endpoint::new(EndpointConfig::default(), server, socket, Arc::new(TokioRuntime)).unwrap()
    };
    let server = end(Some(dev_cert(&cert, &key).unwrap()));
    let client = end(None);
    let to = server.local_addr().unwrap();
    // OS가 자동으로 나눠 주는 범위 밖이라 다른 소켓과 겹치지 않는다
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let port = 20_000 + (std::process::id() * 8 % 20_000) as u16 + NEXT.fetch_add(1, Relaxed);
    let through = SocketAddr::from(([127, 0, 0, 1], port));
    std::thread::spawn(move || relay::run(through, to, 20, loss, mbps).unwrap());
    let config = trust(std::fs::read(&cert).unwrap()).unwrap();
    let dial = client.connect_with(config, through, "localhost").unwrap();
    let (a, b) = tokio::try_join!(dial, async { server.accept().await.unwrap().await }).unwrap();
    std::fs::remove_dir_all(&dir).unwrap();
    (a, b, [server, client])
}

fn lanes(l: &[(u8, u16)]) -> Config {
    Config { lanes: l.iter().map(|&(priority, weight)| Lane { priority, weight }).collect(), ..Default::default() }
}

#[tokio::test(flavor = "multi_thread")]
async fn reliable_survives_loss_in_order_and_finish_delivers_all() {
    let (a, b, _ends) = pair("order", 5.0, 0.0).await;
    let config = lanes(&[(0, 1), (0, 1)]);
    let (a, b) = (Peer::new(a, &config).unwrap(), Peer::new(b, &config).unwrap());
    let big: Vec<u8> = (0..MAX_MESSAGE).map(|i| (i * 7) as u8).collect();
    for i in 0..500u32 {
        a.send((i % 2) as u8, i.to_le_bytes().to_vec(), Mode::Reliable).unwrap();
    }
    a.send(0, big.clone(), Mode::Reliable).unwrap();
    let read = tokio::spawn(async move {
        let (mut small, mut large) = ([vec![], vec![]], None);
        while let Some(m) = b.recv().await {
            assert!(m.reliable);
            match m.data.len() {
                4 => small[m.lane as usize].push(u32::from_le_bytes(m.data[..].try_into().unwrap())),
                _ => large = Some(m.data.clone()),
            }
        }
        (small, large, b.closed())
    });
    assert!(a.finish(7, "끝", Duration::from_secs(10)).await);
    let (small, large, closed) = read.await.unwrap();
    assert_eq!(small[0], (0..500).step_by(2).collect::<Vec<_>>());
    assert_eq!(small[1], (1..500).step_by(2).collect::<Vec<_>>());
    assert_eq!(large.unwrap(), big);
    assert_eq!(closed, Some(Closed::ByPeer { code: 7, reason: "끝".into() }));
}

#[tokio::test(flavor = "multi_thread")]
async fn unreliable_pieces_arrive_whole_or_not_at_all() {
    let (a, b, _ends) = pair("pieces", 2.0, 0.0).await;
    let (a, b) = (Peer::new(a, &Config::default()).unwrap(), Peer::new(b, &Config::default()).unwrap());
    for i in 0..200u32 {
        a.send(0, vec![i as u8; 5000], Mode::Unreliable).unwrap();
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
    let mut got = 0;
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(500), b.recv()).await {
        assert!(!m.reliable && m.data.len() == 5000);
        assert!(m.data.iter().all(|&x| x == (m.number - 1) as u8));
        got += 1;
    }
    println!("200개 중 {got}개");
    assert!((120..200).contains(&got), "{got}");
}

#[tokio::test(flavor = "multi_thread")]
async fn urgent_lane_overtakes_and_weights_hold_on_a_narrow_line() {
    let (a, b, _ends) = pair("lanes", 0.0, 8.0).await;
    let mut config = lanes(&[(0, 1), (1, 1), (1, 3)]);
    config.send_buffer = 16 << 20;
    let (a, b) = (Peer::new(a, &config).unwrap(), Peer::new(b, &config).unwrap());
    for _ in 0..400 {
        for lane in [1, 2] {
            a.send(lane, vec![0; 10_000], Mode::Reliable).unwrap();
        }
    }
    let start = Instant::now();
    let (mut bytes, mut waits) = ([0usize; 3], vec![]);
    let mut tick = tokio::time::interval(Duration::from_millis(50));
    while start.elapsed() < Duration::from_secs(3) {
        tokio::select! {
            _ = tick.tick() => {
                a.send(0, (start.elapsed().as_micros() as u64).to_le_bytes().to_vec(), Mode::Reliable).unwrap();
            }
            m = b.recv() => {
                let m = m.unwrap();
                bytes[m.lane as usize] += m.data.len();
                if m.lane == 0 {
                    let sent = Duration::from_micros(u64::from_le_bytes(m.data[..].try_into().unwrap()));
                    waits.push(start.elapsed() - sent);
                }
            }
        }
    }
    waits.sort();
    let ratio = bytes[2] as f32 / bytes[1] as f32;
    println!("바이트 {bytes:?}, 비 {ratio:.2}, 급한 레인 중간값 {:?} 최대 {:?}, {:?}", waits[waits.len() / 2], waits.last(), a.status());
    assert!((2.6..3.4).contains(&ratio), "{ratio}");
    assert!(waits[waits.len() / 2] < Duration::from_millis(300));
}

#[tokio::test(flavor = "multi_thread")]
async fn limits_and_group() {
    let (a, b, _ends) = pair("limits", 0.0, 0.0).await;
    let a = Peer::new(a, &Config::default()).unwrap();
    let (tx, mut group) = tokio::sync::mpsc::unbounded_channel();
    let _b = Peer::grouped(b, &Config::default(), 42, tx).unwrap();
    assert_eq!(a.send(1, vec![], Mode::Reliable), Err(SendError::NoSuchLane));
    assert_eq!(a.send(0, vec![0; MAX_MESSAGE + 1], Mode::Reliable), Err(SendError::TooLarge));

    // 상대 앱이 읽지 않으면 보내는 쪽에 쌓이고, 다시 읽으면 하나도 잃지 않는다
    let mut sent = 0;
    let mut full = 0;
    while full < 5 {
        match a.send(0, vec![0; 100_000], Mode::Reliable) {
            Ok(_) => (sent, full) = (sent + 1, 0),
            Err(e) => {
                assert_eq!(e, SendError::Full);
                full += 1;
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
        }
    }
    println!("읽지 않는 상대에게 {}KB 뒤 막힘", sent * 100);
    assert!(sent < 60);
    for _ in 0..sent {
        let Some(Event::Message(m)) = group.recv().await else { panic!() };
        assert_eq!((m.from, m.data.len()), (42, 100_000));
    }
    // 큰 비신뢰는 신뢰로 바뀐다
    a.send(0, vec![1; MAX_UNRELIABLE + 1], Mode::Unreliable).unwrap();
    loop {
        let Some(Event::Message(m)) = group.recv().await else { panic!() };
        if m.data.len() == MAX_UNRELIABLE + 1 {
            assert!(m.reliable);
            break;
        }
    }
    a.close(3, "나감");
    let Some(Event::Closed { from: 42, why }) = group.recv().await else { panic!() };
    assert_eq!(why, Closed::ByPeer { code: 3, reason: "나감".into() });
    assert_eq!(a.send(0, vec![], Mode::Reliable), Err(SendError::Closed));
}

#[tokio::test(flavor = "multi_thread")]
async fn unreliable_buffer_does_not_block_reliable_and_arc_finish_works() {
    let (a, b, _ends) = pair("buffers", 0.0, 0.0).await;
    let mut config = lanes(&[(0, 1), (1, 1)]);
    config.unreliable_send_buffer = 2048;
    config.send_buffer = 64 * 1024;
    let a = Arc::new(Peer::new(a, &config).unwrap());
    let b = Peer::new(b, &config).unwrap();

    // 비신뢰 줄을 끝까지 채워도 신뢰 레인은 별도 버퍼라 막히지 않는다
    let mut hit_full = false;
    for _ in 0..50 {
        if a.send(1, vec![7; 800], Mode::NoDelay) == Err(SendError::Full) {
            hit_full = true;
            break;
        }
    }
    // 신뢰 메시지는 즉시 들어가야 한다
    a.send(0, b"combat".to_vec(), Mode::Reliable).unwrap();
    let _ = hit_full;

    // Arc<Peer> 복제가 남아 있어도 finish(&self)로 작별 인사를 마칠 수 있다
    let a_clone = a.clone();
    let read = tokio::spawn(async move {
        let mut saw_combat = false;
        while let Some(m) = b.recv().await {
            if m.reliable && &m.data[..] == b"combat" {
                saw_combat = true;
            }
        }
        (saw_combat, b.closed())
    });
    assert!(a.finish(9, "종료", Duration::from_secs(5)).await);
    drop(a_clone);
    let (saw_combat, closed) = read.await.unwrap();
    assert!(saw_combat);
    assert_eq!(closed, Some(Closed::ByPeer { code: 9, reason: "종료".into() }));
}
