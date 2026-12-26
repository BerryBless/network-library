use network_library::quinn::{Connection, ConnectionError, Endpoint, EndpointConfig, TokioRuntime};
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

/// QUIC 송신 버퍼를 채운다. 레인 번호가 범위 밖인 조각이라 받는 쪽은 버린다.
fn fill_send_buffer(conn: &Connection) {
    loop {
        let room = conn.datagram_send_buffer_space().min(1000);
        if room < 100 {
            return;
        }
        conn.send_datagram(vec![0xEE; room].into()).unwrap();
    }
}

/// `first`가 보낸 것을 전송 태스크가 집어 들고 QUIC 버퍼에 자리가 나기를 기다리는 틈에 `meanwhile`을 한다.
/// 스레드가 하나인 런타임은 깨어난 순서대로 돌리므로, 전송 태스크(막힘) → QUIC(자리를 냄) → `meanwhile` →
/// 전송 태스크(들고 있던 조각을 보냄) 순서가 된다. 혼잡한 회선에서 가끔 겹치는 순간을 매번 만든다.
async fn while_blocked(peer: &Arc<Peer>, first: impl FnOnce(&Peer), meanwhile: impl FnOnce(&Peer) + Send + 'static) {
    tokio::time::sleep(Duration::from_millis(100)).await;
    first(peer);
    fill_send_buffer(peer.connection());
    let p = peer.clone();
    tokio::spawn(async move { meanwhile(&p) }).await.unwrap();
}

/// 더 오는 것이 없을 때까지 받은 (레인, 번호, 본문)
async fn receive_all(peer: &Peer) -> Vec<(u8, u32, Vec<u8>)> {
    let mut got = vec![];
    while let Ok(Some(m)) = tokio::time::timeout(Duration::from_millis(300), peer.recv()).await {
        got.push((m.lane, m.number, m.data.to_vec()));
    }
    got
}

#[tokio::test]
async fn the_newest_value_arrives_whole_when_it_replaces_one_being_sent() {
    let (a, b, _ends) = pair("replace", 0.0, 0.0).await;
    let (a, b) = (Arc::new(Peer::new(a, &Config::default()).unwrap()), Peer::new(b, &Config::default()).unwrap());
    // 짧게, 길게, 같게, 그리고 한쪽이 여러 조각일 때. 교체가 여러 번이어도 줄에는 하나만 남는다.
    for (old, new, times) in [(1000, 200, 1), (200, 1000, 1), (200, 200, 1), (3000, 200, 1), (200, 3000, 1), (1000, 500, 50)] {
        let before = a.status().replaced;
        while_blocked(
            &a,
            move |a| {
                a.send_replace(0, 7, vec![1; old], Mode::Unreliable).unwrap();
            },
            move |a| {
                for i in (0..times).rev() {
                    a.send_replace(0, 7, vec![2; new + i], Mode::Unreliable).unwrap();
                }
                assert_eq!(a.status().pending_unreliable, new);
            },
        )
        .await;
        let got = receive_all(&b).await;
        assert_eq!(a.status().replaced - before, times as u64, "전송이 막힌 사이에 교체되어야 한다");
        assert_eq!(got.last().map(|m| &m.2), Some(&vec![2; new]), "최신 값이 온전히 와야 한다: {old} → {new}");
        for (_, _, data) in &got[..got.len() - 1] {
            assert_eq!(*data, vec![1; old], "옛 값이 오더라도 온전해야 한다");
        }
        assert_eq!(a.status().pending_unreliable, 0);
    }
}

#[tokio::test]
async fn a_message_that_expires_while_being_sent_does_not_harm_the_next_one() {
    for behind in [None, Some(Mode::Unreliable), Some(Mode::Reliable)] {
        let (a, b, _ends) = pair("expire", 0.0, 0.0).await;
        let mut config = lanes(&[(0, 1), (0, 1)]);
        config.no_delay_ttl = Duration::from_millis(50);
        let (a, b) = (Arc::new(Peer::new(a, &config).unwrap()), Peer::new(b, &config).unwrap());
        while_blocked(
            &a,
            move |a| {
                a.send(0, vec![1; 1000], Mode::NoDelay).unwrap();
                if let Some(mode) = behind {
                    a.send(0, vec![2; 5000], mode).unwrap();
                }
            },
            |a| {
                // 다른 태스크가 끼어들지 못하게 스레드째 재운다. 다른 레인으로 보내도 만료된 것은 모두 치운다.
                std::thread::sleep(Duration::from_millis(60));
                a.send(1, vec![3; 300], Mode::Unreliable).unwrap();
                assert_eq!(a.status().expired, 1, "전송이 막힌 사이에 만료되어야 한다");
            },
        )
        .await;
        let got = receive_all(&b).await;
        assert!(got.contains(&(1, 1, vec![3; 300])), "{behind:?}");
        assert_eq!(got.contains(&(0, 2, vec![2; 5000])), behind.is_some(), "{behind:?}");
        // 신뢰 전송도 계속된다
        a.send(0, "계속", Mode::Reliable).unwrap();
        assert_eq!(receive_all(&b).await.last().unwrap().2, "계속".as_bytes());
        assert_eq!((a.status().pending_reliable, a.status().pending_unreliable), (0, 0));
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn replacing_from_many_threads_on_a_congested_line_breaks_nothing() {
    let (a, b, _ends) = pair("storm", 0.0, 8.0).await;
    let mut config = lanes(&[(0, 1), (0, 1), (1, 1)]);
    config.no_delay_ttl = Duration::from_millis(15);
    let (a, b) = (Arc::new(Peer::new(a, &config).unwrap()), Peer::new(b, &config).unwrap());

    // 길이를 첫머리에 적어, 앞이 잘리거나 다른 메시지와 섞이면 드러나게 한다
    let body = |len: usize| -> Vec<u8> { (len as u32).to_le_bytes().into_iter().chain((4..len).map(|i| (len + i) as u8)).collect() };
    let read = tokio::spawn(async move {
        let (mut whole, mut next) = (0, [0u32; 3]);
        while let Some(m) = b.recv().await {
            if m.reliable {
                let lane = &mut next[m.lane as usize];
                assert_eq!(m.data[..], lane.to_le_bytes(), "신뢰 메시지는 순서대로 모두 온다");
                *lane += 1;
            } else {
                assert_eq!(m.data[..], body(m.data.len()), "온전하지 않은 메시지가 왔다");
                whole += 1;
            }
        }
        (whole, next)
    });

    let stop = Instant::now() + Duration::from_secs(1);
    let senders = [1u32, 2, 3].map(|seed| {
        let a = a.clone();
        std::thread::spawn(move || {
            let mut x = seed;
            while Instant::now() < stop {
                x = x.wrapping_mul(1_664_525).wrapping_add(1_013_904_223);
                let mode = if x >> 31 == 0 { Mode::NoDelay } else { Mode::Unreliable };
                let (lane, data) = ((x >> 24) as u8 % 3, body(4 + (x >> 8) as usize % 4000));
                // 넷 중 하나는 교체되지 않고 줄에서 만료된다. 줄이 차서 거절되는 것은 괜찮다.
                let _ = match (x >> 20) % 4 {
                    0 => a.send(lane, data, Mode::NoDelay),
                    key => a.send_replace(lane, key.into(), data, mode),
                };
                std::thread::yield_now();
            }
        })
    });
    let mut sent = [0u32; 3];
    while Instant::now() < stop {
        for (lane, n) in sent.iter_mut().enumerate() {
            a.send(lane as u8, n.to_le_bytes().to_vec(), Mode::Reliable).unwrap();
            *n += 1;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    for s in senders {
        s.join().expect("보내는 쪽이 패닉하면 안 된다");
    }
    let s = a.status();
    assert!(a.finish(0, "", Duration::from_secs(5)).await, "폭주가 끝난 뒤에도 전송이 살아 있어야 한다");
    let (whole, got) = read.await.unwrap();
    println!("교체 {}, 만료 {}, 온전히 도착 {whole}, 신뢰 {got:?}", s.replaced, s.expired);
    assert_eq!(got, sent);
    assert!(s.replaced > 100 && s.expired > 100 && whole > 10, "혼잡하지 않았거나 시험이 되지 않았다: {s:?}, {whole}");
    assert_eq!((a.status().pending_reliable, a.status().pending_unreliable), (0, 0));
}

#[tokio::test(flavor = "multi_thread")]
async fn a_sender_that_cannot_go_on_closes_the_connection_instead_of_going_silent() {
    let (a, b, _ends) = pair("refused", 0.0, 0.0).await;
    let a = Peer::new(a, &Config::default()).unwrap();
    a.send(0, "하나", Mode::Reliable).unwrap();
    // 상대가 레인 스트림을 거절하면 전송 태스크는 더 할 일이 없어 끝난다
    b.accept_uni().await.unwrap().stop(0u32.into()).unwrap();
    let ends = async {
        while a.send(0, "둘", Mode::Reliable).is_ok() {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(a.recv().await.is_none());
        b.closed().await;
    };
    tokio::time::timeout(Duration::from_secs(3), ends).await.expect("보내지 못하는 연결이 살아 있으면 안 된다");
    assert!(matches!(a.closed(), Some(Closed::Lost(_))), "{:?}", a.closed());
    assert_eq!(a.send(0, "셋", Mode::Reliable), Err(SendError::Closed));
}

#[tokio::test]
async fn a_message_that_breaks_the_protocol_ends_as_lost_on_the_side_that_found_it() {
    let (a, b, _ends) = pair("broken", 0.0, 0.0).await;
    let b = Peer::new(b, &Config::default()).unwrap();
    let mut s = a.open_uni().await.unwrap();
    s.write_all(&[0, 9, 9]).await.unwrap();
    s.finish().unwrap();
    assert!(b.recv().await.is_none());
    assert!(matches!(b.closed(), Some(Closed::Lost(_))), "앱이 닫은 것이 아니다: {:?}", b.closed());
}

#[tokio::test]
async fn closing_a_closed_connection_keeps_the_reason() {
    let (a, b, _ends) = pair("twice", 0.0, 0.0).await;
    let (a, b) = (Peer::new(a, &Config::default()).unwrap(), Peer::new(b, &Config::default()).unwrap());
    a.close(3, "나감");
    b.connection().closed().await;
    b.close(0, ""); // `Peer`를 버릴 때도 이렇게 닫는다
    assert!(matches!(b.connection().close_reason(), Some(ConnectionError::ApplicationClosed(_))));
    assert!(a.recv().await.is_none() && b.recv().await.is_none());
    assert_eq!(a.closed(), Some(Closed::ByUs));
    assert_eq!(b.closed(), Some(Closed::ByPeer { code: 3, reason: "나감".into() }));
}
