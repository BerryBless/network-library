//! 고부하 스트레스 테스트 모음.
//! 일반 `cargo test`에서는 건너뛰며, 아래 명령으로 실행한다:
//!   cargo test --release --test stress -- --ignored --nocapture

use network_library::introducer::{ephemeral_server_config, Introducer, Relay};
use network_library::p2p::{Identity, Node, P2pError, PeerId};
use network_library::quinn::{Connection, Endpoint, EndpointConfig, TokioRuntime};
use network_library::{
    dev_cert, is_queued, relay, rewind_allowance, roots_from_der, trust, udp, BitPacker, BitUnpacker, Config, Event,
    History, InputBuffer, InputWindow, Interpolator, Lane, Mode, Peer, Predictor, Quality, Radians, Reconcile,
    SendError,
};
use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::atomic::{AtomicU16, AtomicU64, Ordering::Relaxed};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::mpsc;

fn fps_config() -> Config {
    let lane = |priority| Lane { priority, weight: 1 };
    Config {
        lanes: vec![lane(0), lane(0), lane(1), lane(2)],
        no_delay_ttl: Duration::from_millis(80),
        ..Default::default()
    }
}

async fn lossy_pair(name: &str, delay_ms: u64, loss_pct: f32, mbps: f32) -> (Connection, Connection, [Endpoint; 2]) {
    let dir = std::env::temp_dir().join(format!("network-library-stress-{name}-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let (cert, key) = (dir.join("cert.der"), dir.join("key.der"));
    let end = |server| {
        let socket = udp("127.0.0.1:0".parse().unwrap()).unwrap();
        Endpoint::new(EndpointConfig::default(), server, socket, Arc::new(TokioRuntime)).unwrap()
    };
    let server = end(Some(dev_cert(&cert, &key).unwrap()));
    let client = end(None);
    let to = server.local_addr().unwrap();
    static NEXT: AtomicU16 = AtomicU16::new(0);
    let port = 31_000 + (std::process::id() * 16 % 15_000) as u16 + NEXT.fetch_add(1, Relaxed);
    let through = SocketAddr::from(([127, 0, 0, 1], port));
    std::thread::spawn(move || relay::run(through, to, delay_ms, loss_pct, mbps).unwrap());
    tokio::time::sleep(Duration::from_millis(40)).await;
    let config = trust(std::fs::read(&cert).unwrap()).unwrap();
    let dial = client.connect_with(config, through, "localhost").unwrap();
    let (a, b) = tokio::try_join!(dial, async { server.accept().await.unwrap().await }).unwrap();
    let _ = std::fs::remove_dir_all(&dir);
    (a, b, [server, client])
}

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() - 1) as f64 * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

/// 1) 거짓장부 3:3(Host + 5 Guests) 실전 60Hz 부하 + 편도 30ms 지연 + 5% 유실 + 4Mbps 협대역
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn stress_60hz_fps_3v3_lossy_and_congested() {
    const GUESTS: usize = 5;
    const DURATION: Duration = Duration::from_secs(5);
    const COMBAT_PER_GUEST: u32 = 120;

    let cfg = fps_config();
    let (host_tx, mut host_rx) = mpsc::unbounded_channel();
    let mut host_peers = Vec::with_capacity(GUESTS);
    let mut guest_peers = Vec::with_capacity(GUESTS);
    let mut _endpoints = Vec::with_capacity(GUESTS);

    for i in 0..GUESTS {
        let (h_conn, g_conn, ends) = lossy_pair(&format!("3v3-{i}"), 30, 5.0, 4.0).await;
        let h_peer = Arc::new(Peer::grouped(h_conn, &cfg, i as u64, host_tx.clone()).unwrap());
        let g_peer = Arc::new(Peer::new(g_conn, &cfg).unwrap());
        host_peers.push(h_peer);
        guest_peers.push(g_peer);
        _endpoints.push(ends);
    }

    let start = Instant::now();
    let host_combat_rx = Arc::new(AtomicU64::new(0));
    let host_input_rx = Arc::new(AtomicU64::new(0));
    let host_combat_rx_c = host_combat_rx.clone();
    let host_input_rx_c = host_input_rx.clone();

    // Host 단일 grouped 수신 루프
    let host_reader = tokio::spawn(async move {
        let mut expected = vec![0u32; GUESTS];
        while let Some(ev) = host_rx.recv().await {
            if let Event::Message(m) = ev {
                let g = m.from as usize;
                match m.lane {
                    0 => {
                        assert!(m.reliable);
                        let seq = u32::from_le_bytes(m.data[..4].try_into().unwrap());
                        assert_eq!(seq, expected[g], "Guest {g} 신뢰 전투 이벤트 순서 어긋남");
                        expected[g] += 1;
                        host_combat_rx_c.fetch_add(1, Relaxed);
                    }
                    1 => {
                        host_input_rx_c.fetch_add(1, Relaxed);
                    }
                    _ => {}
                }
            }
        }
        expected
    });

    // Guests 송수신 태스크
    let mut guest_handles = Vec::new();
    for (g, peer) in guest_peers.into_iter().enumerate() {
        guest_handles.push(tokio::spawn(async move {
            let rx_peer = peer.clone();
            let reader = tokio::spawn(async move {
                let mut combat_expected = 0u32;
                let mut snapshots = 0u64;
                let mut snap_latencies_ms = Vec::new();
                while let Some(m) = rx_peer.recv().await {
                    match m.lane {
                        0 => {
                            assert!(m.reliable);
                            let seq = u32::from_le_bytes(m.data[..4].try_into().unwrap());
                            assert_eq!(seq, combat_expected, "Host→Guest {g} 전투 순서 어긋남");
                            combat_expected += 1;
                        }
                        2 => {
                            let sent_us = u64::from_le_bytes(m.data[..8].try_into().unwrap());
                            let now_us = start.elapsed().as_micros() as u64;
                            if now_us >= sent_us {
                                snap_latencies_ms.push((now_us - sent_us) as f64 / 1000.0);
                            }
                            snapshots += 1;
                        }
                        _ => {}
                    }
                }
                (combat_expected, snapshots, snap_latencies_ms)
            });

            let mut tick = tokio::time::interval(Duration::from_micros(16_667));
            let mut combat_sent = 0u32;
            let mut input_sent = 0u64;
            while start.elapsed() < DURATION {
                tick.tick().await;
                let mut payload = vec![0u8; 64];
                payload[..8].copy_from_slice(&(start.elapsed().as_micros() as u64).to_le_bytes());
                if peer.send_replace(1, 0, payload, Mode::NoDelay).is_ok() {
                    input_sent += 1;
                }
                if combat_sent < COMBAT_PER_GUEST && input_sent.is_multiple_of(2) {
                    let mut ev = vec![0u8; 24];
                    ev[..4].copy_from_slice(&combat_sent.to_le_bytes());
                    if peer.send(0, ev, Mode::Reliable).is_ok() {
                        combat_sent += 1;
                    }
                }
            }
            while combat_sent < COMBAT_PER_GUEST {
                let mut ev = vec![0u8; 24];
                ev[..4].copy_from_slice(&combat_sent.to_le_bytes());
                match peer.send(0, ev, Mode::Reliable) {
                    Ok(_) => combat_sent += 1,
                    Err(SendError::Full) => tokio::time::sleep(Duration::from_millis(5)).await,
                    Err(e) => panic!("Guest {g} combat send error: {e}"),
                }
            }
            let st = peer.status();
            let (combat_rx, snap_rx, mut lats) = reader.await.unwrap();
            lats.sort_by(|a, b| a.total_cmp(b));
            (g, input_sent, combat_rx, snap_rx, lats, st)
        }));
    }

    // Host 60Hz 송신 루프 (스냅샷 2파트 send_replace + 신뢰 전투 이벤트 + Quality 모니터링)
    let mut tick = tokio::time::interval(Duration::from_micros(16_667));
    let mut host_combat_sent = [0u32; GUESTS];
    let mut qualities: Vec<Quality> = (0..GUESTS).map(|_| Quality::default()).collect();
    let mut prev_pkts = [(0u64, 0u64); GUESTS];
    let mut last_q = Instant::now();
    let mut snap_ticks = 0u64;
    while start.elapsed() < DURATION {
        tick.tick().await;
        snap_ticks += 1;
        let now_us = start.elapsed().as_micros() as u64;
        for (g, peer) in host_peers.iter().enumerate() {
            let skip = 1u64 << qualities[g].drop;
            if snap_ticks.is_multiple_of(skip) {
                for part in 0..2u64 {
                    let mut snap = vec![part as u8; 900];
                    snap[..8].copy_from_slice(&now_us.to_le_bytes());
                    let _ = peer.send_replace(2, part, snap, Mode::NoDelay);
                }
            }
            if host_combat_sent[g] < COMBAT_PER_GUEST && snap_ticks.is_multiple_of(2) {
                let mut ev = vec![0u8; 24];
                ev[..4].copy_from_slice(&host_combat_sent[g].to_le_bytes());
                if peer.send(0, ev, Mode::Reliable).is_ok() {
                    host_combat_sent[g] += 1;
                }
            }
        }
        if last_q.elapsed() >= Duration::from_secs(1) {
            last_q = Instant::now();
            for (g, peer) in host_peers.iter().enumerate() {
                let s = peer.status();
                let ds = s.sent_packets.saturating_sub(prev_pkts[g].0);
                let dl = s.lost_packets.saturating_sub(prev_pkts[g].1);
                prev_pkts[g] = (s.sent_packets, s.lost_packets);
                qualities[g].update(ds, dl, is_queued(s.rtt, s.min_rtt));
            }
        }
    }
    for (g, peer) in host_peers.iter().enumerate() {
        while host_combat_sent[g] < COMBAT_PER_GUEST {
            let mut ev = vec![0u8; 24];
            ev[..4].copy_from_slice(&host_combat_sent[g].to_le_bytes());
            match peer.send(0, ev, Mode::Reliable) {
                Ok(_) => host_combat_sent[g] += 1,
                Err(SendError::Full) => tokio::time::sleep(Duration::from_millis(5)).await,
                Err(e) => panic!("Host→Guest {g} combat send error: {e}"),
            }
        }
    }

    // Guest 신뢰 이벤트가 모두 도착할 때까지 대기 후 정상 finish(&self)
    let wait_start = Instant::now();
    while host_combat_rx.load(Relaxed) < (GUESTS as u64 * COMBAT_PER_GUEST as u64) {
        assert!(wait_start.elapsed() < Duration::from_secs(10), "Host가 Guest 전투 이벤트를 다 못 받음");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    let mut host_statuses = Vec::new();
    for peer in &host_peers {
        host_statuses.push(peer.status());
    }
    for peer in &host_peers {
        assert!(peer.finish(0, "stress-done", Duration::from_secs(10)).await, "finish 전달 실패");
    }
    drop(host_peers);
    drop(host_tx);

    let host_expected = host_reader.await.unwrap();
    assert_eq!(host_expected, vec![COMBAT_PER_GUEST; GUESTS]);

    println!("\n=== [STRESS 1] 3:3 60Hz (30ms 편도, 5% 유실, 4Mbps) ===");
    println!("Host 수신: 전투 {}/{}, 입력 {}", host_combat_rx.load(Relaxed), GUESTS * COMBAT_PER_GUEST as usize, host_input_rx.load(Relaxed));
    for h in guest_handles {
        let (g, input_sent, combat_rx, snap_rx, lats, gst) = h.await.unwrap();
        assert_eq!(combat_rx, COMBAT_PER_GUEST, "Guest {g} 전투 이벤트 누락");
        assert!(snap_rx > 100, "Guest {g} 스냅샷 너무 적음: {snap_rx}");
        let hst = host_statuses[g];
        println!(
            "  Guest {g}: snap_rx={snap_rx} (p50={:.1}ms p95={:.1}ms p99={:.1}ms), input_sent={input_sent}, host_loss={:.1}% (total {:.1}%), sent={} lost={} exp={} repl={} drop={} | guest_rtt={:.1}ms",
            percentile(&lats, 0.50),
            percentile(&lats, 0.95),
            percentile(&lats, 0.99),
            hst.loss * 100.0,
            hst.total_loss * 100.0,
            hst.sent_packets,
            hst.lost_packets,
            hst.expired,
            hst.replaced,
            qualities[g].drop,
            gst.rtt.as_secs_f64() * 1000.0,
        );
    }
}

/// 2) 신뢰 레인 대량 폭주/혼잡 중 비신뢰 데이터그램 기아 방지 검증
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn stress_reliable_flood_does_not_starve_datagrams() {
    let (a_conn, b_conn, _ends) = lossy_pair("starve", 20, 0.0, 4.0).await;
    let mut cfg = fps_config();
    cfg.send_buffer = 8 << 20;
    let a = Arc::new(Peer::new(a_conn, &cfg).unwrap());
    let b = Arc::new(Peer::new(b_conn, &cfg).unwrap());

    // Lane 0(신뢰, 우선순위 0)에 1.5MB 폭주 투하
    for _ in 0..30 {
        a.send(0, vec![0xAA; 50_000], Mode::Reliable).unwrap();
    }

    let b_rx = b.clone();
    let reader = tokio::spawn(async move {
        let mut dg_got = 0u64;
        let mut rel_bytes = 0usize;
        let start = Instant::now();
        let mut first_dg_ms = None;
        while let Some(m) = b_rx.recv().await {
            if m.lane == 1 {
                first_dg_ms.get_or_insert(start.elapsed().as_secs_f64() * 1000.0);
                dg_got += 1;
            } else if m.lane == 0 {
                rel_bytes += m.data.len();
            }
        }
        (dg_got, rel_bytes, first_dg_ms)
    });

    // Lane 1(비신뢰 NoDelay, 우선순위 0) 60Hz로 2초간 전송
    let start = Instant::now();
    let mut tick = tokio::time::interval(Duration::from_millis(16));
    let mut dg_sent = 0u64;
    while start.elapsed() < Duration::from_secs(2) {
        tick.tick().await;
        if a.send_replace(1, 0, vec![1u8; 64], Mode::NoDelay).is_ok() {
            dg_sent += 1;
        }
    }
    let st = a.status();
    assert!(a.finish(0, "done", Duration::from_secs(15)).await);
    let (dg_got, rel_bytes, first_dg_ms) = reader.await.unwrap();
    println!(
        "\n=== [STRESS 2] 신뢰 1.5MB 폭주 중 비신뢰 데이터그램 ===\n  rel_bytes={rel_bytes}, dg_sent={dg_sent}, dg_got={dg_got}, first_dg={:?}ms, expired={}, replaced={}",
        first_dg_ms, st.expired, st.replaced
    );
    assert_eq!(rel_bytes, 30 * 50_000);
    assert!(dg_got >= 20, "신뢰 폭주 중 데이터그램이 굶었습니다: {dg_got}/{dg_sent}");
    assert!(first_dg_ms.unwrap_or(9999.0) < 500.0, "첫 데이터그램 도착이 너무 늦음: {first_dg_ms:?}ms");
}

/// 3) 소개 서버 + 60노드(30쌍) 동시 P2P 연결 + 10개 교란 클라이언트(NotFound/Cancel/Refuse)
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn stress_introducer_30_concurrent_pairs_with_churn() {
    const PAIRS: usize = 30;
    let relay = Relay { ip: "127.0.0.1".parse().unwrap(), ports: 35_000..=35_019, bytes_per_sec: 512 * 1024 };
    let (config, cert) = ephemeral_server_config().unwrap();
    let roots = roots_from_der(&cert).unwrap();
    let server = Endpoint::new(EndpointConfig::default(), Some(config), udp("127.0.0.1:0".parse().unwrap()).unwrap(), Arc::new(TokioRuntime)).unwrap();
    let addr = server.local_addr().unwrap();
    tokio::spawn(Introducer::new(Some(relay)).serve(server.clone()));

    let start = Instant::now();
    // 60개 노드 동시 기동 및 온라인 대기
    let mut nodes = Vec::with_capacity(PAIRS * 2);
    for _ in 0..(PAIRS * 2) {
        let n = Arc::new(Node::start(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap(), addr, "localhost", roots.clone()).unwrap());
        nodes.push(n);
    }
    let mut online_futs = Vec::new();
    for n in &nodes {
        let n = n.clone();
        online_futs.push(tokio::spawn(async move {
            tokio::time::timeout(Duration::from_secs(10), n.online()).await.expect("온라인 시간 초과");
        }));
    }
    for f in online_futs {
        f.await.unwrap();
    }
    let online_ms = start.elapsed().as_secs_f64() * 1000.0;

    // 10개 교란 노드가 없는 상대 호출(NotFound)과 호출 취소(Cancel)를 동시 유발
    let mut churn = Vec::new();
    for c in 0..10u8 {
        let roots = roots.clone();
        churn.push(tokio::spawn(async move {
            let n = Node::start(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap(), addr, "localhost", roots).unwrap();
            tokio::time::timeout(Duration::from_secs(10), n.online()).await.unwrap();
            let cfg = Config::default();
            let ghost: PeerId = format!("{:02x}", c.wrapping_add(1)).repeat(32).parse().unwrap();
            for _ in 0..5 {
                let err = n.connect(ghost, &cfg).await.err();
                assert!(matches!(err, Some(P2pError::NotFound | P2pError::Refused)));
            }
        }));
    }

    // 30쌍 동시 P2P 홀펀칭 + 양방향 메시지 왕복 + finish
    let mut pair_tasks = Vec::new();
    let mut iter = nodes.into_iter();
    for pair_idx in 0..PAIRS {
        let a = iter.next().unwrap();
        let b = iter.next().unwrap();
        pair_tasks.push(tokio::spawn(async move {
            let t0 = Instant::now();
            let cfg = fps_config();
            let (la, lb) = tokio::join!(
                a.connect(b.id(), &cfg),
                async {
                    let from = tokio::time::timeout(Duration::from_secs(15), b.ring()).await.expect("ring 시한 초과").unwrap();
                    assert_eq!(from, a.id());
                    b.connect(from, &cfg).await
                }
            );
            let (la, lb) = (la.expect("a connect"), lb.expect("b connect"));
            let connect_ms = t0.elapsed().as_secs_f64() * 1000.0;
            let msg = format!("pair-{pair_idx}");
            la.peer.send(0, msg.as_bytes().to_vec(), Mode::Reliable).unwrap();
            let got = tokio::time::timeout(Duration::from_secs(5), lb.peer.recv()).await.unwrap().unwrap();
            assert_eq!(&got.data[..], msg.as_bytes());
            assert!(la.peer.finish(0, "ok", Duration::from_secs(5)).await);
            connect_ms
        }));
    }

    let mut connect_lats = Vec::with_capacity(PAIRS);
    for t in pair_tasks {
        connect_lats.push(t.await.unwrap());
    }
    for c in churn {
        c.await.unwrap();
    }
    connect_lats.sort_by(|a, b| a.total_cmp(b));
    println!(
        "\n=== [STRESS 3] 소개 서버 30쌍 동시 P2P + 10교란 ===\n  60노드 온라인={online_ms:.1}ms, 연결 p50={:.1}ms p95={:.1}ms max={:.1}ms, 전체={:.2}s",
        percentile(&connect_lats, 0.50),
        percentile(&connect_lats, 0.95),
        percentile(&connect_lats, 1.0),
        start.elapsed().as_secs_f64(),
    );
    server.close(0u32.into(), b"");
}

/// 4) Node::direct + accept_direct_grouped 32명 동시 직접 접속 & 12,800건 버스트 처리량
#[tokio::test(flavor = "multi_thread")]
#[ignore]
async fn stress_direct_dial_32_peers_grouped_burst() {
    const PEERS: usize = 32;
    const MSGS_PER_PEER: u32 = 200;

    let cfg = fps_config();
    let host = Arc::new(Node::direct(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap()).unwrap());
    let addr = host.local_addr().unwrap();
    let host_id = host.id();

    let (inbox_tx, mut inbox_rx) = mpsc::unbounded_channel();
    let host_c = host.clone();
    let cfg_c = cfg.clone();
    let acceptor = tokio::spawn(async move {
        let mut links = Vec::with_capacity(PEERS);
        for slot in 0..PEERS {
            let link = tokio::time::timeout(
                Duration::from_secs(10),
                host_c.accept_direct_grouped(&cfg_c, slot as u64, inbox_tx.clone()),
            )
            .await
            .expect("accept 시한 초과")
            .unwrap()
            .unwrap();
            links.push(link);
        }
        links
    });

    let start = Instant::now();
    let mut clients = Vec::with_capacity(PEERS);
    for p in 0..PEERS {
        let cfg = cfg.clone();
        clients.push(tokio::spawn(async move {
            let node = Node::direct(udp("127.0.0.1:0".parse().unwrap()).unwrap(), Identity::new().unwrap()).unwrap();
            let link = node.dial_direct(addr, host_id, &cfg).await.expect("direct dial");
            for seq in 0..MSGS_PER_PEER {
                let mut rel = [0u8; 32];
                rel[..4].copy_from_slice(&seq.to_le_bytes());
                rel[4..8].copy_from_slice(&(p as u32).to_le_bytes());
                loop {
                    match link.peer.send(0, rel.to_vec(), Mode::Reliable) {
                        Ok(_) => break,
                        Err(SendError::Full) => tokio::time::sleep(Duration::from_millis(1)).await,
                        Err(e) => panic!("client {p} send failed: {e}"),
                    }
                }
                let _ = link.peer.send(1, rel.to_vec(), Mode::Unreliable);
            }
            assert!(link.peer.finish(0, "bye", Duration::from_secs(10)).await);
        }));
    }

    let _host_links = acceptor.await.unwrap();
    let mut rel_per_slot: HashMap<u64, u32> = HashMap::new();
    let mut unrel_total = 0u64;
    let mut closed = 0usize;
    while closed < PEERS {
        match tokio::time::timeout(Duration::from_secs(15), inbox_rx.recv()).await.expect("수신 시한 초과") {
            Some(Event::Message(m)) if m.lane == 0 => {
                assert!(m.reliable);
                let seq = u32::from_le_bytes(m.data[..4].try_into().unwrap());
                let expected = rel_per_slot.entry(m.from).or_insert(0);
                assert_eq!(seq, *expected, "slot {} 순서 어긋남", m.from);
                *expected += 1;
            }
            Some(Event::Message(m)) if m.lane == 1 => unrel_total += 1,
            Some(Event::Closed { .. }) => closed += 1,
            Some(_) => {}
            None => break,
        }
    }
    for c in clients {
        c.await.unwrap();
    }
    let elapsed = start.elapsed().as_secs_f64();
    let total_rel = PEERS as u64 * MSGS_PER_PEER as u64;
    assert_eq!(rel_per_slot.len(), PEERS);
    for slot in 0..PEERS as u64 {
        assert_eq!(rel_per_slot[&slot], MSGS_PER_PEER);
    }
    println!(
        "\n=== [STRESS 4] Node::direct 32명 grouped 버스트 ===\n  신뢰 {total_rel}/{total_rel} 무결성 통과, 비신뢰 {unrel_total}/{total_rel}, 소요 {elapsed:.2}s ({:.0} msg/s)",
        (total_rel + unrel_total) as f64 / elapsed
    );
}

/// 5) netcode 5모듈 100,000틱 고속 소크 테스트 (15% 버스트 유실·재정렬·중복/과거 ack·외부 충격)
#[test]
#[ignore]
fn stress_netcode_100k_tick_soak() {
    const TICKS: u32 = 100_000;
    let start = Instant::now();

    let mut rng = 0x1234_5678_u64;
    let mut next_u64 = || -> u64 {
        rng ^= rng << 13;
        rng ^= rng >> 7;
        rng ^= rng << 17;
        rng
    };

    let mut window = InputWindow::new(3);
    let mut server_buf = InputBuffer::new(8, 8).with_max_wait(2);
    let mut pred = Predictor::new(0.0f32, 64);
    let mut interp = Interpolator::new(16);
    let mut yaw_interp = Interpolator::new(16);
    let mut hist = History::new(24);

    let step = |s: &f32, i: &f32| s + i;
    let differ = |a: &f32, b: &f32| (a - b).abs() > 0.01;

    let mut server_pos = 0.0f32;
    let mut last_input = 0.0f32;
    let mut stale_acks = 0u64;
    let mut corrections = 0u64;
    let mut last_ack_seen = 0u32;
    let mut delayed_snap: Option<(u32, f32)> = None;

    for tick in 1..=TICKS {
        let input = ((next_u64() % 5) as f32 - 2.0) * 0.25;
        let seq = window.push(input);
        let p_seq = pred.predict(input, step);
        assert_eq!(seq, p_seq);

        // 15% 확률로 패킷 통째 유실(연속 유실 포함)
        if next_u64() % 100 >= 15 {
            for &(s, i) in window.recent() {
                let _ = server_buf.offer(s, i);
            }
        }

        // 서버 틱 소비 (영구 갭이 생겨도 max_wait=2 뒤 자동 복구되어야 한다)
        if let Some(i) = server_buf.take() {
            last_input = i;
        }
        server_pos += last_input;

        // 500틱마다 외부 충격(밀쳐짐) 발생
        if tick % 500 == 0 {
            server_pos += 3.5;
        }

        hist.record(tick, [server_pos, 0.0, 0.0]);
        let t_sec = tick as f64 / 60.0;
        interp.push(t_sec, [server_pos, 0.0, 0.0]);
        yaw_interp.push(t_sec, Radians((tick as f32 * 0.03) % std::f32::consts::TAU));

        // 2틱마다 스냅샷 도착 (10% 확률로 직전 옛 스냅샷이 뒤늦게 재도착)
        if tick % 2 == 0 {
            let ack = server_buf.consumed();
            if let Some((old_ack, old_pos)) = delayed_snap.take() {
                let r = pred.reconcile(old_ack, old_pos, step, differ);
                if old_ack < last_ack_seen {
                    assert_eq!(r, Reconcile::Stale, "과거 ack가 되감기를 유발함");
                    stale_acks += 1;
                }
            }
            if next_u64() % 10 == 0 {
                delayed_snap = Some((ack, server_pos));
            }
            let r = pred.reconcile(ack, server_pos, step, differ);
            if matches!(r, Reconcile::Corrected { .. }) {
                corrections += 1;
            }
            last_ack_seen = last_ack_seen.max(ack);
        }

        // 보간·지연 보상·비트패킹 매 틱 검증
        let _ = interp.at(t_sec - 0.05).unwrap();
        let _ = yaw_interp.at(t_sec - 0.05).unwrap();
        let allow = rewind_allowance(Duration::from_millis(80), 60, 2, 18);
        let view = hist.clamp_view(tick.saturating_sub(4), allow).unwrap();
        assert!(hist.at(view).is_some());

        let mut packer = BitPacker::new();
        let a = next_u64() & 0xFFF;
        let b = next_u64() & 0x3FFF;
        let c = next_u64() & 0x1F;
        packer.push(a, 12);
        packer.push(b, 14);
        packer.push(c, 5);
        let bytes = packer.to_bytes();
        let mut unpacker = BitUnpacker::new(&bytes);
        assert_eq!(unpacker.try_take(12), Some(a));
        assert_eq!(unpacker.try_take(14), Some(b));
        assert_eq!(unpacker.try_take(5), Some(c));
    }

    assert!(server_buf.consumed() > TICKS - 20, "InputBuffer가 교착됨: consumed={}", server_buf.consumed());
    let elapsed = start.elapsed().as_secs_f64();
    println!(
        "\n=== [STRESS 5] netcode 100,000틱 소크 테스트 ===\n  consumed={}/{TICKS}, corrections={corrections}, stale_ignored={stale_acks}, 소요 {:.3}s ({:.0} ticks/s)",
        server_buf.consumed(),
        elapsed,
        TICKS as f64 / elapsed
    );
}
