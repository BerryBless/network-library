//! 인터넷을 흉내 내는 UDP 중계기. 양방향에 지연, 흔들림, 유실을 넣는다.

use crate::{udp, Error};
use std::collections::HashMap;
use std::net::{SocketAddr, UdpSocket};
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
use std::sync::mpsc::{channel, Sender};
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

/// 받은 패킷을 (보낸 주소, 내보낼 시각, 내용)으로 넘겨받는 쪽
type Forward = Box<dyn FnMut(SocketAddr, Instant, &[u8]) + Send>;

struct Rng(u32);

impl Rng {
    /// 0 이상 1 미만
    fn f(&mut self) -> f32 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 17;
        self.0 ^= self.0 << 5;
        (self.0 >> 8) as f32 / (1 << 24) as f32
    }
}

/// 넣은 순서대로, 정해진 시각에 내보내는 줄
fn delay_line(send: impl Fn(&[u8]) + Send + 'static) -> Sender<(Instant, Vec<u8>)> {
    let (tx, rx) = channel::<(Instant, Vec<u8>)>();
    thread::spawn(move || {
        for (due, data) in rx {
            if let Some(wait) = due.checked_duration_since(Instant::now()) {
                thread::sleep(wait);
            }
            send(&data);
        }
    });
    tx
}

/// delay_ms는 편도 지연, loss는 방향마다 적용하는 유실률(%)
/// mbps는 접속해 온 소켓과 방향마다 적용하는 회선 속도. 0이면 제한 없음. 끝나지 않는다.
pub fn run(listen: SocketAddr, target: SocketAddr, delay_ms: u64, loss: f32, mbps: f32) -> Result<(), Error> {
    let front = Arc::new(udp(listen)?);
    let counts = Arc::new([AtomicU64::new(0), AtomicU64::new(0)]);
    println!("중계 {listen} → {target}: 편도 {delay_ms}ms(+0~5ms), 유실 {loss}%, 회선 {mbps}Mbps(0은 무제한)");
    let shown = counts.clone();
    thread::spawn(move || loop {
        thread::sleep(Duration::from_secs(10));
        println!("전달 {}, 버림 {}", shown[0].load(Relaxed), shown[1].load(Relaxed));
    });

    let pump = move |from: Arc<UdpSocket>, seed: u32, mut to: Forward| {
        let mut rng = Rng(seed.wrapping_mul(0x9E37_79B9) | 1);
        let mut buf = [0u8; 65536];
        let mut free_at: HashMap<SocketAddr, Instant> = HashMap::new();
        loop {
            // 상대가 닫힌 포트로 보내면 윈도우가 수신 오류를 준다. 무시하고 계속한다.
            let Ok((n, addr)) = from.recv_from(&mut buf) else { continue };
            // 회선이 비는 시각까지 줄을 서고, 200ms 넘게 밀리면 버린다
            let now = Instant::now();
            let mut sent = now;
            if mbps > 0.0 {
                let free = free_at.entry(addr).or_insert(now);
                sent = (*free).max(now) + Duration::from_secs_f32(n as f32 * 8.0 / 1e6 / mbps);
            }
            let full = sent > now + Duration::from_millis(200);
            if !full && mbps > 0.0 {
                free_at.insert(addr, sent);
            }
            if full || rng.f() * 100.0 < loss {
                counts[1].fetch_add(1, Relaxed);
                continue;
            }
            counts[0].fetch_add(1, Relaxed);
            let jitter = Duration::from_micros((rng.f() * 5000.0) as u64);
            to(addr, sent + Duration::from_millis(delay_ms) + jitter, &buf[..n]);
        }
    };

    let mut clients: HashMap<SocketAddr, Sender<(Instant, Vec<u8>)>> = HashMap::new();
    let (back, down_pump) = (front.clone(), pump.clone());
    let route = move |addr: SocketAddr, due: Instant, data: &[u8]| {
        let line = clients.entry(addr).or_insert_with(|| {
            let up = Arc::new(udp("127.0.0.1:0".parse().unwrap()).expect("중계 소켓"));
            let (down, back, pump) = (up.clone(), back.clone(), down_pump.clone());
            let line = delay_line(move |d| drop(back.send_to(d, addr)));
            let to = Box::new(move |_, due, d: &[u8]| drop(line.send((due, d.to_vec()))));
            thread::spawn(move || pump(down, addr.port() as u32, to));
            delay_line(move |d| drop(up.send_to(d, target)))
        });
        let _ = line.send((due, data.to_vec()));
    };
    pump(front, 1, Box::new(route));
    Ok(())
}
