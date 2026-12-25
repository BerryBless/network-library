use quinn::congestion::{Controller, ControllerFactory, CubicConfig};
use quinn::TransportConfig;
use std::net::{IpAddr, Ipv4Addr, Ipv6Addr, SocketAddr, UdpSocket};
use std::sync::Arc;
use std::time::{Duration, Instant};

/// 표준 Cubic에 하한을 둔 혼잡 제어.
/// 게임 전송량은 스스로 정해져 있으므로 무작위 유실만으로 입력과 스냅샷이 멈추지 않게 한다.
/// RTT가 늘면 회선에 줄이 생긴 것이므로 하한을 거두고 Cubic을 따른다.
struct GameCongestion {
    cubic: Box<dyn Controller>,
    queued: bool,
}

/// 회선에 줄이 생겼는가. 유실이 아니라 RTT가 늘어난 것으로 판단한다.
pub fn is_queued(rtt: Duration, min: Duration) -> bool {
    rtt > min * 3 / 2 + Duration::from_millis(20)
}

struct GameCongestionFactory(Arc<CubicConfig>);
const WINDOW_FLOOR: u64 = 24 * 1024;

impl ControllerFactory for GameCongestionFactory {
    fn build(self: Arc<Self>, now: Instant, mtu: u16) -> Box<dyn Controller> {
        Box::new(GameCongestion { cubic: self.0.clone().build(now, mtu), queued: false })
    }
}

impl Controller for GameCongestion {
    fn on_sent(&mut self, now: Instant, bytes: u64, last: u64) {
        self.cubic.on_sent(now, bytes, last)
    }
    fn on_ack(&mut self, now: Instant, sent: Instant, bytes: u64, app_limited: bool, rtt: &quinn_proto::RttEstimator) {
        self.queued = is_queued(rtt.get(), rtt.min());
        self.cubic.on_ack(now, sent, bytes, app_limited, rtt)
    }
    fn on_end_acks(&mut self, now: Instant, in_flight: u64, app_limited: bool, largest: Option<u64>) {
        self.cubic.on_end_acks(now, in_flight, app_limited, largest)
    }
    fn on_congestion_event(&mut self, now: Instant, sent: Instant, persistent: bool, lost: u64) {
        self.cubic.on_congestion_event(now, sent, persistent, lost)
    }
    fn on_mtu_update(&mut self, mtu: u16) {
        self.cubic.on_mtu_update(mtu)
    }
    fn window(&self) -> u64 {
        self.cubic.window().max(if self.queued { WINDOW_FLOOR / 6 } else { WINDOW_FLOOR })
    }
    fn clone_box(&self) -> Box<dyn Controller> {
        Box::new(GameCongestion { cubic: self.cubic.clone_box(), queued: self.queued })
    }
    fn initial_window(&self) -> u64 {
        self.cubic.initial_window().max(WINDOW_FLOOR)
    }
    fn into_any(self: Box<Self>) -> Box<dyn std::any::Any> {
        self
    }
}

/// 서버와 클라이언트가 함께 쓰는 QUIC 설정
pub fn transport() -> Arc<TransportConfig> {
    Arc::new(game_transport())
}

pub(crate) fn game_transport() -> TransportConfig {
    let mut t = TransportConfig::default();
    t.congestion_controller_factory(Arc::new(GameCongestionFactory(Arc::new(CubicConfig::default()))));
    t.max_idle_timeout(Some(Duration::from_secs(10).try_into().unwrap()));
    t.keep_alive_interval(Some(Duration::from_secs(3)));
    // QUIC 데이터그램 송신 버퍼 한도. 만료와 최신 교체는 Peer의 전송 줄이 직접 다룬다.
    t.datagram_send_buffer_size(16 * 1024);
    t
}

/// 틱마다 몰려 나가는 패킷을 버리지 않도록 OS 버퍼를 키운 소켓
pub fn udp(addr: SocketAddr) -> std::io::Result<UdpSocket> {
    let s = socket2::Socket::new(socket2::Domain::for_address(addr), socket2::Type::DGRAM, None)?;
    s.set_recv_buffer_size(8 << 20)?;
    s.set_send_buffer_size(8 << 20)?;
    s.bind(&addr.into())?;
    Ok(s.into())
}

/// 상대 주소에 맞는 로컬 UDP 소켓. 루프백 서버면 루프백에만 열어 Windows 방화벽 창이 뜨지 않게 한다.
pub fn udp_for(server: SocketAddr) -> std::io::Result<UdpSocket> {
    let ip: IpAddr = match server.ip() {
        ip if ip.is_loopback() => ip,
        IpAddr::V4(_) => Ipv4Addr::UNSPECIFIED.into(),
        IpAddr::V6(_) => Ipv6Addr::UNSPECIFIED.into(),
    };
    udp((ip, 0).into())
}
