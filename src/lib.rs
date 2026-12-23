//! 실시간 게임 서버용 QUIC 네트워크 라이브러리.
//! 게임 규칙과 통신 내용은 쓰는 쪽이 정하고, 여기서는 전송만 다룬다.

mod cert;
mod frame;
pub mod introducer;
pub mod p2p;
mod peer;
mod quality;
pub mod relay;
mod transport;

pub use cert::{dev_cert, follow_cert, from_pem, trust};
pub use frame::{frame, read_frame};
pub use peer::{
    Closed, Config, Event, Lane, Message, Mode, Peer, SendError, Status, MAX_LANES, MAX_MESSAGE, MAX_UNRELIABLE,
};
pub use quality::Quality;
pub use quinn;
pub use transport::{is_queued, transport, udp};

pub type Error = Box<dyn std::error::Error + Send + Sync>;
