//! 연결 하나 위의 메시지 계층. 신뢰/비신뢰 메시지를 레인별 우선순위와 가중치로 내보낸다.
//!
//! 신뢰 메시지는 레인마다 단방향 스트림 하나에 `[길이 u32][번호 u32][본문]`으로 이어 쓴다.
//! 비신뢰 메시지는 데이터그램 `[레인 u8][번호 u32][조각 u8][조각 수 u8][본문]`으로 나눠 보낸다.

use crate::Error;
use bytes::{BufMut, Bytes, BytesMut};
use quinn::{Connection, ConnectionError, RecvStream, SendDatagramError, SendStream, VarInt};
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, Ordering::Relaxed};
use std::sync::{Arc, Mutex, OnceLock};
use std::time::{Duration, Instant};
use tokio::sync::mpsc::{unbounded_channel, UnboundedReceiver, UnboundedSender};
use tokio::sync::{Notify, OwnedSemaphorePermit, Semaphore};
use tokio::task::JoinSet;

pub const MAX_MESSAGE: usize = 512 * 1024;
pub const MAX_LANES: usize = 64;
/// 비신뢰 메시지가 이보다 크면 신뢰로 보낸다. 조각 하나만 잃어도 전부 버려지기 때문이다.
pub const MAX_UNRELIABLE: usize = 16_500;

const PIECE_HEAD: usize = 7;
const CHUNK: usize = 4096;
/// `NoDelay` 메시지가 줄에서 기다릴 수 있는 시간
const NO_DELAY: Duration = Duration::from_millis(200);
/// 레인 번호 자리에 오는 작별 인사. 뒤에 `[스트림 수 u8][코드 u32][이유]`
const BYE: u8 = 0xFF;
/// 작별 인사까지 다 받았다는 답. 연결 종료 패킷은 유실되면 다시 오지 않으므로 스트림으로 보낸다.
const BYE_ACK: u8 = 0xFE;
/// 규약 위반 종료 코드. 앱의 코드는 u32라 겹치지 않는다.
const BROKEN: u64 = 1 << 32;
/// 메시지 하나가 받은 줄에서 본문 말고 차지하는 것으로 치는 크기
const OVERHEAD: usize = 64;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Mode {
    /// 반드시, 같은 레인 안에서는 보낸 순서대로 도착한다
    Reliable,
    /// 사라지거나 순서가 바뀔 수 있다
    Unreliable,
    /// 비신뢰이고, 200ms 안에 내보내지 못하면 버린다
    NoDelay,
}

#[derive(Clone, Copy, Debug)]
pub struct Lane {
    /// 작은 수가 먼저 나간다. 앞선 레인에 보낼 것이 있으면 뒤 레인은 기다린다.
    pub priority: u8,
    /// 우선순위가 같은 레인끼리 회선을 나누는 비율
    pub weight: u16,
}

#[derive(Clone, Debug)]
pub struct Config {
    pub lanes: Vec<Lane>,
    /// 아직 내보내지 못한 메시지를 쌓아 둘 바이트 한도
    pub send_buffer: usize,
    /// 앱이 아직 읽지 않은 메시지를 쌓아 둘 바이트 한도. 넘으면 신뢰는 상대를 멈추고 비신뢰는 버린다.
    pub recv_buffer: usize,
}

impl Default for Config {
    fn default() -> Self {
        Config { lanes: vec![Lane { priority: 0, weight: 1 }], send_buffer: 1 << 20, recv_buffer: 1 << 20 }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SendError {
    TooLarge,
    NoSuchLane,
    /// 보낼 줄이 찼다. 상대나 회선이 따라오지 못한다.
    Full,
    Closed,
}

impl std::fmt::Display for SendError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(match self {
            SendError::TooLarge => "메시지가 너무 큽니다",
            SendError::NoSuchLane => "없는 레인입니다",
            SendError::Full => "보낼 줄이 찼습니다",
            SendError::Closed => "연결이 닫혔습니다",
        })
    }
}
impl std::error::Error for SendError {}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Closed {
    ByPeer { code: u32, reason: String },
    ByUs,
    /// 시한 초과, 규약 위반 등
    Lost(String),
}

/// 버리면 받는 줄의 자리가 난다
#[derive(Debug)]
pub struct Message {
    /// `Peer::grouped`에 준 값
    pub from: u64,
    pub lane: u8,
    /// 보낸 쪽이 레인마다 1부터 매긴 번호. 비신뢰의 유실과 순서 바뀜을 알 수 있다.
    pub number: u32,
    pub reliable: bool,
    pub data: Bytes,
    _room: OwnedSemaphorePermit,
}

#[derive(Debug)]
pub enum Event {
    Message(Message),
    /// 이 연결의 마지막 사건
    Closed { from: u64, why: Closed },
}

#[derive(Clone, Copy, Debug)]
pub struct Status {
    pub rtt: Duration,
    pub min_rtt: Duration,
    /// 지금까지 잃은 패킷의 비율, 0~1
    pub loss: f32,
    /// 혼잡 제어가 지금 허락하는 초당 바이트의 추정치
    pub send_rate: u64,
    pub pending_reliable: usize,
    pub pending_unreliable: usize,
    /// 줄에 있는 것이 모두 나가기까지 걸릴 시간의 추정치
    pub queue_time: Duration,
}

struct Out {
    /// 신뢰는 머리까지 포함한다
    data: Bytes,
    sent: usize,
    number: u32,
    reliable: bool,
    /// 비신뢰의 조각 크기. 첫 조각을 보낼 때 정한다.
    piece: usize,
    deadline: Option<Instant>,
}

struct LaneQueue {
    priority: u8,
    cost: u64,
    /// 이 레인이 쓴 몫. 같은 우선순위에서 가장 작은 레인이 다음 차례다.
    used: u64,
    last_number: u32,
    out: VecDeque<Out>,
}

#[derive(Default)]
struct Queue {
    lanes: Vec<LaneQueue>,
    /// 우선순위마다 마지막 차례였던 레인의 몫. 쉬던 레인은 여기서 다시 시작해 밀린 몫을 요구하지 않는다.
    clock: BTreeMap<u8, u64>,
    reliable: usize,
    unreliable: usize,
    bye: Option<(u32, String)>,
}

enum Piece {
    Stream(Bytes),
    Datagram(Bytes, usize),
}

impl Queue {
    fn new(lanes: &[Lane]) -> Self {
        let lane = |l: &Lane| LaneQueue {
            priority: l.priority,
            cost: (1 << 20) / l.weight as u64,
            used: 0,
            last_number: 0,
            out: VecDeque::new(),
        };
        Queue { lanes: lanes.iter().map(lane).collect(), ..Default::default() }
    }

    fn push(&mut self, lane: usize, data: Bytes, mode: Mode, now: Instant) {
        let reliable = mode == Mode::Reliable || data.len() > MAX_UNRELIABLE;
        let l = &mut self.lanes[lane];
        if l.out.is_empty() {
            l.used = l.used.max(self.clock.get(&l.priority).copied().unwrap_or(0));
        }
        l.last_number = l.last_number.wrapping_add(1);
        let number = l.last_number;
        let data = if reliable {
            let mut b = BytesMut::with_capacity(data.len() + 8);
            b.put_u32_le(data.len() as u32);
            b.put_u32_le(number);
            b.put_slice(&data);
            b.freeze()
        } else {
            data
        };
        *if reliable { &mut self.reliable } else { &mut self.unreliable } += data.len();
        let deadline = (mode == Mode::NoDelay && !reliable).then(|| now + NO_DELAY);
        l.out.push_back(Out { data, sent: 0, number, reliable, piece: 0, deadline });
    }

    /// 다음에 내보낼 조각. 줄에서 빼는 것은 `sent`가 한다.
    fn next(&mut self, now: Instant, max_datagram: usize) -> Option<(usize, Piece)> {
        for l in &mut self.lanes {
            while l.out.front().is_some_and(|m| m.sent == 0 && m.deadline.is_some_and(|d| d < now)) {
                self.unreliable -= l.out.pop_front().unwrap().data.len();
            }
        }
        let lanes = self.lanes.iter_mut().enumerate().filter(|(_, l)| !l.out.is_empty());
        let (i, l) = lanes.min_by_key(|(_, l)| (l.priority, l.used))?;
        let m = l.out.front_mut().unwrap();
        if m.reliable {
            return Some((i, Piece::Stream(m.data.slice(m.sent..m.data.len().min(m.sent + CHUNK)))));
        }
        if m.sent == 0 {
            m.piece = max_datagram.saturating_sub(PIECE_HEAD).max(MAX_UNRELIABLE / 200);
        }
        let end = m.data.len().min(m.sent + m.piece);
        let mut b = BytesMut::with_capacity(PIECE_HEAD + end - m.sent);
        b.put_u8(i as u8);
        b.put_u32_le(m.number);
        b.put_u8((m.sent / m.piece) as u8);
        b.put_u8(m.data.len().div_ceil(m.piece).max(1) as u8);
        b.put_slice(&m.data[m.sent..end]);
        Some((i, Piece::Datagram(b.freeze(), end - m.sent)))
    }

    fn sent(&mut self, lane: usize, n: usize) {
        let l = &mut self.lanes[lane];
        let m = l.out.front_mut().unwrap();
        m.sent += n;
        *if m.reliable { &mut self.reliable } else { &mut self.unreliable } -= n;
        self.clock.insert(l.priority, l.used);
        l.used += (n + OVERHEAD) as u64 * l.cost;
        if m.sent == m.data.len() {
            l.out.pop_front();
        }
    }

    /// 길의 한도가 줄어 조각이 더는 들어가지 않는 비신뢰 메시지를 버린다
    fn abandon(&mut self, lane: usize) {
        let m = self.lanes[lane].out.pop_front().unwrap();
        self.unreliable -= m.data.len() - m.sent;
    }
}

struct Inner {
    conn: Connection,
    queue: Mutex<Queue>,
    wake: Notify,
    send_buffer: usize,
    closed: OnceLock<Closed>,
    /// 우리 작별 인사를 상대가 다 받았다
    delivered: AtomicBool,
}

/// 메시지를 주고받는 연결. 버리면 바로 닫히고 아직 나가지 못한 것은 사라진다.
/// 양쪽 모두 이것으로 감싸야 한다.
pub struct Peer {
    inner: Arc<Inner>,
    inbox: tokio::sync::Mutex<Option<UnboundedReceiver<Event>>>,
}

impl Peer {
    /// 받은 것은 `recv`로 읽는다
    pub fn new(conn: Connection, config: &Config) -> Result<Peer, Error> {
        let (tx, rx) = unbounded_channel();
        let mut peer = Peer::grouped(conn, config, 0, tx)?;
        peer.inbox = Some(rx).into();
        Ok(peer)
    }

    /// 여러 연결에서 받은 것을 통로 하나로 모은다. `from`으로 어느 연결인지 가린다. `recv`는 쓰지 않는다.
    pub fn grouped(conn: Connection, config: &Config, from: u64, inbox: UnboundedSender<Event>) -> Result<Peer, Error> {
        if config.lanes.is_empty() || config.lanes.len() > MAX_LANES || config.lanes.iter().any(|l| l.weight == 0) {
            return Err(format!("레인은 1~{MAX_LANES}개, 가중치는 1 이상이어야 합니다").into());
        }
        let inner = Arc::new(Inner {
            conn,
            queue: Mutex::new(Queue::new(&config.lanes)),
            wake: Notify::new(),
            send_buffer: config.send_buffer,
            closed: OnceLock::new(),
            delivered: AtomicBool::new(false),
        });
        let room = Arc::new(Semaphore::new(config.recv_buffer.max(MAX_MESSAGE + OVERHEAD).min(u32::MAX as usize)));
        tokio::spawn(write(inner.clone()));
        tokio::spawn(read(inner.clone(), Inbox { from, room, tx: inbox }));
        Ok(Peer { inner, inbox: None.into() })
    }

    /// 줄에 넣고 바로 돌아온다. 번호를 돌려준다.
    pub fn send(&self, lane: u8, data: impl Into<Bytes>, mode: Mode) -> Result<u32, SendError> {
        let data = data.into();
        if data.len() > MAX_MESSAGE {
            return Err(SendError::TooLarge);
        }
        let mut q = self.inner.queue.lock().unwrap();
        if q.bye.is_some() || self.inner.conn.close_reason().is_some() {
            return Err(SendError::Closed);
        }
        let lane = lane as usize;
        if lane >= q.lanes.len() {
            return Err(SendError::NoSuchLane);
        }
        if q.reliable + q.unreliable + data.len() > self.inner.send_buffer {
            return Err(SendError::Full);
        }
        q.push(lane, data, mode, Instant::now());
        let number = q.lanes[lane].last_number;
        drop(q);
        self.inner.wake.notify_one();
        Ok(number)
    }

    /// 다음 메시지. 닫혔고 받아 둔 것도 다 읽었으면 None.
    pub async fn recv(&self) -> Option<Message> {
        match self.inbox.lock().await.as_mut()?.recv().await? {
            Event::Message(m) => Some(m),
            Event::Closed { .. } => None,
        }
    }

    pub fn status(&self) -> Status {
        let path = self.inner.conn.stats().path;
        let q = self.inner.queue.lock().unwrap();
        let rate = (path.cwnd as f64 / path.rtt.as_secs_f64().max(0.0001)) as u64;
        Status {
            rtt: path.rtt,
            min_rtt: path.min_rtt,
            loss: path.lost_packets as f32 / path.sent_packets.max(1) as f32,
            send_rate: rate,
            pending_reliable: q.reliable,
            pending_unreliable: q.unreliable,
            queue_time: Duration::from_secs_f64((q.reliable + q.unreliable) as f64 / rate.max(1) as f64),
        }
    }

    /// 닫혔으면 그 이유
    pub fn closed(&self) -> Option<Closed> {
        self.inner.closed.get().cloned()
    }

    /// 바로 닫는다. 아직 나가지 못한 것은 사라진다.
    pub fn close(&self, code: u32, reason: &str) {
        self.inner.conn.close(code.into(), reason.as_bytes());
    }

    /// 줄에 있는 신뢰 메시지를 모두 전한 뒤 닫는다. 시한 안에 상대가 다 받았으면 true.
    pub async fn finish(self, code: u32, reason: &str, limit: Duration) -> bool {
        self.inner.queue.lock().unwrap().bye.get_or_insert((code, reason.chars().take(60).collect()));
        self.inner.wake.notify_one();
        let _ = tokio::time::timeout(limit, self.inner.conn.closed()).await;
        self.close(code, reason);
        self.inner.delivered.load(Relaxed)
    }

    /// 아래에 있는 QUIC 연결
    pub fn connection(&self) -> &Connection {
        &self.inner.conn
    }
}

impl Drop for Peer {
    fn drop(&mut self) {
        self.close(0, "");
    }
}

async fn write(inner: Arc<Inner>) -> Option<()> {
    let conn = &inner.conn;
    let mut streams: Vec<Option<SendStream>> = Vec::new();
    streams.resize_with(inner.queue.lock().unwrap().lanes.len(), || None);
    loop {
        let max = conn.max_datagram_size().unwrap_or(0);
        let (next, bye) = {
            let mut q = inner.queue.lock().unwrap();
            (q.next(Instant::now(), max), q.bye.clone())
        };
        let Some((lane, piece)) = next else {
            if let Some((code, reason)) = bye {
                return goodbye(conn, streams, code, &reason).await;
            }
            tokio::select! {
                _ = inner.wake.notified() => continue,
                _ = conn.closed() => return None,
            }
        };
        // 기다리는 동안 더 급한 것이 들어오면 다시 고른다. 못 끝낸 write와 send_datagram_wait는 아무것도 보내지 않는다.
        match piece {
            Piece::Stream(data) => {
                // QUIC 안쪽에 많이 넘겨 두면 레인 순서를 바꿀 수 없으므로 회선이 받을 만큼만 넘긴다
                conn.set_send_window(conn.stats().path.cwnd + 16 * 1024);
                if streams[lane].is_none() {
                    let mut s = conn.open_uni().await.ok()?;
                    let priority = inner.queue.lock().unwrap().lanes[lane].priority;
                    s.set_priority(-(priority as i32)).ok()?;
                    s.write_all(&[lane as u8]).await.ok()?;
                    streams[lane] = Some(s);
                }
                tokio::select! {
                    biased;
                    n = streams[lane].as_mut().unwrap().write(&data) => inner.queue.lock().unwrap().sent(lane, n.ok()?),
                    _ = inner.wake.notified() => {}
                }
            }
            Piece::Datagram(data, n) => {
                tokio::select! {
                    biased;
                    r = conn.send_datagram_wait(data) => {
                        let mut q = inner.queue.lock().unwrap();
                        match r {
                            Ok(()) => q.sent(lane, n),
                            Err(SendDatagramError::ConnectionLost(_)) => return None,
                            Err(_) => q.abandon(lane),
                        }
                    }
                    _ = inner.wake.notified() => {}
                }
            }
        }
    }
}

async fn goodbye(conn: &Connection, streams: Vec<Option<SendStream>>, code: u32, reason: &str) -> Option<()> {
    let mut open: Vec<_> = streams.into_iter().flatten().collect();
    for s in &mut open {
        s.finish().ok()?;
    }
    let mut s = conn.open_uni().await.ok()?;
    let head = [&[BYE, open.len() as u8][..], &code.to_le_bytes(), reason.as_bytes()].concat();
    s.write_all(&head).await.ok()?;
    s.finish().ok()?;
    conn.closed().await;
    Some(())
}

struct Inbox {
    from: u64,
    room: Arc<Semaphore>,
    tx: UnboundedSender<Event>,
}

impl Inbox {
    fn put(&self, lane: u8, number: u32, reliable: bool, data: Bytes, room: OwnedSemaphorePermit) {
        // 받는 쪽이 사라졌으면 버린다
        let _ = self.tx.send(Event::Message(Message { from: self.from, lane, number, reliable, data, _room: room }));
    }
}

/// 끝난 스트림이 남긴 것
enum End {
    Lane,
    Bye { streams: u8, code: u32, reason: String },
    ByeAck,
    /// 규약 위반
    Broken,
    Lost,
}

async fn read(inner: Arc<Inner>, inbox: Inbox) {
    let conn = &inner.conn;
    let inbox = Arc::new(inbox);
    let mut readers = JoinSet::new();
    let (mut ended, mut bye) = (0, None);
    let mut pieces = Pieces::default();
    let mut leave_at = None;
    let error = loop {
        tokio::select! {
            s = conn.accept_uni() => match s {
                Ok(s) => drop(readers.spawn(read_stream(s, inbox.clone()))),
                Err(e) => break e,
            },
            d = conn.read_datagram() => match d {
                Ok(d) => if let Some((lane, number, data)) = pieces.add(d) {
                    if let Ok(room) = inbox.room.clone().try_acquire_many_owned((data.len() + OVERHEAD) as u32) {
                        inbox.put(lane, number, false, data, room);
                    }
                },
                Err(e) => break e,
            },
            Some(end) = readers.join_next() => {
                match end {
                    Ok(End::Lane) => ended += 1,
                    Ok(End::Bye { streams, code, reason }) => bye = Some((streams, code, reason)),
                    Ok(End::ByeAck) => {
                        inner.delivered.store(true, Relaxed);
                        conn.close(0u32.into(), b"");
                    }
                    Ok(End::Broken) | Err(_) => conn.close(VarInt::from_u64(BROKEN).unwrap(), b"broken message"),
                    Ok(End::Lost) => {}
                }
                if let Some((_, code, reason)) = bye.take_if(|b| b.0 == ended) {
                    let _ = inner.closed.set(Closed::ByPeer { code, reason });
                    if let Ok(mut s) = conn.open_uni().await {
                        let _ = s.write_all(&[BYE_ACK]).await;
                        let _ = s.finish();
                    }
                    // 답을 받은 상대가 닫는다. 그 종료 패킷이 유실되면 스스로 닫는다.
                    leave_at = Some(tokio::time::Instant::now() + Duration::from_secs(2));
                }
            }
            _ = tokio::time::sleep_until(leave_at.unwrap_or_else(tokio::time::Instant::now)), if leave_at.is_some() => {
                conn.close(0u32.into(), b"");
            }
        }
    };
    readers.shutdown().await;
    let why = inner.closed.get_or_init(|| match error {
        ConnectionError::ApplicationClosed(c) => match u32::try_from(c.error_code.into_inner()) {
            Ok(code) => Closed::ByPeer { code, reason: String::from_utf8_lossy(&c.reason).into() },
            Err(_) => Closed::Lost("상대가 우리 메시지를 읽지 못했습니다".into()),
        },
        ConnectionError::LocallyClosed => Closed::ByUs,
        e => Closed::Lost(e.to_string()),
    });
    let _ = inbox.tx.send(Event::Closed { from: inbox.from, why: why.clone() });
}

async fn read_stream(mut s: RecvStream, inbox: Arc<Inbox>) -> End {
    use quinn::ReadExactError::FinishedEarly;
    let mut lane = [0];
    if s.read_exact(&mut lane).await.is_err() {
        return End::Lost;
    }
    let lane = lane[0];
    if lane == BYE {
        return match s.read_to_end(512).await {
            Ok(b) if b.len() >= 5 => End::Bye {
                streams: b[0],
                code: u32::from_le_bytes(b[1..5].try_into().unwrap()),
                reason: String::from_utf8_lossy(&b[5..]).into(),
            },
            Ok(_) | Err(quinn::ReadToEndError::TooLong) => End::Broken,
            Err(_) => End::Lost,
        };
    }
    if lane == BYE_ACK {
        return End::ByeAck;
    }
    if lane as usize >= MAX_LANES {
        return End::Broken;
    }
    loop {
        let mut head = [0; 8];
        match s.read_exact(&mut head).await {
            Ok(()) => {}
            Err(FinishedEarly(0)) => return End::Lane,
            Err(FinishedEarly(_)) => return End::Broken,
            Err(_) => return End::Lost,
        }
        let len = u32::from_le_bytes(head[..4].try_into().unwrap()) as usize;
        if len > MAX_MESSAGE {
            return End::Broken;
        }
        // 앱이 읽지 않으면 여기서 멈추고, QUIC 흐름 제어가 상대까지 멈춘다
        let Ok(room) = inbox.room.clone().acquire_many_owned((len + OVERHEAD) as u32).await else { return End::Lost };
        let mut data = vec![0; len];
        match s.read_exact(&mut data).await {
            Ok(()) => inbox.put(lane, u32::from_le_bytes(head[4..].try_into().unwrap()), true, data.into(), room),
            Err(FinishedEarly(_)) => return End::Broken,
            Err(_) => return End::Lost,
        }
    }
}

/// 조각난 비신뢰 메시지 맞추기. 오래된 것부터 버려 메모리를 32개분으로 제한한다.
#[derive(Default)]
struct Pieces {
    parts: HashMap<(u8, u32), Vec<Option<Bytes>>>,
    order: VecDeque<(u8, u32)>,
}

impl Pieces {
    fn add(&mut self, d: Bytes) -> Option<(u8, u32, Bytes)> {
        if d.len() < PIECE_HEAD {
            return None;
        }
        let (lane, number) = (d[0], u32::from_le_bytes(d[1..5].try_into().unwrap()));
        let (i, count) = (d[5] as usize, d[6] as usize);
        if lane as usize >= MAX_LANES || i >= count {
            return None;
        }
        let body = d.slice(PIECE_HEAD..);
        if count == 1 {
            return Some((lane, number, body));
        }
        let key = (lane, number);
        if !self.parts.contains_key(&key) {
            if self.order.len() == 32 {
                self.parts.remove(&self.order.pop_front().unwrap());
            }
            self.parts.insert(key, vec![None; count]);
            self.order.push_back(key);
        }
        let parts = self.parts.get_mut(&key).unwrap();
        *parts.get_mut(i)? = Some(body);
        let size: usize = parts.iter().flatten().map(Bytes::len).sum();
        if size <= MAX_UNRELIABLE && parts.iter().any(Option::is_none) {
            return None;
        }
        let parts = self.parts.remove(&key).unwrap();
        self.order.retain(|k| *k != key);
        (size <= MAX_UNRELIABLE).then(|| (lane, number, parts.into_iter().flatten().collect::<Vec<_>>().concat().into()))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn drain(q: &mut Queue, bytes: usize) -> Vec<usize> {
        let mut got = vec![0; q.lanes.len()];
        while got.iter().sum::<usize>() < bytes {
            let Some((lane, piece)) = q.next(Instant::now(), 1200) else { break };
            let n = match piece {
                Piece::Stream(d) => d.len(),
                Piece::Datagram(_, n) => n,
            };
            q.sent(lane, n);
            got[lane] += n;
        }
        got
    }

    #[test]
    fn lanes_follow_priority_then_weight() {
        let lane = |priority, weight| Lane { priority, weight };
        let mut q = Queue::new(&[lane(1, 1), lane(1, 3), lane(0, 1)]);
        for l in 0..3 {
            for _ in 0..100 {
                q.push(l, vec![0; 10_000].into(), Mode::Reliable, Instant::now());
            }
        }
        let first = drain(&mut q, 1_000_800);
        assert_eq!(first, [0, 0, 1_000_800], "앞선 레인이 먼저 다 나간다");
        let then = drain(&mut q, 800_000);
        let ratio = then[1] as f32 / then[0] as f32;
        assert!((2.8..3.2).contains(&ratio), "{then:?}");
        // 쉬던 레인은 밀린 몫을 요구하지 않는다
        drain(&mut q, usize::MAX);
        for l in [0, 1] {
            q.push(l, vec![0; 400_000].into(), Mode::Reliable, Instant::now());
        }
        let ratio = drain(&mut q, 200_000);
        assert!((2.0..4.0).contains(&(ratio[1] as f32 / ratio[0] as f32)), "{ratio:?}");
        drain(&mut q, usize::MAX);
        assert_eq!((q.reliable, q.unreliable), (0, 0));
    }

    #[test]
    fn a_lane_that_worked_alone_is_not_starved_afterwards() {
        for order in [[0, 1], [1, 0]] {
            let mut q = Queue::new(&[Lane { priority: 5, weight: 1 }; 2]);
            q.push(0, vec![0; 500_000].into(), Mode::Reliable, Instant::now());
            drain(&mut q, usize::MAX);
            for l in order {
                q.push(l, vec![0; 400_000].into(), Mode::Reliable, Instant::now());
            }
            let got = drain(&mut q, 200_000);
            assert!(got[0].abs_diff(got[1]) < 20_000, "{order:?} {got:?}");
        }
    }

    #[test]
    fn late_no_delay_messages_are_dropped() {
        let mut q = Queue::new(&Config::default().lanes);
        let now = Instant::now();
        q.push(0, vec![1; 10].into(), Mode::NoDelay, now);
        q.push(0, vec![2; 10].into(), Mode::Unreliable, now);
        let Some((0, Piece::Datagram(d, 10))) = q.next(now + NO_DELAY * 2, 1200) else { panic!() };
        assert_eq!(d[PIECE_HEAD], 2);
        assert_eq!(q.unreliable, 10);
    }

    #[test]
    fn pieces_join_in_any_order_and_bad_ones_do_no_harm() {
        let mut q = Queue::new(&Config::default().lanes);
        let data: Vec<u8> = (0..MAX_UNRELIABLE).map(|i| i as u8).collect();
        q.push(0, data.clone().into(), Mode::Unreliable, Instant::now());
        let mut out = vec![];
        while let Some((l, Piece::Datagram(d, n))) = q.next(Instant::now(), 1200) {
            q.sent(l, n);
            out.push(d);
        }
        assert_eq!(out.len(), 14);
        out.reverse();
        let mut p = Pieces::default();
        let done: Vec<_> = out.into_iter().filter_map(|d| p.add(d)).collect();
        assert_eq!(done, [(0, 1, Bytes::from(data))]);
        assert!(p.parts.is_empty() && p.order.is_empty());

        for bad in [&[0u8; 3][..], &[0, 1, 0, 0, 0, 5, 5], &[0, 1, 0, 0, 0, 0, 0], &[200, 1, 0, 0, 0, 0, 1]] {
            assert_eq!(p.add(Bytes::copy_from_slice(bad)), None);
        }
        // 같은 번호에 조각 수가 다르게 온다
        assert_eq!(p.add(Bytes::from_static(&[0, 9, 0, 0, 0, 0, 2, 7])), None);
        assert_eq!(p.add(Bytes::from_static(&[0, 9, 0, 0, 0, 4, 5, 7])), None);
        for n in 0..1000u32 {
            p.add([&[0][..], &n.to_le_bytes(), &[0, 2, 1]].concat().into());
        }
        assert!(p.parts.len() <= 32 && p.order.len() <= 32);
    }

    #[test]
    fn empty_messages_go_out() {
        let mut q = Queue::new(&Config::default().lanes);
        q.push(0, Bytes::new(), Mode::Unreliable, Instant::now());
        let Some((0, Piece::Datagram(d, 0))) = q.next(Instant::now(), 1200) else { panic!() };
        q.sent(0, 0);
        assert!(q.next(Instant::now(), 1200).is_none());
        assert_eq!(Pieces::default().add(d), Some((0, 1, Bytes::new())));
    }
}
