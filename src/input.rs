//! 입력 전달의 손실 대비와 치트 방지. 비신뢰(UDP)로 입력을 보내므로 한둘은 잃는다.
//!
//! - 보내는 쪽(`InputWindow`): 패킷마다 **최근 K개 입력**을 함께 실어 한둘 잃어도 메운다(중복 전송).
//! - 받는 쪽(`InputBuffer`): 번호(seq)로 중복을 거르고, **틱마다 하나씩** 꺼내 쓴다.
//!   너무 먼 미래 번호는 거부해(speed-hack·시계 드리프트) 공격자가 앞질러 밀어 넣지 못하게 한다.
//!   가득 차면 가장 오래된 것을 버려 막히지 않는다.

use std::collections::{BTreeMap, VecDeque};

/// 보내는 쪽. 입력마다 번호를 매기고 최근 K개를 들고 있는다.
pub struct InputWindow<I> {
    buf: VecDeque<(u32, I)>,
    seq: u32,
    k: usize,
}

impl<I: Clone> InputWindow<I> {
    /// k는 한 패킷에 함께 실을 최근 입력 수(ProjectH는 3).
    pub fn new(k: usize) -> Self {
        InputWindow { buf: VecDeque::new(), seq: 0, k: k.max(1) }
    }

    /// 새 입력. 번호를 돌려준다.
    pub fn push(&mut self, input: I) -> u32 {
        self.seq += 1;
        self.buf.push_back((self.seq, input));
        while self.buf.len() > self.k {
            self.buf.pop_front();
        }
        self.seq
    }

    /// 지금 패킷에 실을 최근 입력들(오래된 것부터). 각 항목은 (번호, 입력).
    pub fn recent(&self) -> impl Iterator<Item = &(u32, I)> {
        self.buf.iter()
    }

    pub fn seq(&self) -> u32 {
        self.seq
    }
}

/// 받는 쪽. 번호 순서대로 들고, 틱마다 하나씩 꺼낸다.
pub struct InputBuffer<I> {
    /// 아직 안 꺼낸 것. 번호 > consumed.
    pending: BTreeMap<u32, I>,
    /// 마지막으로 꺼낸 번호(0이면 아직 없음).
    consumed: u32,
    cap: usize,
    max_ahead: u32,
    /// 빠진 번호를 기다릴 최대 틱 수. 넘기면 가장 이른 대기 입력으로 건너뛰어 영구 교착을 막는다.
    max_wait: u32,
    waited: u32,
    /// 첫 입력이 들어온 뒤 서버가 진행한 틱 수.
    /// 누적된 갭 대기나 일시 단절로 `consumed`가 서버 시계보다 뒤처져도 정상 클라이언트의
    /// 입력이 영구 거부되지 않게 하면서, 서버 시계+max_ahead를 넘는 스피드핵은 차단한다.
    server_ticks: u32,
    started: bool,
}

impl<I> InputBuffer<I> {
    /// cap은 쌓아 둘 최대 입력 수, max_ahead는 consumed보다 얼마나 앞선 번호까지 받아줄지(치트 방지).
    /// 기본 대기 틱(`max_wait`)은 2다. `with_max_wait`로 바꿀 수 있다.
    pub fn new(cap: usize, max_ahead: u32) -> Self {
        InputBuffer {
            pending: BTreeMap::new(),
            consumed: 0,
            cap: cap.max(1),
            max_ahead: max_ahead.max(1),
            max_wait: 2,
            waited: 0,
            server_ticks: 0,
            started: false,
        }
    }

    /// 다음 번호가 빠졌을 때 중복 재전송을 기다릴 틱 수. 0이면 기다리지 않고 바로 건너뛴다.
    pub fn with_max_wait(mut self, ticks: u32) -> Self {
        self.max_wait = ticks;
        self
    }

    /// 받은 입력 하나(번호, 입력). 새로 받아들였으면 true.
    /// 이미 지난 번호, 이미 대기 중인 중복 번호, 또는 허용 미래 폭(max(consumed, server_ticks) + max_ahead)을 넘는 번호는 false.
    pub fn offer(&mut self, seq: u32, input: I) -> bool {
        let ceiling = self.consumed.max(self.server_ticks).saturating_add(self.max_ahead);
        if seq <= self.consumed || seq > ceiling {
            return false;
        }
        if self.pending.contains_key(&seq) {
            return false;
        }
        self.started = true;
        self.pending.insert(seq, input);
        // 가득 차면 가장 오래된 것을 버리고 그 번호까지 건너뛴다(막힘 방지)
        while self.pending.len() > self.cap {
            let (oldest, _) = self.pending.pop_first().unwrap();
            self.consumed = self.consumed.max(oldest);
            self.waited = 0;
        }
        true
    }

    /// 다음 번호(consumed+1)가 있으면 꺼내 쓴다(틱당 한 번).
    /// 빠진 번호가 `max_wait`틱을 넘어 오지 않으면 가장 이른 대기 입력으로 건너뛴다.
    /// 대기 입력이 없거나 아직 기다리는 중이면 None — 쓰는 쪽은 직전 입력을 재사용한다.
    pub fn take(&mut self) -> Option<I> {
        if self.started {
            self.server_ticks = self.server_ticks.saturating_add(1);
        }
        let next = self.consumed.checked_add(1)?;
        if let Some(v) = self.pending.remove(&next) {
            self.consumed = next;
            self.waited = 0;
            return Some(v);
        }
        if self.pending.is_empty() {
            self.waited = 0;
            return None;
        }
        if self.waited < self.max_wait {
            self.waited += 1;
            return None;
        }
        let (seq, v) = self.pending.pop_first()?;
        self.consumed = seq;
        self.waited = 0;
        Some(v)
    }

    /// 부활·재접속 시 대기 입력과 번호를 초기화한다.
    pub fn reset(&mut self) {
        self.pending.clear();
        self.consumed = 0;
        self.waited = 0;
        self.server_ticks = 0;
        self.started = false;
    }

    /// 아직 안 꺼낸 입력 수(밀림 깊이 — R2 지표).
    pub fn backlog(&self) -> usize {
        self.pending.len()
    }

    pub fn consumed(&self) -> u32 {
        self.consumed
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn window_keeps_last_k_with_increasing_seq() {
        let mut w = InputWindow::new(3);
        for n in 1..=5 {
            assert_eq!(w.push(n * 10), n);
        }
        let recent: Vec<_> = w.recent().cloned().collect();
        assert_eq!(recent, [(3, 30), (4, 40), (5, 50)], "최근 3개, 오래된 것부터");
    }

    #[test]
    fn buffer_takes_in_order_one_at_a_time() {
        let mut b = InputBuffer::new(8, 10);
        assert!(b.offer(1, 'a'));
        assert!(b.offer(2, 'b'));
        assert_eq!(b.take(), Some('a'));
        assert_eq!(b.take(), Some('b'));
        assert_eq!(b.take(), None, "다음이 아직 없으면 None");
    }

    #[test]
    fn duplicates_and_stale_are_rejected() {
        let mut b = InputBuffer::new(8, 10);
        b.offer(1, 'a');
        b.take(); // consumed=1
        assert!(!b.offer(1, 'x'), "이미 지난 번호");
        assert!(b.offer(2, 'b'));
        assert!(!b.offer(2, 'x'), "이미 대기 중인 중복 번호는 덮어쓰지 않고 거부");
        assert_eq!(b.backlog(), 1);
        assert_eq!(b.take(), Some('b'));
    }

    #[test]
    fn far_future_seq_is_refused() {
        let mut b = InputBuffer::new(8, 10);
        assert!(!b.offer(11, 'z'), "consumed(0)+max_ahead(10)=10 초과는 거부");
        assert!(b.offer(10, 'y'));
    }

    #[test]
    fn redundant_resend_fills_a_gap() {
        // 1을 잃고 2,3을 받았다가, 다음 패킷의 중복분으로 1이 늦게 도착
        let mut b = InputBuffer::new(8, 10);
        b.offer(2, 'b');
        b.offer(3, 'c');
        assert_eq!(b.take(), None, "1이 없어 막힘 → 직전 입력 재사용");
        assert!(b.offer(1, 'a'), "중복 전송으로 1 도착");
        assert_eq!(b.take(), Some('a'));
        assert_eq!(b.take(), Some('b'));
        assert_eq!(b.take(), Some('c'));
    }

    #[test]
    fn permanent_gap_skips_after_max_wait_even_when_max_ahead_equals_cap() {
        // cap=8, max_ahead=8에서 1번이 영구 유실되어도 교착되지 않고 max_wait 뒤 2번으로 건너뛴다
        let mut b = InputBuffer::new(8, 8);
        for seq in 2..=8 {
            assert!(b.offer(seq, seq));
        }
        assert!(!b.offer(9, 9), "consumed(0)+max_ahead(8) 초과");
        assert_eq!(b.take(), None, "대기 1틱");
        assert_eq!(b.take(), None, "대기 2틱");
        assert_eq!(b.take(), Some(2), "max_wait 초과 → 빠진 1을 건너뛰고 2 소비");
        assert_eq!(b.consumed(), 2);
        assert!(b.offer(9, 9), "건너뛴 뒤 새 입력이 다시 들어온다");
        assert_eq!(b.take(), Some(3));
    }

    #[test]
    fn zero_max_wait_skips_immediately_and_reset_clears_state() {
        let mut b = InputBuffer::new(8, 8).with_max_wait(0);
        assert!(b.offer(3, 'c'));
        assert_eq!(b.take(), Some('c'));
        assert_eq!(b.consumed(), 3);
        b.reset();
        assert_eq!(b.consumed(), 0);
        assert_eq!(b.backlog(), 0);
        assert!(b.offer(1, 'a'));
        assert_eq!(b.take(), Some('a'));
    }

    #[test]
    fn dropout_longer_than_max_ahead_recovers_after_starved_ticks() {
        let mut b = InputBuffer::new(8, 8);
        assert!(b.offer(1, 1));
        assert_eq!(b.take(), Some(1));
        // 15틱 동안 패킷이 통째로 유실(max_ahead=8보다 긴 일시 단절)
        for _ in 0..15 {
            assert_eq!(b.take(), None);
        }
        // 단절 직후 도착한 최신 입력(seq 16)이 영구 거부되지 않고 max_wait 뒤 복구되어야 한다
        assert!(b.offer(16, 16));
        assert_eq!(b.take(), None);
        assert_eq!(b.take(), None);
        assert_eq!(b.take(), Some(16));
        assert_eq!(b.consumed(), 16);
        // 복구된 뒤에도 서버 시계(19)+max_ahead(8)=27을 넘는 스피드핵 번호는 거부된다
        assert!(!b.offer(28, 28));
    }

    #[test]
    fn overflow_drops_oldest_and_skips() {
        let mut b = InputBuffer::new(3, 100);
        for seq in [5, 6, 7, 8] {
            b.offer(seq, seq);
        }
        assert_eq!(b.backlog(), 3, "cap만큼만");
        // 가장 오래된 5가 버려지고 consumed가 5로 당겨짐 → 다음은 6
        assert_eq!(b.take(), Some(6));
    }
}
