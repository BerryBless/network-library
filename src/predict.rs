//! 클라이언트 예측과 보정(reconciliation). 입력만 보내는 클라이언트가, 서버 응답을 기다리지 않고
//! 자기 움직임을 미리 돌려 즉각 반응하게 한다. 서버 스냅샷이 오면 그 시점의 예측과 비교해,
//! 어긋났으면 서버 상태로 되돌리고 **ack 이후의 입력만 다시 적용**한다.
//!
//! 게임 규칙은 전혀 모른다. 상태 `S`와 입력 `I`는 쓰는 쪽 타입이고, 한 틱을 전진시키는
//! `step(state, input) -> state`도 쓰는 쪽이 준다(서버와 **같은** 함수여야 예측이 맞는다).
//! 결정론을 강요하지 않는다 — 서버 권위 + 허용오차 보정 방식이다.

use std::collections::VecDeque;

/// 보정 결과. 화면 보정(오차를 렌더 오프셋으로 녹이기, 큰 오차는 즉시 스냅)은 쓰는 쪽 몫이라
/// 여기서는 어긋났는지와 다시 적용한 입력 수만 알려 준다.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Reconcile {
    /// 예측이 서버와 맞았다. 바꾸지 않았다.
    Matched,
    /// 어긋나 서버 상태로 되돌리고 입력을 다시 적용했다.
    Corrected { replayed: usize },
    /// 이미 처리한 번호보다 오래된 서버 응답이라 무시했다.
    Stale,
}

pub struct Predictor<S, I> {
    seq: u32,
    /// 마지막으로 반영한 서버 ack 번호. 이보다 작은 번호는 순서 뒤바뀐 옛 응답이다.
    last_ack: u32,
    /// `last_ack` 시점의 기준 상태. 같은 ack가 반복될 때 비교 기준으로 쓴다.
    acked_state: S,
    /// (seq, 입력, 그 입력을 적용한 뒤의 상태). seq 오름차순.
    history: VecDeque<(u32, I, S)>,
    cap: usize,
    state: S,
}

impl<S: Clone, I: Clone> Predictor<S, I> {
    /// initial은 시작 상태, cap은 보정에 대비해 들고 있을 입력 수(ProjectH는 64).
    pub fn new(initial: S, cap: usize) -> Self {
        Predictor {
            seq: 0,
            last_ack: 0,
            acked_state: initial.clone(),
            history: VecDeque::new(),
            cap: cap.max(1),
            state: initial,
        }
    }

    /// 지금 예측 상태.
    pub fn state(&self) -> &S {
        &self.state
    }

    /// 마지막으로 매긴 입력 번호.
    pub fn seq(&self) -> u32 {
        self.seq
    }

    /// 마지막으로 반영한 서버 ack 번호.
    pub fn last_ack(&self) -> u32 {
        self.last_ack
    }

    /// 부활·순간이동 시 예측 이력을 비우고 기준 상태를 새로 잡는다.
    /// 이전 입력의 늦은 ack는 `Stale`로 걸러진다.
    pub fn reset(&mut self, state: S) {
        self.history.clear();
        self.last_ack = self.seq;
        self.acked_state = state.clone();
        self.state = state;
    }

    /// 입력 하나를 예측 적용한다. 새 seq를 돌려준다(이 seq를 입력 패킷에 실어 보낸다).
    pub fn predict<F: Fn(&S, &I) -> S>(&mut self, input: I, step: F) -> u32 {
        self.seq += 1;
        self.state = step(&self.state, &input);
        self.history.push_back((self.seq, input, self.state.clone()));
        while self.history.len() > self.cap {
            self.history.pop_front();
        }
        self.seq
    }

    /// 서버 스냅샷으로 보정한다.
    /// - `ack_seq`: 서버가 마지막으로 처리한 내 입력 번호(스냅샷에 실려 온다).
    /// - `server`: 그 시점의 서버가 말하는 내 상태.
    /// - `step`: 예측에 쓴 것과 같은 전진 함수.
    /// - `mismatch(예측, 서버)`: 되돌릴 만큼 다른가(허용오차 판단). 다르면 true.
    ///
    /// 이미 처리한 것보다 과거 ack는 `Stale`로 무시한다. 같은 ack가 반복되면 기준 상태(`acked_state`)와
    /// 비교해 같으면 유지하고, 외부 요인(밀쳐짐 등)으로 달라졌을 때만 되돌린다.
    pub fn reconcile<F, M>(&mut self, ack_seq: u32, server: S, step: F, mismatch: M) -> Reconcile
    where
        F: Fn(&S, &I) -> S,
        M: Fn(&S, &S) -> bool,
    {
        if ack_seq < self.last_ack {
            return Reconcile::Stale;
        }
        let predicted_at_ack = if ack_seq == self.last_ack {
            Some(self.acked_state.clone())
        } else {
            let mut found = None;
            while self.history.front().is_some_and(|(s, _, _)| *s <= ack_seq) {
                let (s, _, st) = self.history.pop_front().unwrap();
                if s == ack_seq {
                    found = Some(st);
                }
            }
            self.last_ack = ack_seq;
            found
        };
        let need_reset = match &predicted_at_ack {
            Some(predicted) => mismatch(predicted, &server),
            None => true, // ack를 이력에서 못 찾음 → 서버를 믿는다
        };
        if !need_reset {
            if let Some(predicted) = predicted_at_ack {
                self.acked_state = predicted;
            }
            return Reconcile::Matched;
        }
        // 서버 상태로 되돌리고 ack 이후 입력을 제자리(할당 없음)에서 다시 적용한다
        self.acked_state = server.clone();
        self.state = server;
        for (_, input, saved_state) in &mut self.history {
            self.state = step(&self.state, input);
            *saved_state = self.state.clone();
        }
        Reconcile::Corrected { replayed: self.history.len() }
    }

    /// 아직 서버가 반영하지 않아 남아 있는 입력 수(보정 때 다시 적용될 것들).
    pub fn pending(&self) -> usize {
        self.history.len()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    // 1차원 등속 이동: 상태=위치, 입력=이동량.
    fn step(s: &f32, i: &f32) -> f32 {
        s + i
    }
    fn differ(a: &f32, b: &f32) -> bool {
        (a - b).abs() > 0.01
    }

    #[test]
    fn predicts_immediately() {
        let mut p = Predictor::new(0.0f32, 64);
        assert_eq!(p.predict(1.0, step), 1);
        assert_eq!(p.predict(2.0, step), 2);
        assert_eq!(*p.state(), 3.0, "서버를 기다리지 않고 바로 반영");
        assert_eq!(p.pending(), 2);
    }

    #[test]
    fn matched_server_leaves_state_and_prunes_acked() {
        let mut p = Predictor::new(0.0f32, 64);
        p.predict(1.0, step); // seq1 → 1.0
        p.predict(1.0, step); // seq2 → 2.0
        // 서버가 seq1까지 처리했고 결과 1.0 — 예측과 같다
        assert_eq!(p.reconcile(1, 1.0, step, differ), Reconcile::Matched);
        assert_eq!(*p.state(), 2.0, "맞으면 예측 유지");
        assert_eq!(p.pending(), 1, "ack된 입력은 버린다");
    }

    #[test]
    fn mismatch_resets_and_replays_inputs_after_ack() {
        let mut p = Predictor::new(0.0f32, 64);
        p.predict(1.0, step); // seq1 → 예측 1.0
        p.predict(1.0, step); // seq2 → 예측 2.0
        // 서버: seq1 처리했는데 결과가 5.0 (예측 1.0과 다름 — 밀쳐짐 등)
        let r = p.reconcile(1, 5.0, step, differ);
        assert_eq!(r, Reconcile::Corrected { replayed: 1 }, "seq2만 다시 적용");
        assert_eq!(*p.state(), 6.0, "서버 5.0 + 남은 입력 1.0");
    }

    #[test]
    fn unknown_ack_trusts_server() {
        let mut p = Predictor::new(0.0f32, 2); // 작은 링
        for _ in 0..10 {
            p.predict(1.0, step); // seq1..10, 링에는 최근 2개(seq9,10)만
        }
        // 서버가 seq5까지 처리(이미 링에서 밀려남) → 서버를 믿는다
        let r = p.reconcile(5, 100.0, step, differ);
        assert!(matches!(r, Reconcile::Corrected { .. }));
        // seq5 이후 링에 남은 것(seq9,10 둘)을 다시 적용
        assert_eq!(*p.state(), 102.0);
    }

    #[test]
    fn nothing_sent_yet() {
        let mut p = Predictor::new(7.0f32, 64);
        // 아직 입력 없음. 서버와 같으면 Matched, 다르면 보정.
        assert_eq!(p.reconcile(0, 7.0, step, differ), Reconcile::Matched);
        assert_eq!(*p.state(), 7.0);
        assert_eq!(p.reconcile(0, 9.0, step, differ), Reconcile::Corrected { replayed: 0 });
        assert_eq!(*p.state(), 9.0);
    }

    #[test]
    fn repeated_same_ack_matches_when_unchanged_and_corrects_on_external_change() {
        let mut p = Predictor::new(0.0f32, 64);
        p.predict(1.0, step); // seq1 → 1.0
        assert_eq!(p.reconcile(1, 1.0, step, differ), Reconcile::Matched);
        // 입력 없이 같은 ack=1 스냅샷이 반복 도착해도 불필요하게 보정하지 않는다
        assert_eq!(p.reconcile(1, 1.0, step, differ), Reconcile::Matched);
        assert_eq!(*p.state(), 1.0);
        // 같은 ack=1이지만 서버에서 외부 힘(밀쳐짐)으로 상태가 바뀌었으면 보정한다
        assert_eq!(p.reconcile(1, 4.0, step, differ), Reconcile::Corrected { replayed: 0 });
        assert_eq!(*p.state(), 4.0);
    }

    #[test]
    fn stale_older_ack_is_ignored_without_rollback() {
        let mut p = Predictor::new(0.0f32, 64);
        for _ in 0..5 {
            p.predict(1.0, step); // seq1..5 → 5.0
        }
        assert_eq!(p.reconcile(4, 4.0, step, differ), Reconcile::Matched);
        // 순서가 뒤바뀌어 옛 스냅샷(ack=2)이 늦게 도착해도 되감지 않는다
        assert_eq!(p.reconcile(2, 2.0, step, differ), Reconcile::Stale);
        assert_eq!(*p.state(), 5.0);
        assert_eq!(p.pending(), 1);
    }

    #[test]
    fn reset_clears_history_and_marks_prior_acks_stale() {
        let mut p = Predictor::new(0.0f32, 64);
        p.predict(1.0, step); // seq1
        p.predict(1.0, step); // seq2
        p.reset(50.0);
        assert_eq!(*p.state(), 50.0);
        assert_eq!(p.pending(), 0);
        assert_eq!(p.reconcile(1, 1.0, step, differ), Reconcile::Stale);
        assert_eq!(*p.state(), 50.0);
    }
}
