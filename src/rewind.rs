//! 지연 보상(lag compensation)용 위치 이력. 틱마다 엔티티 상태를 기록해 두고,
//! 쏜 사람이 "그때 화면에서 본" 틱으로 되감아 판정한다. 그래야 핑이 있어도 조준한 대로 맞는다.
//!
//! 두 가지 실전 교훈을 타입으로 박아 둔다:
//! - **틱 번호는 u32다(float 아님).** float 틱은 30Hz에서 약 6일이면 정수 틱을 구분하지 못해
//!   되감기가 어긋난다. 전송·저장 모두 정수로 한다.
//! - **되감기 허용치를 쏜 사람의 RTT로 제한한다.** 너무 멀리 되감으면 시야에서 사라진 뒤에도
//!   맞는다. 상한(`max_ticks`)과 함께 가둔다.

use crate::interp::Lerp;
use std::collections::VecDeque;
use std::time::Duration;

/// `at`·`clamp_view`에 "지금"을 뜻하는 틱으로 넘긴다.
pub const NOW: u32 = u32::MAX;

/// 쏜 사람을 되감아도 되는 틱 수. ProjectH 공식: floor(RTT초·SimHz) + 2·스냅샷간격 + 2, [min(2, max), max]로 가둠.
/// 예) 30Hz, 스냅샷 2틱마다, 상한 12틱: RTT 20ms→6, 100ms→9, 200ms→12(상한). max_ticks가 0이면 0.
pub fn rewind_allowance(rtt: Duration, sim_hz: u32, snapshot_every_ticks: u32, max_ticks: u32) -> u32 {
    let ticks = (rtt.as_secs_f64() * sim_hz as f64) as i64 + 2 * snapshot_every_ticks as i64 + 2;
    ticks.clamp(2.min(max_ticks) as i64, max_ticks as i64) as u32
}

/// 한 엔티티의 틱별 상태 이력. 되감아 그 시점의 상태를 돌려준다.
pub struct History<T> {
    /// (틱, 상태). 틱 엄격히 오름차순, 최근 cap개.
    buf: VecDeque<(u32, T)>,
    cap: usize,
}

impl<T: Lerp + Clone> History<T> {
    /// cap은 되감을 수 있는 과거 틱 수(2 이상). 30Hz·0.4초면 12 정도.
    pub fn new(cap: usize) -> Self {
        History { buf: VecDeque::new(), cap: cap.max(2) }
    }

    /// 틱이 끝날 때 상태를 기록한다. 이미 기록한 틱 이하이면 버린다.
    pub fn record(&mut self, tick: u32, state: T) {
        if self.buf.back().is_some_and(|&(t, _)| tick <= t) {
            return;
        }
        self.buf.push_back((tick, state));
        while self.buf.len() > self.cap {
            self.buf.pop_front();
        }
    }

    pub fn latest(&self) -> Option<u32> {
        self.buf.back().map(|&(t, _)| t)
    }

    pub fn oldest(&self) -> Option<u32> {
        self.buf.front().map(|&(t, _)| t)
    }

    /// 요청한 view_tick을 [latest-allowance, latest]로 가둔다. `NOW`는 latest로 본다.
    /// 되감기 전에 이걸로 거른다. 비어 있으면 None.
    pub fn clamp_view(&self, view_tick: u32, allowance: u32) -> Option<u32> {
        let latest = self.latest()?;
        let v = if view_tick == NOW { latest } else { view_tick };
        Some(v.clamp(latest.saturating_sub(allowance), latest))
    }

    /// 되감은 상태. 기록된 틱 사이는 보간한다. 범위 밖이면 끝 값을 준다(외삽 없음).
    pub fn at(&self, view_tick: u32) -> Option<T> {
        let (&(first_t, ref first), &(last_t, ref last)) = (self.buf.front()?, self.buf.back()?);
        if view_tick <= first_t {
            return Some(first.clone());
        }
        if view_tick >= last_t {
            return Some(last.clone());
        }
        for (&(a_t, ref a), &(b_t, ref b)) in self.buf.iter().zip(self.buf.iter().skip(1)) {
            if a_t <= view_tick && view_tick < b_t {
                let t = (view_tick - a_t) as f32 / (b_t - a_t) as f32;
                return Some(a.lerp(b, t));
            }
        }
        Some(last.clone())
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// 접속·리스폰 때 이력을 비운다. 되감기가 시체 위치를 맞히지 못하게.
    pub fn clear(&mut self) {
        self.buf.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn allowance_matches_rtt_and_is_clamped() {
        let ms = Duration::from_millis;
        assert_eq!(rewind_allowance(ms(20), 30, 2, 12), 6);
        assert_eq!(rewind_allowance(ms(100), 30, 2, 12), 9);
        assert_eq!(rewind_allowance(ms(200), 30, 2, 12), 12);
        assert_eq!(rewind_allowance(ms(500), 30, 2, 12), 12, "상한을 넘지 않는다");
        assert_eq!(rewind_allowance(ms(0), 30, 2, 12), 6, "하한 아래로 안 간다");
        assert_eq!(rewind_allowance(ms(100), 30, 2, 0), 0, "상한 0은 그대로 0");
        assert_eq!(rewind_allowance(ms(100), 30, 2, 1), 1, "상한 1은 그대로 1");
    }

    #[test]
    fn rewinds_to_a_recorded_tick_and_interpolates_gaps() {
        let mut h = History::new(12);
        h.record(100, [0.0f32, 0.0]);
        h.record(101, [10.0, 0.0]);
        h.record(103, [30.0, 0.0]); // 102틱은 빠짐
        assert_eq!(h.at(101), Some([10.0, 0.0]), "기록된 틱은 그대로");
        assert_eq!(h.at(102), Some([20.0, 0.0]), "빠진 틱은 보간");
    }

    #[test]
    fn clamp_view_bounds_the_rewind_window() {
        let mut h = History::new(12);
        for t in 100..=110 {
            h.record(t, t as f32);
        }
        assert_eq!(h.clamp_view(NOW, 6), Some(110), "NOW는 최신");
        assert_eq!(h.clamp_view(103, 6), Some(104), "너무 먼 과거는 latest-allowance로");
        assert_eq!(h.clamp_view(200, 6), Some(110), "미래는 latest로");
        assert_eq!(h.clamp_view(108, 6), Some(108), "범위 안은 그대로");
    }

    #[test]
    fn out_of_range_holds_the_ends_no_extrapolation() {
        let mut h = History::new(12);
        h.record(100, 5.0f32);
        h.record(110, 15.0);
        assert_eq!(h.at(90), Some(5.0));
        assert_eq!(h.at(999), Some(15.0));
    }

    #[test]
    fn capacity_is_bounded_and_order_enforced() {
        let mut h = History::new(4);
        for t in 0..100 {
            h.record(t, t as f32);
        }
        assert_eq!(h.len(), 4);
        assert_eq!(h.oldest(), Some(96));
        h.record(50, 999.0); // 과거 틱 — 무시
        assert_eq!(h.latest(), Some(99));
    }
}
