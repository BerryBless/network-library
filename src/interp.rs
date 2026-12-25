//! 원격 엔티티 보간. 서버가 띄엄띄엄(예: 15Hz) 보내는 상태를, 몇 틱 과거 시점으로
//! 렌더해 매 프레임 부드럽게 잇는다.
//!
//! 규칙(실전 넷코드의 관행):
//! - **외삽하지 않는다.** 렌더 시점이 가장 새 샘플보다 미래면 그 샘플을 그대로 쓴다(hold last).
//!   추측해서 앞질러 그리면 틀렸을 때 튄다.
//! - 렌더 시점이 가장 오래된 샘플보다 과거면 그 샘플을 쓴다.
//! - 샘플은 시각 오름차순으로만 들어간다. 늦게 도착한 옛 샘플은 버린다.
//! - 최근 몇 개만 들고 메모리를 묶는다.
//!
//! 쓰는 쪽은 "서버 시계보다 delay만큼 과거"를 렌더 시점으로 준다. 보통 delay는
//! 스냅샷 간격의 2배(예: 15Hz면 약 133ms)다. 한두 패킷을 잃어도 그 사이를 보간이 메운다.

use std::collections::VecDeque;

/// 두 값 사이를 t(0~1)로 선형 보간한다. 엔티티 상태 타입이 이것을 구현하면 보간 대상이 된다.
pub trait Lerp {
    fn lerp(&self, other: &Self, t: f32) -> Self;
}

impl Lerp for f32 {
    fn lerp(&self, other: &Self, t: f32) -> Self {
        self + (other - self) * t
    }
}

/// 좌표 같은 고정 길이 배열. [f32; 2], [f32; 3] 모두 된다.
impl<const N: usize> Lerp for [f32; N] {
    fn lerp(&self, other: &Self, t: f32) -> Self {
        std::array::from_fn(|i| self[i] + (other[i] - self[i]) * t)
    }
}

/// 각도(라디안) 보간. 짧은 쪽 호로 돈다(350°→10°는 0°를 지나 +20°, -340°가 아니다).
/// 서버가 보내는 yaw를 이 타입에 담아 보간하면 경계에서 핑그르르 돌지 않는다.
#[derive(Clone, Copy, Debug, PartialEq)]
pub struct Radians(pub f32);

impl Lerp for Radians {
    fn lerp(&self, other: &Self, t: f32) -> Self {
        let tau = std::f32::consts::TAU;
        let mut d = (other.0 - self.0) % tau;
        if d > tau / 2.0 {
            d -= tau;
        } else if d < -tau / 2.0 {
            d += tau;
        }
        Radians(self.0 + d * t)
    }
}

/// 한 원격 엔티티의 최근 상태 표본을 들고, 임의 시점의 값을 보간해 준다.
pub struct Interpolator<T> {
    /// (시각, 값). 시각은 엄격히 오름차순.
    buf: VecDeque<(f64, T)>,
    cap: usize,
}

impl<T: Lerp + Clone> Interpolator<T> {
    /// cap은 들고 있을 표본 수(2 이상). 보통 8이면 넉넉하다.
    pub fn new(cap: usize) -> Self {
        Interpolator { buf: VecDeque::new(), cap: cap.max(2) }
    }

    /// 새 표본. time은 이 표본이 찍힌 시각(서버 틱이든 초든 한 가지로 일관되게).
    /// 유한하지 않거나 가장 최근 표본보다 이르거나 같은 시각은 버린다(순서 뒤바뀐 패킷).
    pub fn push(&mut self, time: f64, value: T) {
        if !time.is_finite() || self.buf.back().is_some_and(|&(t, _)| time <= t) {
            return;
        }
        self.buf.push_back((time, value));
        while self.buf.len() > self.cap {
            self.buf.pop_front();
        }
    }

    /// render_time 시점의 보간값. 비어 있거나 시각이 유한하지 않으면 None.
    /// 최신보다 미래면 최신을, 가장 오래된 것보다 과거면 그것을 돌려준다(외삽 없음).
    pub fn at(&self, render_time: f64) -> Option<T> {
        if !render_time.is_finite() {
            return None;
        }
        let (&(first_t, ref first), &(last_t, ref last)) = (self.buf.front()?, self.buf.back()?);
        if render_time <= first_t {
            return Some(first.clone());
        }
        if render_time >= last_t {
            return Some(last.clone());
        }
        // render_time을 사이에 둔 두 표본을 찾는다. 표본 수가 적어 선형 탐색으로 충분하다.
        let pairs = self.buf.iter().zip(self.buf.iter().skip(1));
        for (&(a_t, ref a), &(b_t, ref b)) in pairs {
            if a_t <= render_time && render_time < b_t {
                let t = ((render_time - a_t) / (b_t - a_t)) as f32;
                return Some(a.lerp(b, t));
            }
        }
        Some(last.clone())
    }

    /// 가장 최근 표본의 시각. render_time을 "latest - delay"로 잡을 때 쓴다.
    pub fn latest(&self) -> Option<f64> {
        self.buf.back().map(|&(t, _)| t)
    }

    pub fn oldest(&self) -> Option<f64> {
        self.buf.front().map(|&(t, _)| t)
    }

    pub fn len(&self) -> usize {
        self.buf.len()
    }

    pub fn is_empty(&self) -> bool {
        self.buf.is_empty()
    }

    /// 순간이동·리스폰 때 과거를 지워 시체가 미끄러지지 않게 한다.
    pub fn clear(&mut self) {
        self.buf.clear();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn linear_between_samples() {
        let mut i = Interpolator::new(8);
        i.push(0.0, 0.0f32);
        i.push(1.0, 10.0);
        assert_eq!(i.at(0.5), Some(5.0));
        assert_eq!(i.at(0.25), Some(2.5));
        assert_eq!(i.at(0.0), Some(0.0));
        assert_eq!(i.at(1.0), Some(10.0));
    }

    #[test]
    fn holds_last_and_clamps_first_no_extrapolation() {
        let mut i = Interpolator::new(8);
        i.push(1.0, 100.0f32);
        i.push(2.0, 200.0);
        assert_eq!(i.at(5.0), Some(200.0), "최신보다 미래면 최신을 유지(외삽 금지)");
        assert_eq!(i.at(-3.0), Some(100.0), "가장 오래된 것보다 과거면 그것");
        assert_eq!(Interpolator::<f32>::new(8).at(0.0), None, "비면 None");
    }

    #[test]
    fn vectors_interpolate_per_axis() {
        let mut i = Interpolator::new(8);
        i.push(0.0, [0.0f32, 0.0, 0.0]);
        i.push(2.0, [10.0, -20.0, 4.0]);
        assert_eq!(i.at(1.0), Some([5.0, -10.0, 2.0]));
    }

    #[test]
    fn out_of_order_samples_are_dropped() {
        let mut i = Interpolator::new(8);
        i.push(2.0, 20.0f32);
        i.push(1.0, 10.0); // 늦게 온 옛 표본
        i.push(2.0, 99.0); // 같은 시각
        assert_eq!(i.len(), 1);
        assert_eq!(i.at(2.0), Some(20.0));
    }

    #[test]
    fn capacity_is_bounded() {
        let mut i = Interpolator::new(3);
        for n in 0..100 {
            i.push(n as f64, n as f32);
        }
        assert_eq!(i.len(), 3);
        assert_eq!(i.oldest(), Some(97.0));
        assert_eq!(i.latest(), Some(99.0));
    }

    #[test]
    fn radians_take_the_short_way_around() {
        let a = Radians(350_f32.to_radians());
        let b = Radians(10_f32.to_radians());
        let mid = a.lerp(&b, 0.5).0.to_degrees().rem_euclid(360.0);
        assert!((mid - 0.0).abs() < 0.01 || (mid - 360.0).abs() < 0.01, "0°를 지나야 한다, got {mid}");
    }

    #[test]
    fn radians_in_the_interpolator() {
        let mut i = Interpolator::new(8);
        i.push(0.0, Radians(350_f32.to_radians()));
        i.push(1.0, Radians(10_f32.to_radians()));
        let mid = i.at(0.5).unwrap().0.to_degrees().rem_euclid(360.0);
        assert!(mid < 1.0 || mid > 359.0, "경계를 짧게 넘어야 한다, got {mid}");
    }

    #[test]
    fn non_finite_times_are_ignored() {
        let mut i = Interpolator::new(8);
        i.push(f64::NAN, 1.0f32);
        i.push(f64::INFINITY, 2.0);
        i.push(f64::NEG_INFINITY, 3.0);
        assert!(i.is_empty());
        i.push(1.0, 10.0);
        i.push(f64::NAN, 99.0);
        assert_eq!(i.len(), 1);
        assert_eq!(i.at(f64::NAN), None);
        assert_eq!(i.at(f64::INFINITY), None);
        assert_eq!(i.at(1.0), Some(10.0));
    }
}
