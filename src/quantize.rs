//! 스냅샷을 작게 만드는 도구. 스냅샷 바이트가 실시간 게임 서버의 진짜 한계다
//! (전송량이 플레이어 수의 제곱으로 는다). 좌표를 고정소수 정수로 줄이고, 여러 필드를
//! 비트 단위로 눌러 담는다. ProjectH는 이 방식으로 엔티티를 23B→13B로 줄였다.
//!
//! 주의: NaN·무한대는 0으로, 범위를 넘으면 끝으로 가둔다. 받는 쪽에 쓰레기가 흘러가지 않게.

/// f32를 1/scale 단위의 i16으로. scale=256이면 ±128m를 0.004m 간격으로 담는다(오차 ≤ 1/512 m).
pub fn quantize_fixed(v: f32, scale: f32) -> i16 {
    if !v.is_finite() {
        return 0;
    }
    (v * scale).round().clamp(i16::MIN as f32, i16::MAX as f32) as i16
}

pub fn dequantize_fixed(q: i16, scale: f32) -> f32 {
    q as f32 / scale
}

/// 각도(라디안)를 0~65535로 반올림한다. 짧은 쪽 호 보간은 받는 쪽이 한다.
pub fn quantize_angle(rad: f32) -> u16 {
    if !rad.is_finite() {
        return 0;
    }
    let tau = std::f64::consts::TAU;
    ((rad as f64).rem_euclid(tau) / tau * 65536.0).round() as u32 as u16
}

pub fn dequantize_angle(q: u16) -> f32 {
    q as f32 / 65536.0 * std::f32::consts::TAU
}

/// 여러 작은 필드를 비트 단위로 눌러 담는다. 합쳐 최대 128비트(16바이트)까지.
/// (war-server의 엔티티 9바이트 인코딩을 일반화한 것.)
#[derive(Default)]
pub struct BitPacker {
    acc: u128,
    len: u32,
}

impl BitPacker {
    pub fn new() -> Self {
        BitPacker::default()
    }

    /// value의 아래 width비트를 담는다. width는 1~64, 합계는 128비트 이하.
    /// 릴리즈 빌드에서도 상위 비트를 마스킹해 인접 필드가 오염되지 않게 한다.
    pub fn push(&mut self, value: u64, width: u32) {
        assert!((1..=64).contains(&width), "width는 1~64");
        assert!(self.len + width <= 128, "합계 128비트 초과");
        debug_assert!(width == 64 || value < (1u64 << width), "값이 {width}비트를 넘음");
        let masked = if width == 64 { value } else { value & ((1u64 << width) - 1) };
        self.acc |= (masked as u128) << self.len;
        self.len += width;
    }

    pub fn bit_len(&self) -> u32 {
        self.len
    }

    /// 지금까지 담은 것을 바이트로(리틀엔디언, 필요한 만큼만).
    pub fn to_bytes(&self) -> Vec<u8> {
        let n = self.len.div_ceil(8) as usize;
        self.acc.to_le_bytes()[..n].to_vec()
    }
}

/// `BitPacker`가 담은 것을 같은 순서로 꺼낸다.
pub struct BitUnpacker {
    acc: u128,
    remaining: u32,
}

impl BitUnpacker {
    /// 최대 16바이트(128비트)를 읽는다.
    pub fn new(bytes: &[u8]) -> Self {
        let mut b = [0u8; 16];
        let n = bytes.len().min(16);
        b[..n].copy_from_slice(&bytes[..n]);
        BitUnpacker { acc: u128::from_le_bytes(b), remaining: (n * 8) as u32 }
    }

    /// 아직 읽지 않은 비트 수.
    pub fn remaining(&self) -> u32 {
        self.remaining
    }

    /// 다음 width비트를 꺼낸다. width가 1~64 범위를 벗어나거나 남은 비트가 모자라면 None.
    pub fn try_take(&mut self, width: u32) -> Option<u64> {
        if !(1..=64).contains(&width) || width > self.remaining {
            return None;
        }
        let mask = if width == 64 { u64::MAX as u128 } else { (1u128 << width) - 1 };
        let v = (self.acc & mask) as u64;
        self.acc >>= width;
        self.remaining -= width;
        Some(v)
    }

    /// 다음 width비트. 남은 비트가 모자라면 0을 돌려준다(신뢰할 수 없는 패킷은 `try_take`를 쓴다).
    pub fn take(&mut self, width: u32) -> u64 {
        self.try_take(width).unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn fixed_point_round_trips_within_tolerance() {
        let scale = 256.0;
        for v in [0.0f32, 1.5, -80.0, 79.996, -0.001, 127.9] {
            let back = dequantize_fixed(quantize_fixed(v, scale), scale);
            assert!((back - v).abs() <= 1.0 / 512.0 + 1e-6, "{v} → {back}");
        }
    }

    #[test]
    fn out_of_range_and_nan_are_safe() {
        assert_eq!(quantize_fixed(f32::NAN, 256.0), 0);
        assert_eq!(quantize_fixed(f32::INFINITY, 256.0), 0);
        assert_eq!(quantize_fixed(1e9, 256.0), i16::MAX, "범위 밖은 끝으로");
        assert_eq!(quantize_fixed(-1e9, 256.0), i16::MIN);
        assert_eq!(quantize_angle(f32::NAN), 0);
    }

    #[test]
    fn angle_round_trips_short_of_a_degree() {
        for deg in [0.0f32, 45.0, 179.0, 270.0, 359.5] {
            let r = deg.to_radians();
            let back = dequantize_angle(quantize_angle(r)).to_degrees();
            let diff = (back - deg).rem_euclid(360.0);
            assert!(diff < 0.01 || diff > 359.99, "{deg} → {back}");
        }
        // 360도에 아주 가까운 값은 0으로 반올림되어 감긴다
        assert_eq!(quantize_angle(std::f32::consts::TAU - 1e-6), 0);
        // 절반보다 큰 소수부는 반올림된다
        let step = std::f32::consts::TAU / 65536.0;
        assert_eq!(quantize_angle(step * 1.7), 2);
    }

    #[test]
    fn bit_pack_unpack_entity_like_fields() {
        // war-server 엔티티처럼: id12 x14 y14 hp5 flags3
        let mut p = BitPacker::new();
        p.push(2999, 12);
        p.push(10000, 14);
        p.push(16383, 14);
        p.push(31, 5);
        p.push(5, 3);
        assert_eq!(p.bit_len(), 48);
        let bytes = p.to_bytes();
        assert_eq!(bytes.len(), 6);
        let mut u = BitUnpacker::new(&bytes);
        assert_eq!(u.remaining(), 48);
        assert_eq!(u.try_take(12), Some(2999));
        assert_eq!(u.try_take(14), Some(10000));
        assert_eq!(u.try_take(14), Some(16383));
        assert_eq!(u.try_take(5), Some(31));
        assert_eq!(u.try_take(3), Some(5));
        assert_eq!(u.remaining(), 0);
        assert_eq!(u.try_take(1), None);
    }

    #[test]
    fn bit_unpacker_try_take_detects_truncated_input() {
        let mut u = BitUnpacker::new(&[0xAB, 0xCD]);
        assert_eq!(u.remaining(), 16);
        assert_eq!(u.try_take(8), Some(0xAB));
        assert_eq!(u.try_take(12), None, "남은 8비트보다 많이 요구하면 None");
        assert_eq!(u.remaining(), 8, "실패 시 상태가 망가지지 않는다");
        assert_eq!(u.try_take(8), Some(0xCD));
    }

    #[test]
    #[should_panic]
    fn bit_packer_rejects_overflowing_total_bits() {
        let mut p = BitPacker::new();
        p.push(0, 64);
        p.push(0, 64);
        p.push(0, 1);
    }

    #[cfg(not(debug_assertions))]
    #[test]
    fn bit_packer_masks_oversized_values_in_release() {
        let mut p = BitPacker::new();
        p.push(0b1111_0101, 4); // 상위 비트는 버려지고 0b0101만 들어가야 한다
        p.push(0b1010, 4);
        let bytes = p.to_bytes();
        let mut u = BitUnpacker::new(&bytes);
        assert_eq!(u.try_take(4), Some(0b0101));
        assert_eq!(u.try_take(4), Some(0b1010));
    }
}
