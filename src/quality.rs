/// 회선이 막힌 사람의 전송량을 몇 단계 줄일지 정한다. 0은 그대로, 3이 가장 적게.
/// 유실만 있고 RTT가 그대로면 막힌 것이 아니므로 줄이지 않는다.
#[derive(Default, Debug, PartialEq)]
pub struct Quality {
    pub drop: usize,
    good_secs: u32,
}

impl Quality {
    /// 1초마다, 그동안 보낸 패킷과 잃은 패킷으로 부른다. queued는 is_queued의 결과다.
    pub fn update(&mut self, sent: u64, lost: u64, queued: bool) {
        let loss = lost * 100 / sent.max(1);
        if (queued && loss >= 3) || loss >= 40 {
            *self = Quality { drop: (self.drop + 1).min(3), good_secs: 0 };
        } else if !queued {
            self.good_secs += 1;
            if self.good_secs >= 5 {
                *self = Quality { drop: self.drop.saturating_sub(1), good_secs: 0 };
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quality_drops_only_when_the_line_is_queued() {
        let mut q = Quality::default();
        q.update(100, 12, false);
        assert_eq!(q.drop, 0, "무작위 유실");
        (0..5).for_each(|_| q.update(100, 12, true));
        assert_eq!(q.drop, 3);
        (0..4).for_each(|_| q.update(100, 0, false));
        assert_eq!(q.drop, 3, "회복은 천천히");
        q.update(100, 0, false);
        assert_eq!(q.drop, 2);
    }
}
