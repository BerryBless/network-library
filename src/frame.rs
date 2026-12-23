use bytes::{BufMut, Bytes, BytesMut};
use serde::Serialize;
use tokio::io::{AsyncRead, AsyncReadExt};

/// 신뢰 스트림의 메시지 하나: [길이 u16][JSON]. JSON이 64KB를 넘으면 패닉한다.
pub fn frame(v: &impl Serialize) -> Bytes {
    let json = serde_json::to_vec(v).expect("직렬화할 수 있는 형식");
    let mut b = BytesMut::with_capacity(json.len() + 2);
    b.put_u16_le(json.len().try_into().expect("메시지는 64KB 미만"));
    b.put_slice(&json);
    b.freeze()
}

/// 상대를 믿을 수 없으면 max로 메모리 사용을 제한한다.
pub async fn read_frame(r: &mut (impl AsyncRead + Unpin), max: usize) -> std::io::Result<Vec<u8>> {
    let len = r.read_u16_le().await? as usize;
    if len > max {
        return Err(std::io::Error::other("메시지가 너무 깁니다"));
    }
    let mut b = vec![0; len];
    r.read_exact(&mut b).await?;
    Ok(b)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn frames_round_trip_and_long_ones_are_refused() {
        let b = [frame(&"가"), frame(&[1, 2])].concat();
        let mut r = &b[..];
        assert_eq!(read_frame(&mut r, 10).await.unwrap(), "\"가\"".as_bytes());
        assert_eq!(read_frame(&mut r, 10).await.unwrap(), b"[1,2]");
        assert!(read_frame(&mut r, 10).await.is_err(), "끝난 스트림");
        assert!(read_frame(&mut &b[..], 4).await.is_err());
    }
}
