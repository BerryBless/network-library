# network-library

실시간 게임 서버용 QUIC 네트워크 라이브러리(Rust). [quinn](https://github.com/quinn-rs/quinn) 위에 게임에 필요한 것만 얹었다.
전쟁 게임 서버에서 떼어 냈고, 게임 규칙과 통신 내용은 들어 있지 않다.

| 함수 | 하는 일 |
|---|---|
| `transport()` | 게임용 QUIC 설정. 무작위 유실만으로 전송이 멈추지 않는 혼잡 제어, 막히면 오래된 데이터그램부터 버림 |
| `udp(addr)` | OS 버퍼를 8MB로 키운 UDP 소켓 |
| `Quality`, `is_queued` | 회선이 막힌 사람만 골라 전송량을 단계로 줄이기 |
| `from_pem`, `follow_cert` | 정식 인증서(PEM), 파일이 바뀌면 끄지 않고 교체 |
| `dev_cert`, `trust` | 개발용 자체 서명 인증서와 그것만 믿는 클라이언트 |
| `frame`, `read_frame` | 스트림에 `[길이 u16][JSON]` 메시지 쓰고 읽기 |
| `relay::run` | 지연, 유실, 회선 속도를 흉내 내는 UDP 중계기(시험용) |

## 써 보기

```
cargo test
cargo run --release --example echo    # 편도 20ms, 유실 2%를 거쳐 주고받기
```

다른 프로젝트에서는 `network-library = { git = "https://github.com/BerryBless/network-library" }`.

## 확인한 것과 아직인 것

- 전쟁 서버에서 봇 3,000명이 동시에 접속해 싸우는 부하로 확인했다. 서버와 봇이 같은 PC에 있었다.
- 실제 인터넷, 발급받은 인증서, 리눅스에서는 확인하지 않았다.
- IP별 접속 제한이 없다. 공개 서버는 쓰는 쪽에서 막아야 한다.
- 개발용 인증서의 열쇠(`dev_cert`)는 공개 서버에 쓰지 않는다.
