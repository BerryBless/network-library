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

## 메시지: `Peer`

QUIC 연결을 감싸 메시지를 주고받는다. 양쪽 모두 감싸야 하고, 감싼 연결의 단방향 스트림과 데이터그램은 따로 쓸 수 없다.

```rust
let peer = Peer::new(conn, &Config::default())?;
peer.send(0, "공격", Mode::Reliable)?;      // 반드시, 레인 안에서 순서대로
peer.send(0, position, Mode::NoDelay)?;     // 200ms 안에 못 나가면 버린다
while let Some(m) = peer.recv().await { /* m.lane, m.number, m.data */ }
```

- `send`는 기다리지 않는다. 줄이 차면 `SendError::Full`을 돌려준다. 메시지는 512KB까지다.
- 레인: 우선순위가 작은 수부터 나가고, 같으면 가중치대로 나눈다. 큰 전송 중에도 급한 레인이 앞지른다.
- 비신뢰는 조각내어 보내고 다 모이면 전한다. 16,500바이트를 넘으면 신뢰로 보낸다.
- `status`: 지연, 유실, 전송 속도, 밀린 양. `finish`: 신뢰 메시지를 다 전하고 닫기.
- 더 보낼 수 없게 되면(상대가 스트림을 거절하거나 전송 태스크가 패닉) 연결을 닫고 양쪽에 `Closed::Lost`로 알린다.
- `Peer::grouped`: 여러 연결에서 받은 것을 통로 하나로 모은다.
- 혼잡 제어와 암호화는 QUIC이 맡는다.

## P2P: `p2p`, `introducer`

공인 IP가 있는 소개 서버로 상대를 찾고, 양쪽이 동시에 접속해 공유기를 뚫는다(UDP 홀펀칭).

```rust
let node = Node::start(udp(any)?, Identity::load_or_create(file)?, server, "이름", roots)?;
let link = node.connect(friend, &Config::default()).await?;                 // 거는 쪽
if let Some(from) = node.ring().await { node.connect(from, &config).await?; } // 받는 쪽
```

- 상대는 `PeerId`(인증서 해시)로 확인한다. `PeerId`를 주고받는 일은 게임이 맡는다.
- 이어진 뒤에는 소개 서버가 꺼져도 계속된다.
- 연결하면 서로의 IP를 알게 된다. 받는 쪽이 `connect`로 받기 전에는 알리지 않는다.
- 한쪽이라도 상대마다 포트를 바꾸는 공유기(대칭 NAT) 뒤에 있으면 직접 길이 나지 않을 수 있다.
  소개 서버에 `Relay`를 주면 그런 둘은 서버를 거친다. 서버는 내용을 볼 수 없다. 켜지 않으면 `P2pError::Unreachable`이다.
- 중계를 켜면 한 쌍을 이을 때마다 UDP 포트 두 개를 적어도 5초 쓴다. 포트 100개면 초당 10쌍까지다. 모자라면 직접 길만 시도한다.

```
p2p server 0.0.0.0:7000 [중계용 공인 IP]
p2p wait <서버 주소> cert.der
p2p call <서버 주소> cert.der <PeerId>
```

앞에 `cargo run --release --example`을 붙이고 인자는 `--` 뒤에 쓴다.

## 넷코드 도구

전송 위, 게임 규칙 아래에 놓이는 실시간 넷코드 조각들. 모두 게임 규칙을 모르고(타입 generic),
실제 운영 서버에서 검증된 패턴만 담았다. QUIC이 암호화·무결성·재전송 방어·스트림 우선순위를 이미
맡으므로, 손으로 짜던 그 계층들은 여기 없다.

| 모듈 | 하는 일 |
|---|---|
| `interp` | 원격 엔티티 보간. 몇 틱 과거로 렌더해 끊김을 메운다. 외삽 금지·hold last. `Lerp`(f32, `[f32; N]`, 각도 `Radians`) |
| `predict` | 클라이언트 예측·보정. `step(state, input)`만 받아 즉각 반응하고, 서버 ack로 되돌린 뒤 이후 입력만 재적용 |
| `rewind` | 지연 보상 위치 이력. 쏜 사람이 본 틱으로 되감는다. 틱은 u32(float는 ~6일에 틱 유실), RTT로 되감기 제한 |
| `quantize` | 스냅샷 축소. 좌표 1/256 고정소수(i16), 각도 u16, 비트팩(`BitPacker`). NaN·범위 밖은 안전하게 |
| `input` | 입력 손실 대비·치트 방지. 패킷당 최근 K입력 중복(`InputWindow`), 번호 순 소비·미래 번호 거부(`InputBuffer`) |

```rust
// 보간: 스냅샷마다 push, 렌더 때 "최신 - delay"로 뽑는다(외삽 안 함)
let mut e = Interpolator::new(8);
e.push(server_time, [x, y, z]);
let shown = e.at(server_clock - DELAY);

// 예측·보정: 서버와 같은 step 함수로
let mut p = Predictor::new(start, 64);
let seq = p.predict(input, step);                 // 즉시 반영, 이 seq를 보낸다
p.reconcile(ack_seq, server_state, step, |a, b| dist(a, b) > 0.01);

// 지연 보상
let allow = rewind_allowance(rtt, 30, 2, 12);
let tick = hist.clamp_view(view_tick, allow).unwrap();
let was_here = hist.at(tick);
```

설계는 ProjectH(실제 운영한 .NET 배틀로얄 서버)와 war-server의 넷코드에서 가져왔다.
결정론적 락스텝이 아니라 **서버 권위 + 예측 + 허용오차 보정** 방식이다.

## 써 보기

```
cargo test
cargo run --release --example echo    # 편도 20ms, 유실 2%를 거쳐 주고받기
sudo tests/nat.sh <p2p 예제 실행 파일>   # 리눅스 커널 NAT 뒤에서 홀펀칭
```

다른 프로젝트에서는 `network-library = { git = "https://github.com/BerryBless/network-library" }`.

## 확인한 것과 아직인 것

- 전쟁 서버에서 봇 3,000명이 동시에 접속해 싸우는 부하로 확인했다. 서버와 봇이 같은 PC에 있었다.
- 시험(`cargo test`)은 윈도우와 리눅스(WSL)에서 통과했다. 전쟁 서버 부하 시험은 윈도우에서만 했다.
- 홀펀칭은 리눅스 빌드를 리눅스 커널 NAT(iptables) 뒤에 두고 확인했다. 윈도우 빌드의 P2P는 한 PC 안에서만 확인했다. 보통 공유기끼리와 같은 공유기 안은 직접, 대칭 NAT이 끼면 중계로 이어졌다.
- 실제 인터넷, 가정용 공유기, 통신사 NAT, 발급받은 인증서, IPv6에서는 확인하지 않았다.
- `Peer`와 P2P는 전쟁 서버에서 아직 쓰지 않으며, 대규모 부하로 확인하지 않았다.
- 이어진 뒤에 받은 쪽 IP가 바뀌거나 양쪽이 함께 바뀌면 끊긴다. 다시 `connect`해야 한다.
- IP별 접속 제한이 없다. 공개 서버는 쓰는 쪽에서 막아야 한다.
- 개발용 인증서의 열쇠(`dev_cert`)는 공개 서버에 쓰지 않는다.
