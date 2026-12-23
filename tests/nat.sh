#!/bin/bash
# 리눅스 커널의 진짜 NAT 뒤에서 홀펀칭을 시험한다. root와 iproute2, iptables, python3가 필요하다.
#   cargo build --release --example p2p && sudo tests/nat.sh target/release/examples/p2p
# 조합마다 따로 만든 네트워크 네임스페이스만 쓰고, 끝나면 지운다.
#
#   사람 a ── 공유기 A ──┐
#                        ├── 인터넷(net) 203.0.113.1에 소개 서버
#   사람 b ── 공유기 B ──┘
#
# keep: 포트를 지키는 보통 공유기. random: 상대마다 포트를 바꾸는 공유기(대칭 NAT).
set -u
P2P=$(realpath "$1")

router() { # 접두어 이름 바깥끝자리 안쪽망 종류
    local n=$1-$2
    ip netns add $n
    ip link add $n-w netns $n type veth peer name $n-i netns $1-net
    ip -n $1-net link set $n-i master hub up
    ip -n $n addr add 203.0.113.$3/24 dev $n-w
    ip -n $n link set $n-w up
    ip -n $n link add name lan type bridge
    ip -n $n addr add 192.168.$4.1/24 dev lan
    ip -n $n link set lan up
    ip netns exec $n sysctl -qw net.ipv4.ip_forward=1
    local how=; [ $5 = random ] && how=--random-fully
    ip netns exec $n iptables -t nat -A POSTROUTING -o $n-w -j MASQUERADE $how
    ip netns exec $n iptables -P INPUT DROP
    ip netns exec $n iptables -P FORWARD DROP
    ip netns exec $n iptables -A FORWARD -i lan -j ACCEPT
    ip netns exec $n iptables -A FORWARD -m conntrack --ctstate ESTABLISHED -j ACCEPT
}

person() { # 접두어 이름 공유기 안쪽망 끝자리
    local n=$1-$2
    ip netns add $n
    ip link add $n-e netns $n type veth peer name $n-p netns $1-$3
    ip -n $1-$3 link set $n-p master lan up
    ip -n $n addr add 192.168.$4.$5/24 dev $n-e
    ip -n $n link set $n-e up
    ip -n $n link set lo up
    ip -n $n route add default via 192.168.$4.1
}

scenario() { # 접두어 A종류 B종류(same이면 같은 공유기) 중계여부 기대
    local x=$1 dir; dir=$(mktemp -d); cd "$dir"
    ip netns add $x-net
    ip -n $x-net link add name hub type bridge
    ip -n $x-net addr add 203.0.113.1/24 dev hub
    ip -n $x-net link set hub up
    router $x A 10 1 $2
    person $x a A 1 2
    if [ $3 = same ]; then person $x b A 1 3; else router $x B 20 2 $3; person $x b B 2 2; fi
    # far: 편도 40ms(공유기마다 나가는 쪽), 유실 3%
    [ $4 = far ] && for n in A B; do ip netns exec $x-$n tc qdisc add dev $x-$n-w root netem delay 40ms loss 3% || return; done
    sleep 1

    if [ "$5" = control ]; then
        # 대조군: b가 공유기에 포트를 열어 두었어도, b가 a를 두드리지 않으면 a의 패킷은 막힌다
        ip netns exec $x-net python3 -c '
import socket; s=socket.socket(2,2); s.bind(("203.0.113.1",7000)); d,a=s.recvfrom(99); open("mapped","w").write("%s %d"%a); s.sendto(b"ok",a)' &
        sleep 0.5
        ip netns exec $x-b python3 -c '
import socket; s=socket.socket(2,2); s.settimeout(3); s.sendto(b"hi",("203.0.113.1",7000)); s.recvfrom(99); open("ready","w")
try: print("뚫림", s.recvfrom(99))
except socket.timeout: print("막힘")' > got &
        local b=$!
        sleep 1
        ip netns exec $x-a python3 -c '
import socket; s=socket.socket(2,2); h,p=open("mapped").read().split()
for i in range(5): s.sendto(b"knock",(h,int(p)))'
        wait $b
        [ -e ready ] && [ "$(cat got)" = 막힘 ] && echo "통과  $x: 두드리지 않으면 $(cat got)" || echo "실패  $x: $(cat got)"
    else
        ip netns exec $x-net "$P2P" server 203.0.113.1:7000 $([ $4 = relay ] && echo 203.0.113.1) > server.txt 2>&1 &
        local server=$!
        sleep 0.5
        ip netns exec $x-b "$P2P" wait 203.0.113.1:7000 cert.der > b.txt 2>&1 &
        local waiter=$!
        sleep 1
        ip netns exec $x-a timeout 40 "$P2P" call 203.0.113.1:7000 cert.der "$(sed -n 's/^나: //p' b.txt)" > a.txt 2>&1
        local got; got=$(grep -E '이어짐|Error' a.txt | head -1)
        if [[ $got == *"$5"* ]] && { [[ $got == Error* ]] || [ $(grep -c 왕복 a.txt) = 5 ]; }; then echo "통과  $x: $got"
        else echo "실패  $x: 기대 '$5'"; cat a.txt b.txt server.txt; fi
        kill $server $waiter
    fi
    wait 2>/dev/null
    for n in net A B a b; do ip netns del $x-$n 2>/dev/null; done
    rm -r "$dir"
}

scenario far  keep   keep   far   직접 &
scenario ctl  keep   keep   -     control &
scenario kk   keep   keep   -     직접 &
scenario lan  keep   same   -     '직접, 192.168.1.' &
scenario rlan random same   -     '직접, 192.168.1.' &
scenario kr   keep   random -     Unreachable &
scenario rr   random random -     Unreachable &
scenario krt  keep   random relay 중계 &
scenario rrt  random random relay 중계 &
scenario kkt  keep   keep   relay 직접 &
wait
