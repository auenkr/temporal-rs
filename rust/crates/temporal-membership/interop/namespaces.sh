#!/usr/bin/env bash
# Creates network namespaces ring1 to ring4 with the addresses 10.77.0.1 to 10.77.0.4 on one bridge, which
# this host reaches from 10.77.0.254.
set -euo pipefail
ip link add ringbr type bridge
ip addr add 10.77.0.254/24 dev ringbr
ip link set ringbr up
# Docker drops bridged packets that no rule accepts.
iptables -I FORWARD -i ringbr -o ringbr -j ACCEPT
for i in 1 2 3 4; do
  ip netns add "ring$i"
  ip link add "ringveth$i" type veth peer name eth0 netns "ring$i"
  ip link set "ringveth$i" master ringbr up
  ip -n "ring$i" addr add "10.77.0.$i/24" dev eth0
  ip -n "ring$i" link set lo up
  ip -n "ring$i" link set eth0 up
done
