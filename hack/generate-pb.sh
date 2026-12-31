#!/bin/sh
# Regenerates internal/pb from third_party. Needs protoc 33.4, protoc-gen-go v1.36.11
# and protoc-gen-go-grpc v1.6.2 on PATH.
set -eu
cd "$(dirname "$0")/.."

mod=github.com/himxsh/warmnode
pb=$mod/internal/pb
virtax=third_party/virtax

maps=""
add() { maps="$maps,M$1=$2"; }
for f in machine model; do add virtax/machine/$f.proto $pb/machine; done
for f in cluster ingress access storage changes; do add virtax/cluster/$f.proto $pb/cluster; done
for f in machine disk point inside network; do add virtax/control/$f.proto "$pb/control/${f}pb"; done

rm -rf internal/pb
# shellcheck disable=SC2086
protoc -I $virtax \
  --go_out=. --go_opt=module=$mod$maps \
  --go-grpc_out=. --go-grpc_opt=module=$mod$maps \
  $(cd $virtax && find virtax -name '*.proto' | sort)

m=Mexternalgrpc.proto=$pb/externalgrpc
protoc -I third_party/externalgrpc \
  --go_out=. --go_opt=module=$mod,$m \
  --go-grpc_out=. --go-grpc_opt=module=$mod,$m \
  externalgrpc.proto
