#!/bin/sh
# Real k3s, no virtax: several copies of the template image, all identical until
# they are given an identity, must join one cluster as different, working nodes.
# Needs Docker with privileged containers. Containers stand in for microVMs, so
# this covers the disk half of a fork, not the memory half.
set -eu
cd "$(dirname "$0")/.."

IMAGE=${IMAGE:-warmnode-node:e2e}
COUNT=${COUNT:-3}
NET=wn-e2e
TOKEN=e2e-secret-token-7f3a
K3S=rancher/k3s:v1.37.4-k3s1
K="docker exec wn-cp kubectl"
nodes=$(seq 1 "$COUNT")

say() { printf '\n== %s\n' "$*"; }
fail() { printf 'FAIL: %s\n' "$*" >&2; exit 1; }
clean() { docker rm -fv wn-cp $(for i in $nodes; do echo "wn-node-$i"; done) >/dev/null 2>&1 || true; docker network rm $NET >/dev/null 2>&1 || true; }
finish() {
	rc=$?
	if [ $rc -ne 0 ]; then
		$K get nodes,pods -A -o wide 2>&1 || true
		for i in $nodes; do echo "--- wn-node-$i"; docker logs "wn-node-$i" 2>&1 | grep -E '^warmnode|level=(error|fatal)|^E' | cut -c1-300 | tail -40; done
	fi
	[ -n "${KEEP:-}" ] || clean
	exit $rc
}
# until_ok SECONDS COMMAND...: retry until it succeeds
until_ok() {
	left=$1; shift
	until "$@" >/dev/null 2>&1; do
		left=$((left - 1)); [ $left -gt 0 ] || return 1
		sleep 1
	done
}
clean
trap finish EXIT

say "control plane"
docker network create $NET >/dev/null
docker run -d --name wn-cp --hostname wn-cp --network $NET --privileged --tmpfs /run -e K3S_TOKEN=$TOKEN \
	$K3S server --disable traefik,metrics-server,servicelb,local-storage --tls-san wn-cp >/dev/null
until_ok 90 $K get --raw /readyz || fail "the API server is not ready"

say "$COUNT identical templates, none joined"
# In a microVM the main process is in the root cgroup. In a container it is not, so
# move it out of the way first, or the controllers cannot be given to children.
wrap='mkdir -p /sys/fs/cgroup/init && for p in $(cat /sys/fs/cgroup/cgroup.procs); do echo $p > /sys/fs/cgroup/init/cgroup.procs; done 2>/dev/null; exec /usr/local/bin/warmnode-node'
for i in $nodes; do
	docker run -d --name "wn-node-$i" --hostname template --network $NET --privileged --tmpfs /run \
		--entrypoint /bin/sh "$IMAGE" -c "$wrap" >/dev/null
done
for i in $nodes; do
	until_ok 60 docker exec "wn-node-$i" test -f /run/warmnode/ready || fail "template $i is not ready"
	docker exec "wn-node-$i" test ! -e /var/lib/rancher/k3s/agent/client-kubelet.crt || fail "template $i has node state"
done
[ "$($K get nodes --no-headers | wc -l)" -eq 1 ] || fail "a template joined without an identity"

say "identities"
for i in $nodes; do
	printf 'SLOT=slot%s\nNODE_NAME=wn-slot%s-1\nPROVIDER_ID=warmnode://small/slot%s\nSERVER=https://wn-cp:6443\nTOKEN=%s\nLABELS=warmnode.dev/group=small\n' \
		"$i" "$i" "$i" "$TOKEN" | docker exec -i "wn-node-$i" /usr/local/bin/warmnode-identity &
done
wait
for i in $nodes; do
	until_ok 90 $K wait --for=condition=Ready "node/wn-slot$i-1" --timeout=1s || fail "wn-slot$i-1 is not Ready"
	id=$($K get node "wn-slot$i-1" -o 'jsonpath={.spec.providerID}')
	[ "$id" = "warmnode://small/slot$i" ] || fail "provider ID is $id"
	[ "$($K get node "wn-slot$i-1" -o 'jsonpath={.metadata.labels.warmnode\.dev/group}')" = small ] || fail "group label is missing"
	until_ok 30 docker exec "wn-node-$i" sh -c 'test ! -e /run/warmnode/identity && test ! -e /run/warmnode/token' || fail "the token is still on node $i"
done
untainted() { ! $K get nodes -o 'jsonpath={.items[*].spec.taints[*].key}' | grep uninitialized; }
until_ok 30 untainted || fail "a node keeps the uninitialized taint"

say "everything unique"
unique() { # NAME, values on stdin
	n=$(sort -u | grep -c .) || true
	[ "$n" -eq "$COUNT" ] || fail "$1: $n different values for $COUNT nodes"
	echo "ok   $1"
}
for i in $nodes; do docker exec "wn-node-$i" cat /etc/machine-id; done | unique "machine id"
for i in $nodes; do docker exec "wn-node-$i" sha256sum /var/lib/rancher/k3s/agent/client-kubelet.crt | cut -d' ' -f1; done | unique "kubelet certificate"
for i in $nodes; do docker exec "wn-node-$i" sha256sum /etc/rancher/node/password | cut -d' ' -f1; done | unique "node password"
for i in $nodes; do $K get node "wn-slot$i-1" -o 'jsonpath={.spec.podCIDR}{"\n"}'; done | unique "pod CIDR"
for i in $nodes; do $K get node "wn-slot$i-1" -o 'jsonpath={.status.addresses[?(@.type=="InternalIP")].address}{"\n"}'; done | unique "address"

say "pods from the preloaded image, traffic between nodes, DNS"
for i in $nodes; do
	$K run "web$i" --image=docker.io/library/busybox:1.37 --image-pull-policy=Never \
		--overrides="{\"spec\":{\"nodeName\":\"wn-slot$i-1\"}}" -- sh -c "echo pod$i > /tmp/index.html; httpd -f -p 8080 -h /tmp" >/dev/null
done
for i in $nodes; do $K wait --for=condition=Ready "pod/web$i" --timeout=60s; done
for i in $nodes; do
	j=$((i % COUNT + 1))
	ip=$($K get pod "web$j" -o 'jsonpath={.status.podIP}')
	until_ok 20 $K exec "web$i" -- wget -q -T 2 -O- "http://$ip:8080/" || fail "web$i cannot reach web$j"
	[ "$($K exec "web$i" -- wget -q -T 2 -O- "http://$ip:8080/")" = "pod$j" ] || fail "web$i got the wrong answer from web$j"
	until_ok 30 $K exec "web$i" -- nslookup kubernetes.default.svc.cluster.local || fail "no DNS on web$i"
	echo "ok   web$i reaches web$j and DNS"
done

say "a second, different identity is refused"
if printf 'SLOT=other\nNODE_NAME=wn-other-1\nPROVIDER_ID=x\nSERVER=x\nTOKEN=x\n' | docker exec -i wn-node-1 /usr/local/bin/warmnode-identity 2>/dev/null; then
	fail "node 1 took a second identity"
fi
printf '\nall passed\n'
