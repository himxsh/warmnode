#!/bin/sh
# Tests for warmnode-node and warmnode-identity, run against a temporary root
# with stubbed containerd, ctr, k3s and mount on PATH.
set -u
here=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
NODE=$here/warmnode-node
IDENT=$here/warmnode-identity
TMP=$(mktemp -d "${TMPDIR:-/tmp}/warmnode-test.XXXXXX") || exit 1
trap 'rm -rf "$TMP"' EXIT
STUBS=$TMP/stubs
mkdir -p "$STUBS"
FAILS=0
N=0

no() {
	printf '  %s\n' "$*" >&2
	return 1
}
t() {
	tname=$1
	shift
	if "$@"; then
		printf 'ok   %s\n' "$tname"
	else
		printf 'FAIL %s\n' "$tname"
		FAILS=$((FAILS + 1))
	fi
}
mode() {
	case $(uname -s) in
	Darwin) stat -f %Lp "$1" ;;
	*) stat -c %a "$1" ;;
	esac
}

# --- stubs ---------------------------------------------------------------
cat >"$STUBS/mount" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >>"$STUB/mounts"
exit 0
EOF
cat >"$STUBS/containerd" <<'EOF'
#!/bin/sh
printf '%s\n' "$@" >"$STUB/containerd.argv"
exec sleep 20
EOF
cat >"$STUBS/ctr" <<'EOF'
#!/bin/sh
case ${1-} in
version) exit 0 ;;
--namespace)
	printf '%s\n' "$*" >>"$STUB/imports"
	exit 0
	;;
esac
exit 1
EOF
cat >"$STUBS/k3s" <<'EOF'
#!/bin/sh
case ${1-} in
version) exit 0 ;;
kubectl) exit 1 ;; # as in the real image
esac
printf '%s\n' "$@" >"$STUB/k3s.argv"
f=$STUB_ROOT/run/warmnode/token
if [ -f "$f" ]; then
	if [ "$(uname -s)" = Darwin ]; then m=$(stat -f %Lp "$f"); else m=$(stat -c %a "$f"); fi
	printf '%s\n' "$m" >"$STUB/token.mode"
fi
a=$STUB_ROOT/var/lib/rancher/k3s/agent
mkdir -p "$a"
: >"$a/client-kubelet.crt"
: >"$a/kubelet.kubeconfig"
sleep 1.5 # longer than the 0.5 s between checks for a join
exit 0
EOF
cat >"$STUBS/kubectl" <<'EOF'
#!/bin/sh
printf '%s\n' "$*" >>"$STUB/kubectl"
exit 0
EOF
chmod +x "$STUBS"/*

newroot() {
	N=$((N + 1))
	root=$TMP/t$N
	mkdir -p "$root/run/warmnode" "$root/etc"
}

input() { # slot node
	printf 'SLOT=%s\nNODE_NAME=%s\nPROVIDER_ID=hw-%s\nSERVER=https://1.2.3.4:6443\nTOKEN=tok-%s\nLABELS=role=worker,zone=b\n' "$1" "$2" "$1" "$1"
}
claim() { # root slot node
	env WARMNODE_ROOT="$1" sh "$IDENT" <<EOF
SLOT=$2
NODE_NAME=$3
PROVIDER_ID=hw-$2
SERVER=https://1.2.3.4:6443
TOKEN=tok-$2
LABELS=role=worker,zone=b
EOF
}

# --- warmnode-identity ---------------------------------------------------
test_accept() {
	newroot
	: >"$root/run/warmnode/ready"
	input s1 node-a >"$root/in"
	env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" || {
		no "exit $?"
		return 1
	}
	grep -Fx 'TOKEN=tok-s1' "$root/run/warmnode/identity" >/dev/null || {
		no "token not stored"
		return 1
	}
	grep -Fqx 'LABELS=role=worker,zone=b' "$root/run/warmnode/identity" || {
		no "labels not stored"
		return 1
	}
	printf 'SLOT=s1\nNODE_NAME=node-a\n' >"$root/want"
	cmp -s "$root/want" "$root/run/warmnode/claimed" || {
		no "claimed has extra content"
		return 1
	}
	[ "$(mode "$root/run/warmnode/identity")" = 600 ] || {
		no "identity not 0600"
		return 1
	}
}
test_repeat() {
	cp "$root/run/warmnode/identity" "$root/first"
	claim "$root" s1 node-a || {
		no "second call refused"
		return 1
	}
	cmp -s "$root/first" "$root/run/warmnode/identity" || {
		no "identity rewritten"
		return 1
	}
}
test_conflict() {
	newroot
	: >"$root/run/warmnode/ready"
	claim "$root" s1 node-a >/dev/null || return 1
	claim "$root" s2 node-b 2>/dev/null
	[ $? -eq 3 ] || {
		no "want exit 3"
		return 1
	}
	grep -Fx 'SLOT=s1' "$root/run/warmnode/identity" >/dev/null || {
		no "identity replaced"
		return 1
	}
}
test_half() {
	newroot
	: >"$root/run/warmnode/ready"
	claim "$root" s3 node-c >/dev/null || return 1
	cp "$root/run/warmnode/identity" "$root/first"
	rm -f "$root/run/warmnode/claimed"
	claim "$root" s3 node-c || {
		no "half-finished repeat refused"
		return 1
	}
	cmp -s "$root/first" "$root/run/warmnode/identity" || {
		no "identity rewritten"
		return 1
	}
	grep -Fx 'NODE_NAME=node-c' "$root/run/warmnode/claimed" >/dev/null || {
		no "claim not finished"
		return 1
	}
}
test_missing_key() {
	newroot
	: >"$root/run/warmnode/ready"
	printf 'SLOT=s4\nNODE_NAME=node-d\nPROVIDER_ID=hw\nSERVER=https://x:6443\n' >"$root/in"
	env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" 2>/dev/null && {
		no "accepted input without TOKEN"
		return 1
	}
	[ ! -e "$root/run/warmnode/identity" ] || {
		no "wrote identity"
		return 1
	}
}
test_unknown_key() {
	newroot
	: >"$root/run/warmnode/ready"
	{
		input s5 node-e
		printf 'EXTRA=1\n'
	} >"$root/in"
	env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" 2>/dev/null && {
		no "accepted unknown key"
		return 1
	}
	[ ! -e "$root/run/warmnode/identity" ] || {
		no "wrote identity"
		return 1
	}
}
test_bad_name() {
	newroot
	: >"$root/run/warmnode/ready"
	input s6 Node_F >"$root/in"
	if env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" 2>/dev/null; then
		no "accepted bad NODE_NAME"
		return 1
	fi
}
test_not_ready() {
	newroot
	input s7 node-g >"$root/in"
	env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" 2>/dev/null
	[ $? -eq 4 ] || {
		no "want exit 4"
		return 1
	}
}
test_special() {
	newroot
	: >"$root/run/warmnode/ready"
	pwn=$TMP/pwned
	special='a b "c" $(touch '"$pwn"') x=y'
	printf 'SLOT=s8\nNODE_NAME=node-h\nPROVIDER_ID=hw-8\nSERVER=https://1.2.3.4:6443\nTOKEN=%s\nLABELS=zone=a b\n' "$special" >"$root/in"
	env WARMNODE_ROOT="$root" sh "$IDENT" <"$root/in" || {
		no "exit $?"
		return 1
	}
	grep -Fx "TOKEN=$special" "$root/run/warmnode/identity" >/dev/null || {
		no "value not stored verbatim"
		return 1
	}
	[ ! -e "$pwn" ] || {
		no "value was evaluated"
		return 1
	}
}

# --- warmnode-node -------------------------------------------------------
run_node() { # root
	mkdir -p "$1/stub"
	STUB=$1/stub
	WARMNODE_ROOT=$1 STUB="$STUB" STUB_ROOT="$1" PATH=$STUBS:$PATH \
		sh "$NODE" >"$1/out" 2>"$1/err"
	printf '%s\n' $? >"$1/rc"
}

noderoot() { # root uuid
	mkdir -p "$1/etc/warmnode" "$1/sys/fs/cgroup" "$1/run/warmnode" \
		"$1/var/lib/warmnode/images" "$1/var/lib/dbus" \
		"$1/proc/sys/kernel/random"
	: >"$1/etc/warmnode/containerd.toml"
	printf 'x' >"$1/var/lib/warmnode/images/probe.tar"
	printf '12.34 1.00\n' >"$1/proc/uptime"
	printf '%s\n' "$2" >"$1/proc/sys/kernel/random/uuid"
	printf 'old\n' >"$1/var/lib/dbus/machine-id"
}

main() { # the accepted node run every check below looks at
	NR=$TMP/node
	noderoot "$NR" f1839b8e-1111-2222-3333-444455556666
	{
		printf 'SLOT=s9\nNODE_NAME=test-node\nPROVIDER_ID=hw-test-1\nSERVER=https://1.2.3.4:6443\nTOKEN=tok-very-secret\nLABELS=role=worker,zone=a b\n'
	} >"$NR/in"
	: >"$NR/run/warmnode/ready"
	env WARMNODE_ROOT="$NR" sh "$IDENT" <"$NR/in" || no "identity refused"
	run_node "$NR"
}

test_node_exit() {
	[ "$(cat "$NR/rc")" = 0 ] || {
		no "exit $(cat "$NR/rc"): $(cat "$NR/err")"
		return 1
	}
}
test_node_ready() {
	[ "$(cat "$NR/run/warmnode/ready")" = 12.34 ] || {
		no "ready is '$(cat "$NR/run/warmnode/ready")'"
		return 1
	}
}
test_node_import() {
	[ -f "$NR/var/lib/warmnode/imported/probe.tar.stamp" ] || {
		no "no import stamp"
		return 1
	}
	grep -Fq "probe.tar" "$NR/stub/imports" || {
		no "image not imported"
		return 1
	}
	[ "$(grep -c 'probe.tar' "$NR/stub/imports")" = 1 ] || {
		no "imported more than once"
		return 1
	}
	[ "$(grep -c '^--config$' "$NR/stub/containerd.argv")" = 1 ] || {
		no "containerd config not passed"
		return 1
	}
}
test_node_mounts() {
	sed "s#$NR##g" "$NR/stub/mounts" >"$TMP/mounts"
	printf -- '-t cgroup2 none /sys/fs/cgroup\n--make-rshared /\n' >"$TMP/mounts.want"
	cmp -s "$TMP/mounts.want" "$TMP/mounts" || {
		no "mounts: $(cat "$TMP/mounts")"
		return 1
	}
}
test_node_argv() {
	sed "s#$NR##g" "$NR/stub/k3s.argv" >"$TMP/argv.got"
	cat >"$TMP/argv.want" <<'EOF'
agent
--server
https://1.2.3.4:6443
--token-file
/run/warmnode/token
--node-name
test-node
--container-runtime-endpoint
unix:///run/containerd/containerd.sock
--kubelet-arg=provider-id=hw-test-1
--node-label
role=worker
--node-label
zone=a b
EOF
	cmp -s "$TMP/argv.want" "$TMP/argv.got" || {
		no "argv: $(cat "$TMP/argv.got")"
		return 1
	}
}
test_node_no_token() {
	files="$NR/stub/k3s.argv $NR/stub/containerd.argv $NR/stub/kubectl $NR/out $NR/err $NR/run/warmnode/claimed"
	for f in $files; do
		[ -f "$f" ] || continue
		if grep -Fq 'tok-very-secret' "$f"; then
			no "token leaked into $f"
			return 1
		fi
	done
	[ "$(cat "$NR/stub/token.mode")" = 600 ] || {
		no "token not 0600 (k3s saw '$(cat "$NR/stub/token.mode")')"
		return 1
	}
}
test_node_joined() {
	[ ! -e "$NR/run/warmnode/identity" ] || {
		no "identity kept"
		return 1
	}
	[ ! -e "$NR/run/warmnode/token" ] || {
		no "token kept"
		return 1
	}
	grep -Fq 'get node test-node' "$NR/stub/kubectl" || {
		no "node not confirmed"
		return 1
	}
}
test_node_machine_id() {
	want=f1839b8e111122223333444455556666
	got=$(cat "$NR/etc/machine-id")
	[ "$got" = "$want" ] || {
		no "machine-id '$got'"
		return 1
	}
	[ "$(cat "$NR/var/lib/dbus/machine-id")" = "$want" ] || {
		no "dbus machine-id differs"
		return 1
	}
}
test_node_refuse() {
	R2=$TMP/refuse
	noderoot "$R2" 11111111-2222-3333-4444-555555555555
	{
		input s10 node-r
	} >"$R2/in"
	: >"$R2/run/warmnode/ready"
	env WARMNODE_ROOT="$R2" sh "$IDENT" <"$R2/in" || return 1
	mkdir -p "$R2/etc/rancher/node"
	: >"$R2/etc/rancher/node/password"
	run_node "$R2"
	[ "$(cat "$R2/rc")" = 1 ] || {
		no "want exit 1, got $(cat "$R2/rc")"
		return 1
	}
	grep -Fq 'already exists' "$R2/err" || {
		no "no message: $(cat "$R2/err")"
		return 1
	}
	[ ! -e "$R2/stub/k3s.argv" ] || {
		no "started k3s anyway"
		return 1
	}
	[ ! -e "$R2/run/warmnode/token" ] || {
		no "wrote token"
		return 1
	}
}
test_node_two_ids() {
	R3=$TMP/second
	noderoot "$R3" 0a0b0c0d-1111-2222-3333-444455556666
	input s11 node-s >"$R3/in"
	: >"$R3/run/warmnode/ready"
	env WARMNODE_ROOT="$R3" sh "$IDENT" <"$R3/in" || {
		no "identity refused"
		return 1
	}
	run_node "$R3"
	[ "$(cat "$R3/rc")" = 0 ] || {
		no "exit $(cat "$R3/rc")"
		return 1
	}
	a=$(cat "$NR/etc/machine-id")
	b=$(cat "$R3/etc/machine-id")
	[ ${#b} -eq 32 ] || {
		no "second id not 32 chars"
		return 1
	}
	[ "$a" != "$b" ] || {
		no "both copies got $a"
		return 1
	}
}

t "identity: accepted" test_accept
t "identity: repeated call is a no-op" test_repeat
t "identity: other slot/node refused" test_conflict
t "identity: half-finished first call finished" test_half
t "identity: missing key refused" test_missing_key
t "identity: unknown key refused" test_unknown_key
t "identity: bad NODE_NAME refused" test_bad_name
t "identity: no ready file -> exit 4" test_not_ready
t "identity: special characters kept verbatim" test_special

main || true
t "node: exits 0 with k3s" test_node_exit
t "node: ready holds /proc/uptime" test_node_ready
t "node: containerd config and single image import" test_node_import
t "node: cgroup2 mount and rshared /" test_node_mounts
t "node: exact k3s argv" test_node_argv
t "node: token never in argv or output, file is 0600" test_node_no_token
t "node: identity and token deleted after joining" test_node_joined
t "node: new machine-id" test_node_machine_id
t "node: refuses when agent state exists" test_node_refuse
t "node: two copies get different machine ids" test_node_two_ids

if [ "$FAILS" -eq 0 ]; then
	printf 'all tests passed\n'
	exit 0
fi
printf '%s test(s) failed\n' "$FAILS"
exit 1
