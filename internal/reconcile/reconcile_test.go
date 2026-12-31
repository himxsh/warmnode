package reconcile

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/himxsh/warmnode/internal/slots"
	"github.com/himxsh/warmnode/internal/virtax"
	"github.com/himxsh/warmnode/internal/virtax/virtaxfake"
)

const testToken = "tok-very-secret"

// syncBuffer collects logs written from parallel slot workers.
type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// fixture is one fake virtax cluster, one fake Kubernetes and one Reconciler.
type fixture struct {
	t     *testing.T
	virt  *virtaxfake.Fake
	kube  *fake.Clientset
	cfg   Config
	store *slots.Store
	r     *Reconciler
	logs  syncBuffer

	mu    sync.Mutex
	now   time.Time
	argv  [][]string
	stdin [][]byte
}

func newFixture(t *testing.T) *fixture {
	t.Helper()
	f := &fixture{
		t:    t,
		virt: virtaxfake.New(),
		kube: fake.NewSimpleClientset(),
		now:  time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC),
	}
	// The fake clientset does not enforce resourceVersion, so parallel
	// Store.Updates would silently lose each other's changes.
	var mu sync.Mutex
	f.kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
		update := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		obj, err := f.kube.Tracker().Get(gvr, update.Namespace, update.Name)
		if err != nil {
			return true, nil, err
		}
		current := obj.(*corev1.ConfigMap)
		if update.ResourceVersion != current.ResourceVersion {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), update.Name,
				fmt.Errorf("resourceVersion %q, want %q", update.ResourceVersion, current.ResourceVersion))
		}
		next := update.DeepCopy()
		rv, _ := strconv.Atoi(current.ResourceVersion)
		next.ResourceVersion = strconv.Itoa(rv + 1)
		if err := f.kube.Tracker().Update(gvr, next, next.Namespace); err != nil {
			return true, nil, err
		}
		return true, next, nil
	})
	f.cfg = Config{
		ClusterID:   "c1",
		ServerURL:   "https://k.example:6443",
		Token:       testToken,
		JoinTimeout: 90 * time.Second,
		Now:         f.getNow,
	}
	f.store = slots.NewStore(f.kube, "warmnode", "slots")
	if err := f.store.Init(context.Background()); err != nil {
		t.Fatalf("init store: %v", err)
	}
	return f
}

// start builds the Reconciler once the groups are known.
func (f *fixture) start(groups map[string]Group) {
	f.t.Helper()
	if f.r != nil {
		f.t.Fatal("fixture already started")
	}
	f.cfg.Groups = groups
	f.r = New(f.cfg, f.virt, f.kube, f.store)
	f.r.log = slog.New(slog.NewTextHandler(&f.logs, nil))
}

// installJoin makes Exec behave like the identity script plus k3s: a Ready Node
// of the given name and provider ID appears.
func (f *fixture) installJoin() {
	f.virt.OnExec = func(m virtax.Machine, argv []string, stdin []byte) (virtax.ExecResult, error) {
		f.recordExec(argv, stdin)
		env := envMap(stdin)
		n := &corev1.Node{
			ObjectMeta: metav1.ObjectMeta{Name: env["NODE_NAME"]},
			Spec:       corev1.NodeSpec{ProviderID: env["PROVIDER_ID"]},
		}
		n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
		if _, err := f.kube.CoreV1().Nodes().Create(context.Background(), n, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return virtax.ExecResult{}, err
		}
		sec := &corev1.Secret{ObjectMeta: metav1.ObjectMeta{
			Name:      env["NODE_NAME"] + passwordSuffix,
			Namespace: passwordNS,
		}}
		if _, err := f.kube.CoreV1().Secrets(passwordNS).Create(context.Background(), sec, metav1.CreateOptions{}); err != nil && !apierrors.IsAlreadyExists(err) {
			return virtax.ExecResult{}, err
		}
		return virtax.ExecResult{}, nil
	}
}

func (f *fixture) recordExec(argv []string, stdin []byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.argv = append(f.argv, append([]string(nil), argv...))
	f.stdin = append(f.stdin, append([]byte(nil), stdin...))
}

func (f *fixture) getNow() time.Time {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.now
}

func (f *fixture) advance(d time.Duration) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.now = f.now.Add(d)
}

func (f *fixture) addSlot(group string) string {
	f.t.Helper()
	id := slots.NewID()
	now := f.getNow()
	err := f.store.Update(context.Background(), func(current map[string]*slots.Slot) error {
		current[id] = &slots.Slot{ID: id, Group: group, Created: now, Attempt: 1, AttemptStarted: now}
		return nil
	})
	if err != nil {
		f.t.Fatalf("add slot: %v", err)
	}
	return id
}

func (f *fixture) setSlot(id string, fn func(*slots.Slot)) {
	f.t.Helper()
	err := f.store.Update(context.Background(), func(current map[string]*slots.Slot) error {
		if s := current[id]; s != nil {
			fn(s)
		}
		return nil
	})
	if err != nil {
		f.t.Fatalf("update slot: %v", err)
	}
}

func (f *fixture) slots() []slots.Slot {
	f.t.Helper()
	list, err := f.store.List(context.Background())
	if err != nil {
		f.t.Fatalf("list slots: %v", err)
	}
	return list
}

func (f *fixture) mustSlot(id string) slots.Slot {
	f.t.Helper()
	for _, s := range f.slots() {
		if s.ID == id {
			return s
		}
	}
	f.t.Fatalf("slot %s is gone", id)
	return slots.Slot{}
}

func (f *fixture) pass() (bool, error) {
	return f.r.RunOnce(context.Background())
}

func (f *fixture) mustPass() bool {
	f.t.Helper()
	again, err := f.pass()
	if err != nil {
		f.t.Fatalf("pass: %v", err)
	}
	return again
}

// settle runs passes until no slot has work left.
func (f *fixture) settle(max int) {
	f.t.Helper()
	for i := 0; i < max; i++ {
		if !f.mustPass() {
			return
		}
	}
	f.t.Fatalf("still not settled after %d passes", max)
}

// labelled returns the virtax objects that belong to this cluster.
func (f *fixture) labelled() ([]virtax.Machine, []virtax.Disk) {
	ms, ds, _ := f.virt.All()
	var lm []virtax.Machine
	for _, m := range ms {
		if m.Labels[clusterLabel] == f.cfg.ClusterID {
			lm = append(lm, m)
		}
	}
	var ld []virtax.Disk
	for _, d := range ds {
		if d.Labels[clusterLabel] == f.cfg.ClusterID {
			ld = append(ld, d)
		}
	}
	return lm, ld
}

func (f *fixture) nodes() []corev1.Node {
	f.t.Helper()
	list, err := f.kube.CoreV1().Nodes().List(context.Background(), metav1.ListOptions{})
	if err != nil {
		f.t.Fatalf("list nodes: %v", err)
	}
	return list.Items
}

func envMap(stdin []byte) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(string(stdin), "\n") {
		if k, v, ok := strings.Cut(line, "="); ok {
			out[k] = v
		}
	}
	return out
}

func TestSlotsJoinThenDeleteEverything(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID, Network: "net1", CPUs: 2, Memory: 1 << 30}})
	f.installJoin()
	ids := []string{f.addSlot("g1"), f.addSlot("g1"), f.addSlot("g1")}
	f.settle(20)

	ms, ds := f.labelled()
	if len(ms) != 3 || len(ds) != 3 {
		t.Fatalf("got %d machines and %d disks, want 3 and 3", len(ms), len(ds))
	}
	names := map[string]bool{}
	for _, id := range ids {
		s := f.mustSlot(id)
		if !s.Joined {
			t.Fatalf("slot %s is not joined", id)
		}
		names[s.NodeName()] = true
	}
	for _, m := range ms {
		if !names[m.Name] {
			t.Fatalf("machine %q is not named after a slot", m.Name)
		}
		if m.Labels[attemptLabel] != "1" || m.Labels[slotLabel] == "" {
			t.Fatalf("machine labels are wrong: %v", m.Labels)
		}
	}
	if got := len(f.nodes()); got != 3 {
		t.Fatalf("got %d nodes, want 3", got)
	}

	for _, id := range ids {
		id := id
		f.setSlot(id, func(s *slots.Slot) { s.Deleting = true })
	}
	f.settle(20)

	if got := len(f.slots()); got != 0 {
		t.Fatalf("got %d slots left, want none", got)
	}
	ms, ds = f.labelled()
	if len(ms)+len(ds) != 0 {
		t.Fatalf("objects left: %d machines, %d disks", len(ms), len(ds))
	}
	if got := len(f.nodes()); got != 0 {
		t.Fatalf("%d nodes left, want none", got)
	}
	secs, err := f.kube.CoreV1().Secrets(passwordNS).List(context.Background(), metav1.ListOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if len(secs.Items) != 0 {
		t.Fatalf("%d password secrets left, want none", len(secs.Items))
	}
}

func TestSlowStartAndSlowDisksAreWaitedFor(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID}})
	f.installJoin()
	f.virt.SlowDisks = true
	f.virt.SlowStart = true
	id := f.addSlot("g1")

	if !f.mustPass() {
		t.Fatal("an unready disk must keep the loop going")
	}
	ms, ds := f.labelled()
	if len(ms) != 0 || len(ds) != 1 {
		t.Fatalf("got %d machines and %d disks, want 0 and 1", len(ms), len(ds))
	}
	if err := f.virt.SetDisk(ds[0].ID, true, ""); err != nil {
		t.Fatal(err)
	}

	if !f.mustPass() {
		t.Fatal("a starting machine must keep the loop going")
	}
	ms, _ = f.labelled()
	if len(ms) != 1 || ms[0].Phase != virtax.Stopped {
		t.Fatalf("got %d machines, want one stopped one", len(ms))
	}
	if err := f.virt.SetPhase(ms[0].ID, virtax.Running, virtax.Running); err != nil {
		t.Fatal(err)
	}

	f.mustPass()
	if s := f.mustSlot(id); !s.Joined {
		t.Fatal("slot did not join")
	}
	if again := f.mustPass(); again {
		t.Fatal("a joined slot must not ask for another quick pass")
	}
}

func TestJoinTimeoutGivesAColdSecondAttemptThenFails(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	cold := f.virt.AddDisk("cold", nil)
	f.start(map[string]Group{"g1": {Point: point.ID, ColdDisk: cold.ID, ColdCommand: []string{"/sbin/init"}}})
	// Exec succeeds but no Node ever appears.
	id := f.addSlot("g1")
	// The slot never settles while it is still trying to join.
	for i := 0; i < 5; i++ {
		if !f.mustPass() {
			t.Fatalf("pass %d did not ask for another", i+1)
		}
	}
	first := f.mustSlot(id)
	if first.Joined || first.Attempt != 1 {
		t.Fatalf("unexpected slot: %+v", first)
	}
	_, ds := f.labelled()
	if len(ds) != 1 || ds[0].Labels[attemptLabel] != "1" {
		t.Fatalf("want one attempt-1 disk, got %+v", ds)
	}

	f.advance(90 * time.Second)
	f.mustPass()
	s := f.mustSlot(id)
	if s.Attempt != 2 || !s.Cold || s.Error != nil {
		t.Fatalf("want a cold second attempt, got %+v", s)
	}
	if s.AttemptStarted != f.getNow() {
		t.Fatal("the second attempt did not start now")
	}
	if s.NodeName() == first.NodeName() {
		t.Fatal("the second attempt kept the old node name")
	}

	for i := 0; i < 5; i++ {
		f.mustPass()
	}
	ms, ds := f.labelled()
	if len(ms) != 1 || len(ds) != 1 {
		t.Fatalf("got %d machines, %d disks, want one of each", len(ms), len(ds))
	}
	if ms[0].Name != s.NodeName() || ms[0].Labels[attemptLabel] != "2" {
		t.Fatalf("machine %+v is not attempt 2", ms[0])
	}

	f.advance(90 * time.Second)
	f.mustPass()
	s = f.mustSlot(id)
	if s.Error == nil || s.Error.Class != slots.ClassOther || s.Error.Code != "JoinTimeout" {
		t.Fatalf("want JoinTimeout, got %+v", s.Error)
	}
}

func TestNoRoomFailsAtOnceAndCleansUp(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID}})
	f.installJoin()
	f.virt.Before = func(op string) error {
		if op == "CreateMachine" {
			return fmt.Errorf("%w: full", virtax.ErrNoRoom)
		}
		return nil
	}
	id := f.addSlot("g1")
	f.mustPass()

	s := f.mustSlot(id)
	if s.Error == nil || s.Error.Class != slots.ClassOutOfResources || s.Error.Code != "NoRoom" {
		t.Fatalf("want NoRoom, got %+v", s.Error)
	}
	f.mustPass()
	ms, ds := f.labelled()
	if len(ms)+len(ds) != 0 {
		t.Fatalf("objects left: %d machines, %d disks", len(ms), len(ds))
	}
}

func TestMissingOrFailedPointGoesCold(t *testing.T) {
	cases := []struct {
		name  string
		point func(*virtaxfake.Fake) string
	}{
		{"missing", func(*virtaxfake.Fake) string { return "no-such-point" }},
		{"failed", func(f *virtaxfake.Fake) string { return f.AddPointUnready("", "broken").ID }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			f := newFixture(t)
			cold := f.virt.AddDisk("cold", nil)
			f.start(map[string]Group{"g1": {
				Point:       tc.point(f.virt),
				ColdDisk:    cold.ID,
				ColdCommand: []string{"/sbin/init"},
			}})
			id := f.addSlot("g1")
			f.mustPass()

			s := f.mustSlot(id)
			if !s.Cold {
				t.Fatal("slot is not cold")
			}
			_, ds := f.labelled()
			if len(ds) != 1 {
				t.Fatalf("got %d disks, want 1", len(ds))
			}
			f.mustPass()
			ms, _ := f.labelled()
			if len(ms) != 1 {
				t.Fatalf("got %d machines, want 1", len(ms))
			}
		})
	}
}

func TestKubernetesUnreachableChangesNothing(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID}})
	f.installJoin()
	f.addSlot("g1")
	f.kube.PrependReactor("get", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		return true, nil, errors.New("apiserver down")
	})
	var mu sync.Mutex
	var ops []string
	f.virt.Before = func(op string) error {
		mu.Lock()
		ops = append(ops, op)
		mu.Unlock()
		return nil
	}

	if _, err := f.pass(); err == nil {
		t.Fatal("want an error when Kubernetes is unreachable")
	}
	ms, ds := f.labelled()
	if len(ms)+len(ds) != 0 {
		t.Fatalf("objects left: %d machines, %d disks", len(ms), len(ds))
	}
	for _, op := range ops {
		if op != "ListMachines" && op != "ListDisks" {
			t.Fatalf("unexpected virtax call %s", op)
		}
	}
}

func TestMachineLostRetiresSlotAfterThreePasses(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID}})
	f.installJoin()
	id := f.addSlot("g1")
	f.settle(10)

	ms, _ := f.labelled()
	if len(ms) != 1 {
		t.Fatalf("got %d machines, want 1", len(ms))
	}
	if err := f.virt.ForceRemove(ms[0].ID); err != nil {
		t.Fatal(err)
	}

	for i := 0; i < 2; i++ {
		if !f.mustPass() {
			t.Fatalf("pass %d: a joined slot with a lost machine must keep the loop going", i+1)
		}
		if f.mustSlot(id).Deleting {
			t.Fatalf("slot was deleted after %d passes", i+1)
		}
	}
	f.mustPass()
	if !f.mustSlot(id).Deleting {
		t.Fatal("slot was not deleted after three passes")
	}
	f.settle(10)
	if got := len(f.slots()); got != 0 {
		t.Fatalf("got %d slots left, want none", got)
	}
}

func TestTokenNeverLeaks(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID, Labels: map[string]string{"team": "a"}}})
	f.virt.OnExec = func(m virtax.Machine, argv []string, stdin []byte) (virtax.ExecResult, error) {
		f.recordExec(argv, stdin)
		return virtax.ExecResult{ExitCode: 1, Stderr: []byte("refused token " + testToken)}, nil
	}
	f.addSlot("g1")
	for i := 0; i < 2; i++ {
		again, err := f.pass()
		if err != nil {
			if strings.Contains(err.Error(), testToken) {
				t.Fatalf("error leaks the token: %v", err)
			}
		}
		if !again {
			t.Fatal("a slot that cannot hand over its identity must keep the loop going")
		}
	}

	if logs := f.logs.String(); strings.Contains(logs, testToken) {
		t.Fatalf("logs leak the token: %s", logs)
	}
	f.mu.Lock()
	argv, stdin := f.argv, f.stdin
	f.mu.Unlock()
	if len(stdin) == 0 {
		t.Fatal("identity was never handed over")
	}
	for _, a := range argv {
		for _, arg := range a {
			if strings.Contains(arg, testToken) {
				t.Fatalf("argv leaks the token: %v", a)
			}
		}
	}
	if !strings.Contains(string(stdin[0]), "TOKEN="+testToken+"\n") {
		t.Fatal("the identity does not carry the token on stdin")
	}
	if !strings.Contains(string(stdin[0]), "LABELS=team=a,warmnode.dev/group=g1\n") {
		t.Fatalf("labels are not the sorted group set: %s", stdin[0])
	}
	ms, ds := f.labelled()
	if len(ms) != 1 || len(ds) != 1 {
		t.Fatalf("got %d machines and %d disks, want one of each", len(ms), len(ds))
	}
	for k, v := range ms[0].Labels {
		if strings.Contains(k, testToken) || strings.Contains(v, testToken) {
			t.Fatalf("machine labels leak the token: %v", ms[0].Labels)
		}
	}
	for k, v := range ds[0].Labels {
		if strings.Contains(k, testToken) || strings.Contains(v, testToken) {
			t.Fatalf("disk labels leak the token: %v", ds[0].Labels)
		}
	}
}
