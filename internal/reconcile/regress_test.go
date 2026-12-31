package reconcile

// Regression tests for reconciler rules that no other test covers.

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/himxsh/warmnode/internal/slots"
	"github.com/himxsh/warmnode/internal/virtax"
)

// joinFixture starts a one-point group and adds one slot to it.
func joinFixture(t *testing.T, g Group) (*fixture, string) {
	f := newFixture(t)
	if g.Point == "" {
		g.Point = f.virt.AddPoint("").ID
	}
	f.start(map[string]Group{"g1": g})
	return f, f.addSlot("g1")
}

// readyNode makes a Ready Node with that name and provider ID.
func readyNode(t *testing.T, f *fixture, name, providerID string) {
	t.Helper()
	n := &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: name}, Spec: corev1.NodeSpec{ProviderID: providerID}}
	n.Status.Conditions = []corev1.NodeCondition{{Type: corev1.NodeReady, Status: corev1.ConditionTrue}}
	if _, err := f.kube.CoreV1().Nodes().Create(context.Background(), n, metav1.CreateOptions{}); err != nil {
		t.Fatalf("create node: %v", err)
	}
}

func hasNode(t *testing.T, f *fixture, name string) bool {
	t.Helper()
	_, err := f.kube.CoreV1().Nodes().Get(context.Background(), name, metav1.GetOptions{})
	return err == nil
}

func TestStaleAttemptGoesAfterSecondAttemptJoined(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	cold := f.virt.AddDisk("cold", nil)
	f.start(map[string]Group{"g1": {Point: point.ID, ColdDisk: cold.ID, ColdCommand: []string{"/sbin/init"}}})
	f.installJoin()
	id := f.addSlot("g1")
	first := f.mustSlot(id)
	// A leftover disk and Node of attempt 1 while the slot is at attempt 2.
	if _, err := f.virt.CopyDisk(context.Background(), point.BootDisk, first.NodeName(), f.r.objectLabels(first)); err != nil {
		t.Fatal(err)
	}
	readyNode(t, f, first.NodeName(), first.ProviderID())
	f.setSlot(id, func(s *slots.Slot) { s.Attempt, s.Cold = 2, true })

	f.settle(20)
	s := f.mustSlot(id)
	if !s.Joined || s.Attempt != 2 || hasNode(t, f, first.NodeName()) || !hasNode(t, f, s.NodeName()) {
		t.Fatalf("slot %+v: want a joined attempt 2 and only its own node", s)
	}
	if _, ds := f.labelled(); len(ds) != 1 || ds[0].Labels[attemptLabel] != "2" {
		t.Fatalf("want only the attempt-2 disk, got %+v", ds)
	}
	check(t, f, 1)
}

func TestNodeJoinedWhileProviderWasDownJoinsAtOnce(t *testing.T) {
	f, id := joinFixture(t, Group{})
	// The identity is handed over but no Node exists yet.
	f.virt.OnExec = func(virtax.Machine, []string, []byte) (virtax.ExecResult, error) {
		return virtax.ExecResult{}, nil
	}
	f.mustPass()
	s := f.mustSlot(id)
	if s.Joined || s.Attempt != 1 {
		t.Fatalf("unexpected slot: %+v", s)
	}
	readyNode(t, f, s.NodeName(), s.ProviderID())
	f.advance(time.Hour)
	// A new process reads the Node before it looks at the join timeout.
	f.r = New(f.cfg, f.virt, f.kube, f.store)
	f.mustPass()

	s = f.mustSlot(id)
	if !s.Joined || s.Attempt != 1 || s.Cold || s.Error != nil {
		t.Fatalf("want a joined attempt 1, got %+v", s)
	}
	if ms, _ := f.labelled(); len(ms) != 1 || ms[0].Phase != virtax.Running {
		t.Fatalf("want one running machine, got %+v", ms)
	}
	check(t, f, 1)
}

func TestNodeBackDuringRemoveDiskKeepsTheSlot(t *testing.T) {
	f, id := joinFixture(t, Group{})
	f.installJoin()
	f.settle(10)
	s := f.mustSlot(id)
	// The kubelet registers its Node again right after the disk went.
	var once sync.Once
	f.virt.After = func(op string) error {
		if op == "RemoveDisk" {
			once.Do(func() { readyNode(t, f, s.NodeName(), s.ProviderID()) })
		}
		return nil
	}
	f.setSlot(id, func(x *slots.Slot) { x.Deleting = true })
	f.mustPass()
	if x := f.mustSlot(id); !x.Deleting || !hasNode(t, f, s.NodeName()) {
		t.Fatal("the slot or its node vanished")
	}
	f.settle(10)
	if len(f.slots()) != 0 || hasNode(t, f, s.NodeName()) {
		t.Fatal("the returned node or its slot survived")
	}
}

func TestTeardownOrder(t *testing.T) {
	f, id := joinFixture(t, Group{})
	f.installJoin()
	f.settle(10)

	var mu sync.Mutex
	var ops []string
	record := func(op string) {
		mu.Lock()
		ops = append(ops, op)
		mu.Unlock()
	}
	f.virt.Before = func(op string) error {
		switch op {
		case "StopMachine", "RemoveMachine", "RemoveDisk":
			record(op)
		}
		return nil
	}
	f.kube.PrependReactor("delete", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
		record("DeleteNode")
		return false, nil, nil
	})
	f.setSlot(id, func(s *slots.Slot) { s.Deleting = true })
	f.mustPass()

	if want := []string{"StopMachine", "RemoveMachine", "DeleteNode", "RemoveDisk"}; fmt.Sprint(ops) != fmt.Sprint(want) {
		t.Fatalf("teardown order %v, want %v", ops, want)
	}
}

func TestUnusablePointWithDiskButNoMachineGoesCold(t *testing.T) {
	f := newFixture(t)
	point := f.virt.AddPoint("")
	cold := f.virt.AddDisk("cold", nil)
	f.start(map[string]Group{"g1": {Point: point.ID, ColdDisk: cold.ID, ColdCommand: []string{"/sbin/init"}}})
	id := f.addSlot("g1")
	f.installJoin()
	f.virt.SlowDisks = true
	f.mustPass()
	_, ds := f.labelled()
	if len(ds) != 1 || ds[0].Labels[attemptLabel] != "1" {
		t.Fatalf("want one attempt-1 disk, got %+v", ds)
	}
	old := ds[0]
	// The point disappears before a machine was made from that disk.
	f.virt.Before = func(op string) error {
		if op == "GetPoint" {
			return fmt.Errorf("%w: dropped", virtax.ErrNotFound)
		}
		return nil
	}
	f.mustPass()
	if s := f.mustSlot(id); s.Attempt != 2 || !s.Cold || s.Error != nil {
		t.Fatalf("want a cold attempt 2, got %+v", s)
	}
	f.virt.Before = nil
	f.mustPass() // drops the attempt-1 disk and copies the cold one
	if _, ds = f.labelled(); len(ds) != 1 || ds[0].Labels[attemptLabel] != "2" || ds[0].ID == old.ID {
		t.Fatalf("want only a new attempt-2 disk, got %+v", ds)
	}
	if err := f.virt.SetDisk(ds[0].ID, true, ""); err != nil {
		t.Fatal(err)
	}
	f.mustPass()
	if ms, _ := f.labelled(); len(ms) != 1 || ms[0].Labels[attemptLabel] != "2" {
		t.Fatalf("want one attempt-2 machine, got %+v", ms)
	}
	check(t, f, 1)
}

func TestUnknownOutcomeIsNotDuplicated(t *testing.T) {
	for _, tc := range []struct {
		op      string
		applied bool
	}{{"CopyDisk", false}, {"CopyDisk", true}, {"CreateMachine", false}, {"CreateMachine", true}} {
		t.Run(fmt.Sprintf("%s/applied=%v", tc.op, tc.applied), func(t *testing.T) {
			f, _ := joinFixture(t, Group{})
			f.installJoin()
			var once sync.Once
			fired := false
			fail := func(op string) error {
				var err error
				if op == tc.op {
					once.Do(func() { fired, err = true, fmt.Errorf("%w: lost reply", virtax.ErrOutcomeUnknown) })
				}
				return err
			}
			if tc.applied {
				f.virt.After = fail
			} else {
				f.virt.Before = fail
			}
			f.mustPass()
			f.virt.Before, f.virt.After = nil, nil
			f.settle(20)
			if !fired {
				t.Fatalf("%s was never called", tc.op)
			}
			check(t, f, 1)
		})
	}
}

func TestDuplicatesAreCleanedAndForeignObjectsStay(t *testing.T) {
	f, id := joinFixture(t, Group{})
	ctx := context.Background()
	f.virt.SlowDisks = true
	f.mustPass()
	slot := f.mustSlot(id)
	labels := f.r.objectLabels(slot)
	_, ds := f.labelled()
	if len(ds) != 1 {
		t.Fatalf("got %d disks, want 1", len(ds))
	}
	old := ds[0]
	dup, err := f.virt.CopyDisk(ctx, f.virt.AddDisk("src", nil).ID, slot.NodeName(), labels)
	if err != nil {
		t.Fatal(err)
	}
	for _, d := range []string{old.ID, dup.ID} {
		if err := f.virt.SetDisk(d, true, ""); err != nil {
			t.Fatal(err)
		}
	}
	f.mustPass() // drops the newer disk, makes the machine from the older one
	ms, ds := f.labelled()
	if len(ds) != 1 || ds[0].ID != old.ID || len(ms) != 1 {
		t.Fatalf("want the older disk and one machine, got %+v %+v", ms, ds)
	}
	first := ms[0]
	// A second machine of the slot, on a disk of its own.
	spare := f.virt.AddDisk("spare", nil)
	if _, err := f.virt.CreateMachine(ctx, virtax.MachineSpec{Name: slot.NodeName(), Labels: labels, Disk: spare.ID}); err != nil {
		t.Fatal(err)
	}
	f.mustPass() // drops the newer machine
	if ms, _ = f.labelled(); len(ms) != 1 || ms[0].ID != first.ID {
		t.Fatalf("want the older machine %s, got %+v", first.ID, ms)
	}
	// Kept: no slot label, another cluster, no labels. Removed: a vanished slot.
	keptM, keptD := map[string]bool{}, map[string]bool{}
	for _, ls := range []map[string]string{
		{clusterLabel: f.cfg.ClusterID}, {clusterLabel: "c2", slotLabel: id}, nil,
		{clusterLabel: f.cfg.ClusterID, slotLabel: "gone", attemptLabel: "1"},
	} {
		d := f.virt.AddDisk("dup", ls)
		m, err := f.virt.CreateMachine(ctx, virtax.MachineSpec{Name: "dup", Labels: ls, Disk: d.ID})
		if err != nil {
			t.Fatal(err)
		}
		if ls[slotLabel] != "gone" {
			keptM[m.ID], keptD[d.ID] = true, true
		}
	}
	f.mustPass()
	allM, allD, _ := f.virt.All()
	// Machines: the slot's and three foreign ones. Disks: those four, the point's
	// boot disk, src and spare. Nothing of the vanished slot.
	if len(allM) != 4 || len(allD) != 7 {
		t.Fatalf("got %d machines and %d disks, want 4 and 7", len(allM), len(allD))
	}
	for _, m := range allM {
		delete(keptM, m.ID)
	}
	for _, d := range allD {
		delete(keptD, d.ID)
	}
	if len(keptM)+len(keptD) != 0 {
		t.Fatalf("foreign objects were removed: %v %v", keptM, keptD)
	}
}

// ctxAPI cuts an Exec off when its context dies; the fake ignores contexts.
type ctxAPI struct{ virtax.API }

func (c ctxAPI) Exec(ctx context.Context, id string, argv []string, stdin []byte) (virtax.ExecResult, error) {
	type result struct {
		res virtax.ExecResult
		err error
	}
	done := make(chan result, 1)
	go func() {
		res, err := c.API.Exec(ctx, id, argv, stdin)
		done <- result{res, err}
	}()
	select {
	case r := <-done:
		return r.res, r.err
	case <-ctx.Done():
		return virtax.ExecResult{}, ctx.Err()
	}
}

func TestHangingExecDoesNotBlockThePass(t *testing.T) {
	f, id := joinFixture(t, Group{})
	block := make(chan struct{})
	defer close(block)
	f.virt.OnExec = func(virtax.Machine, []string, []byte) (virtax.ExecResult, error) {
		<-block
		return virtax.ExecResult{}, nil
	}
	f.r.virt = ctxAPI{f.virt}
	f.r.execTimeout = 20 * time.Millisecond

	start := time.Now()
	f.mustPass() // disk and machine
	f.mustPass() // hanging Exec
	if d := time.Since(start); d > 5*time.Second {
		t.Fatalf("the passes took %s", d)
	}
	if s := f.mustSlot(id); s.Joined {
		t.Fatal("a slot joined without an identity handover")
	}
	if ms, ds := f.labelled(); len(ms) != 1 || len(ds) != 1 {
		t.Fatalf("got %d machines and %d disks, want one of each", len(ms), len(ds))
	}
}
