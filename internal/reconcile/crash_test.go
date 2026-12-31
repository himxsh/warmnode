package reconcile

// This test proves that killing the process after any single virtax call leaves
// a state a freshly built Reconciler can finish without duplicates.

import (
	"context"
	"fmt"
	"log/slog"
	"strconv"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/himxsh/warmnode/internal/slots"
)

// The Kubernetes writes the reconciler makes.
const (
	cmUpdate = "update configmaps"
	nodeDel  = "delete nodes"
	secDel   = "delete secrets"
)

// killer stands in for a dead process: at the Nth virtax call (or Kubernetes
// write, when kube is set) that call and every later one fail, the context dies
// and Kubernetes writes fail too.
type killer struct {
	mu            sync.Mutex
	target, calls int // target 0 means no crash armed
	fired, writes bool
	kube, active  bool            // kube: count writes; active: a reconciler runs
	ops           map[string]bool // ops a crash landed on
	cancel        context.CancelFunc
	tmu           sync.Mutex // serialises the reactor's read-check-write
}

func (k *killer) call(op string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.count(op, !k.kube, "call")
}

// write is call for a Kubernetes write: only writes made while a reconciler
// runs count.
func (k *killer) write(op string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.count(op, k.kube && k.active, "write")
}

// count kills at the Nth counted op; uncounted ops only fail once dead.
func (k *killer) count(op string, counted bool, what string) error {
	if k.target == 0 {
		return nil
	}
	if counted {
		k.calls++
		if !k.fired && k.calls >= k.target {
			k.fired, k.writes, k.ops[op] = true, true, true
			k.cancel()
		}
	}
	if k.fired {
		return fmt.Errorf("killed at %s %s %d", op, what, k.calls)
	}
	return nil
}

// begin lets Kubernetes writes count, end stops it so the test's own writes
// (addSlot, setSlot, installJoin) are neither counted nor killed.
func (k *killer) begin() { k.mu.Lock(); k.active = true; k.mu.Unlock() }
func (k *killer) end()   { k.mu.Lock(); k.active = false; k.mu.Unlock() }

func (k *killer) arm(n int, cancel context.CancelFunc) {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.target, k.writes, k.cancel = n, false, cancel
	if n > 0 { // a new crash also forgets earlier ones
		k.calls, k.fired = 0, false
	}
}

// stop ends the crash so a new process may use the same fakes.
func (k *killer) stop() {
	k.mu.Lock()
	defer k.mu.Unlock()
	k.target, k.writes = 0, false
}

func (k *killer) writeErr() error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.writes {
		return fmt.Errorf("process is dead")
	}
	return nil
}

func (k *killer) crashed() bool {
	k.mu.Lock()
	defer k.mu.Unlock()
	return k.fired
}

// settled reports whether every wanted slot is joined and no deletion is left.
func settled(f *fixture) bool {
	for _, s := range f.slots() {
		if s.Deleting || !s.Joined {
			return false
		}
	}
	return true
}

// converge runs bounded passes until the slots are settled and no pass wants more.
func converge(f *fixture, ctx context.Context) error {
	for i := 0; i < 50; i++ {
		again, err := f.r.RunOnce(ctx)
		if err != nil {
			return err
		}
		if settled(f) && !again {
			return nil
		}
	}
	return fmt.Errorf("not converged after 50 passes")
}

// check proves machines, nodes and slots are one-to-one, each machine has its
// own disk and all names and provider IDs are distinct.
func check(t *testing.T, f *fixture, want int) {
	t.Helper()
	ms, ds := f.labelled()
	ns, ss := f.nodes(), f.slots()
	if len(ms) != want || len(ns) != want || len(ss) != want || len(ds) != want {
		t.Fatalf("got %d machines, %d nodes, %d slots, %d disks, want %d of each",
			len(ms), len(ns), len(ss), len(ds), want)
	}
	seen := map[string]bool{}
	unique := func(what, name string) {
		if name == "" || seen[what+name] {
			t.Fatalf("%s %q is empty or repeated", what, name)
		}
		seen[what+name] = true
	}
	for _, m := range ms {
		unique("machine", m.Name)
	}
	for _, d := range ds {
		unique("disk", d.Name)
	}
	for _, n := range ns {
		unique("provider ID", n.Spec.ProviderID)
	}
}

// crashEnv is one run of the scenario with a killer wired into the shared fakes.
type crashEnv struct {
	t      *testing.T
	f      *fixture
	kill   *killer
	ctx    context.Context
	cancel context.CancelFunc
}

// newCrashEnv builds the fakes; kube switches the killer from virtax calls to
// Kubernetes writes.
func newCrashEnv(t *testing.T, kill *killer, before, kube bool) *crashEnv {
	t.Helper()
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID, Network: "net1", CPUs: 2, Memory: 1 << 30}})
	f.installJoin()
	if kube {
		kill.kube = true
	} else if before {
		f.virt.Before = kill.call // die before the call is applied
	} else {
		f.virt.After = kill.call // die after it was applied
	}
	f.kube.PrependReactor("*", "*", func(action k8stesting.Action) (bool, runtime.Object, error) {
		return kill.react(f, before, action)
	})
	e := &crashEnv{t: t, f: f, kill: kill}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	kill.arm(0, e.cancel)
	return e
}

// react fails Kubernetes writes once the process is dead. The fake clientset
// stops at the first reactor that handles an action, so in kube mode the write
// is done here through the Tracker before the error is returned.
func (k *killer) react(f *fixture, applied bool, action k8stesting.Action) (bool, runtime.Object, error) {
	op, isWrite := kubeWrite(action)
	if !isWrite {
		return false, nil, nil
	}
	if !k.kube {
		if err := k.writeErr(); err != nil {
			return true, nil, err
		}
		return false, nil, nil
	}
	if !applied {
		if err := k.write(op); err != nil {
			return true, nil, err // die before the write
		}
		return false, nil, nil
	}
	obj, err := k.apply(f, action)
	if err != nil {
		return true, nil, err // the write did not happen: not a crash point
	}
	if dead := k.write(op); dead != nil {
		return true, obj, dead // the write happened, then the process died
	}
	return true, obj, nil
}

// kubeWrite names the reconciler's Kubernetes writes; reads and other kinds
// are left alone.
func kubeWrite(action k8stesting.Action) (string, bool) {
	switch a := action.(type) {
	case k8stesting.UpdateAction:
		if a.GetResource().Resource == "configmaps" {
			return cmUpdate, true
		}
	case k8stesting.DeleteAction:
		switch a.GetResource().Resource {
		case "nodes":
			return nodeDel, true
		case "secrets":
			return secDel, true
		}
	}
	return "", false
}

// apply performs the write the reactor swallowed, as newFixture does for
// configmaps.
func (k *killer) apply(f *fixture, action k8stesting.Action) (runtime.Object, error) {
	k.tmu.Lock() // like newFixture: one read-check-write at a time
	defer k.tmu.Unlock()
	gvr := action.GetResource()
	switch a := action.(type) {
	case k8stesting.UpdateAction:
		update := a.GetObject().(*corev1.ConfigMap)
		obj, err := f.kube.Tracker().Get(gvr, update.Namespace, update.Name)
		if err != nil {
			return nil, err
		}
		current := obj.(*corev1.ConfigMap)
		if update.ResourceVersion != current.ResourceVersion {
			return nil, apierrors.NewConflict(gvr.GroupResource(), update.Name,
				fmt.Errorf("resourceVersion %q, want %q", update.ResourceVersion, current.ResourceVersion))
		}
		next := update.DeepCopy()
		rv, _ := strconv.Atoi(current.ResourceVersion)
		next.ResourceVersion = strconv.Itoa(rv + 1)
		if err := f.kube.Tracker().Update(gvr, next, next.Namespace); err != nil {
			return nil, err
		}
		return next, nil
	case k8stesting.DeleteAction:
		err := f.kube.Tracker().Delete(gvr, a.GetNamespace(), a.GetName())
		if apierrors.IsNotFound(err) {
			err = nil
		}
		return nil, err
	}
	return nil, nil
}

// finish converges, replacing the dead Reconciler once if the crash hit.
func (e *crashEnv) finish() {
	e.t.Helper()
	e.kill.begin()
	err := converge(e.f, e.ctx)
	e.kill.end()
	if err == nil {
		return
	} else if !e.kill.crashed() {
		e.t.Fatalf("converge: %v", err)
	}
	e.kill.stop()
	e.cancel()
	// A new process: fresh context, no cached identities, working writes.
	e.ctx, e.cancel = context.WithCancel(context.Background())
	e.kill.arm(0, e.cancel)
	e.f.r = New(e.f.cfg, e.f.virt, e.f.kube, e.f.store)
	e.f.r.log = slog.New(slog.NewTextHandler(&e.f.logs, nil))
	e.kill.begin()
	err = converge(e.f, e.ctx)
	e.kill.end()
	if err != nil {
		e.t.Fatalf("after restart: %v", err)
	}
}

// run plays the scenario: two slots, one deleted, and reports whether it crashed.
func (e *crashEnv) run(n int) {
	e.kill.arm(n, e.cancel)
	ids := []string{e.f.addSlot("g1"), e.f.addSlot("g1")}
	e.finish()
	check(e.t, e.f, 2)
	e.f.setSlot(ids[0], func(s *slots.Slot) { s.Deleting = true })
	e.finish()
	check(e.t, e.f, 1)
}

func TestCrashSweep(t *testing.T) {
	hits := map[string]bool{}
	for _, tc := range []struct {
		mode   string
		before bool
	}{{"not applied", true}, {"applied", false}} {
		for n := 1; ; n++ {
			kill := &killer{ops: map[string]bool{}}
			ok := t.Run(fmt.Sprintf("%s/N=%d", tc.mode, n), func(t *testing.T) {
				newCrashEnv(t, kill, tc.before, false).run(n)
			})
			if !ok {
				return
			}
			for op := range kill.ops {
				hits[op] = true
			}
			if !kill.crashed() {
				break // a run survived: every call has now been crashed after
			}
		}
	}
	for _, op := range []string{"CopyDisk", "CreateMachine", "Exec", "StopMachine", "RemoveMachine", "RemoveDisk"} {
		if !hits[op] {
			t.Errorf("the sweep never crashed at %s", op)
		}
	}
}

func TestCrashSweepKubernetesWrites(t *testing.T) {
	for _, tc := range []struct {
		mode   string
		before bool
	}{{"not applied", true}, {"applied", false}} {
		seen := map[string]bool{}
		for n := 1; ; n++ {
			kill := &killer{ops: map[string]bool{}}
			ok := t.Run(fmt.Sprintf("%s-writes/N=%d", tc.mode, n), func(t *testing.T) {
				newCrashEnv(t, kill, tc.before, true).run(n)
			})
			if !ok {
				return
			}
			for op := range kill.ops {
				seen[op] = true
			}
			if !kill.crashed() {
				break // a run survived: every write has now been crashed after
			}
		}
		for _, op := range []string{cmUpdate, nodeDel, secDel} {
			if !seen[op] {
				t.Errorf("%s: the sweep never crashed at %s", tc.mode, op)
			}
		}
	}
}
