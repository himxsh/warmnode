package reconcile

// This test proves that killing the process after any single virtax call leaves
// a state a freshly built Reconciler can finish without duplicates.

import (
	"context"
	"fmt"
	"log/slog"
	"sync"
	"testing"

	"k8s.io/apimachinery/pkg/runtime"
	k8stesting "k8s.io/client-go/testing"

	"github.com/himxsh/warmnode/internal/slots"
)

// killer stands in for a dead process: at the Nth virtax call that call and
// every later one fail, the context dies and Kubernetes writes fail too.
type killer struct {
	mu            sync.Mutex
	target, calls int // target 0 means no crash armed
	fired, writes bool
	ops           map[string]bool // ops a crash landed on
	cancel        context.CancelFunc
}

func (k *killer) call(op string) error {
	k.mu.Lock()
	defer k.mu.Unlock()
	if k.target == 0 {
		return nil
	}
	k.calls++
	if !k.fired && k.calls >= k.target {
		k.fired, k.writes, k.ops[op] = true, true, true
		k.cancel()
	}
	if k.fired {
		return fmt.Errorf("killed at %s call %d", op, k.calls)
	}
	return nil
}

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

func newCrashEnv(t *testing.T, kill *killer, before bool) *crashEnv {
	t.Helper()
	f := newFixture(t)
	point := f.virt.AddPoint("")
	f.start(map[string]Group{"g1": {Point: point.ID, Network: "net1", CPUs: 2, Memory: 1 << 30}})
	f.installJoin()
	if before {
		f.virt.Before = kill.call // die before the call is applied
	} else {
		f.virt.After = kill.call // die after it was applied
	}
	for _, verb := range []string{"create", "update", "delete"} {
		f.kube.PrependReactor(verb, "*", func(k8stesting.Action) (bool, runtime.Object, error) {
			if err := kill.writeErr(); err != nil {
				return true, nil, err
			}
			return false, nil, nil
		})
	}
	e := &crashEnv{t: t, f: f, kill: kill}
	e.ctx, e.cancel = context.WithCancel(context.Background())
	kill.arm(0, e.cancel)
	return e
}

// finish converges, replacing the dead Reconciler once if the crash hit.
func (e *crashEnv) finish() {
	e.t.Helper()
	if err := converge(e.f, e.ctx); err == nil {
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
	if err := converge(e.f, e.ctx); err != nil {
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
				newCrashEnv(t, kill, tc.before).run(n)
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
