package virtaxfake

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/himxsh/warmnode/internal/virtax"
)

func ctx() context.Context { return context.Background() }

func TestNamesAreNotUnique(t *testing.T) {
	f := New()
	p := f.AddPoint("")
	spec := func() virtax.MachineSpec {
		return virtax.MachineSpec{Name: "node", Point: p.ID, Disk: f.AddDisk("copy", nil).ID}
	}
	a, err := f.CreateMachine(ctx(), spec())
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.CreateMachine(ctx(), spec())
	if err != nil {
		t.Fatal(err)
	}
	if a.ID == b.ID {
		t.Fatalf("ids collide: %s", a.ID)
	}
	if a.Name != b.Name {
		t.Fatalf("names %q and %q", a.Name, b.Name)
	}
	ms, _, _ := f.All()
	if len(ms) != 2 {
		t.Fatalf("got %d machines", len(ms))
	}
	for i := 1; i < len(ms); i++ {
		if !ms[i].Made.After(ms[i-1].Made) {
			t.Fatalf("Made not strictly increasing: %v then %v", ms[i-1].Made, ms[i].Made)
		}
	}
}

func TestRemoveNeedsStoppedAndKeepsDisk(t *testing.T) {
	f := New()
	d := f.AddDisk("oci", nil)
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: d.ID, CPUs: 2, Memory: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	if m.Phase != virtax.Running {
		t.Fatalf("phase %q", m.Phase)
	}
	if err := f.RemoveMachine(ctx(), m.ID); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("remove running: %v", err)
	}
	if err := f.StopMachine(ctx(), m.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.RemoveMachine(ctx(), m.ID); err != nil {
		t.Fatal(err)
	}
	if _, err := f.ListMachines(ctx(), nil); err != nil {
		t.Fatal(err)
	}
	ds, err := f.ListDisks(ctx(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(ds) != 1 || ds[0].ID != d.ID {
		t.Fatalf("disk did not survive: %+v", ds)
	}
}

func TestDiskInUse(t *testing.T) {
	f := New()
	d := f.AddDisk("oci", nil)
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: d.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.RemoveDisk(ctx(), d.ID); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("remove disk in use: %v", err)
	}
	if err := f.ForceRemove(m.ID); err != nil { // bypasses the stopped rule
		t.Fatal(err)
	}
	if err := f.RemoveDisk(ctx(), d.ID); err != nil {
		t.Fatal(err)
	}
}

func TestForkNeedsReadyPoint(t *testing.T) {
	f := New()
	bad := f.AddPointUnready("", "boot failed")
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: bad.ID, Disk: f.AddDisk("copy", nil).ID}); !errors.Is(err, virtax.ErrInvalid) {
		t.Fatalf("forked an unready point: %v", err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: "missing", Disk: f.AddDisk("copy", nil).ID}); !errors.Is(err, virtax.ErrNotFound) {
		t.Fatalf("unknown point: %v", err)
	}
	good := f.AddPoint("")
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: good.ID, Disk: f.AddDisk("copy", nil).ID}); err != nil {
		t.Fatal(err)
	}
}

func TestDiskAlwaysRequired(t *testing.T) {
	f := New()
	p := f.AddPoint("")
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID}); !errors.Is(err, virtax.ErrInvalid) {
		t.Fatalf("fork without disk: %v", err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: p.BootDisk, Point: p.ID}); !errors.Is(err, virtax.ErrInvalid) {
		t.Fatalf("fork from the point's own boot disk: %v", err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n"}); !errors.Is(err, virtax.ErrInvalid) {
		t.Fatalf("empty spec: %v", err)
	}
}

func TestDiskUsedTwice(t *testing.T) {
	f := New()
	d := f.AddDisk("oci", nil)
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: d.ID}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: d.ID}); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("disk used twice: %v", err)
	}

	p := f.AddPoint("")
	cd := f.AddDisk("copy", nil)
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID, Disk: cd.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.RemoveDisk(ctx(), cd.ID); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("fork disk removed: %v", err)
	}
	if err := f.ForceRemove(m.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.RemoveDisk(ctx(), cd.ID); err != nil {
		t.Fatal(err)
	}
}

func TestWanted(t *testing.T) {
	f := New()
	d := f.AddDisk("oci", nil)
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: d.ID})
	if err != nil {
		t.Fatal(err)
	}
	if m.Wanted != virtax.Running {
		t.Fatalf("wanted after create: %q", m.Wanted)
	}
	if err := f.StopMachine(ctx(), m.ID); err != nil {
		t.Fatal(err)
	}
	if ms, _, _ := f.All(); ms[0].Wanted != virtax.Stopped {
		t.Fatalf("wanted after stop: %q", ms[0].Wanted)
	}
	if err := f.SetPhase(m.ID, virtax.Paused, virtax.Running); err != nil {
		t.Fatal(err)
	}
	if err := f.ForceStop(m.ID); err != nil {
		t.Fatal(err)
	}
	if ms, _, _ := f.All(); ms[0].Wanted != virtax.Stopped || ms[0].Phase != virtax.Stopped {
		t.Fatalf("after force stop: %+v", ms[0])
	}
}

func TestSlowStart(t *testing.T) {
	f := New()
	f.SlowStart = true
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: f.AddDisk("oci", nil).ID})
	if err != nil {
		t.Fatal(err)
	}
	if m.Phase != virtax.Stopped || m.Wanted != virtax.Running {
		t.Fatalf("slow start: %+v", m)
	}
	if _, err := f.Exec(ctx(), m.ID, []string{"true"}, nil); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("exec on stopped machine: %v", err)
	}
	if err := f.SetPhase(m.ID, virtax.Running, virtax.Running); err != nil {
		t.Fatal(err)
	}
	if _, err := f.Exec(ctx(), m.ID, []string{"true"}, nil); err != nil {
		t.Fatal(err)
	}
}

func TestSlowDisks(t *testing.T) {
	f := New()
	src := f.AddDisk("boot", nil)
	f.SlowDisks = true
	cp, err := f.CopyDisk(ctx(), src.ID, "copy", nil)
	if err != nil {
		t.Fatal(err)
	}
	if cp.Ready {
		t.Fatal("slow copy is ready")
	}
	if err := f.SetDisk(cp.ID, true, ""); err != nil {
		t.Fatal(err)
	}
	if ds, _ := f.ListDisks(ctx(), nil); !ds[1].Ready || ds[1].ID != cp.ID {
		t.Fatalf("set disk: %+v", ds)
	}
}

func TestBootDiskNotRemovable(t *testing.T) {
	f := New()
	p := f.AddPoint("")
	if err := f.RemoveDisk(ctx(), p.BootDisk); !errors.Is(err, virtax.ErrConflict) {
		t.Fatalf("removed point boot disk: %v", err)
	}
}

func TestUnknownIDs(t *testing.T) {
	f := New()
	checks := []error{
		f.StopMachine(ctx(), "nope"),
		f.RemoveMachine(ctx(), "nope"),
		f.RemoveDisk(ctx(), "nope"),
	}
	for _, err := range checks {
		if !errors.Is(err, virtax.ErrNotFound) {
			t.Fatalf("want not found, got %v", err)
		}
	}
	if _, err := f.GetPoint(ctx(), "nope"); !errors.Is(err, virtax.ErrNotFound) {
		t.Fatalf("get point: %v", err)
	}
	if _, err := f.Exec(ctx(), "nope", []string{"true"}, nil); !errors.Is(err, virtax.ErrNotFound) {
		t.Fatalf("exec: %v", err)
	}
	if _, err := f.CopyDisk(ctx(), "nope", "x", nil); !errors.Is(err, virtax.ErrNotFound) {
		t.Fatalf("copy disk: %v", err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n"}); !errors.Is(err, virtax.ErrInvalid) {
		t.Fatalf("empty spec: %v", err)
	}
}

func TestLabels(t *testing.T) {
	f := New()
	f.AddDisk("a", map[string]string{"role": "boot", "os": "linux"})
	f.AddDisk("b", map[string]string{"role": "data"})
	ds, err := f.ListDisks(ctx(), map[string]string{"role": "boot"})
	if err != nil {
		t.Fatal(err)
	}
	if len(ds) != 1 || ds[0].Name != "a" {
		t.Fatalf("disks: %+v", ds)
	}
	if ds, _ := f.ListDisks(ctx(), map[string]string{"role": "boot", "os": "windows"}); len(ds) != 0 {
		t.Fatalf("matched all pairs: %+v", ds)
	}
	if ds, _ := f.ListDisks(ctx(), nil); len(ds) != 2 {
		t.Fatalf("empty filter: %+v", ds)
	}

	p := f.AddPoint("")
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID, Disk: f.AddDisk("copy", nil).ID, Labels: map[string]string{"pool": "warm"}}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID, Disk: f.AddDisk("copy", nil).ID}); err != nil {
		t.Fatal(err)
	}
	ms, err := f.ListMachines(ctx(), map[string]string{"pool": "warm"})
	if err != nil {
		t.Fatal(err)
	}
	if len(ms) != 1 {
		t.Fatalf("machines: %+v", ms)
	}
}

func TestCopyDisk(t *testing.T) {
	f := New()
	src := f.AddDisk("boot", nil)
	cp, err := f.CopyDisk(ctx(), src.ID, "copy", map[string]string{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	if cp.ID == src.ID || !cp.Ready || cp.Labels["k"] != "v" {
		t.Fatalf("copy: %+v", cp)
	}
}

func TestBeforeHookAppliesNothing(t *testing.T) {
	f := New()
	disk := f.AddDisk("oci", nil)
	point := f.AddPoint("")
	boom := errors.New("boom")
	f.Before = func(op string) error { return boom }

	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: disk.ID}); !errors.Is(err, boom) {
		t.Fatalf("create: %v", err)
	}
	if _, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: point.ID, Disk: disk.ID}); !errors.Is(err, boom) {
		t.Fatalf("fork: %v", err)
	}
	if err := f.StopMachine(ctx(), "x"); !errors.Is(err, boom) {
		t.Fatalf("stop: %v", err)
	}
	if _, _, ps := f.All(); len(ps) != 1 {
		t.Fatalf("points changed: %+v", ps)
	}
	ms, _, _ := f.All()
	if len(ms) != 0 {
		t.Fatalf("machines created: %+v", ms)
	}

	// A before hook that only fails some ops.
	var got []string
	f.Before = func(op string) error {
		got = append(got, op)
		if op == "RemoveMachine" {
			return boom
		}
		return nil
	}
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: disk.ID})
	if err != nil {
		t.Fatal(err)
	}
	if err := f.StopMachine(ctx(), m.ID); err != nil {
		t.Fatal(err)
	}
	if err := f.RemoveMachine(ctx(), m.ID); !errors.Is(err, boom) {
		t.Fatalf("remove: %v", err)
	}
	if ms, _, _ := f.All(); len(ms) != 1 {
		t.Fatalf("machine removed despite hook: %+v", ms)
	}
	if len(got) == 0 {
		t.Fatal("hook never ran")
	}
}

func TestAfterHookChangeStands(t *testing.T) {
	f := New()
	disk := f.AddDisk("oci", nil)
	boom := errors.New("boom")
	f.After = func(op string) error {
		if op == "CreateMachine" {
			return boom
		}
		return nil
	}
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Disk: disk.ID})
	if !errors.Is(err, boom) {
		t.Fatalf("create: %v", err)
	}
	if m.ID == "" {
		t.Fatal("no machine returned with the error")
	}
	ms, _, _ := f.All()
	if len(ms) != 1 || ms[0].ID != m.ID {
		t.Fatalf("change not applied: %+v", ms)
	}

	if err := f.ForceRemove(m.ID); err != nil {
		t.Fatal(err)
	}
	f.After = func(op string) error {
		if op == "RemoveDisk" {
			return boom
		}
		return nil
	}
	if err := f.RemoveDisk(ctx(), disk.ID); !errors.Is(err, boom) {
		t.Fatalf("remove disk: %v", err)
	}
	if ds, _ := f.ListDisks(ctx(), nil); len(ds) != 0 {
		t.Fatalf("disk still there: %+v", ds)
	}
}

func TestOnExec(t *testing.T) {
	f := New()
	p := f.AddPoint("")
	m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID, Disk: f.AddDisk("copy", nil).ID})
	if err != nil {
		t.Fatal(err)
	}
	f.OnExec = func(got virtax.Machine, argv []string, stdin []byte) (virtax.ExecResult, error) {
		if got.ID != m.ID {
			t.Errorf("machine %s, want %s", got.ID, m.ID)
		}
		return virtax.ExecResult{ExitCode: 7, Stdout: append([]byte("hi "), stdin...)}, nil
	}
	res, err := f.Exec(ctx(), m.ID, []string{"echo"}, []byte("there"))
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 7 || string(res.Stdout) != "hi there" {
		t.Fatalf("result: %+v", res)
	}

	f.OnExec = func(virtax.Machine, []string, []byte) (virtax.ExecResult, error) {
		return virtax.ExecResult{}, errors.New("no exec agent")
	}
	if _, err := f.Exec(ctx(), m.ID, []string{"true"}, nil); err == nil {
		t.Fatal("exec error lost")
	}
}

func TestConcurrent(t *testing.T) {
	f := New()
	p := f.AddPoint("")
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 20; j++ {
				m, err := f.CreateMachine(ctx(), virtax.MachineSpec{Name: "n", Point: p.ID, Disk: f.AddDisk("copy", nil).ID})
				if err != nil {
					t.Error(err)
					return
				}
				if err := f.StopMachine(ctx(), m.ID); err != nil {
					t.Error(err)
					return
				}
				if err := f.RemoveMachine(ctx(), m.ID); err != nil {
					t.Error(err)
					return
				}
				if _, err := f.ListMachines(ctx(), nil); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	ms, _, _ := f.All()
	if len(ms) != 0 {
		t.Fatalf("left over machines: %d", len(ms))
	}
}
