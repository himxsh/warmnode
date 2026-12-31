// Package virtaxfake is an in-memory virtax API for tests. It follows the
// rules of the real control plane: names are not unique, machines must be
// stopped before removal, disks outlive their machine and a fork needs a ready
// point.
package virtaxfake

import (
	"context"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/himxsh/warmnode/internal/virtax"
)

// Fake implements virtax.API in memory. It is safe for concurrent use.
type Fake struct {
	// Before runs at the start of every method, outside the lock. A returned
	// error is passed to the caller and nothing is applied.
	Before func(op string) error
	// After runs after a method changed state, outside the lock. Its error is
	// returned even though the change was applied.
	After func(op string) error
	// OnExec replaces the default Exec behaviour when set.
	OnExec func(m virtax.Machine, argv []string, stdin []byte) (virtax.ExecResult, error)
	// SlowStart makes new machines start as Stopped with Wanted Running.
	SlowStart bool
	// SlowDisks makes disk copies start as not ready.
	SlowDisks bool

	mu       sync.Mutex
	seq      int
	lastMade time.Time
	machines map[string]*machine
	disks    map[string]virtax.Disk
	points   map[string]virtax.Point
}

type machine struct {
	m    virtax.Machine
	disk string // disk the machine was created from, kept after removal of the machine
}

// New returns an empty fake.
func New() *Fake {
	return &Fake{
		machines: map[string]*machine{},
		disks:    map[string]virtax.Disk{},
		points:   map[string]virtax.Point{},
	}
}

// ListMachines returns the machines whose labels contain every wanted pair.
func (f *Fake) ListMachines(ctx context.Context, labels map[string]string) ([]virtax.Machine, error) {
	const op = "ListMachines"
	if err := f.before(op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	out := make([]virtax.Machine, 0, len(f.machines))
	for _, rec := range f.machines {
		if match(rec.m.Labels, labels) {
			m := rec.m
			m.Labels = copyLabels(m.Labels)
			out = append(out, m)
		}
	}
	f.mu.Unlock()
	sortMachines(out)
	if err := f.after(op); err != nil {
		return nil, err
	}
	return out, nil
}

// CreateMachine forks a point or cold starts from an oci disk.
func (f *Fake) CreateMachine(ctx context.Context, spec virtax.MachineSpec) (virtax.Machine, error) {
	const op = "CreateMachine"
	if err := f.before(op); err != nil {
		return virtax.Machine{}, err
	}
	m, err := f.create(spec)
	if err != nil {
		return virtax.Machine{}, err
	}
	if err := f.after(op); err != nil {
		return m, err
	}
	return m, nil
}

func (f *Fake) create(spec virtax.MachineSpec) (virtax.Machine, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if spec.Name == "" {
		return virtax.Machine{}, fmt.Errorf("%w: empty machine name", virtax.ErrInvalid)
	}
	if spec.Disk == "" {
		return virtax.Machine{}, fmt.Errorf("%w: empty disk", virtax.ErrInvalid)
	}
	if spec.Point != "" {
		p, ok := f.points[spec.Point]
		if !ok {
			return virtax.Machine{}, fmt.Errorf("%w: point %s", virtax.ErrNotFound, spec.Point)
		}
		if !p.Ready {
			return virtax.Machine{}, fmt.Errorf("%w: point %s is not ready: %s", virtax.ErrInvalid, p.ID, p.Failed)
		}
		if spec.Disk == p.BootDisk {
			return virtax.Machine{}, fmt.Errorf("%w: fork disk %s is the point's boot disk", virtax.ErrInvalid, spec.Disk)
		}
	}
	if _, ok := f.disks[spec.Disk]; !ok {
		return virtax.Machine{}, fmt.Errorf("%w: disk %s", virtax.ErrNotFound, spec.Disk)
	}
	for _, other := range f.machines {
		if other.disk == spec.Disk {
			return virtax.Machine{}, fmt.Errorf("%w: disk %s is in use by machine %s", virtax.ErrConflict, spec.Disk, other.m.ID)
		}
	}

	phase, wanted := virtax.Running, virtax.Running
	if f.SlowStart {
		phase, wanted = virtax.Stopped, virtax.Running
	}
	rec := &machine{disk: spec.Disk}
	rec.m = virtax.Machine{
		ID:     f.nextID("m"),
		Name:   spec.Name, // names are not unique
		Labels: copyLabels(spec.Labels),
		Made:   f.made(),
		Phase:  phase,
		Wanted: wanted,
	}
	f.machines[rec.m.ID] = rec
	return rec.m, nil
}

// StopMachine force stops a machine from any phase.
func (f *Fake) StopMachine(ctx context.Context, id string) error {
	const op = "StopMachine"
	if err := f.before(op); err != nil {
		return err
	}
	f.mu.Lock()
	rec, ok := f.machines[id]
	if ok {
		rec.m.Phase = virtax.Stopped
		rec.m.Wanted = virtax.Stopped
	}
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: machine %s", virtax.ErrNotFound, id)
	}
	if err := f.after(op); err != nil {
		return err
	}
	return nil
}

// RemoveMachine removes a stopped machine. Its disk is left behind.
func (f *Fake) RemoveMachine(ctx context.Context, id string) error {
	const op = "RemoveMachine"
	if err := f.before(op); err != nil {
		return err
	}
	f.mu.Lock()
	rec, ok := f.machines[id]
	if ok && rec.m.Phase != virtax.Stopped {
		f.mu.Unlock()
		return fmt.Errorf("%w: machine %s is %s", virtax.ErrConflict, id, rec.m.Phase)
	}
	if ok {
		delete(f.machines, id)
	}
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: machine %s", virtax.ErrNotFound, id)
	}
	if err := f.after(op); err != nil {
		return err
	}
	return nil
}

// ListDisks returns the disks whose labels contain every wanted pair.
func (f *Fake) ListDisks(ctx context.Context, labels map[string]string) ([]virtax.Disk, error) {
	const op = "ListDisks"
	if err := f.before(op); err != nil {
		return nil, err
	}
	f.mu.Lock()
	out := make([]virtax.Disk, 0, len(f.disks))
	for _, d := range f.disks {
		if match(d.Labels, labels) {
			d.Labels = copyLabels(d.Labels)
			out = append(out, d)
		}
	}
	f.mu.Unlock()
	sortDisks(out)
	if err := f.after(op); err != nil {
		return nil, err
	}
	return out, nil
}

// CopyDisk copies a ready disk.
func (f *Fake) CopyDisk(ctx context.Context, srcDisk, name string, labels map[string]string) (virtax.Disk, error) {
	const op = "CopyDisk"
	if err := f.before(op); err != nil {
		return virtax.Disk{}, err
	}
	f.mu.Lock()
	src, ok := f.disks[srcDisk]
	if !ok {
		f.mu.Unlock()
		return virtax.Disk{}, fmt.Errorf("%w: disk %s", virtax.ErrNotFound, srcDisk)
	}
	if !src.Ready {
		f.mu.Unlock()
		return virtax.Disk{}, fmt.Errorf("%w: disk %s is not ready: %s", virtax.ErrInvalid, src.ID, src.Failed)
	}
	d := virtax.Disk{
		ID:     f.nextID("d"),
		Name:   name,
		Labels: copyLabels(labels),
		Made:   f.made(),
		Ready:  !f.SlowDisks,
	}
	f.disks[d.ID] = d
	f.mu.Unlock()
	if err := f.after(op); err != nil {
		return d, err
	}
	return d, nil
}

// RemoveDisk removes a disk that no machine uses.
func (f *Fake) RemoveDisk(ctx context.Context, id string) error {
	const op = "RemoveDisk"
	if err := f.before(op); err != nil {
		return err
	}
	f.mu.Lock()
	_, ok := f.disks[id]
	if ok {
		for _, rec := range f.machines {
			if rec.disk == id {
				f.mu.Unlock()
				return fmt.Errorf("%w: disk %s is in use by machine %s", virtax.ErrConflict, id, rec.m.ID)
			}
		}
		for _, p := range f.points {
			if p.BootDisk == id {
				f.mu.Unlock()
				return fmt.Errorf("%w: disk %s is the boot disk of point %s", virtax.ErrConflict, id, p.ID)
			}
		}
		delete(f.disks, id)
	}
	f.mu.Unlock()
	if !ok {
		return fmt.Errorf("%w: disk %s", virtax.ErrNotFound, id)
	}
	if err := f.after(op); err != nil {
		return err
	}
	return nil
}

// GetPoint returns a point.
func (f *Fake) GetPoint(ctx context.Context, id string) (virtax.Point, error) {
	const op = "GetPoint"
	if err := f.before(op); err != nil {
		return virtax.Point{}, err
	}
	f.mu.Lock()
	p, ok := f.points[id]
	f.mu.Unlock()
	if !ok {
		return virtax.Point{}, fmt.Errorf("%w: point %s", virtax.ErrNotFound, id)
	}
	if err := f.after(op); err != nil {
		return p, err
	}
	return p, nil
}

// Exec runs OnExec, or reports an empty success when OnExec is nil.
func (f *Fake) Exec(ctx context.Context, machineID string, argv []string, stdin []byte) (virtax.ExecResult, error) {
	const op = "Exec"
	if err := f.before(op); err != nil {
		return virtax.ExecResult{}, err
	}
	f.mu.Lock()
	rec, ok := f.machines[machineID]
	var m virtax.Machine
	if ok {
		m = rec.m
		m.Labels = copyLabels(m.Labels)
	}
	f.mu.Unlock()
	if !ok {
		return virtax.ExecResult{}, fmt.Errorf("%w: machine %s", virtax.ErrNotFound, machineID)
	}
	if m.Phase != virtax.Running {
		return virtax.ExecResult{}, fmt.Errorf("%w: machine %s is %s", virtax.ErrConflict, machineID, m.Phase)
	}
	var res virtax.ExecResult
	if f.OnExec != nil {
		var err error
		if res, err = f.OnExec(m, argv, stdin); err != nil {
			return res, err
		}
	}
	if err := f.after(op); err != nil {
		return res, err
	}
	return res, nil
}

// AddDisk adds a ready disk.
func (f *Fake) AddDisk(name string, labels map[string]string) virtax.Disk {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.addDisk(name, labels)
}

// addDisk must be called with the lock held.
func (f *Fake) addDisk(name string, labels map[string]string) virtax.Disk {
	d := virtax.Disk{
		ID:     f.nextID("d"),
		Name:   name,
		Labels: copyLabels(labels),
		Made:   f.made(),
		Ready:  true,
	}
	f.disks[d.ID] = d
	return d
}

// AddPoint adds a ready point for the boot disk srcDisk. An empty srcDisk gets
// a new disk named "boot".
func (f *Fake) AddPoint(srcDisk string) virtax.Point {
	return f.addPoint(srcDisk, true, "")
}

// AddPointUnready adds a point that failed for the reason given.
func (f *Fake) AddPointUnready(srcDisk, reason string) virtax.Point {
	return f.addPoint(srcDisk, false, reason)
}

func (f *Fake) addPoint(srcDisk string, ready bool, reason string) virtax.Point {
	f.mu.Lock()
	defer f.mu.Unlock()
	if srcDisk == "" {
		srcDisk = f.addDisk("boot", nil).ID
	}
	p := virtax.Point{ID: f.nextID("p"), Ready: ready, Failed: reason, BootDisk: srcDisk}
	f.points[p.ID] = p
	return p
}

// All returns copies of every machine, disk and point.
func (f *Fake) All() ([]virtax.Machine, []virtax.Disk, []virtax.Point) {
	f.mu.Lock()
	defer f.mu.Unlock()
	ms := make([]virtax.Machine, 0, len(f.machines))
	for _, rec := range f.machines {
		m := rec.m
		m.Labels = copyLabels(m.Labels)
		ms = append(ms, m)
	}
	ds := make([]virtax.Disk, 0, len(f.disks))
	for _, d := range f.disks {
		d.Labels = copyLabels(d.Labels)
		ds = append(ds, d)
	}
	ps := make([]virtax.Point, 0, len(f.points))
	for _, p := range f.points {
		ps = append(ps, p)
	}
	sortMachines(ms)
	sortDisks(ds)
	sort.Slice(ps, func(i, j int) bool { return ps[i].ID < ps[j].ID })
	return ms, ds, ps
}

// ForceStop sets a machine to stopped without hooks.
func (f *Fake) ForceStop(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.machines[id]
	if !ok {
		return fmt.Errorf("%w: machine %s", virtax.ErrNotFound, id)
	}
	rec.m.Phase = virtax.Stopped
	rec.m.Wanted = virtax.Stopped
	return nil
}

// SetPhase sets a machine's phase and wanted phase without hooks.
func (f *Fake) SetPhase(id string, phase, wanted virtax.Phase) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	rec, ok := f.machines[id]
	if !ok {
		return fmt.Errorf("%w: machine %s", virtax.ErrNotFound, id)
	}
	rec.m.Phase = phase
	rec.m.Wanted = wanted
	return nil
}

// SetDisk sets a disk's readiness and failure reason without hooks.
func (f *Fake) SetDisk(id string, ready bool, failed string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	d, ok := f.disks[id]
	if !ok {
		return fmt.Errorf("%w: disk %s", virtax.ErrNotFound, id)
	}
	d.Ready = ready
	d.Failed = failed
	f.disks[id] = d
	return nil
}

// ForceRemove deletes a machine in any phase, without hooks.
func (f *Fake) ForceRemove(id string) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	if _, ok := f.machines[id]; !ok {
		return fmt.Errorf("%w: machine %s", virtax.ErrNotFound, id)
	}
	delete(f.machines, id)
	return nil
}

func (f *Fake) before(op string) error {
	if f.Before != nil {
		return f.Before(op)
	}
	return nil
}

func (f *Fake) after(op string) error {
	if f.After != nil {
		return f.After(op)
	}
	return nil
}

// nextID must be called with the lock held.
func (f *Fake) nextID(prefix string) string {
	f.seq++
	return fmt.Sprintf("%s%d", prefix, f.seq)
}

// made returns a time strictly after every earlier one. Caller holds the lock.
func (f *Fake) made() time.Time {
	now := time.Now()
	if !now.After(f.lastMade) {
		now = f.lastMade.Add(time.Nanosecond)
	}
	f.lastMade = now
	return now
}

func match(have, want map[string]string) bool {
	for k, v := range want {
		if have[k] != v {
			return false
		}
	}
	return true
}

func copyLabels(labels map[string]string) map[string]string {
	if labels == nil {
		return nil
	}
	out := make(map[string]string, len(labels))
	for k, v := range labels {
		out[k] = v
	}
	return out
}

func sortMachines(ms []virtax.Machine) {
	sort.Slice(ms, func(i, j int) bool {
		if !ms[i].Made.Equal(ms[j].Made) {
			return ms[i].Made.Before(ms[j].Made)
		}
		return ms[i].ID < ms[j].ID
	})
}

func sortDisks(ds []virtax.Disk) {
	sort.Slice(ds, func(i, j int) bool {
		if !ds[i].Made.Equal(ds[j].Made) {
			return ds[i].Made.Before(ds[j].Made)
		}
		return ds[i].ID < ds[j].ID
	})
}
