// Package reconcile makes virtax and Kubernetes match the durable slots.
//
// One pass reads everything it needs, changes as much as it can and leaves the
// rest for the next pass. Every change is either idempotent or guarded by a
// fresh read first, so the process may be killed after any call.
package reconcile

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/himxsh/warmnode/internal/slots"
	"github.com/himxsh/warmnode/internal/virtax"
)

// Labels every virtax object carries.
const (
	clusterLabel = "warmnode.dev/cluster"
	slotLabel    = "warmnode.dev/slot"
	attemptLabel = "warmnode.dev/attempt"
	groupLabel   = "warmnode.dev/group"
)

const (
	identityPath   = "/usr/local/bin/warmnode-identity"
	passwordSuffix = ".node-password.k3s"
	passwordNS     = "kube-system"

	defaultJoinTimeout = 90 * time.Second
	maxParallel        = 8
	stoppedPasses      = 3
	defaultPassTimeout = 60 * time.Second
	defaultExecTimeout = 10 * time.Second
)

// Group says how nodes of one group are made.
type Group struct {
	Point       string
	ColdDisk    string
	Network     string
	CPUs        int32
	Memory      int64
	ColdCommand []string
	Labels      map[string]string
}

// Config is what a Reconciler needs.
type Config struct {
	ClusterID   string
	Groups      map[string]Group
	ServerURL   string
	Token       string
	JoinTimeout time.Duration
	Now         func() time.Time
}

// Reconciler makes virtax and Kubernetes match the durable slots.
type Reconciler struct {
	cfg   Config
	virt  virtax.API
	kube  kubernetes.Interface
	store *slots.Store
	log   *slog.Logger

	// Per call limits, short in tests.
	passTimeout time.Duration
	execTimeout time.Duration

	mu       sync.Mutex
	accepted map[string]bool // machine ID -> identity accepted
	stuck    map[string]int  // slot ID -> passes its machine has been gone
}

// New returns a Reconciler.
func New(cfg Config, vx virtax.API, kube kubernetes.Interface, store *slots.Store) *Reconciler {
	if cfg.JoinTimeout <= 0 {
		cfg.JoinTimeout = defaultJoinTimeout
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Reconciler{
		cfg:         cfg,
		virt:        vx,
		kube:        kube,
		store:       store,
		log:         slog.Default(),
		passTimeout: defaultPassTimeout,
		execTimeout: defaultExecTimeout,
		accepted:    map[string]bool{},
		stuck:       map[string]int{},
	}
}

// RunOnce does one full pass. It reports whether some slot is still on its way
// to joining or going away.
func (r *Reconciler) RunOnce(ctx context.Context) (again bool, err error) {
	// One hanging call must not stop the loop for good.
	ctx, cancel := context.WithTimeout(ctx, r.passTimeout)
	defer cancel()
	cluster := map[string]string{clusterLabel: r.cfg.ClusterID}
	machines, err := r.virt.ListMachines(ctx, cluster)
	if err != nil {
		return false, fmt.Errorf("list machines: %w", err)
	}
	disks, err := r.virt.ListDisks(ctx, cluster)
	if err != nil {
		return false, fmt.Errorf("list disks: %w", err)
	}
	// Slots last: an object whose slot is absent from this list is an orphan,
	// because slots are written before their objects.
	list, err := r.store.List(ctx)
	if err != nil {
		return false, err
	}

	bySlot := map[string][]virtax.Machine{}
	for _, m := range machines {
		// Without a slot label the object is not ours to remove.
		if m.Labels[clusterLabel] != r.cfg.ClusterID || m.Labels[slotLabel] == "" {
			continue
		}
		bySlot[m.Labels[slotLabel]] = append(bySlot[m.Labels[slotLabel]], m)
	}
	byDisk := map[string][]virtax.Disk{}
	for _, d := range disks {
		if d.Labels[clusterLabel] != r.cfg.ClusterID || d.Labels[slotLabel] == "" {
			continue
		}
		byDisk[d.Labels[slotLabel]] = append(byDisk[d.Labels[slotLabel]], d)
	}
	known := make(map[string]slots.Slot, len(list))
	for _, s := range list {
		known[s.ID] = s
	}

	// Everything to visit: the slots plus the objects without one.
	ids := make([]string, 0, len(list)+len(bySlot))
	for _, s := range list {
		ids = append(ids, s.ID)
	}
	orphans := make([]string, 0, len(bySlot))
	for id := range bySlot {
		if _, ok := known[id]; !ok {
			orphans = append(orphans, id)
		}
	}
	for id := range byDisk {
		if _, ok := known[id]; ok {
			continue
		}
		if _, seen := bySlot[id]; !seen {
			bySlot[id] = nil
			orphans = append(orphans, id)
		}
	}
	sort.Strings(orphans)
	ids = append(ids, orphans...)

	var (
		wg   sync.WaitGroup
		mu   sync.Mutex
		errs []error
		sem  = make(chan struct{}, maxParallel)
		more bool
	)
	for _, id := range ids {
		slot, isSlot := known[id]
		wg.Add(1)
		sem <- struct{}{}
		go func(id string, slot slots.Slot, isSlot bool) {
			defer wg.Done()
			defer func() { <-sem }()
			var done bool
			var err error
			if isSlot {
				done, err = r.slotOnce(ctx, slot, bySlot[id], byDisk[id])
			} else {
				done, err = r.orphanOnce(ctx, bySlot[id], byDisk[id])
			}
			mu.Lock()
			defer mu.Unlock()
			if err != nil {
				errs = append(errs, fmt.Errorf("slot %q: %w", id, err))
			}
			if !done {
				more = true
			}
		}(id, slot, isSlot)
	}
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return false, err
	}
	return more, nil
}

// Run reconciles until ctx is cancelled. A kick starts a pass at once.
func (r *Reconciler) Run(ctx context.Context, kick <-chan struct{}) {
	const (
		quick = 200 * time.Millisecond
		idle  = 2 * time.Second
	)
	for ctx.Err() == nil {
		again, err := r.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			r.log.Error("reconcile pass failed", "err", r.redact(err.Error()))
		}
		wait := idle
		if err == nil && again {
			wait = quick
		}
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-kick:
			timer.Stop()
		case <-timer.C:
		}
	}
}

// errLater means: do nothing more for this slot now, read again next pass.
var errLater = errors.New("retry later")

// later classifies errors that only tell us to read again next pass.
func later(err error) error {
	switch {
	case errors.Is(err, virtax.ErrOutcomeUnknown),
		errors.Is(err, virtax.ErrUnavailable),
		errors.Is(err, virtax.ErrConflict):
		return fmt.Errorf("%w (%v)", errLater, err)
	}
	return err
}

// slotOnce runs one pass for one slot and hides errLater.
func (r *Reconciler) slotOnce(ctx context.Context, slot slots.Slot, machines []virtax.Machine, disks []virtax.Disk) (bool, error) {
	if slot.Deleting || slot.Error != nil || !slot.Joined {
		r.forget(slot.ID)
	}
	done, err := r.slotPass(ctx, slot, machines, disks)
	if errors.Is(err, errLater) {
		return false, nil
	}
	return done, err
}

func (r *Reconciler) slotPass(ctx context.Context, slot slots.Slot, machines []virtax.Machine, disks []virtax.Disk) (bool, error) {
	if slot.Deleting || slot.Error != nil {
		return r.goAway(ctx, slot, machines, disks)
	}

	var currentM, staleM []virtax.Machine
	for _, m := range machines {
		if attemptOf(m.Labels) == slot.Attempt {
			currentM = append(currentM, m)
		} else {
			staleM = append(staleM, m)
		}
	}
	var currentD, staleD []virtax.Disk
	for _, d := range disks {
		if attemptOf(d.Labels) == slot.Attempt {
			currentD = append(currentD, d)
		} else {
			staleD = append(staleD, d)
		}
	}
	// Objects of another attempt go away with the Node and secret of that
	// attempt's name.
	if len(staleM)+len(staleD) > 0 {
		if err := r.removeAll(ctx, attemptNames(slot, staleM, staleD, false), staleM, staleD); err != nil {
			return false, err
		}
	}

	// Several objects for one role: keep the oldest by Made then ID.
	if len(currentM) > 1 {
		sortMachines(currentM)
		for _, m := range currentM[1:] {
			r.log.Warn("removing a duplicate machine", "slot", slot.ID, "machine", m.ID)
			if err := r.stopAndRemove(ctx, m); err != nil {
				return false, err
			}
		}
		currentM = currentM[:1]
	}
	if len(currentD) > 1 {
		sortDisks(currentD)
		for _, d := range currentD[1:] {
			r.log.Warn("removing a duplicate disk", "slot", slot.ID, "disk", d.ID)
			if err := r.removeDisk(ctx, d); err != nil {
				return false, err
			}
		}
		currentD = currentD[:1]
	}

	if slot.Joined {
		return r.joined(ctx, slot, currentM)
	}

	// Look at the Node before any time limit: the provider may have been down
	// while a healthy node joined.
	joined, err := r.nodeJoined(ctx, slot, currentM)
	if err != nil {
		return false, err
	}
	if joined {
		return r.markJoined(ctx, slot)
	}

	group := r.cfg.Groups[slot.Group]
	var point virtax.Point
	cold := slot.Cold
	// The point is only needed when this attempt must still make a machine.
	if len(currentM) == 0 {
		if !cold && group.Point != "" {
			p, err := r.virt.GetPoint(ctx, group.Point)
			switch {
			case err == nil && p.Ready && p.Failed == "":
				point = p
			case err != nil && !errors.Is(err, virtax.ErrNotFound):
				return false, later(err)
			default:
				cold = true
			}
		} else if !cold {
			cold = true
		}
		if cold && !slot.Cold {
			if len(currentD) > 0 {
				// The disk is a copy of the point's disk: starting cold from
				// it cannot work, so move on like after a timeout.
				r.log.Info("no usable point, advancing the attempt", "slot", slot.ID, "group", slot.Group)
				return r.timedOut(ctx, slot)
			}
			r.log.Info("no usable point, starting cold", "slot", slot.ID, "group", slot.Group)
			if err := r.update(ctx, slot, func(s *slots.Slot) { s.Cold = true }); err != nil {
				return false, err
			}
		}
	}

	if r.now().Sub(slot.AttemptStarted) >= r.cfg.JoinTimeout {
		return r.timedOut(ctx, slot)
	}

	disk, err := r.bootDisk(ctx, slot, group, point, currentD)
	if err != nil {
		return false, err
	}
	if disk.Failed != "" {
		r.log.Warn("disk failed", "slot", slot.ID, "disk", disk.ID)
		return r.timedOut(ctx, slot)
	}
	if !disk.Ready {
		return false, nil
	}

	machine, err := r.machine(ctx, slot, group, point, disk, currentM)
	if err != nil {
		return false, err
	}
	if machine.Phase != virtax.Running {
		return false, nil
	}

	if !r.wasAccepted(machine.ID) {
		ectx, cancel := context.WithTimeout(ctx, r.execTimeout)
		res, err := r.virt.Exec(ectx, machine.ID, []string{identityPath}, r.identity(slot))
		cancel()
		if err != nil {
			r.log.Info("identity handover failed, retrying next pass",
				"slot", slot.ID, "machine", machine.ID, "err", r.redact(err.Error()))
			return false, nil
		}
		if res.ExitCode != 0 {
			r.log.Info("identity refused, retrying next pass",
				"slot", slot.ID, "machine", machine.ID, "exit", res.ExitCode)
			return false, nil
		}
		r.accept(machine.ID)
	}

	joined, err = r.nodeJoined(ctx, slot, []virtax.Machine{machine})
	if err != nil {
		return false, err
	}
	if !joined {
		return false, nil
	}
	return r.markJoined(ctx, slot)
}

// nodeJoined reports whether this attempt's machine runs and its own Node is
// Ready under the right provider ID.
func (r *Reconciler) nodeJoined(ctx context.Context, slot slots.Slot, machines []virtax.Machine) (bool, error) {
	if len(machines) == 0 || machines[0].Phase != virtax.Running {
		return false, nil
	}
	node, err := r.kube.CoreV1().Nodes().Get(ctx, slot.NodeName(), metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return false, nil
		}
		return false, fmt.Errorf("get node %s: %w", slot.NodeName(), err)
	}
	return nodeReady(node) && node.Spec.ProviderID == slot.ProviderID(), nil
}

func (r *Reconciler) markJoined(ctx context.Context, slot slots.Slot) (bool, error) {
	r.log.Info("slot joined", "slot", slot.ID, "node", slot.NodeName())
	if err := r.update(ctx, slot, func(s *slots.Slot) { s.Joined = true }); err != nil {
		return false, err
	}
	return true, nil
}

// joined watches a joined slot's machine and retires the slot when it stays
// gone.
func (r *Reconciler) joined(ctx context.Context, slot slots.Slot, machines []virtax.Machine) (bool, error) {
	gone := false
	if len(machines) == 0 {
		gone = true
	} else {
		m := machines[0]
		switch {
		case m.Phase == virtax.Paused || m.Phase == virtax.Hibernated,
			m.Wanted == virtax.Paused || m.Wanted == virtax.Hibernated:
			// Left alone on purpose.
		case m.Phase == virtax.Stopped && m.Wanted == virtax.Stopped:
			gone = true
		}
	}
	if !gone {
		r.forget(slot.ID)
		return true, nil
	}
	if r.bump(slot.ID) < stoppedPasses {
		return false, nil
	}
	r.forget(slot.ID)
	r.log.Warn("node machine is gone, deleting slot", "slot", slot.ID, "node", slot.NodeName())
	if err := r.update(ctx, slot, func(s *slots.Slot) { s.Deleting = true }); err != nil {
		return false, err
	}
	return false, nil
}

// timedOut advances to the cold second attempt or gives up.
func (r *Reconciler) timedOut(ctx context.Context, slot slots.Slot) (bool, error) {
	r.forget(slot.ID)
	if slot.Attempt > 1 {
		r.log.Warn("join timed out again, giving up", "slot", slot.ID)
		return false, r.setError(ctx, slot, slots.ClassOther, "JoinTimeout",
			"the node did not join in time")
	}
	r.log.Warn("join timed out, starting a cold second attempt", "slot", slot.ID)
	err := r.update(ctx, slot, func(s *slots.Slot) {
		s.Attempt = 2
		s.Cold = true
		s.AttemptStarted = r.now()
		s.Joined = false
		s.Error = nil
	})
	return false, err
}

// bootDisk returns the slot's boot disk, making the copy when it is missing.
func (r *Reconciler) bootDisk(ctx context.Context, slot slots.Slot, group Group, point virtax.Point, disks []virtax.Disk) (virtax.Disk, error) {
	if len(disks) > 0 {
		return disks[0], nil
	}
	// A lost reply may already have made it: read again before creating.
	fresh, err := r.virt.ListDisks(ctx, r.attemptLabels(slot))
	if err != nil {
		return virtax.Disk{}, fmt.Errorf("list disks: %w", err)
	}
	if len(fresh) > 0 {
		sortDisks(fresh)
		return fresh[0], nil
	}
	src := group.ColdDisk
	if point.ID != "" {
		src = point.BootDisk
	}
	if src == "" {
		return virtax.Disk{}, fmt.Errorf("group %q has no boot disk", slot.Group)
	}
	d, err := r.virt.CopyDisk(ctx, src, slot.NodeName(), r.objectLabels(slot))
	if err != nil {
		if errors.Is(err, virtax.ErrNoRoom) {
			return virtax.Disk{}, r.setError(ctx, slot, slots.ClassOutOfResources, "NoRoom",
				"the cluster has no room for a disk: "+err.Error())
		}
		return virtax.Disk{}, later(err)
	}
	return d, nil
}

// machine returns the slot's machine, making it when it is missing.
func (r *Reconciler) machine(ctx context.Context, slot slots.Slot, group Group, point virtax.Point, disk virtax.Disk, known []virtax.Machine) (virtax.Machine, error) {
	if len(known) > 0 {
		return known[0], nil
	}
	// A lost reply may already have made it: read again before creating.
	fresh, err := r.virt.ListMachines(ctx, r.attemptLabels(slot))
	if err != nil {
		return virtax.Machine{}, fmt.Errorf("list machines: %w", err)
	}
	if len(fresh) > 0 {
		sortMachines(fresh)
		return fresh[0], nil
	}
	spec := virtax.MachineSpec{
		Name:    slot.NodeName(),
		Labels:  r.objectLabels(slot),
		Disk:    disk.ID,
		Network: group.Network,
		CPUs:    group.CPUs,
		Memory:  group.Memory,
	}
	if point.ID != "" {
		spec.Point = point.ID
	} else {
		spec.Command = group.ColdCommand
	}
	m, err := r.virt.CreateMachine(ctx, spec)
	if err != nil {
		if errors.Is(err, virtax.ErrNoRoom) {
			return virtax.Machine{}, r.setError(ctx, slot, slots.ClassOutOfResources, "NoRoom",
				"the cluster has no room for a machine: "+err.Error())
		}
		return virtax.Machine{}, later(err)
	}
	return m, nil
}

// goAway removes everything of a deleting or failed slot and retires a deleting
// slot once nothing is left.
func (r *Reconciler) goAway(ctx context.Context, slot slots.Slot, machines []virtax.Machine, disks []virtax.Disk) (bool, error) {
	names := attemptNames(slot, machines, disks, true)
	if len(names) == 0 {
		names = []string{slot.NodeName()}
	}
	if err := r.removeAll(ctx, names, machines, disks); err != nil {
		return false, err
	}
	labels := map[string]string{clusterLabel: r.cfg.ClusterID, slotLabel: slot.ID}
	left, err := r.virt.ListMachines(ctx, labels)
	if err != nil {
		return false, fmt.Errorf("list machines: %w", err)
	}
	leftDisk, err := r.virt.ListDisks(ctx, labels)
	if err != nil {
		return false, fmt.Errorf("list disks: %w", err)
	}
	gone, err := r.nodeGone(ctx, slot.NodeName())
	if err != nil {
		return false, err
	}
	if len(left) > 0 || len(leftDisk) > 0 || !gone {
		return false, nil
	}
	if slot.Deleting {
		r.log.Info("slot is gone", "slot", slot.ID)
		err := r.store.Update(ctx, func(current map[string]*slots.Slot) error {
			s := current[slot.ID]
			if s == nil || !s.Deleting {
				return nil
			}
			delete(current, slot.ID)
			return nil
		})
		if err != nil {
			return false, err
		}
	}
	return true, nil
}

// orphanOnce removes objects no slot claims.
func (r *Reconciler) orphanOnce(ctx context.Context, machines []virtax.Machine, disks []virtax.Disk) (bool, error) {
	if len(machines)+len(disks) == 0 {
		return true, nil
	}
	r.log.Warn("removing objects of a vanished slot", "machines", len(machines), "disks", len(disks))
	if err := r.removeObjects(ctx, machines, disks); err != nil {
		if errors.Is(err, errLater) {
			return false, nil
		}
		return false, err
	}
	return true, nil
}

// removeObjects stops and removes the machines, then removes the disks.
func (r *Reconciler) removeObjects(ctx context.Context, machines []virtax.Machine, disks []virtax.Disk) error {
	return r.removeAll(ctx, nil, machines, disks)
}

// removeAll removes the machines, then the Nodes and secrets of names, then the
// disks. A living kubelet could register its Node again and a disk left last
// keeps the attempt visible until its Node is gone.
func (r *Reconciler) removeAll(ctx context.Context, names []string, machines []virtax.Machine, disks []virtax.Disk) error {
	for _, m := range machines {
		if err := r.stopAndRemove(ctx, m); err != nil {
			return err
		}
	}
	for _, name := range names {
		if err := r.deleteNodeAndSecret(ctx, name); err != nil {
			return err
		}
	}
	for _, d := range disks {
		if err := r.removeDisk(ctx, d); err != nil {
			return err
		}
	}
	return nil
}

func (r *Reconciler) stopAndRemove(ctx context.Context, m virtax.Machine) error {
	if err := r.virt.StopMachine(ctx, m.ID); err != nil && !errors.Is(err, virtax.ErrNotFound) {
		return later(fmt.Errorf("stop machine %s: %w", m.ID, err))
	}
	if err := r.virt.RemoveMachine(ctx, m.ID); err != nil && !errors.Is(err, virtax.ErrNotFound) {
		return later(fmt.Errorf("remove machine %s: %w", m.ID, err))
	}
	return nil
}

func (r *Reconciler) removeDisk(ctx context.Context, d virtax.Disk) error {
	if err := r.virt.RemoveDisk(ctx, d.ID); err != nil && !errors.Is(err, virtax.ErrNotFound) {
		return later(fmt.Errorf("remove disk %s: %w", d.ID, err))
	}
	return nil
}

// deleteNodeAndSecret removes the Node and the k3s password secret of a name.
func (r *Reconciler) deleteNodeAndSecret(ctx context.Context, name string) error {
	err := r.kube.CoreV1().Nodes().Delete(ctx, name, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete node %s: %w", name, err)
	}
	err = r.kube.CoreV1().Secrets(passwordNS).Delete(ctx, name+passwordSuffix, metav1.DeleteOptions{})
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("delete secret of %s: %w", name, err)
	}
	return nil
}

// nodeGone reports whether the Node of that name is absent.
func (r *Reconciler) nodeGone(ctx context.Context, name string) (bool, error) {
	_, err := r.kube.CoreV1().Nodes().Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return true, nil
	}
	if err != nil {
		return false, fmt.Errorf("get node %s: %w", name, err)
	}
	return false, nil
}

// update changes the slot only when it still exists, is not deleting and is
// still at the attempt this pass saw.
func (r *Reconciler) update(ctx context.Context, slot slots.Slot, fn func(*slots.Slot)) error {
	return r.store.Update(ctx, func(current map[string]*slots.Slot) error {
		s := current[slot.ID]
		if s == nil || s.Deleting || s.Attempt != slot.Attempt {
			return nil
		}
		fn(s)
		return nil
	})
}

// setError records a failure and stops the slot for this pass.
func (r *Reconciler) setError(ctx context.Context, slot slots.Slot, class int32, code, message string) error {
	r.log.Warn("slot failed", "slot", slot.ID, "code", code)
	if err := r.update(ctx, slot, func(s *slots.Slot) {
		s.Error = &slots.Failure{Class: class, Code: code, Message: r.redact(message)}
	}); err != nil {
		return err
	}
	return errLater
}

func (r *Reconciler) objectLabels(slot slots.Slot) map[string]string {
	// Only the warmnode labels: the group's Kubernetes labels go on the Node.
	return map[string]string{
		clusterLabel: r.cfg.ClusterID,
		slotLabel:    slot.ID,
		attemptLabel: strconv.Itoa(slot.Attempt),
	}
}

func (r *Reconciler) attemptLabels(slot slots.Slot) map[string]string {
	return map[string]string{
		clusterLabel: r.cfg.ClusterID,
		slotLabel:    slot.ID,
		attemptLabel: strconv.Itoa(slot.Attempt),
	}
}

// identity is the stdin of the identity script. The token never leaves it.
func (r *Reconciler) identity(slot slots.Slot) []byte {
	var b strings.Builder
	fmt.Fprintf(&b, "SLOT=%s\n", slot.ID)
	fmt.Fprintf(&b, "NODE_NAME=%s\n", slot.NodeName())
	fmt.Fprintf(&b, "PROVIDER_ID=%s\n", slot.ProviderID())
	fmt.Fprintf(&b, "SERVER=%s\n", r.cfg.ServerURL)
	fmt.Fprintf(&b, "TOKEN=%s\n", r.cfg.Token)
	fmt.Fprintf(&b, "LABELS=%s\n", r.identityLabels(slot))
	return []byte(b.String())
}

func (r *Reconciler) identityLabels(slot slots.Slot) string {
	l := make(map[string]string, len(r.cfg.Groups[slot.Group].Labels)+1)
	for k, v := range r.cfg.Groups[slot.Group].Labels {
		l[k] = v
	}
	l[groupLabel] = slot.Group
	keys := make([]string, 0, len(l))
	for k := range l {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	pairs := make([]string, 0, len(keys))
	for _, k := range keys {
		pairs = append(pairs, k+"="+l[k])
	}
	return strings.Join(pairs, ",")
}

// redact keeps the token out of logs and errors.
func (r *Reconciler) redact(s string) string {
	if r.cfg.Token == "" {
		return s
	}
	return strings.ReplaceAll(s, r.cfg.Token, "***")
}

func (r *Reconciler) now() time.Time { return r.cfg.Now() }

func (r *Reconciler) wasAccepted(machineID string) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.accepted[machineID]
}

func (r *Reconciler) accept(machineID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.accepted[machineID] = true
}

func (r *Reconciler) forget(slotID string) {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.stuck, slotID)
}

func (r *Reconciler) bump(slotID string) int {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.stuck[slotID]++
	return r.stuck[slotID]
}

func nodeReady(node *corev1.Node) bool {
	for _, c := range node.Status.Conditions {
		if c.Type == corev1.NodeReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// attemptOf reads the attempt label; objects without one count as attempt 0.
func attemptOf(labels map[string]string) int {
	a, _ := strconv.Atoi(labels[attemptLabel])
	return a
}

// nodeName is the node name an attempt of the slot would have.
func nodeName(slot slots.Slot, attempt int) string {
	s := slot
	s.Attempt = attempt
	return s.NodeName()
}

// attemptNames are the node names of every attempt seen in the objects. The
// current attempt is only named when withCurrent is set, because its Node may
// still be the live one.
func attemptNames(slot slots.Slot, machines []virtax.Machine, disks []virtax.Disk, withCurrent bool) []string {
	seen := map[int]bool{}
	if withCurrent {
		seen[slot.Attempt] = true
	}
	for _, m := range machines {
		seen[attemptOf(m.Labels)] = true
	}
	for _, d := range disks {
		seen[attemptOf(d.Labels)] = true
	}
	names := make([]string, 0, len(seen))
	for a := range seen {
		names = append(names, nodeName(slot, a))
	}
	sort.Strings(names)
	return names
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
