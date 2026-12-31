// Package virtax is the narrow view warmnode needs of the virtax control API.
// It keeps protobuf types out of the autoscaler; a gRPC client lives elsewhere.
package virtax

import (
	"context"
	"errors"
	"time"
)

// Phase is where a machine is in its life cycle.
type Phase string

const (
	Stopped    Phase = "stopped"
	Running    Phase = "running"
	Paused     Phase = "paused"
	Hibernated Phase = "hibernated"
)

// Errors returned by API implementations. Use errors.Is to test them.
var (
	ErrNotFound       = errors.New("virtax: not found")
	ErrConflict       = errors.New("virtax: conflict")
	ErrNoRoom         = errors.New("virtax: no room")
	ErrOutcomeUnknown = errors.New("virtax: outcome unknown")
	ErrUnavailable    = errors.New("virtax: unavailable")
	ErrInvalid        = errors.New("virtax: invalid")
)

// Machine is one virtual machine. Names are not unique; ID is.
type Machine struct {
	ID     string
	Name   string
	Labels map[string]string
	Made   time.Time
	Phase  Phase
	Wanted Phase // what the cluster is taking the machine to
}

// Disk is a disk image. Failed explains why a disk is not usable.
type Disk struct {
	ID     string
	Name   string
	Labels map[string]string
	Made   time.Time
	Ready  bool
	Failed string
}

// Point is a snapshot a machine can be forked from. BootDisk is the ID of the
// point disk named "boot", which is copied for every fork.
type Point struct {
	ID       string
	Ready    bool
	Failed   string
	BootDisk string
}

// MachineSpec describes a machine to create. Disk is its own boot disk and is
// always set. With Point it is a fork of that point, and Disk is a copy of the
// point's boot disk; without, it starts cold with CPUs, Memory and Command.
type MachineSpec struct {
	Name    string
	Labels  map[string]string
	Disk    string
	Network string
	Point   string
	CPUs    int32
	Memory  int64 // bytes
	Command []string
}

// ExecResult is the outcome of running a command inside a machine.
type ExecResult struct {
	ExitCode int
	Stdout   []byte
	Stderr   []byte
}

// API is the virtax control surface warmnode uses.
type API interface {
	ListMachines(ctx context.Context, labels map[string]string) ([]Machine, error)
	CreateMachine(ctx context.Context, spec MachineSpec) (Machine, error)
	StopMachine(ctx context.Context, id string) error
	RemoveMachine(ctx context.Context, id string) error
	ListDisks(ctx context.Context, labels map[string]string) ([]Disk, error)
	CopyDisk(ctx context.Context, srcDisk, name string, labels map[string]string) (Disk, error)
	RemoveDisk(ctx context.Context, id string) error
	GetPoint(ctx context.Context, id string) (Point, error)
	Exec(ctx context.Context, machineID string, argv []string, stdin []byte) (ExecResult, error)
}
