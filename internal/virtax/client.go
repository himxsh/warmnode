package virtax

import (
	"context"
	"fmt"
	"io"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/himxsh/warmnode/internal/pb/cluster"
	"github.com/himxsh/warmnode/internal/pb/control/diskpb"
	"github.com/himxsh/warmnode/internal/pb/control/insidepb"
	"github.com/himxsh/warmnode/internal/pb/control/machinepb"
	"github.com/himxsh/warmnode/internal/pb/control/pointpb"
	"github.com/himxsh/warmnode/internal/pb/machine"
)

// Client is a gRPC implementation of API.
type Client struct {
	key      string
	conn     *grpc.ClientConn
	machines machinepb.MachineClient
	disks    diskpb.DiskClient
	points   pointpb.PointClient
	inside   insidepb.InsideClient
}

var _ API = (*Client)(nil)

const maxStdinChunk = 32 << 10

// Dial connects to the virtax control API. The connection is plaintext; the
// API key is sent as a bearer token on every call.
func Dial(address, apiKey string, opts ...grpc.DialOption) (*Client, error) {
	opts = append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                30 * time.Second,
			Timeout:             10 * time.Second,
			PermitWithoutStream: true,
		}),
	}, opts...)
	conn, err := grpc.NewClient(address, opts...)
	if err != nil {
		return nil, err
	}
	return &Client{
		key:      apiKey,
		conn:     conn,
		machines: machinepb.NewMachineClient(conn),
		disks:    diskpb.NewDiskClient(conn),
		points:   pointpb.NewPointClient(conn),
		inside:   insidepb.NewInsideClient(conn),
	}, nil
}

// Close closes the underlying connection.
func (c *Client) Close() error { return c.conn.Close() }

func (c *Client) ctx(ctx context.Context) context.Context {
	return metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.key)
}

// callErr maps a gRPC status to the package's errors. Mutating calls cannot
// know whether an interrupted call took effect.
func callErr(err error, mutating bool) error {
	if err == nil {
		return nil
	}
	st := status.Convert(err)
	// The first detail names the failure. Its type is not generated here.
	for _, d := range st.Proto().GetDetails() {
		name := d.GetTypeUrl()
		if i := strings.LastIndexByte(name, '/'); i >= 0 {
			name = name[i+1:]
		}
		switch name {
		case "virtax.cluster.OutcomeUnknown":
			return fmt.Errorf("%w: %s", ErrOutcomeUnknown, st.Message())
		case "virtax.cluster.NoLeader":
			return fmt.Errorf("%w: %s", ErrUnavailable, st.Message())
		}
		break
	}
	switch st.Code() {
	case codes.NotFound:
		return fmt.Errorf("%w: %s", ErrNotFound, st.Message())
	case codes.FailedPrecondition:
		return fmt.Errorf("%w: %s", ErrConflict, st.Message())
	case codes.ResourceExhausted:
		return fmt.Errorf("%w: %s", ErrNoRoom, st.Message())
	case codes.InvalidArgument, codes.PermissionDenied:
		return fmt.Errorf("%w: %s", ErrInvalid, st.Message())
	}
	if mutating {
		return fmt.Errorf("%w: %s", ErrOutcomeUnknown, st.Message())
	}
	return fmt.Errorf("%w: %s", ErrUnavailable, st.Message())
}

func phaseOf(p machine.Phase) Phase {
	switch p {
	case machine.Phase_PHASE_RUNNING:
		return Running
	case machine.Phase_PHASE_PAUSED:
		return Paused
	case machine.Phase_PHASE_HIBERNATED:
		return Hibernated
	default:
		return Stopped
	}
}

func machineOf(p *cluster.Placed) Machine {
	m := Machine{
		ID:     p.GetId(),
		Name:   p.GetName(),
		Labels: p.GetLabels(),
		Phase:  phaseOf(p.GetPhase()),
		Wanted: phaseOf(p.GetWanted()),
	}
	if t := p.GetMade(); t != nil {
		m.Made = t.AsTime()
	}
	return m
}

func diskOf(d *machine.Disk) Disk {
	out := Disk{
		ID:     d.GetId(),
		Name:   d.GetName(),
		Labels: d.GetLabels(),
		Ready:  d.GetReady(),
		Failed: d.GetFailed(),
	}
	if t := d.GetMade(); t != nil {
		out.Made = t.AsTime()
	}
	return out
}

func labelsOf(labels map[string]string) *machine.Labels {
	return &machine.Labels{Labels: labels}
}

func described(name string, labels map[string]string) *machine.Described {
	return &machine.Described{Name: &name, Labels: labelsOf(labels)}
}

// ListMachines returns machines carrying all given labels.
func (c *Client) ListMachines(ctx context.Context, labels map[string]string) ([]Machine, error) {
	req := &machinepb.ListRequest{Matching: &machine.Matching{Labels: labels}}
	ans, err := c.machines.List(c.ctx(ctx), req)
	if err != nil {
		return nil, callErr(err, false)
	}
	out := make([]Machine, 0, len(ans.GetMachines()))
	for _, p := range ans.GetMachines() {
		out = append(out, machineOf(p))
	}
	return out, nil
}

// CreateMachine forks spec.Point or cold starts from spec.Disk.
func (c *Client) CreateMachine(ctx context.Context, spec MachineSpec) (Machine, error) {
	start := &machine.Start{}
	if spec.Point != "" {
		start.From = &machine.Start_Point{Point: &machine.FromPoint{Point: spec.Point, Disk: spec.Disk}}
	} else {
		start.From = &machine.Start_Oci{Oci: &machine.FromOci{
			Disk: spec.Disk,
			Size: &machine.Size{Cpus: uint32(spec.CPUs), Memory: uint64(spec.Memory)},
			Inside: &machine.Inside{
				Run: &machine.Run{Command: spec.Command},
			},
		}}
	}
	req := &machinepb.CreateRequest{
		Start:     start,
		Described: described(spec.Name, spec.Labels),
		Devices: []*machine.Device{{Kind: &machine.Device_Net{Net: &machine.NetDevice{
			Name:    "eth0",
			Network: spec.Network,
			Egress:  &machine.Egress{Egress: &machine.Egress_Everything{Everything: true}},
		}}}},
	}
	placed, err := c.machines.Create(c.ctx(ctx), req)
	if err != nil {
		return Machine{}, callErr(err, true)
	}
	return machineOf(placed), nil
}

// StopMachine stops a machine.
func (c *Client) StopMachine(ctx context.Context, id string) error {
	force := true
	_, err := c.machines.Stop(c.ctx(ctx), &machinepb.StopRequest{Machine: id, Force: &force})
	return callErr(err, true)
}

// RemoveMachine removes a machine.
func (c *Client) RemoveMachine(ctx context.Context, id string) error {
	_, err := c.machines.Remove(c.ctx(ctx), &machinepb.RemoveRequest{Machine: id})
	return callErr(err, true)
}

// ListDisks returns disks carrying all given labels.
func (c *Client) ListDisks(ctx context.Context, labels map[string]string) ([]Disk, error) {
	ans, err := c.disks.List(c.ctx(ctx), &diskpb.ListRequest{Matching: &machine.Matching{Labels: labels}})
	if err != nil {
		return nil, callErr(err, false)
	}
	out := make([]Disk, 0, len(ans.GetDisks()))
	for _, d := range ans.GetDisks() {
		out = append(out, diskOf(d))
	}
	return out, nil
}

// CopyDisk copies srcDisk into a new named disk.
func (c *Client) CopyDisk(ctx context.Context, srcDisk, name string, labels map[string]string) (Disk, error) {
	req := &diskpb.CopyRequest{Disk: srcDisk, Described: described(name, labels)}
	d, err := c.disks.Copy(c.ctx(ctx), req)
	if err != nil {
		return Disk{}, callErr(err, true)
	}
	return diskOf(d), nil
}

// RemoveDisk removes a disk.
func (c *Client) RemoveDisk(ctx context.Context, id string) error {
	_, err := c.disks.Remove(c.ctx(ctx), &diskpb.RemoveRequest{Disk: id})
	return callErr(err, true)
}

// GetPoint returns a point, including the id of its "boot" disk.
func (c *Client) GetPoint(ctx context.Context, id string) (Point, error) {
	p, err := c.points.Get(c.ctx(ctx), &pointpb.GetRequest{Point: id})
	if err != nil {
		return Point{}, callErr(err, false)
	}
	pt := Point{ID: p.GetId(), Ready: p.GetReady(), Failed: p.GetFailed()}
	for _, d := range p.GetDisks() {
		if d.GetName() == "boot" {
			pt.BootDisk = d.GetDisk()
			break
		}
	}
	return pt, nil
}

// Exec runs argv in a machine, feeding stdin and collecting output.
func (c *Client) Exec(ctx context.Context, machineID string, argv []string, stdin []byte) (ExecResult, error) {
	ctx, cancel := context.WithCancel(c.ctx(ctx))
	defer cancel()
	stream, err := c.inside.Exec(ctx)
	if err != nil {
		return ExecResult{}, callErr(err, false)
	}
	start := &insidepb.ExecRequest{Request: &insidepb.ExecRequest_Start{Start: &insidepb.ExecStart{
		Machine: machineID,
		Exec:    &insidepb.Exec{Command: argv},
	}}}
	// io.EOF from Send means the server already ended the stream; its reason
	// only comes from Recv, so stop sending and go on to the receive loop.
	sendErr := stream.Send(start)
	for sendErr == nil && len(stdin) > 0 {
		n := len(stdin)
		if n > maxStdinChunk {
			n = maxStdinChunk
		}
		b := &insidepb.Typed{Typed: &insidepb.Typed_Bytes{Bytes: stdin[:n]}}
		sendErr = stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{Typed: b}})
		stdin = stdin[n:]
	}
	if sendErr == nil {
		end := &insidepb.Typed{Typed: &insidepb.Typed_End{End: true}}
		sendErr = stream.Send(&insidepb.ExecRequest{Request: &insidepb.ExecRequest_Typed{Typed: end}})
	}
	if sendErr != nil && sendErr != io.EOF {
		return ExecResult{}, callErr(sendErr, false)
	}

	var res ExecResult
	for {
		w, err := stream.Recv()
		if err == io.EOF {
			return ExecResult{}, fmt.Errorf("%w: exec stream ended before exit", ErrUnavailable)
		}
		if err != nil {
			return ExecResult{}, callErr(err, false)
		}
		switch out := w.GetWritten().(type) {
		case *insidepb.Written_Output:
			res.Stdout = append(res.Stdout, out.Output...)
		case *insidepb.Written_Errors:
			res.Stderr = append(res.Stderr, out.Errors...)
		case *insidepb.Written_Exited:
			switch e := out.Exited.GetExited().(type) {
			case *insidepb.Exited_Code:
				res.ExitCode = int(e.Code)
			case *insidepb.Exited_Signal:
				res.ExitCode = 1
			}
			return res, nil
		}
	}
}
