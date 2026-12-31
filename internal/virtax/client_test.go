package virtax

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/himxsh/warmnode/internal/pb/cluster"
	"github.com/himxsh/warmnode/internal/pb/control/diskpb"
	"github.com/himxsh/warmnode/internal/pb/control/insidepb"
	"github.com/himxsh/warmnode/internal/pb/control/machinepb"
	"github.com/himxsh/warmnode/internal/pb/control/pointpb"
	"github.com/himxsh/warmnode/internal/pb/machine"
)

// fake records what it is sent and answers with canned values.
type fake struct {
	mu   sync.Mutex
	auth []string

	fail     error // when set, every call fails with it
	create   *cluster.Placed
	machines []*cluster.Placed
	disks    []*machine.Disk
	point    *machine.Point
	exit     *insidepb.Exited
	cut      bool // Exec stops after output, without an exit
	refuse   bool // Exec refuses at once, before reading anything
	early    bool // Exec answers with an exit before reading all of stdin
	hang     bool // Exec waits for the stream to end after sending its exit

	exitedGone chan struct{} // closed when the stream ends after an exit

	gotCreate     *machinepb.CreateRequest
	gotStop       *machinepb.StopRequest
	gotRemove     *machinepb.RemoveRequest
	gotCopy       *diskpb.CopyRequest
	gotDiskRemove *diskpb.RemoveRequest
	gotPoint      *pointpb.GetRequest
	gotStart      *insidepb.ExecStart
	gotStdin      [][]byte
}

func (f *fake) record(ctx context.Context) {
	md, _ := metadata.FromIncomingContext(ctx)
	f.mu.Lock()
	defer f.mu.Unlock()
	f.auth = append(f.auth, md.Get("authorization")...)
}

type machineServer struct {
	machinepb.UnimplementedMachineServer
	f *fake
}

func (s machineServer) Create(ctx context.Context, req *machinepb.CreateRequest) (*cluster.Placed, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotCreate = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return f.create, nil
}

func (s machineServer) List(ctx context.Context, _ *machinepb.ListRequest) (*machinepb.ListAnswer, error) {
	s.f.record(ctx)
	if s.f.fail != nil {
		return nil, s.f.fail
	}
	return &machinepb.ListAnswer{Machines: s.f.machines}, nil
}

func (s machineServer) Stop(ctx context.Context, req *machinepb.StopRequest) (*cluster.Wanted, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotStop = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return &cluster.Wanted{Machine: req.GetMachine()}, nil
}

func (s machineServer) Remove(ctx context.Context, req *machinepb.RemoveRequest) (*machinepb.RemoveAnswer, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotRemove = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return &machinepb.RemoveAnswer{}, nil
}

type diskServer struct {
	diskpb.UnimplementedDiskServer
	f *fake
}

func (s diskServer) Copy(ctx context.Context, req *diskpb.CopyRequest) (*machine.Disk, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotCopy = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return &machine.Disk{Id: "copy", Name: req.GetDescribed().GetName()}, nil
}

func (s diskServer) List(context.Context, *diskpb.ListRequest) (*diskpb.ListAnswer, error) {
	if s.f.fail != nil {
		return nil, s.f.fail
	}
	return &diskpb.ListAnswer{Disks: s.f.disks}, nil
}

func (s diskServer) Remove(ctx context.Context, req *diskpb.RemoveRequest) (*diskpb.RemoveAnswer, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotDiskRemove = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return &diskpb.RemoveAnswer{}, nil
}

type pointServer struct {
	pointpb.UnimplementedPointServer
	f *fake
}

func (s pointServer) Get(ctx context.Context, req *pointpb.GetRequest) (*machine.Point, error) {
	f := s.f
	f.record(ctx)
	f.mu.Lock()
	f.gotPoint = req
	f.mu.Unlock()
	if f.fail != nil {
		return nil, f.fail
	}
	return f.point, nil
}

type insideServer struct {
	insidepb.UnimplementedInsideServer
	f *fake
}

func (s insideServer) Exec(stream grpc.BidiStreamingServer[insidepb.ExecRequest, insidepb.Written]) error {
	f := s.f
	if f.refuse {
		return f.fail
	}
	if f.early {
		req, err := stream.Recv()
		if err != nil {
			return err
		}
		if r, ok := req.GetRequest().(*insidepb.ExecRequest_Start); ok {
			f.record(stream.Context())
			f.mu.Lock()
			f.gotStart = r.Start
			f.mu.Unlock()
		}
		return answer(stream, f)
	}
loop:
	for {
		req, err := stream.Recv()
		if err == io.EOF {
			break
		}
		if err != nil {
			return err
		}
		switch r := req.GetRequest().(type) {
		case *insidepb.ExecRequest_Start:
			f.record(stream.Context()) // metadata arrives with the first message
			f.mu.Lock()
			f.gotStart = r.Start
			f.mu.Unlock()
		case *insidepb.ExecRequest_Typed:
			if b := r.Typed.GetBytes(); b != nil {
				f.mu.Lock()
				f.gotStdin = append(f.gotStdin, b)
				f.mu.Unlock()
			}
			if r.Typed.GetEnd() {
				break loop
			}
		}
	}
	if f.fail != nil {
		return f.fail
	}
	return answer(stream, f)
}

// answer sends canned output and an exit, then optionally waits for the client
// to end the stream, recording that it did.
func answer(stream grpc.BidiStreamingServer[insidepb.ExecRequest, insidepb.Written], f *fake) error {
	if err := stream.Send(&insidepb.Written{Written: &insidepb.Written_Output{Output: []byte("out")}}); err != nil {
		return err
	}
	if err := stream.Send(&insidepb.Written{Written: &insidepb.Written_Errors{Errors: []byte("err")}}); err != nil {
		return err
	}
	if f.cut {
		return nil
	}
	exit := f.exit
	if exit == nil {
		exit = &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: 0}}
	}
	if err := stream.Send(&insidepb.Written{Written: &insidepb.Written_Exited{Exited: exit}}); err != nil {
		return err
	}
	if f.hang {
		_, _ = stream.Recv()
		if f.exitedGone != nil {
			close(f.exitedGone)
		}
	}
	return nil
}

func (f *fake) auths() []string {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]string(nil), f.auth...)
}

func (f *fake) created() *machinepb.CreateRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotCreate
}

func (f *fake) copied() *diskpb.CopyRequest {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotCopy
}

func (f *fake) execSent() (*insidepb.ExecStart, [][]byte) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.gotStart, append([][]byte(nil), f.gotStdin...)
}

func newClient(t *testing.T, f *fake) *Client {
	t.Helper()
	lis := bufconn.Listen(1 << 20)
	s := grpc.NewServer()
	machinepb.RegisterMachineServer(s, machineServer{f: f})
	diskpb.RegisterDiskServer(s, diskServer{f: f})
	pointpb.RegisterPointServer(s, pointServer{f: f})
	insidepb.RegisterInsideServer(s, insideServer{f: f})
	go func() { _ = s.Serve(lis) }()
	t.Cleanup(s.Stop)

	c, err := Dial("passthrough:///bufnet", "secret", grpc.WithContextDialer(
		func(ctx context.Context, _ string) (net.Conn, error) { return lis.DialContext(ctx) }))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

func TestAuthHeader(t *testing.T) {
	f := &fake{}
	c := newClient(t, f)
	ctx := context.Background()

	if _, err := c.ListMachines(ctx, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "m1", []string{"true"}, nil); err != nil {
		t.Fatal(err)
	}
	auths := f.auths()
	if len(auths) != 2 {
		t.Fatalf("got %d authenticated calls, want 2: %q", len(auths), auths)
	}
	for _, a := range auths {
		if a != "Bearer secret" {
			t.Fatalf("authorization = %q", a)
		}
	}
}

func TestCreateMachineFork(t *testing.T) {
	f := &fake{create: &cluster.Placed{Id: "m1", Name: "warm"}}
	c := newClient(t, f)

	m, err := c.CreateMachine(context.Background(), MachineSpec{
		Name:    "warm",
		Labels:  map[string]string{"pool": "a"},
		Point:   "p1",
		Disk:    "d1",
		Network: "net",
	})
	if err != nil {
		t.Fatal(err)
	}
	if m.ID != "m1" || m.Name != "warm" {
		t.Fatalf("machine = %+v", m)
	}
	req := f.created()
	fp := req.GetStart().GetPoint()
	if fp.GetPoint() != "p1" || fp.GetDisk() != "d1" {
		t.Fatalf("from point = %+v", fp)
	}
	if req.GetStart().GetOci() != nil {
		t.Fatal("fork request carries an oci start")
	}
	if req.GetDescribed().GetName() != "warm" || req.GetDescribed().GetLabels().GetLabels()["pool"] != "a" {
		t.Fatalf("described = %+v", req.GetDescribed())
	}
	if len(req.GetDevices()) != 1 {
		t.Fatalf("devices = %v", req.GetDevices())
	}
	net := req.GetDevices()[0].GetNet()
	if net.GetName() != "eth0" || net.GetNetwork() != "net" || !net.GetEgress().GetEverything() {
		t.Fatalf("net device = %+v", net)
	}
}

func TestCreateMachineCold(t *testing.T) {
	f := &fake{create: &cluster.Placed{Id: "m1"}}
	c := newClient(t, f)

	_, err := c.CreateMachine(context.Background(), MachineSpec{
		Disk:    "oci1",
		Network: "net",
		CPUs:    4,
		Memory:  1 << 30,
		Command: []string{"/sbin/init", "--quiet"},
	})
	if err != nil {
		t.Fatal(err)
	}
	req := f.created()
	oci := req.GetStart().GetOci()
	if oci.GetDisk() != "oci1" {
		t.Fatalf("oci disk = %q", oci.GetDisk())
	}
	if oci.GetSize().GetCpus() != 4 || oci.GetSize().GetMemory() != 1<<30 {
		t.Fatalf("size = %+v", oci.GetSize())
	}
	if got := oci.GetInside().GetRun().GetCommand(); len(got) != 2 || got[0] != "/sbin/init" {
		t.Fatalf("command = %v", got)
	}
}

func TestConversions(t *testing.T) {
	made := time.Date(2024, 3, 4, 5, 6, 7, 0, time.UTC)
	failed := "bad"
	f := &fake{
		machines: []*cluster.Placed{{
			Id:     "m1",
			Name:   "web",
			Labels: map[string]string{"k": "v"},
			Made:   timestamppb.New(made),
			Phase:  machine.Phase_PHASE_PAUSED,
			Wanted: machine.Phase_PHASE_RUNNING,
		}},
		disks: []*machine.Disk{{
			Id: "d1", Name: "boot", Labels: map[string]string{"k": "v"},
			Made: timestamppb.New(made), Ready: true, Failed: &failed,
		}},
		point: &machine.Point{
			Id: "p1", Ready: true,
			Disks: []*machine.PointDisk{{Name: "other", Disk: "d2"}, {Name: "boot", Disk: "d1"}},
		},
	}
	c := newClient(t, f)
	ctx := context.Background()

	machines, err := c.ListMachines(ctx, map[string]string{"k": "v"})
	if err != nil {
		t.Fatal(err)
	}
	if len(machines) != 1 {
		t.Fatalf("machines = %v", machines)
	}
	m := machines[0]
	if m.ID != "m1" || m.Name != "web" || m.Labels["k"] != "v" || !m.Made.Equal(made) || m.Phase != Paused || m.Wanted != Running {
		t.Fatalf("machine = %+v", m)
	}

	disks, err := c.ListDisks(ctx, nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(disks) != 1 {
		t.Fatalf("disks = %v", disks)
	}
	d := disks[0]
	if d.ID != "d1" || d.Name != "boot" || d.Labels["k"] != "v" || !d.Made.Equal(made) || !d.Ready || d.Failed != "bad" {
		t.Fatalf("disk = %+v", d)
	}

	p, err := c.GetPoint(ctx, "p1")
	if err != nil {
		t.Fatal(err)
	}
	if p.ID != "p1" || !p.Ready || p.Failed != "" || p.BootDisk != "d1" {
		t.Fatalf("point = %+v", p)
	}
}

// detailErr is a status whose proto carries a message name but not its type.
func detailErr(code codes.Code, msg, name string) error {
	st := status.New(code, msg)
	sp := st.Proto()
	sp.Details = []*anypb.Any{{TypeUrl: "type.googleapis.com/" + name}}
	return status.ErrorProto(sp)
}

func TestErrorMapping(t *testing.T) {
	cases := []struct {
		name string
		fail error
		read error
		mut  error
	}{
		{"not found", status.Error(codes.NotFound, "gone"), ErrNotFound, ErrNotFound},
		{"failed precondition", status.Error(codes.FailedPrecondition, "busy"), ErrConflict, ErrConflict},
		{"resource exhausted", status.Error(codes.ResourceExhausted, "full"), ErrNoRoom, ErrNoRoom},
		{"invalid argument", status.Error(codes.InvalidArgument, "bad"), ErrInvalid, ErrInvalid},
		{"permission denied", status.Error(codes.PermissionDenied, "nope"), ErrInvalid, ErrInvalid},
		{"unavailable", status.Error(codes.Unavailable, "down"), ErrUnavailable, ErrOutcomeUnknown},
		{"deadline", status.Error(codes.DeadlineExceeded, "slow"), ErrUnavailable, ErrOutcomeUnknown},
		{"cancelled", status.Error(codes.Canceled, "bye"), ErrUnavailable, ErrOutcomeUnknown},
		{"unknown", status.Error(codes.Unknown, "huh"), ErrUnavailable, ErrOutcomeUnknown},
		{"outcome unknown detail", detailErr(codes.Unavailable, "maybe", "virtax.cluster.OutcomeUnknown"), ErrOutcomeUnknown, ErrOutcomeUnknown},
		{"no leader detail", detailErr(codes.Unavailable, "who", "virtax.cluster.NoLeader"), ErrUnavailable, ErrUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			c := newClient(t, &fake{fail: tc.fail})
			ctx := context.Background()

			_, err := c.ListMachines(ctx, nil)
			if !errors.Is(err, tc.read) {
				t.Fatalf("read error = %v, want %v", err, tc.read)
			}
			if !strings.Contains(err.Error(), status.Convert(tc.fail).Message()) {
				t.Fatalf("read error lost the message: %v", err)
			}
			if _, err := c.ListDisks(ctx, nil); !errors.Is(err, tc.read) {
				t.Fatalf("disk list error = %v, want %v", err, tc.read)
			}
			if _, err := c.GetPoint(ctx, "p1"); !errors.Is(err, tc.read) {
				t.Fatalf("point error = %v, want %v", err, tc.read)
			}

			if err := c.StopMachine(ctx, "m1"); !errors.Is(err, tc.mut) {
				t.Fatalf("stop error = %v, want %v", err, tc.mut)
			}
			if err := c.RemoveMachine(ctx, "m1"); !errors.Is(err, tc.mut) {
				t.Fatalf("remove machine error = %v, want %v", err, tc.mut)
			}
			if _, err := c.CreateMachine(ctx, MachineSpec{Point: "p1"}); !errors.Is(err, tc.mut) {
				t.Fatalf("create error = %v, want %v", err, tc.mut)
			}
			if _, err := c.CopyDisk(ctx, "d1", "d2", nil); !errors.Is(err, tc.mut) {
				t.Fatalf("copy error = %v, want %v", err, tc.mut)
			}
			if err := c.RemoveDisk(ctx, "d1"); !errors.Is(err, tc.mut) {
				t.Fatalf("remove disk error = %v, want %v", err, tc.mut)
			}
			if _, err := c.Exec(ctx, "m1", []string{"true"}, nil); !errors.Is(err, tc.read) {
				t.Fatalf("exec error = %v, want %v", err, tc.read)
			}
		})
	}
}

func TestExec(t *testing.T) {
	f := &fake{exit: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: 3}}}
	c := newClient(t, f)

	stdin := make([]byte, 40000)
	for i := range stdin {
		stdin[i] = byte(i)
	}
	res, err := c.Exec(context.Background(), "m1", []string{"cat"}, stdin)
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 3 {
		t.Fatalf("exit code = %d", res.ExitCode)
	}
	if string(res.Stdout) != "out" || string(res.Stderr) != "err" {
		t.Fatalf("result = %+v", res)
	}

	start, chunks := f.execSent()
	if start.GetMachine() != "m1" || len(start.GetExec().GetCommand()) != 1 || start.GetExec().GetCommand()[0] != "cat" {
		t.Fatalf("start = %+v", start)
	}
	var got int
	for _, ch := range chunks {
		if len(ch) > maxStdinChunk {
			t.Fatalf("chunk of %d bytes", len(ch))
		}
		got += len(ch)
	}
	if got != len(stdin) {
		t.Fatalf("sent %d stdin bytes, want %d", got, len(stdin))
	}
}

func TestExecSignal(t *testing.T) {
	f := &fake{exit: &insidepb.Exited{Exited: &insidepb.Exited_Signal{Signal: "SIGKILL"}}}
	c := newClient(t, f)

	res, err := c.Exec(context.Background(), "m1", []string{"sleep", "1"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode == 0 {
		t.Fatal("exit by signal reported success")
	}
}

func TestExecCut(t *testing.T) {
	c := newClient(t, &fake{cut: true})

	if _, err := c.Exec(context.Background(), "m1", []string{"true"}, nil); err == nil {
		t.Fatal("stream cut before exit was not an error")
	}
}

func TestMachinePhaseAndWanted(t *testing.T) {
	f := &fake{machines: []*cluster.Placed{{
		Id:     "m1",
		Phase:  machine.Phase_PHASE_STOPPED,
		Wanted: machine.Phase_PHASE_RUNNING,
	}}}
	c := newClient(t, f)

	machines, err := c.ListMachines(context.Background(), nil)
	if err != nil {
		t.Fatal(err)
	}
	if len(machines) != 1 {
		t.Fatalf("machines = %v", machines)
	}
	if m := machines[0]; m.Phase != Stopped || m.Wanted != Running {
		t.Fatalf("phase = %q, wanted = %q; want %q, %q", m.Phase, m.Wanted, Stopped, Running)
	}
}

func TestStopMachineForces(t *testing.T) {
	f := &fake{}
	c := newClient(t, f)

	if err := c.StopMachine(context.Background(), "m1"); err != nil {
		t.Fatal(err)
	}
	f.mu.Lock()
	req := f.gotStop
	f.mu.Unlock()
	if req.GetMachine() != "m1" || req.Force == nil || !*req.Force {
		t.Fatalf("stop request = %+v", req)
	}
}

// TestExecEndsStream checks the client ends its stream once it has the exit
// code, so the server is not left waiting.
func TestExecEndsStream(t *testing.T) {
	f := &fake{
		exit:       &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: 0}},
		hang:       true,
		exitedGone: make(chan struct{}),
	}
	c := newClient(t, f)

	if _, err := c.Exec(context.Background(), "m1", []string{"true"}, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case <-f.exitedGone:
	case <-time.After(5 * time.Second):
		t.Fatal("client left the stream open after the exit")
	}
}

// TestExecRefused checks a refusal that arrives before all of stdin is sent is
// reported as such, not as an EOF from Send.
func TestExecRefused(t *testing.T) {
	f := &fake{fail: status.Error(codes.NotFound, "gone"), refuse: true}
	c := newClient(t, f)

	stdin := make([]byte, 1<<20)
	_, err := c.Exec(context.Background(), "m1", []string{"cat"}, stdin)
	if !errors.Is(err, ErrNotFound) {
		t.Fatalf("exec error = %v, want %v", err, ErrNotFound)
	}
}

// TestExecEarlyExit checks an exit the server answers with before reading all
// of stdin is reported with its code.
func TestExecEarlyExit(t *testing.T) {
	f := &fake{exit: &insidepb.Exited{Exited: &insidepb.Exited_Code{Code: 7}}, early: true}
	c := newClient(t, f)

	stdin := make([]byte, 1<<20)
	res, err := c.Exec(context.Background(), "m1", []string{"true"}, stdin)
	if err != nil {
		t.Fatal(err)
	}
	if res.ExitCode != 7 {
		t.Fatalf("exit code = %d, want 7", res.ExitCode)
	}
}
