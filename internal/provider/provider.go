// Package provider serves the Kubernetes Cluster Autoscaler externalgrpc
// interface out of the durable slots. Every call only reads or writes slots
// and returns at once; the reconciler creates and deletes the real nodes.
package provider

import (
	"context"
	"sort"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	pb "github.com/himxsh/warmnode/internal/pb/externalgrpc"
	"github.com/himxsh/warmnode/internal/slots"
)

// Group is one node group as configured.
type Group struct {
	ID     string
	Min    int
	Max    int
	CPUs   int32
	Memory int64 // bytes
	Labels map[string]string
}

// Server implements the externalgrpc CloudProvider service.
type Server struct {
	pb.UnimplementedCloudProviderServer
	groups []Group
	byID   map[string]Group
	store  *slots.Store
	kube   kubernetes.Interface
	kick   func()
}

// New returns a Server over the groups, the slot store and the cluster.
// kick asks the reconciler to work soon; it must not block.
func New(groups []Group, store *slots.Store, kube kubernetes.Interface, kick func()) *Server {
	s := &Server{groups: groups, byID: make(map[string]Group, len(groups)), store: store, kube: kube, kick: kick}
	for _, g := range groups {
		s.byID[g.ID] = g
	}
	return s
}

func notFound(format string, a ...any) error {
	return status.Errorf(codes.NotFound, format, a...)
}
func invalid(format string, a ...any) error {
	return status.Errorf(codes.InvalidArgument, format, a...)
}
func precondition(format string, a ...any) error {
	return status.Errorf(codes.FailedPrecondition, format, a...)
}

// trouble passes our own status errors through and calls everything else Unavailable.
func trouble(err error) error {
	if _, ok := status.FromError(err); ok {
		return err
	}
	return status.Error(codes.Unavailable, err.Error())
}

func (s *Server) group(id string) (Group, bool) {
	g, ok := s.byID[id]
	return g, ok
}

func (s *Server) NodeGroups(context.Context, *pb.NodeGroupsRequest) (*pb.NodeGroupsResponse, error) {
	out := make([]*pb.NodeGroup, 0, len(s.groups))
	for _, g := range s.groups {
		out = append(out, &pb.NodeGroup{Id: g.ID, MinSize: int32(g.Min), MaxSize: int32(g.Max)})
	}
	return &pb.NodeGroupsResponse{NodeGroups: out}, nil
}

func (s *Server) NodeGroupForNode(_ context.Context, req *pb.NodeGroupForNodeRequest) (*pb.NodeGroupForNodeResponse, error) {
	id, _, ok := slots.ParseProviderID(req.GetNode().GetProviderID())
	if !ok {
		return &pb.NodeGroupForNodeResponse{NodeGroup: &pb.NodeGroup{}}, nil
	}
	g, ok := s.group(id)
	if !ok {
		return &pb.NodeGroupForNodeResponse{NodeGroup: &pb.NodeGroup{}}, nil
	}
	return &pb.NodeGroupForNodeResponse{NodeGroup: &pb.NodeGroup{Id: g.ID, MinSize: int32(g.Min), MaxSize: int32(g.Max)}}, nil
}

func (s *Server) NodeGroupTargetSize(ctx context.Context, req *pb.NodeGroupTargetSizeRequest) (*pb.NodeGroupTargetSizeResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	all, err := s.store.List(ctx)
	if err != nil {
		return nil, trouble(err)
	}
	var size int32
	for _, sl := range all {
		if sl.Group == g.ID && !sl.Deleting {
			size++
		}
	}
	return &pb.NodeGroupTargetSizeResponse{TargetSize: size}, nil
}

func (s *Server) NodeGroupIncreaseSize(ctx context.Context, req *pb.NodeGroupIncreaseSizeRequest) (*pb.NodeGroupIncreaseSizeResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	delta := int(req.GetDelta())
	if delta <= 0 {
		return nil, invalid("delta must be positive, got %d", delta)
	}
	err := s.store.Update(ctx, func(all map[string]*slots.Slot) error {
		target := 0
		for _, sl := range all {
			if sl.Group == g.ID && !sl.Deleting {
				target++
			}
		}
		if target+delta > g.Max {
			return precondition("node group %q: size %d plus %d is over max %d", g.ID, target, delta, g.Max)
		}
		now := time.Now().UTC()
		for i := 0; i < delta; i++ {
			id := slots.NewID()
			for all[id] != nil {
				id = slots.NewID()
			}
			all[id] = &slots.Slot{ID: id, Group: g.ID, Created: now, Attempt: 1, AttemptStarted: now}
		}
		return nil
	})
	if err != nil {
		return nil, trouble(err)
	}
	s.kick()
	return &pb.NodeGroupIncreaseSizeResponse{}, nil
}

func (s *Server) NodeGroupDeleteNodes(ctx context.Context, req *pb.NodeGroupDeleteNodesRequest) (*pb.NodeGroupDeleteNodesResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	err := s.store.Update(ctx, func(all map[string]*slots.Slot) error {
		byID := map[string]*slots.Slot{}
		byName := map[string]*slots.Slot{}
		healthyTotal := 0
		for _, sl := range all {
			if sl.Group != g.ID {
				continue
			}
			byID[sl.ID] = sl
			byName[sl.NodeName()] = sl
			if !sl.Deleting && sl.Joined && sl.Error == nil {
				healthyTotal++
			}
		}
		var doomed []*slots.Slot
		seen := map[*slots.Slot]bool{}
		healthy := 0
		for _, n := range req.GetNodes() {
			var sl *slots.Slot
			if n.GetProviderID() != "" {
				gid, id, ok := slots.ParseProviderID(n.ProviderID)
				if !ok || gid != g.ID {
					return notFound("node %q does not belong to node group %q", n.ProviderID, g.ID)
				}
				sl = byID[id]
			} else {
				sl = byName[n.GetName()]
			}
			if sl == nil {
				return notFound("node %q has no slot in node group %q", n.GetName(), g.ID)
			}
			if sl.Deleting || seen[sl] {
				continue
			}
			seen[sl] = true
			doomed = append(doomed, sl)
			if sl.Joined && sl.Error == nil {
				healthy++
			}
		}
		// Only joined, healthy slots count towards Min; failed or never-joined
		// slots may always be deleted.
		if healthy > 0 && healthyTotal-healthy < g.Min {
			return precondition("node group %q: deleting %d of %d healthy slots would go below min %d", g.ID, healthy, healthyTotal, g.Min)
		}
		for _, sl := range doomed {
			sl.Deleting = true
		}
		return nil
	})
	if err != nil {
		return nil, trouble(err)
	}
	s.kick()
	return &pb.NodeGroupDeleteNodesResponse{}, nil
}

func (s *Server) NodeGroupDecreaseTargetSize(ctx context.Context, req *pb.NodeGroupDecreaseTargetSizeRequest) (*pb.NodeGroupDecreaseTargetSizeResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	reqDelta := req.GetDelta()
	if reqDelta >= 0 {
		return nil, invalid("delta must be negative, got %d", reqDelta)
	}
	want := int(-int64(reqDelta))
	err := s.store.Update(ctx, func(all map[string]*slots.Slot) error {
		cands := make([]*slots.Slot, 0, len(all))
		for _, sl := range all {
			// Never-joined, not yet deleting slots are the ones still to be created.
			if sl.Group == g.ID && !sl.Deleting && !sl.Joined {
				cands = append(cands, sl)
			}
		}
		sort.Slice(cands, func(i, j int) bool {
			if !cands[i].Created.Equal(cands[j].Created) {
				return cands[i].Created.After(cands[j].Created)
			}
			return cands[i].ID > cands[j].ID
		})
		picked := make([]*slots.Slot, 0, want)
		for _, sl := range cands {
			if len(picked) == want {
				break
			}
			_, err := s.kube.CoreV1().Nodes().Get(ctx, sl.NodeName(), metav1.GetOptions{})
			if err == nil {
				continue // a node already exists for it
			}
			if !apierrors.IsNotFound(err) {
				return err
			}
			picked = append(picked, sl)
		}
		if len(picked) < want {
			return precondition("node group %q: cannot drop %d, only %d slots are not started", g.ID, want, len(picked))
		}
		for _, sl := range picked {
			sl.Deleting = true
		}
		return nil
	})
	if err != nil {
		return nil, trouble(err)
	}
	s.kick()
	return &pb.NodeGroupDecreaseTargetSizeResponse{}, nil
}

func (s *Server) NodeGroupNodes(ctx context.Context, req *pb.NodeGroupNodesRequest) (*pb.NodeGroupNodesResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	all, err := s.store.List(ctx)
	if err != nil {
		return nil, trouble(err)
	}
	out := make([]*pb.Instance, 0, len(all))
	for _, sl := range all {
		if sl.Group != g.ID {
			continue
		}
		inst := &pb.Instance{Id: sl.ProviderID(), Status: &pb.InstanceStatus{}}
		switch {
		case sl.Deleting:
			inst.Status.InstanceState = pb.InstanceStatus_instanceDeleting
		case sl.Joined:
			inst.Status.InstanceState = pb.InstanceStatus_instanceRunning
		default:
			inst.Status.InstanceState = pb.InstanceStatus_instanceCreating
		}
		if sl.Error != nil {
			inst.Status.ErrorInfo = &pb.InstanceErrorInfo{
				ErrorCode:          sl.Error.Code,
				ErrorMessage:       sl.Error.Message,
				InstanceErrorClass: sl.Error.Class,
			}
		}
		out = append(out, inst)
	}
	return &pb.NodeGroupNodesResponse{Instances: out}, nil
}

func (s *Server) NodeGroupTemplateNodeInfo(_ context.Context, req *pb.NodeGroupTemplateNodeInfoRequest) (*pb.NodeGroupTemplateNodeInfoResponse, error) {
	g, ok := s.group(req.GetId())
	if !ok {
		return nil, notFound("node group %q not found", req.GetId())
	}
	name := "wn-" + slots.NewID() + "-1"
	labels := make(map[string]string, len(g.Labels)+6)
	for k, v := range g.Labels {
		labels[k] = v
	}
	labels["warmnode.dev/group"] = g.ID
	labels["kubernetes.io/hostname"] = name
	labels["kubernetes.io/os"] = "linux"
	labels["beta.kubernetes.io/os"] = "linux"
	labels["kubernetes.io/arch"] = "amd64"
	labels["beta.kubernetes.io/arch"] = "amd64"
	capacity := corev1.ResourceList{
		corev1.ResourceCPU:              *resource.NewQuantity(int64(g.CPUs), resource.DecimalSI),
		corev1.ResourceMemory:           *resource.NewQuantity(g.Memory, resource.BinarySI),
		corev1.ResourcePods:             *resource.NewQuantity(110, resource.DecimalSI),
		corev1.ResourceEphemeralStorage: resource.MustParse("10Gi"),
	}
	allocatable := capacity.DeepCopy()
	allocatable[corev1.ResourceMemory] = *resource.NewQuantity(max(g.Memory-100<<20, 0), resource.BinarySI)
	node := &corev1.Node{
		ObjectMeta: metav1.ObjectMeta{Name: name, Labels: labels},
		Status: corev1.NodeStatus{
			Capacity:    capacity,
			Allocatable: allocatable,
			Conditions: []corev1.NodeCondition{{
				Type:   corev1.NodeReady,
				Status: corev1.ConditionTrue,
			}},
		},
	}
	raw, err := node.Marshal()
	if err != nil {
		return nil, status.Error(codes.Internal, err.Error())
	}
	return &pb.NodeGroupTemplateNodeInfoResponse{NodeBytes: raw}, nil
}

// Refresh reads the store once, so an unreadable store fails the autoscaler loop.
func (s *Server) Refresh(ctx context.Context, _ *pb.RefreshRequest) (*pb.RefreshResponse, error) {
	if _, err := s.store.List(ctx); err != nil {
		return nil, trouble(err)
	}
	return &pb.RefreshResponse{}, nil
}

func (s *Server) Cleanup(context.Context, *pb.CleanupRequest) (*pb.CleanupResponse, error) {
	return &pb.CleanupResponse{}, nil
}

func (s *Server) GPULabel(context.Context, *pb.GPULabelRequest) (*pb.GPULabelResponse, error) {
	// The autoscaler rejects an empty GPU label.
	return &pb.GPULabelResponse{Label: "warmnode.dev/gpu"}, nil
}

func (s *Server) GetAvailableGPUTypes(context.Context, *pb.GetAvailableGPUTypesRequest) (*pb.GetAvailableGPUTypesResponse, error) {
	return &pb.GetAvailableGPUTypesResponse{}, nil
}
