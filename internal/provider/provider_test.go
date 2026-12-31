package provider

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	pb "github.com/himxsh/warmnode/internal/pb/externalgrpc"
	"github.com/himxsh/warmnode/internal/slots"
)

type env struct {
	srv   *Server
	kube  kubernetes.Interface
	store *slots.Store
	kicks int32
}

func newEnv(t *testing.T, groups []Group, seed ...slots.Slot) *env {
	t.Helper()
	e := &env{kube: fake.NewClientset()}
	e.store = slots.NewStore(e.kube, "warmnode", "slots")
	if err := e.store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}
	if len(seed) > 0 {
		err := e.store.Update(context.Background(), func(all map[string]*slots.Slot) error {
			for i := range seed {
				all[seed[i].ID] = &seed[i]
			}
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
	}
	e.srv = New(groups, e.store, e.kube, func() { atomic.AddInt32(&e.kicks, 1) })
	return e
}

func (e *env) state(t *testing.T) map[string]slots.Slot {
	t.Helper()
	all, err := e.store.List(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]slots.Slot{}
	for _, s := range all {
		out[s.ID] = s
	}
	return out
}

func sl(id, group string, mod ...func(*slots.Slot)) slots.Slot {
	now := time.Now().UTC()
	s := slots.Slot{ID: id, Group: group, Created: now, Attempt: 1, AttemptStarted: now}
	for _, m := range mod {
		m(&s)
	}
	return s
}

func joined(s *slots.Slot) { s.Joined = true }
func del(s *slots.Slot)    { s.Deleting, s.Joined = true, true }
func failed(s *slots.Slot) {
	s.Joined = true
	s.Error = &slots.Failure{Class: 99, Code: "CO", Message: "boom"}
}

func gn(group, id string) *pb.ExternalGrpcNode {
	return &pb.ExternalGrpcNode{ProviderID: "warmnode://" + group + "/" + id, Name: "wn-" + id + "-1"}
}

func wantCode(t *testing.T, err error, want codes.Code) {
	t.Helper()
	if got := status.Code(err); got != want {
		t.Fatalf("code = %v (%v), want %v", got, err, want)
	}
}

func missingStore(t *testing.T) *Server {
	kube := fake.NewClientset()
	return New([]Group{{ID: "g", Max: 3}}, slots.NewStore(kube, "warmnode", "nope"), kube, func() {})
}

func TestReadOnlyCallsOnMissingStore(t *testing.T) {
	s := missingStore(t)
	ctx := context.Background()
	_, err := s.NodeGroupTargetSize(ctx, &pb.NodeGroupTargetSizeRequest{Id: "g"})
	wantCode(t, err, codes.Unavailable)
	_, err = s.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: "g", Delta: 1})
	wantCode(t, err, codes.Unavailable)
	_, err = s.NodeGroupNodes(ctx, &pb.NodeGroupNodesRequest{Id: "g"})
	wantCode(t, err, codes.Unavailable)
	_, err = s.Refresh(ctx, &pb.RefreshRequest{})
	wantCode(t, err, codes.Unavailable)
}

func TestNodeGroups(t *testing.T) {
	s := New([]Group{{ID: "a", Min: 1, Max: 2}, {ID: "b", Min: 0, Max: 5}}, nil, nil, nil)
	res, err := s.NodeGroups(context.Background(), &pb.NodeGroupsRequest{})
	if err != nil || len(res.NodeGroups) != 2 || res.NodeGroups[1].MaxSize != 5 {
		t.Fatalf("NodeGroups = %v, %v", res, err)
	}
	for _, tc := range []struct {
		id   string
		want string
	}{
		{"warmnode://a/x", "a"},
		{"warmnode://zz/x", ""},
		{"", ""},
		{"aws:///i-1", ""},
	} {
		res, err := s.NodeGroupForNode(context.Background(), &pb.NodeGroupForNodeRequest{Node: &pb.ExternalGrpcNode{ProviderID: tc.id}})
		if err != nil || res.NodeGroup.GetId() != tc.want {
			t.Fatalf("NodeGroupForNode(%q) = %v, %v", tc.id, res.NodeGroup, err)
		}
	}
}

func TestTargetSizeAndNodes(t *testing.T) {
	e := newEnv(t, []Group{{ID: "g", Max: 5}},
		sl("a", "g", joined), sl("b", "g", del), sl("c", "g"), sl("d", "other", joined))
	res, err := e.srv.NodeGroupTargetSize(context.Background(), &pb.NodeGroupTargetSizeRequest{Id: "g"})
	if err != nil || res.TargetSize != 2 {
		t.Fatalf("target size = %v, %v", res, err)
	}
	if err := e.store.Update(context.Background(), func(all map[string]*slots.Slot) error {
		all["c"].Error = &slots.Failure{Class: 1, Code: "RES", Message: "full"}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	nodes, err := e.srv.NodeGroupNodes(context.Background(), &pb.NodeGroupNodesRequest{Id: "g"})
	if err != nil || len(nodes.Instances) != 3 {
		t.Fatalf("nodes = %v, %v", nodes, err)
	}
	want := map[string]pb.InstanceStatus_InstanceState{
		"a": pb.InstanceStatus_instanceRunning, "b": pb.InstanceStatus_instanceDeleting, "c": pb.InstanceStatus_instanceCreating,
	}
	for _, inst := range nodes.Instances {
		_, id, _ := slots.ParseProviderID(inst.Id)
		if inst.Status.InstanceState != want[id] {
			t.Fatalf("instance %s state = %v", id, inst.Status.InstanceState)
		}
		if id == "c" && (inst.Status.ErrorInfo.GetErrorCode() != "RES" || inst.Status.ErrorInfo.GetInstanceErrorClass() != 1) {
			t.Fatalf("error info = %v", inst.Status.ErrorInfo)
		}
	}
	_, err = e.srv.NodeGroupNodes(context.Background(), &pb.NodeGroupNodesRequest{Id: "nope"})
	wantCode(t, err, codes.NotFound)
}

func TestIncreaseSize(t *testing.T) {
	e := newEnv(t, []Group{{ID: "g", Max: 2}}, sl("a", "g", joined))
	ctx := context.Background()
	_, err := e.srv.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: "g", Delta: 0})
	wantCode(t, err, codes.InvalidArgument)
	_, err = e.srv.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: "nope", Delta: 1})
	wantCode(t, err, codes.NotFound)
	if atomic.LoadInt32(&e.kicks) != 0 {
		t.Fatal("kick called on failure")
	}
	_, err = e.srv.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: "g", Delta: 1})
	if err != nil {
		t.Fatal(err)
	}
	_, err = e.srv.NodeGroupIncreaseSize(ctx, &pb.NodeGroupIncreaseSizeRequest{Id: "g", Delta: 1})
	wantCode(t, err, codes.FailedPrecondition)
	if atomic.LoadInt32(&e.kicks) != 1 {
		t.Fatalf("kicks = %d", e.kicks)
	}
	state := e.state(t)
	if len(state) != 2 {
		t.Fatalf("slots = %d", len(state))
	}
	for _, s := range state {
		if s.ID == "a" {
			continue
		}
		if s.Attempt != 1 || s.Created.IsZero() || s.Created.Location() != time.UTC || !s.AttemptStarted.Equal(s.Created) || s.Deleting || s.Joined {
			t.Fatalf("fresh slot = %+v", s)
		}
	}
}

func TestIncreaseSizeConcurrent(t *testing.T) {
	e := newEnv(t, []Group{{ID: "g", Max: 5}})
	enforceResourceVersion(t, e.kube.(*fake.Clientset))
	var wg sync.WaitGroup
	var failures int32
	for i := 0; i < 10; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := e.srv.NodeGroupIncreaseSize(context.Background(), &pb.NodeGroupIncreaseSizeRequest{Id: "g", Delta: 1})
			if err != nil {
				atomic.AddInt32(&failures, 1)
			}
		}()
	}
	wg.Wait()
	if got := len(e.state(t)); got != 5 || atomic.LoadInt32(&failures) != 5 || e.kicks != 5 {
		t.Fatalf("slots = %d, failures = %d, kicks = %d", got, failures, e.kicks)
	}
}

func TestDeleteNodes(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name    string
		min     int
		seed    []slots.Slot
		nodes   []*pb.ExternalGrpcNode
		code    codes.Code
		deleted []string
	}{
		{"foreign", 0, []slots.Slot{sl("a", "g", joined)}, []*pb.ExternalGrpcNode{gn("other", "a")}, codes.NotFound, nil},
		{"no slot", 0, []slots.Slot{sl("a", "g", joined)}, []*pb.ExternalGrpcNode{gn("g", "zzz")}, codes.NotFound, nil},
		{"by name", 1, []slots.Slot{sl("a", "g", joined), sl("b", "g", joined)}, []*pb.ExternalGrpcNode{{Name: "wn-b-1"}}, codes.OK, []string{"b"}},
		{"already deleting", 1, []slots.Slot{sl("a", "g", del)}, []*pb.ExternalGrpcNode{gn("g", "a")}, codes.OK, []string{"a"}},
		{"below min", 1, []slots.Slot{sl("a", "g", joined), sl("b", "g", joined)}, []*pb.ExternalGrpcNode{gn("g", "a"), gn("g", "b")}, codes.FailedPrecondition, nil},
		{"failed deletable", 1, []slots.Slot{sl("a", "g", joined), sl("b", "g", failed), sl("c", "g")},
			[]*pb.ExternalGrpcNode{gn("g", "b")}, codes.OK, []string{"b"}},
		{"never joined deletable", 1, []slots.Slot{sl("a", "g", joined), sl("b", "g")}, []*pb.ExternalGrpcNode{gn("g", "b")}, codes.OK, []string{"b"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			e := newEnv(t, []Group{{ID: "g", Min: tc.min, Max: 10}}, tc.seed...)
			_, err := e.srv.NodeGroupDeleteNodes(ctx, &pb.NodeGroupDeleteNodesRequest{Id: "g", Nodes: tc.nodes})
			wantCode(t, err, tc.code)
			state := e.state(t)
			deleted := map[string]bool{}
			for _, id := range tc.deleted {
				deleted[id] = true
			}
			for id, s := range state {
				if s.Deleting != deleted[id] {
					t.Fatalf("slot %s deleting = %v, want %v", id, s.Deleting, deleted[id])
				}
			}
			wantKicks := int32(0)
			if tc.code == codes.OK {
				wantKicks = 1
			}
			if e.kicks != wantKicks {
				t.Fatalf("kicks = %d", e.kicks)
			}
		})
	}
}

func TestDecreaseTargetSize(t *testing.T) {
	ctx := context.Background()
	t.Run("positive delta", func(t *testing.T) {
		e := newEnv(t, []Group{{ID: "g", Max: 5}})
		_, err := e.srv.NodeGroupDecreaseTargetSize(ctx, &pb.NodeGroupDecreaseTargetSizeRequest{Id: "g", Delta: 1})
		wantCode(t, err, codes.InvalidArgument)
	})
	t.Run("newest unjoined without node", func(t *testing.T) {
		e := newEnv(t, []Group{{ID: "g", Max: 5}}, sl("old", "g"), sl("new", "g"), sl("j", "g", joined))
		if _, err := e.kube.CoreV1().Nodes().Create(ctx, &corev1.Node{ObjectMeta: metav1.ObjectMeta{Name: "wn-new-1"}}, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
		// The newest slot has a node already, so the older unjoined slot goes.
		_, err := e.srv.NodeGroupDecreaseTargetSize(ctx, &pb.NodeGroupDecreaseTargetSizeRequest{Id: "g", Delta: -1})
		if err != nil {
			t.Fatal(err)
		}
		state := e.state(t)
		if !state["old"].Deleting || state["new"].Deleting || e.kicks != 1 {
			t.Fatalf("state = %+v, kicks = %d", state, e.kicks)
		}
	})
	t.Run("not enough", func(t *testing.T) {
		e := newEnv(t, []Group{{ID: "g", Max: 5}}, sl("a", "g"), sl("b", "g", joined))
		_, err := e.srv.NodeGroupDecreaseTargetSize(ctx, &pb.NodeGroupDecreaseTargetSizeRequest{Id: "g", Delta: -2})
		wantCode(t, err, codes.FailedPrecondition)
		if e.state(t)["a"].Deleting || e.kicks != 0 {
			t.Fatal("changed on error")
		}
	})
	t.Run("kube error", func(t *testing.T) {
		e := newEnv(t, []Group{{ID: "g", Max: 5}}, sl("a", "g"))
		e.kube.(*fake.Clientset).PrependReactor("get", "nodes", func(k8stesting.Action) (bool, runtime.Object, error) {
			return true, nil, errors.New("kube down")
		})
		_, err := e.srv.NodeGroupDecreaseTargetSize(ctx, &pb.NodeGroupDecreaseTargetSizeRequest{Id: "g", Delta: -1})
		wantCode(t, err, codes.Unavailable)
		if e.state(t)["a"].Deleting || e.kicks != 0 {
			t.Fatal("changed on error")
		}
	})
}

func TestTemplateNodeInfo(t *testing.T) {
	e := newEnv(t, []Group{{ID: "g", CPUs: 4, Memory: 8 << 30, Labels: map[string]string{"team": "x"}}})
	res, err := e.srv.NodeGroupTemplateNodeInfo(context.Background(), &pb.NodeGroupTemplateNodeInfoRequest{Id: "g"})
	if err != nil {
		t.Fatal(err)
	}
	var node corev1.Node
	if err := node.Unmarshal(res.NodeBytes); err != nil {
		t.Fatal(err)
	}
	for k, v := range map[string]string{"team": "x", "warmnode.dev/group": "g", "kubernetes.io/os": "linux", "beta.kubernetes.io/os": "linux", "kubernetes.io/arch": "amd64", "beta.kubernetes.io/arch": "amd64"} {
		if node.Labels[k] != v {
			t.Fatalf("label %s = %q", k, node.Labels[k])
		}
	}
	if node.Labels["kubernetes.io/hostname"] != node.Name || node.Name == "" {
		t.Fatalf("hostname label %q, name %q", node.Labels["kubernetes.io/hostname"], node.Name)
	}
	checks := map[corev1.ResourceName][2]string{
		corev1.ResourceCPU:              {"4", "4"},
		corev1.ResourceMemory:           {"8Gi", "8092Mi"},
		corev1.ResourcePods:             {"110", "110"},
		corev1.ResourceEphemeralStorage: {"10Gi", "10Gi"},
	}
	for name, want := range checks {
		if got := node.Status.Capacity[name]; got.String() != want[0] {
			t.Fatalf("capacity %s = %v", name, got.String())
		}
		if got := node.Status.Allocatable[name]; got.String() != want[1] {
			t.Fatalf("allocatable %s = %v", name, got.String())
		}
	}
	if got := node.Status.Allocatable.Memory().String(); got != "8092Mi" {
		t.Fatalf("allocatable memory = %s", got)
	}
	if len(node.Status.Conditions) != 1 || node.Status.Conditions[0].Status != corev1.ConditionTrue {
		t.Fatalf("conditions = %v", node.Status.Conditions)
	}
}

func TestMisc(t *testing.T) {
	ctx := context.Background()
	e := newEnv(t, []Group{{ID: "g"}})
	if res, err := e.srv.GPULabel(ctx, &pb.GPULabelRequest{}); err != nil || res.Label == "" {
		t.Fatalf("GPULabel = %v, %v", res, err)
	}
	if res, err := e.srv.GetAvailableGPUTypes(ctx, &pb.GetAvailableGPUTypesRequest{}); err != nil || len(res.GpuTypes) != 0 {
		t.Fatalf("GetAvailableGPUTypes = %v, %v", res, err)
	}
	if _, err := e.srv.Cleanup(ctx, &pb.CleanupRequest{}); err != nil {
		t.Fatal(err)
	}
	if _, err := e.srv.Refresh(ctx, &pb.RefreshRequest{}); err != nil {
		t.Fatal(err)
	}
}

// enforceResourceVersion makes the fake configmap update reject stale writes.
func enforceResourceVersion(t *testing.T, kube *fake.Clientset) {
	t.Helper()
	var mu sync.Mutex
	kube.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		obj := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
		cur, err := kube.Tracker().Get(gvr, obj.Namespace, obj.Name)
		if err != nil {
			return true, nil, err
		}
		if obj.ResourceVersion != cur.(*corev1.ConfigMap).ResourceVersion {
			return true, nil, apierrors.NewConflict(corev1.Resource("configmaps"), obj.Name, errors.New("resourceVersion mismatch"))
		}
		next := obj.DeepCopy()
		next.ResourceVersion += "0"
		if err := kube.Tracker().Update(gvr, next, obj.Namespace); err != nil {
			return true, nil, err
		}
		return true, next, nil
	})
}
