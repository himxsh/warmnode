package slots

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"
)

const (
	testNS   = "warmnode"
	testName = "slots"
)

func newStore(t *testing.T) (*Store, *fake.Clientset) {
	t.Helper()
	client := fake.NewClientset()
	if _, err := client.CoreV1().ConfigMaps(testNS).Create(context.Background(), &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: testNS,
			Name:      testName,
			Labels:    map[string]string{labelKey: labelValue},
		},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatalf("seed configmap: %v", err)
	}
	return NewStore(client, testNS, testName), client
}

func slotAt(id string, created time.Time) *Slot {
	return &Slot{ID: id, Group: "g", Created: created, Attempt: 1, AttemptStarted: created}
}

func TestInitCreatesConfigMap(t *testing.T) {
	client := fake.NewClientset()
	store := NewStore(client, testNS, testName)
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("init: %v", err)
	}
	cm, err := client.CoreV1().ConfigMaps(testNS).Get(context.Background(), testName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if cm.Labels[labelKey] != labelValue {
		t.Fatalf("labels = %v", cm.Labels)
	}
	if err := store.Init(context.Background()); err != nil {
		t.Fatalf("second init: %v", err)
	}
}

func TestUpdateBatchAddAndList(t *testing.T) {
	store, _ := newStore(t)
	now := time.Now().UTC()
	if err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["bbb"] = slotAt("bbb", now)
		m["aaa"] = slotAt("aaa", now.Add(-time.Minute))
		m["ccc"] = slotAt("ccc", now)
		return nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	got, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	var ids []string
	for _, s := range got {
		ids = append(ids, s.ID)
	}
	if want := "aaa,bbb,ccc"; strings.Join(ids, ",") != want {
		t.Fatalf("ids = %v, want %s", ids, want)
	}

	// Update can change and delete.
	if err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["aaa"].Attempt = 2
		delete(m, "bbb")
		return nil
	}); err != nil {
		t.Fatalf("update 2: %v", err)
	}
	got, err = store.List(context.Background())
	if err != nil {
		t.Fatalf("list 2: %v", err)
	}
	if len(got) != 2 || got[0].ID != "aaa" || got[0].Attempt != 2 {
		t.Fatalf("slots = %+v", got)
	}
}

func TestUpdateAbortWritesNothing(t *testing.T) {
	store, client := newStore(t)
	boom := errors.New("boom")
	err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["aaa"] = slotAt("aaa", time.Now())
		return boom
	})
	if !errors.Is(err, boom) {
		t.Fatalf("err = %v", err)
	}
	cm, err := client.CoreV1().ConfigMaps(testNS).Get(context.Background(), testName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if len(cm.Data) != 0 {
		t.Fatalf("data = %v", cm.Data)
	}
}

func TestUpdateNoopDoesNotWrite(t *testing.T) {
	store, client := newStore(t)
	if err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["aaa"] = slotAt("aaa", time.Now())
		return nil
	}); err != nil {
		t.Fatalf("update: %v", err)
	}
	writes := 0
	client.PrependReactor("update", "configmaps", func(k8stesting.Action) (bool, runtime.Object, error) {
		writes++
		return false, nil, nil
	})
	if err := store.Update(context.Background(), func(map[string]*Slot) error {
		return nil // read and decide to change nothing
	}); err != nil {
		t.Fatalf("noop update: %v", err)
	}
	if writes != 0 {
		t.Fatalf("writes = %d, want 0", writes)
	}
}

func TestUpdateConflictRetriedFromFreshData(t *testing.T) {
	store, client := newStore(t)
	if err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["aaa"] = slotAt("aaa", time.Now())
		return nil
	}); err != nil {
		t.Fatalf("seed: %v", err)
	}
	var conflict, updateWrites int
	var sentRV string
	client.PrependReactor("update", "configmaps", func(action k8stesting.Action) (bool, runtime.Object, error) {
		update := action.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap)
		if conflict == 0 {
			conflict++
			// Change the object behind our back, as another writer would.
			// The tracker is used directly: reactors run under the fake's lock.
			other := update.DeepCopy()
			other.ResourceVersion = "999"
			other.Data = map[string]string{"bbb": `{"id":"bbb","group":"g","attempt":1}`}
			if err := client.Tracker().Update(corev1.SchemeGroupVersion.WithResource("configmaps"), other, testNS); err != nil {
				t.Errorf("other writer: %v", err)
			}
			return true, nil, apierrors.NewConflict(schema.GroupResource{Resource: "configmaps"}, testName, errors.New("conflict"))
		}
		updateWrites++
		sentRV = update.ResourceVersion
		return false, nil, nil
	})
	err := store.Update(context.Background(), func(m map[string]*Slot) error {
		m["ccc"] = slotAt("ccc", time.Now())
		return nil
	})
	if err != nil {
		t.Fatalf("update: %v", err)
	}
	if conflict != 1 || updateWrites != 1 {
		t.Fatalf("conflict = %d, writes = %d", conflict, updateWrites)
	}
	got, err := store.List(context.Background())
	if err != nil {
		t.Fatalf("list: %v", err)
	}
	var ids []string
	for _, s := range got {
		ids = append(ids, s.ID)
	}
	// Both the other writer's slot and ours must survive.
	if want := "bbb,ccc"; strings.Join(ids, ",") != want {
		t.Fatalf("ids = %v, want %s", ids, want)
	}
	if sentRV == "" {
		t.Fatalf("update carried no resourceVersion")
	}
	cm, err := client.CoreV1().ConfigMaps(testNS).Get(context.Background(), testName, metav1.GetOptions{})
	if err != nil {
		t.Fatalf("get: %v", err)
	}
	if sentRV != cm.ResourceVersion {
		t.Fatalf("update sent resourceVersion %q, configmap now has %q", sentRV, cm.ResourceVersion)
	}
}

func TestMissingConfigMapIsAnError(t *testing.T) {
	store := NewStore(fake.NewClientset(), testNS, testName)
	if _, err := store.List(context.Background()); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("list err = %v", err)
	}
	if err := store.Update(context.Background(), func(map[string]*Slot) error { return nil }); err == nil || !strings.Contains(err.Error(), "not found") {
		t.Fatalf("update err = %v", err)
	}
}

func TestCorruptEntryIsAnError(t *testing.T) {
	for name, data := range map[string]map[string]string{
		"unreadable": {"aaa": "{not json"},
		"mismatched": {"aaa": `{"id":"bbb","group":"g","attempt":1}`},
	} {
		t.Run(name, func(t *testing.T) {
			store, client := newStore(t)
			cm, err := client.CoreV1().ConfigMaps(testNS).Get(context.Background(), testName, metav1.GetOptions{})
			if err != nil {
				t.Fatalf("get: %v", err)
			}
			cm.Data = data
			if _, err := client.CoreV1().ConfigMaps(testNS).Update(context.Background(), cm, metav1.UpdateOptions{}); err != nil {
				t.Fatalf("seed: %v", err)
			}
			if _, err := store.List(context.Background()); err == nil || !strings.Contains(err.Error(), "aaa") {
				t.Fatalf("list err = %v", err)
			}
			if err := store.Update(context.Background(), func(map[string]*Slot) error { return nil }); err == nil || !strings.Contains(err.Error(), "aaa") {
				t.Fatalf("update err = %v", err)
			}
		})
	}
}

func TestProviderIDRoundTrip(t *testing.T) {
	s := Slot{ID: NewID(), Group: "pool-1", Attempt: 3}
	if len(s.ID) != 10 || strings.ToLower(s.ID) != s.ID {
		t.Fatalf("id = %q", s.ID)
	}
	group, id, ok := ParseProviderID(s.ProviderID())
	if !ok || group != "pool-1" || id != s.ID {
		t.Fatalf("parsed = %q %q %v", group, id, ok)
	}
	if want := fmt.Sprintf("wn-%s-3", s.ID); s.NodeName() != want {
		t.Fatalf("node name = %q, want %q", s.NodeName(), want)
	}
	for _, bad := range []string{"", "abc", "warmnode://", "warmnode://pool", "warmnode://pool/",
		"warmnode:///id", "warmnode://pool/id/more", "other://pool/id"} {
		if _, _, ok := ParseProviderID(bad); ok {
			t.Fatalf("%q parsed", bad)
		}
	}
}
