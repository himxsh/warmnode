// Package slots keeps the durable record of which Kubernetes nodes should exist.
//
// One slot describes one node. A slot is written before anything is created
// for it and removed only after everything of it is gone. All slots live in a
// single ConfigMap, one data key per slot, so a batch of changes is atomic.
package slots

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"sort"
	"strings"
	"time"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/rand"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/util/retry"
)

// Failure classes used by the cluster autoscaler.
const (
	ClassOutOfResources int32 = 1
	ClassOther          int32 = 99
)

// LabelsKey is the label set on the ConfigMap holding the slots.
const (
	labelKey   = "warmnode.dev/slots"
	labelValue = "true"

	idLen      = 10
	scheme     = "warmnode://"
	nodePrefix = "wn-"
)

// Failure is why the last attempt of a slot did not join the cluster.
type Failure struct {
	Class   int32  `json:"class"`
	Code    string `json:"code,omitempty"`
	Message string `json:"message,omitempty"`
}

// Slot is one node that should exist.
type Slot struct {
	ID             string    `json:"id"`
	Group          string    `json:"group"`
	Created        time.Time `json:"created"`
	Deleting       bool      `json:"deleting,omitempty"`
	Attempt        int       `json:"attempt"` // starts at 1
	Cold           bool      `json:"cold,omitempty"`
	AttemptStarted time.Time `json:"attemptStarted"`
	Joined         bool      `json:"joined,omitempty"`
	Error          *Failure  `json:"error,omitempty"`
}

// NewID returns a fresh slot ID: 10 random lowercase characters valid in DNS names.
func NewID() string {
	return rand.String(idLen)
}

// ProviderID is the node's spec.providerID.
func (s Slot) ProviderID() string {
	return scheme + s.Group + "/" + s.ID
}

// NodeName is the Kubernetes node name of the current attempt.
func (s Slot) NodeName() string {
	return fmt.Sprintf("%s%s-%d", nodePrefix, s.ID, s.Attempt)
}

// ParseProviderID splits a provider ID as returned by Slot.ProviderID.
func ParseProviderID(providerID string) (group, id string, ok bool) {
	rest, found := strings.CutPrefix(providerID, scheme)
	if !found {
		return "", "", false
	}
	group, id, found = strings.Cut(rest, "/")
	if !found || group == "" || id == "" || strings.Contains(id, "/") {
		return "", "", false
	}
	return group, id, true
}

// Store reads and writes slots in one ConfigMap.
type Store struct {
	client    kubernetes.Interface
	namespace string
	name      string
}

// NewStore returns a Store over the ConfigMap namespace/name.
func NewStore(client kubernetes.Interface, namespace, name string) *Store {
	return &Store{client: client, namespace: namespace, name: name}
}

// Init creates the ConfigMap when it does not exist yet.
func (s *Store) Init(ctx context.Context) error {
	_, err := s.get(ctx)
	if err == nil {
		return nil
	}
	if !apierrors.IsNotFound(err) {
		return err
	}
	cm := &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: s.namespace,
			Name:      s.name,
			Labels:    map[string]string{labelKey: labelValue},
		},
	}
	if _, err := s.client.CoreV1().ConfigMaps(s.namespace).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
		// Someone else created it in between; that is fine.
		if apierrors.IsAlreadyExists(err) {
			return nil
		}
		return fmt.Errorf("slots: create configmap %s/%s: %w", s.namespace, s.name, err)
	}
	return nil
}

// List returns the slots sorted by Created then ID.
func (s *Store) List(ctx context.Context) ([]Slot, error) {
	cm, err := s.get(ctx)
	if err != nil {
		return nil, err
	}
	entries, err := decode(cm.Data)
	if err != nil {
		return nil, err
	}
	out := make([]Slot, 0, len(entries))
	for _, slot := range entries {
		out = append(out, *slot)
	}
	sort.Slice(out, func(i, j int) bool {
		if !out[i].Created.Equal(out[j].Created) {
			return out[i].Created.Before(out[j].Created)
		}
		return out[i].ID < out[j].ID
	})
	return out, nil
}

// Update applies fn to the current slots and writes the result as one batch.
// It retries from a fresh read on a conflict. fn may add, change and delete
// entries; a nil entry deletes the key. An error from fn writes nothing.
func (s *Store) Update(ctx context.Context, fn func(map[string]*Slot) error) error {
	backoff := retry.DefaultRetry
	backoff.Steps = 20 // enough for a crowd of contending writers
	return retry.RetryOnConflict(backoff, func() error {
		cm, err := s.get(ctx)
		if err != nil {
			return err
		}
		current, err := decode(cm.Data)
		if err != nil {
			return err
		}
		before, err := encode(current)
		if err != nil {
			return err
		}
		if err := fn(current); err != nil {
			return err
		}
		after, err := encode(current)
		if err != nil {
			return err
		}
		if maps.Equal(before, after) {
			return nil
		}
		update := cm.DeepCopy()
		update.Data = after
		if _, err := s.client.CoreV1().ConfigMaps(s.namespace).Update(ctx, update, metav1.UpdateOptions{}); err != nil {
			return err
		}
		return nil
	})
}

func (s *Store) get(ctx context.Context) (*corev1.ConfigMap, error) {
	cm, err := s.client.CoreV1().ConfigMaps(s.namespace).Get(ctx, s.name, metav1.GetOptions{})
	if err != nil {
		if apierrors.IsNotFound(err) {
			return nil, fmt.Errorf("slots: configmap %s/%s not found: %w", s.namespace, s.name, err)
		}
		return nil, fmt.Errorf("slots: get configmap %s/%s: %w", s.namespace, s.name, err)
	}
	return cm, nil
}

// decode parses every entry, refusing anything it cannot fully trust.
func decode(data map[string]string) (map[string]*Slot, error) {
	out := make(map[string]*Slot, len(data))
	for key, raw := range data {
		var slot Slot
		if err := json.Unmarshal([]byte(raw), &slot); err != nil {
			return nil, fmt.Errorf("slots: entry %q is unreadable: %w", key, err)
		}
		if slot.ID != key {
			return nil, fmt.Errorf("slots: entry %q holds slot %q", key, slot.ID)
		}
		out[key] = &slot
	}
	return out, nil
}

// encode marshals every entry, refusing keys that disagree with their slot.
func encode(slots map[string]*Slot) (map[string]string, error) {
	out := make(map[string]string, len(slots))
	for key, slot := range slots {
		if slot == nil {
			continue
		}
		if slot.ID != key {
			return nil, fmt.Errorf("slots: entry %q holds slot %q", key, slot.ID)
		}
		raw, err := json.Marshal(slot)
		if err != nil {
			return nil, fmt.Errorf("slots: encode slot %q: %w", key, err)
		}
		out[key] = string(raw)
	}
	return out, nil
}
