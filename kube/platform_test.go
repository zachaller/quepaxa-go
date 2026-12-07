package kube

import (
	"context"
	"errors"
	"strconv"
	"sync"
	"testing"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes/fake"
	k8stesting "k8s.io/client-go/testing"

	"github.com/zachaller/quepaxa-go/membership"
)

// casClient is a fake clientset whose ConfigMaps carry resourceVersions
// and refuse stale updates, as the API server does (the fake object
// tracker ignores resourceVersions).
func casClient(objs ...runtime.Object) *fake.Clientset {
	c := fake.NewClientset(objs...)
	tr := c.Tracker()
	gvr := corev1.SchemeGroupVersion.WithResource("configmaps")
	var mu sync.Mutex
	rv := 100
	c.PrependReactor("create", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		cm := a.(k8stesting.CreateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		rv++
		cm.ResourceVersion = strconv.Itoa(rv)
		if err := tr.Create(gvr, cm, a.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, cm, nil
	})
	c.PrependReactor("update", "configmaps", func(a k8stesting.Action) (bool, runtime.Object, error) {
		mu.Lock()
		defer mu.Unlock()
		cm := a.(k8stesting.UpdateAction).GetObject().(*corev1.ConfigMap).DeepCopy()
		cur, err := tr.Get(gvr, a.GetNamespace(), cm.Name)
		if err != nil {
			return true, nil, err
		}
		if cur.(*corev1.ConfigMap).ResourceVersion != cm.ResourceVersion {
			return true, nil, apierrors.NewConflict(gvr.GroupResource(), cm.Name, errors.New("stale resourceVersion"))
		}
		rv++
		cm.ResourceVersion = strconv.Itoa(rv)
		if err := tr.Update(gvr, cm, a.GetNamespace()); err != nil {
			return true, nil, err
		}
		return true, cm, nil
	})
	return c
}

func pod(name, uid string, phase corev1.PodPhase) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: name, Namespace: "ns", UID: types.UID(uid)},
		Status:     corev1.PodStatus{Phase: phase},
	}
}

func TestPlatformRecordCAS(t *testing.T) {
	ctx := context.Background()
	p := &Platform{Client: casClient(), Namespace: "ns", RecordName: "rec", Labels: map[string]string{"app": "x"}}
	if _, _, err := p.LoadRecord(ctx); !errors.Is(err, membership.ErrNoRecord) {
		t.Fatalf("load of a missing record: %v", err)
	}
	v1, err := p.StoreRecord(ctx, []byte("one"), "")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := p.StoreRecord(ctx, []byte("again"), ""); !errors.Is(err, membership.ErrConflict) {
		t.Fatalf("second create: %v", err)
	}
	b, ver, err := p.LoadRecord(ctx)
	if err != nil || string(b) != "one" || ver != v1 {
		t.Fatalf("load: %q %q %v (want %q)", b, ver, err, v1)
	}
	v2, err := p.StoreRecord(ctx, []byte("two"), v1)
	if err != nil || v2 == v1 {
		t.Fatalf("update: %q %v", v2, err)
	}
	if _, err := p.StoreRecord(ctx, []byte("stale"), v1); !errors.Is(err, membership.ErrConflict) {
		t.Fatalf("stale update: %v", err)
	}
	if b, _, _ := p.LoadRecord(ctx); string(b) != "two" {
		t.Fatalf("record after a refused update: %q", b)
	}
	cm, _ := p.Client.CoreV1().ConfigMaps("ns").Get(ctx, "rec", metav1.GetOptions{})
	if cm.Labels["app"] != "x" {
		t.Fatalf("labels not set on create: %v", cm.Labels)
	}
	// Deleted record: an update is a conflict, and a create works again.
	_ = p.Client.CoreV1().ConfigMaps("ns").Delete(ctx, "rec", metav1.DeleteOptions{})
	if _, err := p.StoreRecord(ctx, []byte("three"), v2); !errors.Is(err, membership.ErrConflict) {
		t.Fatalf("update of a deleted record: %v", err)
	}
	if _, err := p.StoreRecord(ctx, []byte("three"), ""); err != nil {
		t.Fatal(err)
	}
}

// A ConfigMap without a record (created by hand) is a missing record that
// a create fills in.
func TestPlatformEmptyConfigMap(t *testing.T) {
	ctx := context.Background()
	c := casClient()
	if _, err := c.CoreV1().ConfigMaps("ns").Create(ctx, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "rec", Namespace: "ns"}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	p := &Platform{Client: c, Namespace: "ns", RecordName: "rec"}
	if _, _, err := p.LoadRecord(ctx); !errors.Is(err, membership.ErrNoRecord) {
		t.Fatalf("load: %v", err)
	}
	if _, err := p.StoreRecord(ctx, []byte("one"), ""); err != nil {
		t.Fatal(err)
	}
	if _, err := p.StoreRecord(ctx, []byte("two"), ""); !errors.Is(err, membership.ErrConflict) {
		t.Fatalf("create over a record: %v", err)
	}
	if b, _, _ := p.LoadRecord(ctx); string(b) != "one" {
		t.Fatalf("record: %q", b)
	}
}

func TestPlatformPod(t *testing.T) {
	ctx := context.Background()
	p := &Platform{Client: casClient(pod("a", "u1", corev1.PodRunning), pod("b", "u2", corev1.PodFailed), pod("c", "u3", corev1.PodSucceeded)), Namespace: "ns"}
	for _, tc := range []struct {
		name string
		want membership.Pod
	}{
		{"a", membership.Pod{Exists: true, UID: "u1"}},
		{"b", membership.Pod{Exists: true, UID: "u2", Terminal: true}},
		{"c", membership.Pod{Exists: true, UID: "u3", Terminal: true}},
		{"missing", membership.Pod{}},
	} {
		got, err := p.Pod(ctx, tc.name)
		if err != nil || got != tc.want {
			t.Errorf("pod %s: %+v %v, want %+v", tc.name, got, err, tc.want)
		}
	}
}
