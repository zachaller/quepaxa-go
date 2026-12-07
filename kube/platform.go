package kube

import (
	"context"
	"errors"
	"fmt"

	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"

	"github.com/zachaller/quepaxa-go/membership"
)

// RecordKey is the ConfigMap data key that holds the cluster record.
const RecordKey = "record"

// Platform implements membership.Platform with a ConfigMap as the cluster
// record and direct (uncached) pod reads.
type Platform struct {
	Client    kubernetes.Interface
	Namespace string
	// RecordName names the ConfigMap that holds the cluster record. Each
	// store (each Deployment) needs its own.
	RecordName string
	// Labels are set on the ConfigMap when it is created.
	Labels map[string]string
	// Owner, if set, becomes the ConfigMap's owner reference when it is
	// created, so that deleting the owner deletes the record.
	Owner *metav1.OwnerReference
}

var _ membership.Platform = (*Platform)(nil)

// LoadRecord implements membership.Platform. The version is the
// ConfigMap's resourceVersion.
func (p *Platform) LoadRecord(ctx context.Context) ([]byte, string, error) {
	cm, err := p.Client.CoreV1().ConfigMaps(p.Namespace).Get(ctx, p.RecordName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return nil, "", membership.ErrNoRecord
	}
	if err != nil {
		return nil, "", err
	}
	data := cm.Data[RecordKey]
	if data == "" {
		// A ConfigMap without a record (made by hand, or emptied): treat it
		// as a missing record that StoreRecord may replace at this version.
		return nil, cm.ResourceVersion, membership.ErrNoRecord
	}
	return []byte(data), cm.ResourceVersion, nil
}

// StoreRecord implements membership.Platform: a create when version is "",
// otherwise an update conditional on the resourceVersion.
func (p *Platform) StoreRecord(ctx context.Context, rec []byte, version string) (string, error) {
	cms := p.Client.CoreV1().ConfigMaps(p.Namespace)
	if version == "" {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: p.RecordName, Namespace: p.Namespace, Labels: p.Labels},
			Data:       map[string]string{RecordKey: string(rec)},
		}
		if p.Owner != nil {
			cm.OwnerReferences = []metav1.OwnerReference{*p.Owner}
		}
		out, err := cms.Create(ctx, cm, metav1.CreateOptions{})
		if apierrors.IsAlreadyExists(err) {
			// A ConfigMap without a record may be filled in place, at the
			// version just read.
			cur, gerr := cms.Get(ctx, p.RecordName, metav1.GetOptions{})
			if gerr != nil || cur.Data[RecordKey] != "" {
				return "", membership.ErrConflict
			}
			return p.update(ctx, cur, rec)
		}
		if err != nil {
			return "", err
		}
		return out.ResourceVersion, nil
	}
	// Update only the record: read-modify-write would race, so the update
	// carries the version it was based on and the API server refuses it if
	// the object changed since.
	cur, err := cms.Get(ctx, p.RecordName, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return "", membership.ErrConflict
	}
	if err != nil {
		return "", err
	}
	cm := cur.DeepCopy()
	cm.ResourceVersion = version
	return p.update(ctx, cm, rec)
}

func (p *Platform) update(ctx context.Context, cm *corev1.ConfigMap, rec []byte) (string, error) {
	if cm.Data == nil {
		cm.Data = map[string]string{}
	}
	cm.Data[RecordKey] = string(rec)
	out, err := p.Client.CoreV1().ConfigMaps(p.Namespace).Update(ctx, cm, metav1.UpdateOptions{})
	if apierrors.IsConflict(err) || apierrors.IsNotFound(err) {
		return "", membership.ErrConflict
	}
	if err != nil {
		return "", err
	}
	return out.ResourceVersion, nil
}

// Pod implements membership.Platform. A Get with no resourceVersion is
// served from etcd with a quorum read, so it reflects every change made
// before the call; never serve it from an informer cache.
func (p *Platform) Pod(ctx context.Context, name string) (membership.Pod, error) {
	pod, err := p.Client.CoreV1().Pods(p.Namespace).Get(ctx, name, metav1.GetOptions{})
	if apierrors.IsNotFound(err) {
		return membership.Pod{}, nil
	}
	if err != nil {
		return membership.Pod{}, fmt.Errorf("kube: reading pod %s: %w", name, err)
	}
	terminal := pod.Status.Phase == corev1.PodFailed || pod.Status.Phase == corev1.PodSucceeded
	return membership.Pod{Exists: true, UID: string(pod.UID), Terminal: terminal}, nil
}

// errMissing reports a required option that is not set.
func errMissing(what, env string) error {
	if env == "" {
		return fmt.Errorf("kube: %s is required", what)
	}
	return errors.New("kube: " + what + " is required (set it, or the " + env + " environment variable through the downward API)")
}
