//go:build e2e

// Package e2e runs the store in a real Kubernetes cluster (kind) and checks
// store traffic for linearizability, per epoch, while the Deployment is
// rolled, its pods deleted (gracefully and forcibly), a node drained, and
// a majority of voters lost.
//
// Prerequisites: a cluster from kind.yaml, the image from Dockerfile
// loaded into it, and the test API reachable at $E2E_URL. See
// .github/workflows/kind.yml.
package e2e

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/apimachinery/pkg/util/intstr"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/zachaller/quepaxa-go/kube"
	"github.com/zachaller/quepaxa-go/kube/internal/testcert"
	"github.com/zachaller/quepaxa-go/kube/internal/yamldoc"
	"github.com/zachaller/quepaxa-go/membership"
	"github.com/zachaller/quepaxa-go/tests/framework"
)

const (
	ns       = "quepaxa-e2e"
	app      = "my-controller"
	record   = "my-controller-kv"
	replicas = 4
	voters   = 3
	nodePort = 30080
)

func getenv(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

type env struct {
	c   kubernetes.Interface
	url string
}

func client(t *testing.T) kubernetes.Interface {
	t.Helper()
	path := os.Getenv("KUBECONFIG")
	if path == "" {
		home, _ := os.UserHomeDir()
		path = filepath.Join(home, ".kube", "config")
	}
	cfg, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		t.Fatalf("kubeconfig: %v", err)
	}
	cfg.QPS, cfg.Burst = 50, 100
	c, err := kubernetes.NewForConfig(cfg)
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// setup deploys the shipped manifests (kube/manifests) with the test image
// and a NodePort Service for the test API.
func setup(t *testing.T) *env {
	ctx := context.Background()
	e := &env{c: client(t), url: getenv("E2E_URL", fmt.Sprintf("http://127.0.0.1:%d", nodePort))}
	_ = e.c.CoreV1().Namespaces().Delete(ctx, ns, metav1.DeleteOptions{})
	eventually(t, "the old namespace to go", 3*time.Minute, func() bool {
		_, err := e.c.CoreV1().Namespaces().Get(ctx, ns, metav1.GetOptions{})
		return apierrors.IsNotFound(err)
	})
	must(t, create(ctx, e.c, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}))
	t.Cleanup(func() {
		if t.Failed() {
			e.dump(t)
			return // keep the namespace for inspection
		}
		_ = e.c.CoreV1().Namespaces().Delete(context.Background(), ns, metav1.DeleteOptions{})
	})

	ca, err := testcert.NewCA()
	must(t, err)
	cert, key, err := ca.Issue(kube.DefaultServerName)
	must(t, err)
	must(t, create(ctx, e.c, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: app + "-peer-tls", Namespace: ns},
		Data:       map[string][]byte{"tls.crt": cert, "tls.key": key, "ca.crt": ca.PEM},
	}))

	image := getenv("E2E_IMAGE", "quepaxa-e2e:dev")
	for _, f := range []string{"rbac.yaml", "deployment.yaml", "pdb.yaml", "networkpolicy.yaml"} {
		b, err := os.ReadFile(filepath.Join("..", "manifests", f))
		must(t, err)
		objs, _, err := yamldoc.Decode(b)
		must(t, err)
		for _, o := range objs {
			switch x := o.(type) {
			case *appsv1.Deployment:
				c := &x.Spec.Template.Spec.Containers[0]
				c.Image, c.ImagePullPolicy = image, corev1.PullIfNotPresent
				c.Ports = append(c.Ports, corev1.ContainerPort{Name: "api", ContainerPort: 8080})
			case *networkingv1.NetworkPolicy:
				x.Spec.Ingress = append(x.Spec.Ingress, networkingv1.NetworkPolicyIngressRule{
					Ports: []networkingv1.NetworkPolicyPort{{Port: ptr(intstr.FromInt32(8080))}},
				})
			}
			must(t, create(ctx, e.c, o))
		}
	}
	must(t, create(ctx, e.c, &corev1.Service{
		ObjectMeta: metav1.ObjectMeta{Name: app + "-api", Namespace: ns},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeNodePort,
			Selector: map[string]string{"app": app},
			Ports:    []corev1.ServicePort{{Port: 8080, TargetPort: intstr.FromInt32(8080), NodePort: nodePort}},
		},
	}))
	return e
}

func ptr[T any](v T) *T { return &v }

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func create(ctx context.Context, c kubernetes.Interface, o runtime.Object) error {
	var err error
	switch x := o.(type) {
	case *corev1.Namespace:
		_, err = c.CoreV1().Namespaces().Create(ctx, x, metav1.CreateOptions{})
	case *corev1.Secret:
		_, err = c.CoreV1().Secrets(ns).Create(ctx, x, metav1.CreateOptions{})
	case *corev1.Service:
		_, err = c.CoreV1().Services(ns).Create(ctx, x, metav1.CreateOptions{})
	case *corev1.ServiceAccount:
		_, err = c.CoreV1().ServiceAccounts(ns).Create(ctx, x, metav1.CreateOptions{})
	case *appsv1.Deployment:
		_, err = c.AppsV1().Deployments(ns).Create(ctx, x, metav1.CreateOptions{})
	case *policyv1.PodDisruptionBudget:
		_, err = c.PolicyV1().PodDisruptionBudgets(ns).Create(ctx, x, metav1.CreateOptions{})
	case *networkingv1.NetworkPolicy:
		_, err = c.NetworkingV1().NetworkPolicies(ns).Create(ctx, x, metav1.CreateOptions{})
	default:
		err = createRBAC(ctx, c, o)
	}
	return err
}

func eventually(t *testing.T, what string, d time.Duration, f func() bool) {
	t.Helper()
	deadline := time.Now().Add(d)
	for !f() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out after %v waiting for %s", d, what)
		}
		time.Sleep(time.Second)
	}
}

func (e *env) record(ctx context.Context) (membership.Record, error) {
	b, _, err := (&kube.Platform{Client: e.c, Namespace: ns, RecordName: record}).LoadRecord(ctx)
	if err != nil {
		return membership.Record{}, err
	}
	return membership.DecodeRecord(b)
}

func (e *env) pods(ctx context.Context) ([]corev1.Pod, error) {
	l, err := e.c.CoreV1().Pods(ns).List(ctx, metav1.ListOptions{LabelSelector: "app=" + app})
	if err != nil {
		return nil, err
	}
	return l.Items, nil
}

func ready(p *corev1.Pod) bool {
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// settled reports why the Deployment and the store are not settled yet:
// the rollout is complete, every pod is ready, and the record lists
// exactly the running pods with the target number of voters and nothing
// in flight.
func (e *env) settled(ctx context.Context) (membership.Record, string) {
	d, err := e.c.AppsV1().Deployments(ns).Get(ctx, app, metav1.GetOptions{})
	if err != nil {
		return membership.Record{}, err.Error()
	}
	s := d.Status
	if s.ObservedGeneration < d.Generation || s.Replicas != replicas || s.UpdatedReplicas != replicas || s.ReadyReplicas != replicas || s.AvailableReplicas != replicas {
		return membership.Record{}, fmt.Sprintf("deployment status %+v", s)
	}
	pods, err := e.pods(ctx)
	if err != nil {
		return membership.Record{}, err.Error()
	}
	uid := map[string]string{}
	for i := range pods {
		p := &pods[i]
		if p.DeletionTimestamp != nil || !ready(p) {
			return membership.Record{}, "pod " + p.Name + " terminating or not ready"
		}
		uid[p.Name] = string(p.UID)
	}
	if len(uid) != replicas {
		return membership.Record{}, fmt.Sprintf("%d pods", len(uid))
	}
	rec, err := e.record(ctx)
	if err != nil {
		return membership.Record{}, err.Error()
	}
	if !rec.Formed || rec.Uncertain != nil || len(rec.Leaving) > 0 || len(rec.Joiners) > 0 || len(rec.Voters) != voters || len(rec.Learners) != replicas-voters {
		return membership.Record{}, fmt.Sprintf("record %+v", rec)
	}
	for _, r := range rec.All() {
		if uid[r.PodName] != r.PodUID {
			return membership.Record{}, fmt.Sprintf("record lists %s (%s), not running", r.PodName, r.PodUID)
		}
	}
	return rec, ""
}

func (e *env) waitSettled(t *testing.T, d time.Duration) membership.Record {
	t.Helper()
	ctx := context.Background()
	deadline := time.Now().Add(d)
	for {
		rec, why := e.settled(ctx)
		if why == "" {
			return rec
		}
		if time.Now().After(deadline) {
			t.Fatalf("not settled after %v: %s", d, why)
		}
		time.Sleep(time.Second)
	}
}

// traffic runs Porcupine-checked store traffic through the test API until
// the returned function is called; it returns the history.
func (e *env) traffic(t *testing.T) func() *framework.History {
	prefix := strings.ReplaceAll(t.Name(), "/", "_") + "/"
	h := framework.NewHistoryFor(framework.StoreModel)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		framework.RunDriverTraffic(ctx, func(int) framework.Driver { return newHTTPDriver(e.url, prefix) },
			framework.TrafficOptions{Workers: 4, Keys: 6, Rate: 40, OpTimeout: 10 * time.Second, Seed: uint64(time.Now().UnixNano())}, h)
	}()
	return func() *framework.History {
		cancel()
		<-done
		return h
	}
}

func (e *env) podOf(ctx context.Context, t *testing.T, rec membership.Record, id int) corev1.Pod {
	t.Helper()
	p, err := e.c.CoreV1().Pods(ns).Get(ctx, rec.Voters[id].PodName, metav1.GetOptions{})
	must(t, err)
	return *p
}

// TestKind runs each disruption under traffic, then waits for the cluster
// to settle and checks the history. Only majority loss may start a new
// generation, and it must.
func TestKind(t *testing.T) {
	e := setup(t)
	e.waitSettled(t, 5*time.Minute)
	ctx := context.Background()
	scenario := func(name string, wantRestart bool, disrupt func(t *testing.T, rec membership.Record)) {
		t.Run(name, func(t *testing.T) {
			before := e.waitSettled(t, 5*time.Minute)
			stop := e.traffic(t)
			time.Sleep(5 * time.Second)
			disrupt(t, before)
			if wantRestart {
				eventually(t, "a new generation", 5*time.Minute, func() bool {
					rec, err := e.record(ctx)
					return err == nil && rec.Generation > before.Generation
				})
			}
			after := e.waitSettled(t, 8*time.Minute)
			time.Sleep(5 * time.Second)
			h := stop()
			restarted := after.Epoch() != before.Epoch()
			if restarted != wantRestart {
				t.Errorf("epoch %+v -> %+v; want restart %v", before.Epoch(), after.Epoch(), wantRestart)
			}
			framework.CheckLinearizable(t, h, 3*time.Minute)
		})
	}

	scenario("rollout-restart", false, func(t *testing.T, _ membership.Record) {
		patch := fmt.Sprintf(`{"spec":{"template":{"metadata":{"annotations":{"e2e.quepaxa.io/restartedAt":%q}}}}}`, time.Now().Format(time.RFC3339Nano))
		_, err := e.c.AppsV1().Deployments(ns).Patch(ctx, app, types.StrategicMergePatchType, []byte(patch), metav1.PatchOptions{})
		must(t, err)
	})

	scenario("pod-deletion", false, func(t *testing.T, rec membership.Record) {
		p := e.podOf(ctx, t, rec, 0)
		must(t, e.c.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{}))
	})

	scenario("node-drain", false, func(t *testing.T, rec membership.Record) {
		node := e.podOf(ctx, t, rec, 0).Spec.NodeName
		cordon := func(on bool) error {
			_, err := e.c.CoreV1().Nodes().Patch(ctx, node, types.StrategicMergePatchType,
				[]byte(fmt.Sprintf(`{"spec":{"unschedulable":%v}}`, on)), metav1.PatchOptions{})
			return err
		}
		must(t, cordon(true))
		defer func() { must(t, cordon(false)) }()
		// Evict every app pod on the node, as kubectl drain does; the PDB
		// lets one go at a time.
		eventually(t, "the drain to evict every pod on "+node, 10*time.Minute, func() bool {
			pods, err := e.pods(ctx)
			if err != nil {
				return false
			}
			left := 0
			for _, p := range pods {
				if p.Spec.NodeName != node {
					continue
				}
				left++
				if p.DeletionTimestamp == nil {
					err := e.c.CoreV1().Pods(ns).EvictV1(ctx, &policyv1.Eviction{ObjectMeta: metav1.ObjectMeta{Name: p.Name, Namespace: ns}})
					if err != nil && !apierrors.IsTooManyRequests(err) && !apierrors.IsNotFound(err) {
						t.Logf("evict %s: %v", p.Name, err)
					}
				}
			}
			return left == 0
		})
	})

	scenario("force-delete-voter", false, func(t *testing.T, rec membership.Record) {
		// The pod object goes at once; the kubelet still stops the
		// container with a short grace, so the member may or may not hand
		// over its vote. One voter's loss never restarts the store.
		p := e.podOf(ctx, t, rec, 0)
		must(t, e.c.CoreV1().Pods(ns).Delete(ctx, p.Name, metav1.DeleteOptions{GracePeriodSeconds: ptr(int64(0))}))
	})

	scenario("majority-loss", true, func(t *testing.T, rec membership.Record) {
		// Two of the three voters' processes exit at once, with no
		// graceful leave, as in a crash or an OOM kill. Their containers
		// restart in the same pods and register as new members, which
		// certifies the old ones dead: no quorum is left, so the store
		// restarts.
		var wg sync.WaitGroup
		for i := range 2 {
			name := rec.Voters[i].PodName
			wg.Add(1)
			go func() {
				defer wg.Done()
				// The connection drops when the process exits.
				_, _ = e.c.CoreV1().RESTClient().Post().Namespace(ns).Resource("pods").
					Name(name + ":8080").SubResource("proxy").Suffix("crash").DoRaw(ctx)
			}()
		}
		wg.Wait()
	})
}

// dump writes every pod's logs, the events and the record to the artifacts
// directory.
func (e *env) dump(t *testing.T) {
	ctx := context.Background()
	dir := framework.ArtifactsDir(t)
	pods, _ := e.pods(ctx)
	for _, p := range pods {
		for _, prev := range []bool{false, true} {
			b, err := e.c.CoreV1().Pods(ns).GetLogs(p.Name, &corev1.PodLogOptions{Previous: prev}).DoRaw(ctx)
			if err != nil {
				continue
			}
			name := p.Name + ".log"
			if prev {
				name = p.Name + ".previous.log"
			}
			_ = os.WriteFile(filepath.Join(dir, name), b, 0o644)
		}
	}
	if evs, err := e.c.CoreV1().Events(ns).List(ctx, metav1.ListOptions{}); err == nil {
		var sb strings.Builder
		for _, ev := range evs.Items {
			fmt.Fprintf(&sb, "%s %s/%s %s: %s\n", ev.LastTimestamp.Format(time.RFC3339), ev.InvolvedObject.Kind, ev.InvolvedObject.Name, ev.Reason, ev.Message)
		}
		_ = os.WriteFile(filepath.Join(dir, "events.txt"), []byte(sb.String()), 0o644)
	}
	if rec, err := e.record(ctx); err == nil {
		_ = os.WriteFile(filepath.Join(dir, "record.json"), rec.Encode(), 0o644)
	}
	t.Logf("pod logs, events and the record are in %s", dir)
}
