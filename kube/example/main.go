// Command example is a controller that runs in every replica of its
// Deployment, without leader election, and uses the embedded store to
// split the work: before handling a ConfigMap, a replica claims it in the
// store with a short TTL, so exactly one replica handles each object at a
// time, and a crashed replica's claims expire.
//
// Deploy it with the manifests in ../manifests (add get/list/watch on
// configmaps to the Role).
package main

import (
	"context"
	"errors"
	"os"
	"time"

	corev1 "k8s.io/api/core/v1"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"

	"github.com/zachaller/quepaxa-go/kube"
	"github.com/zachaller/quepaxa-go/store"
)

const claimTTL = 30 * time.Second

func main() {
	ctrl.SetLogger(zap.New())
	cfg := ctrl.GetConfigOrDie()
	mgr, err := ctrl.NewManager(cfg, ctrl.Options{
		HealthProbeBindAddress: ":8081",
		// Every replica reconciles; the store splits the work.
		LeaderElection: false,
		// Above the member's LeaveTimeout (45s), below the pod's grace
		// period (60s).
		GracefulShutdownTimeout: ptr(50 * time.Second),
	})
	if err != nil {
		os.Exit(1)
	}
	m, err := kube.New(cfg, kube.Options{RecordName: os.Getenv("RECORD_NAME")})
	if err != nil {
		ctrl.Log.Error(err, "store member")
		os.Exit(1)
	}
	if err := m.SetupWithManager(mgr); err != nil {
		os.Exit(1)
	}
	_ = mgr.AddHealthzCheck("ping", healthz.Ping)
	r := &reconciler{Client: mgr.GetClient(), kv: m.Store(), self: os.Getenv("POD_NAME")}
	if err := ctrl.NewControllerManagedBy(mgr).For(&corev1.ConfigMap{}).Complete(r); err != nil {
		os.Exit(1)
	}
	if err := mgr.Start(ctrl.SetupSignalHandler()); err != nil {
		os.Exit(1)
	}
}

func ptr[T any](v T) *T { return &v }

type reconciler struct {
	client.Client
	kv   *store.Store
	self string
}

func (r *reconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	key := "claim/" + req.Namespace + "/" + req.Name
	mine, err := r.claim(ctx, key)
	switch {
	case errors.Is(err, store.ErrNotRunning), errors.Is(err, store.ErrNotApplied):
		// Not running or not formed yet (or this member was removed):
		// try again shortly.
		return ctrl.Result{RequeueAfter: time.Second}, nil
	case err != nil:
		return ctrl.Result{}, err
	case !mine:
		// Another replica holds the claim; look again once it may expire.
		return ctrl.Result{RequeueAfter: claimTTL}, nil
	}
	var cm corev1.ConfigMap
	if err := r.Get(ctx, req.NamespacedName, &cm); err != nil {
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	log.FromContext(ctx).Info("handling", "configmap", req.NamespacedName, "replica", r.self)
	// ... the controller's work ...
	return ctrl.Result{}, nil
}

// claim takes or renews this replica's claim on key.
func (r *reconciler) claim(ctx context.Context, key string) (bool, error) {
	res, err := r.kv.Put(ctx, key, []byte(r.self), store.When(store.IfAbsent()), store.WithTTL(claimTTL))
	if err != nil || res.OK {
		return res.OK, err
	}
	// Taken: renew it if it is ours.
	res, err = r.kv.Touch(ctx, key, claimTTL, store.When(store.IfValue([]byte(r.self))))
	return err == nil && res.OK, err
}
