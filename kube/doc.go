// Package kube runs a memory-only QuePaxa store inside a Kubernetes
// controller that is deployed as a plain Deployment.
//
// Every pod of the Deployment embeds a member. The pods find each other
// through a ConfigMap (the cluster record) and the Kubernetes API, with no
// operator steps. See docs/kubernetes.md for the deployment guide and
// docs/design.md, section 5.2, for the membership rules.
//
//	m, err := kube.New(restConfig, kube.Options{RecordName: "my-controller-kv"})
//	...
//	if err := m.SetupWithManager(mgr); err != nil { ... }
//	// in reconcilers: m.Store().Put(ctx, "key", value, store.WithTTL(time.Minute))
//
// The package is a separate Go module, so that the root module does not
// depend on client-go.
package kube
