package kube

import (
	"os"
	"path/filepath"
	"slices"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	"k8s.io/apimachinery/pkg/runtime"

	"github.com/zachaller/quepaxa-go/kube/internal/yamldoc"
)

func loadManifests(t *testing.T) ([]runtime.Object, []map[string]any) {
	t.Helper()
	files, err := filepath.Glob("manifests/*.yaml")
	if err != nil || len(files) == 0 {
		t.Fatalf("no manifests: %v", err)
	}
	var typed []runtime.Object
	var other []map[string]any
	for _, f := range files {
		if filepath.Base(f) == "kustomization.yaml" {
			continue
		}
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		ty, ot, err := yamldoc.Decode(b)
		if err != nil {
			t.Fatalf("%s: %v", f, err)
		}
		typed, other = append(typed, ty...), append(other, ot...)
	}
	return typed, other
}

// TestManifests checks the shipped manifests against the settings that
// keep rollouts and drains safe, and against the code's defaults.
func TestManifests(t *testing.T) {
	typed, other := loadManifests(t)
	var dep *appsv1.Deployment
	var pdb *policyv1.PodDisruptionBudget
	var role *rbacv1.Role
	var np *networkingv1.NetworkPolicy
	for _, o := range typed {
		switch x := o.(type) {
		case *appsv1.Deployment:
			dep = x
		case *policyv1.PodDisruptionBudget:
			pdb = x
		case *rbacv1.Role:
			role = x
		case *networkingv1.NetworkPolicy:
			np = x
		}
	}
	if dep == nil || pdb == nil || role == nil || np == nil {
		t.Fatalf("missing objects: deployment %v pdb %v role %v networkpolicy %v", dep != nil, pdb != nil, role != nil, np != nil)
	}
	ru := dep.Spec.Strategy.RollingUpdate
	if ru == nil || ru.MaxSurge.IntValue() != 1 || ru.MaxUnavailable.IntValue() != 0 {
		t.Errorf("rolling update must be maxSurge 1, maxUnavailable 0: %+v", ru)
	}
	if *dep.Spec.Replicas < 4 {
		t.Errorf("replicas %d: run at least voters+1", *dep.Spec.Replicas)
	}
	if dep.Spec.MinReadySeconds == 0 {
		t.Error("minReadySeconds unset")
	}
	if pdb.Spec.MaxUnavailable == nil || pdb.Spec.MaxUnavailable.IntValue() != 1 {
		t.Errorf("PDB must be maxUnavailable 1: %+v", pdb.Spec)
	}
	pod := dep.Spec.Template.Spec
	grace := *pod.TerminationGracePeriodSeconds
	if grace <= 45 {
		t.Errorf("terminationGracePeriodSeconds %d must exceed the default LeaveTimeout (45s)", grace)
	}
	c := pod.Containers[0]
	env := map[string]*corev1.EnvVar{}
	for i := range c.Env {
		env[c.Env[i].Name] = &c.Env[i]
	}
	for name, path := range map[string]string{
		"POD_NAMESPACE": "metadata.namespace", "POD_NAME": "metadata.name",
		"POD_UID": "metadata.uid", "POD_IP": "status.podIP",
	} {
		e := env[name]
		if e == nil || e.ValueFrom == nil || e.ValueFrom.FieldRef == nil || e.ValueFrom.FieldRef.FieldPath != path {
			t.Errorf("env %s must come from %s", name, path)
		}
	}
	record := env["RECORD_NAME"]
	if record == nil || record.Value == "" {
		t.Fatal("RECORD_NAME unset")
	}
	if c.ReadinessProbe == nil || c.ReadinessProbe.HTTPGet == nil || c.ReadinessProbe.HTTPGet.Path != "/readyz" {
		t.Error("readiness probe must use /readyz (the readiness latch)")
	}
	ports := map[string]int32{}
	for _, p := range c.Ports {
		ports[p.Name] = p.ContainerPort
	}
	if ports["peer"] != DefaultPeerPort {
		t.Errorf("peer port %d, code default %d", ports["peer"], DefaultPeerPort)
	}
	mounted := false
	for _, m := range c.VolumeMounts {
		mounted = mounted || m.MountPath == DefaultTLSDir
	}
	if !mounted {
		t.Errorf("nothing mounted at %s", DefaultTLSDir)
	}
	// RBAC covers the record and pod reads.
	can := func(res, name, verb string) bool {
		for _, r := range role.Rules {
			if slices.Contains(r.Resources, res) && slices.Contains(r.Verbs, verb) &&
				(len(r.ResourceNames) == 0 || slices.Contains(r.ResourceNames, name)) {
				return true
			}
		}
		return false
	}
	for _, v := range []string{"create", "get", "update"} {
		if !can("configmaps", record.Value, v) {
			t.Errorf("role cannot %s configmap %s", v, record.Value)
		}
	}
	if !can("pods", "any", "get") {
		t.Error("role cannot get pods")
	}
	// The network policy opens the peer port to the app's own pods.
	open := false
	for _, r := range np.Spec.Ingress {
		for _, p := range r.Ports {
			if p.Port != nil && p.Port.IntValue() == DefaultPeerPort && len(r.From) > 0 {
				open = true
			}
		}
	}
	if !open {
		t.Error("network policy does not admit peers on the peer port")
	}
	// The certificate is issued for the name peers verify, into the
	// Secret the Deployment mounts.
	secret := ""
	for _, v := range pod.Volumes {
		if v.Secret != nil {
			secret = v.Secret.SecretName
		}
	}
	found := false
	for _, m := range other {
		spec, _ := m["spec"].(map[string]any)
		if m["kind"] != "Certificate" || spec["secretName"] != secret {
			continue
		}
		found = true
		names, _ := spec["dnsNames"].([]any)
		if len(names) != 1 || names[0] != DefaultServerName {
			t.Errorf("peer certificate names %v, want [%s]", names, DefaultServerName)
		}
		usages, _ := spec["usages"].([]any)
		if !slices.Contains(usages, any("client auth")) || !slices.Contains(usages, any("server auth")) {
			t.Errorf("peer certificate usages %v: need server and client auth", usages)
		}
	}
	if !found {
		t.Errorf("no Certificate for Secret %s", secret)
	}
}
