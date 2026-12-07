//go:build e2e

package e2e

import (
	"context"
	"fmt"

	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/client-go/kubernetes"
)

func createRBAC(ctx context.Context, c kubernetes.Interface, o runtime.Object) error {
	var err error
	switch x := o.(type) {
	case *rbacv1.Role:
		_, err = c.RbacV1().Roles(ns).Create(ctx, x, metav1.CreateOptions{})
	case *rbacv1.RoleBinding:
		x.Subjects[0].Namespace = ns
		_, err = c.RbacV1().RoleBindings(ns).Create(ctx, x, metav1.CreateOptions{})
	default:
		err = fmt.Errorf("e2e: unexpected object %T", o)
	}
	return err
}
