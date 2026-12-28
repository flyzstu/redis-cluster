/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package controller

import (
	"context"
	"fmt"
	"sort"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
)

// finalize handles CR deletion.
//
// Order matters: the StatefulSet (and therefore the Pods) is deleted by the
// ownerReference cascade, but PVCs created from volumeClaimTemplates have no
// ownerReference, so they survive on purpose and are only removed here when
// spec.deletionPolicy is Delete. The finalizer is dropped in the same
// reconcile once cleanup finished, so a crash mid-cleanup simply retries.
func (r *RedisClusterReconciler) finalize(ctx context.Context, rc *cachev1alpha1.RedisCluster, log logr.Logger) (bool, error) {
	if !controllerutil.ContainsFinalizer(rc, cachev1alpha1.FinalizerName) {
		return true, nil
	}

	log.Info("cleaning up RedisCluster", "deletionPolicy", rc.Spec.DeletionPolicy)

	// Wait for the StatefulSet to disappear before touching PVCs: deleting
	// storage under a still-running Redis would corrupt nodes.conf.
	statefulSet := &appsv1.StatefulSet{}
	err := r.Get(ctx, client.ObjectKey{Namespace: rc.Namespace, Name: rc.Name}, statefulSet)
	switch {
	case err == nil:
		if statefulSet.DeletionTimestamp.IsZero() {
			propagation := metav1.DeletePropagationBackground
			if delErr := r.Delete(ctx, statefulSet, &client.DeleteOptions{PropagationPolicy: &propagation}); delErr != nil && !apierrors.IsNotFound(delErr) {
				return false, fmt.Errorf("delete StatefulSet %s/%s: %w", rc.Namespace, rc.Name, delErr)
			}
		}
		log.Info("waiting for StatefulSet deletion before removing PVCs")
		return false, nil
	case !apierrors.IsNotFound(err):
		return false, fmt.Errorf("get StatefulSet %s/%s: %w", rc.Namespace, rc.Name, err)
	}

	if rc.Spec.DeletionPolicy == cachev1alpha1.DeletionPolicyDelete {
		removed, err := r.deleteClusterPVCs(ctx, rc, log)
		if err != nil {
			return false, err
		}
		log.Info("deleted cluster PVCs", "count", removed)
	} else {
		log.Info("retaining cluster PVCs (deletionPolicy=Retain)")
		r.status.record(rc, corev1.EventTypeNormal, reasonPVCRetained,
			"RedisCluster deleted with deletionPolicy=Retain; PVCs data-%s-* were kept", rc.Name)
	}

	// Drop the finalizer; the API server then removes the CR.
	controllerutil.RemoveFinalizer(rc, cachev1alpha1.FinalizerName)
	if err := r.Update(ctx, rc); err != nil {
		if apierrors.IsConflict(err) {
			return false, nil
		}
		return false, fmt.Errorf("remove finalizer: %w", err)
	}
	ck := clusterKey(rc.Namespace, rc.Name)
	r.tracker.Forget(ck)
	r.status.forget(ck)
	r.status.record(rc, corev1.EventTypeNormal, reasonCleanupComplete, "RedisCluster cleanup finished")
	log.Info("finalizer removed; CR can now be deleted")
	return true, nil
}

// deleteClusterPVCs removes every "data-<cluster>-<n>" PVC. Missing PVCs are
// tolerated so deletion is idempotent.
func (r *RedisClusterReconciler) deleteClusterPVCs(ctx context.Context, rc *cachev1alpha1.RedisCluster, log logr.Logger) (int, error) {
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs, client.InNamespace(rc.Namespace)); err != nil {
		return 0, fmt.Errorf("list PVCs in %s: %w", rc.Namespace, err)
	}

	ordinals := make([]int, 0, len(pvcs.Items))
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		ord, ok := pvcOrdinal(pvc.Name, rc.Name)
		if !ok {
			continue
		}
		ordinals = append(ordinals, ord)
	}
	sort.Ints(ordinals)

	removed := 0
	for _, ord := range ordinals {
		name := pvcName(rc.Name, ord)
		pvc := &corev1.PersistentVolumeClaim{ObjectMeta: metav1.ObjectMeta{Namespace: rc.Namespace, Name: name}}
		if err := r.Delete(ctx, pvc); err != nil {
			if apierrors.IsNotFound(err) {
				continue
			}
			return removed, fmt.Errorf("delete PVC %s/%s: %w", rc.Namespace, name, err)
		}
		removed++
		log.Info("deleted PVC", "pvc", name)
	}
	return removed, nil
}

// ensureFinalizer adds the cleanup finalizer with a single update. The CR is
// written exactly once here (metadata only, spec untouched) so it never
// fights with the status subresource writer.
func (r *RedisClusterReconciler) ensureFinalizer(ctx context.Context, rc *cachev1alpha1.RedisCluster, log logr.Logger) error {
	if controllerutil.ContainsFinalizer(rc, cachev1alpha1.FinalizerName) {
		return nil
	}
	controllerutil.AddFinalizer(rc, cachev1alpha1.FinalizerName)
	if err := r.Update(ctx, rc); err != nil {
		return fmt.Errorf("add finalizer: %w", err)
	}
	log.Info("finalizer added", "finalizer", cachev1alpha1.FinalizerName)
	return nil
}

// applyOwned stamps the controller ownerReference and writes the object with
// Server-Side Apply under the operator's field manager.
func (r *RedisClusterReconciler) applyOwned(ctx context.Context, rc *cachev1alpha1.RedisCluster, obj client.Object) error {
	if err := controllerutil.SetControllerReference(rc, obj, r.Scheme); err != nil {
		return fmt.Errorf("set controller reference on %T %s: %w", obj, obj.GetName(), err)
	}
	if err := r.Patch(ctx, obj, client.Apply, fieldOwner, client.ForceOwnership); err != nil {
		return fmt.Errorf("apply %T %s: %w", obj, obj.GetName(), err)
	}
	return nil
}
