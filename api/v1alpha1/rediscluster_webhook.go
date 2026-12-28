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

package v1alpha1

import (
	"context"
	"fmt"
	"reflect"
	"strings"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/runtime"
	utilvalidation "k8s.io/apimachinery/pkg/util/validation"
	ctrl "sigs.k8s.io/controller-runtime"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/webhook"
	"sigs.k8s.io/controller-runtime/pkg/webhook/admission"
)

// log is for logging in this package.
var redisclusterlog = logf.Log.WithName("rediscluster-resource")

// SetupWebhookWithManager will setup the manager to manage the webhooks.
func (r *RedisCluster) SetupWebhookWithManager(mgr ctrl.Manager) error {
	return ctrl.NewWebhookManagedBy(mgr).
		For(r).
		WithValidator(&RedisClusterCustomValidator{}).
		WithDefaulter(&RedisClusterCustomDefaulter{}).
		Complete()
}

// +kubebuilder:webhook:path=/mutate-cache-example-com-v1alpha1-rediscluster,mutating=true,failurePolicy=fail,sideEffects=None,groups=cache.example.com,resources=redisclusters,verbs=create;update,versions=v1alpha1,name=mrediscluster-v1alpha1.kb.io,admissionReviewVersions=v1

// +kubebuilder:object:generate=false
// RedisClusterCustomDefaulter fills defaults on the RedisCluster and rejects
// out-of-range values that would make the cluster impossible to build.
type RedisClusterCustomDefaulter struct{}

var _ webhook.CustomDefaulter = &RedisClusterCustomDefaulter{}

// Default implements webhook.CustomDefaulter.
//
// Rules (per project spec):
//   - masters < 3            -> reject with an explanatory error
//   - replicasPerMaster out of [0,3] -> reject
//   - port out of [1024, 55535]      -> reject (bus port is port+10000)
//   - unset optional fields  -> filled with documented defaults
func (d *RedisClusterCustomDefaulter) Default(ctx context.Context, obj runtime.Object) error {
	rc, ok := obj.(*RedisCluster)
	if !ok {
		return fmt.Errorf("expected a RedisCluster object but got %T", obj)
	}
	redisclusterlog.Info("Defaulting for RedisCluster",
		"rediscluster", rc.Name, "namespace", rc.Namespace)

	if rc.Spec.Masters < 3 {
		return fmt.Errorf("spec.masters must be at least 3 to form a fault-tolerant cluster, got %d", rc.Spec.Masters)
	}
	if rc.Spec.ReplicasPerMaster < 0 || rc.Spec.ReplicasPerMaster > 3 {
		return fmt.Errorf("spec.replicasPerMaster must be within [0,3], got %d", rc.Spec.ReplicasPerMaster)
	}
	// Port 0 means "unset": apply the documented default, then range-check.
	if rc.Spec.Port == 0 {
		rc.Spec.Port = DefaultPort
	}
	if rc.Spec.Port < 1024 || rc.Spec.Port > 55535 {
		return fmt.Errorf("spec.port must be within [1024,55535] (cluster bus port is port+10000), got %d", rc.Spec.Port)
	}

	if rc.Spec.Image == "" {
		rc.Spec.Image = DefaultImage
	}
	if rc.Spec.ImagePullPolicy == "" {
		rc.Spec.ImagePullPolicy = "IfNotPresent"
	}
	if rc.Spec.ClusterNodeTimeout == 0 {
		rc.Spec.ClusterNodeTimeout = DefaultClusterNodeTimeout
	}
	if rc.Spec.DeletionPolicy == "" {
		rc.Spec.DeletionPolicy = DeletionPolicyRetain
	}
	if strings.TrimSpace(rc.Spec.Storage.Size) == "" {
		rc.Spec.Storage.Size = DefaultStorageSize
	}

	// Sensible resource defaults; only applied when the user set nothing,
	// so explicit values are never overwritten.
	if len(rc.Spec.Resources.Requests) == 0 {
		rc.Spec.Resources.Requests = corev1ResourceList(DefaultRequestCPU, DefaultRequestMemory)
	}
	if len(rc.Spec.Resources.Limits) == 0 {
		rc.Spec.Resources.Limits = memoryOnlyResourceList(DefaultLimitMemory)
	}

	// Merge annotations rather than replacing them.
	if rc.Spec.PodTemplate.Annotations == nil {
		rc.Spec.PodTemplate.Annotations = map[string]string{}
	}

	return nil
}

// memoryOnlyResourceList builds a limits list containing only a memory
// limit. Redis limits are memory-driven; capping CPU on a single-threaded
// cache adds latency without isolating anything, so no CPU limit is set
// unless the user asks for one explicitly.
func memoryOnlyResourceList(memory string) corev1.ResourceList {
	return corev1.ResourceList{
		corev1.ResourceMemory: resource.MustParse(memory),
	}
}

// corev1ResourceList builds a ResourceList from "cpu,memory" pairs. An empty
// second value means only the cpu entry is set.
func corev1ResourceList(cpu, memory string) corev1.ResourceList {
	list := corev1.ResourceList{
		corev1.ResourceCPU: resource.MustParse(cpu),
	}
	if memory != "" {
		list[corev1.ResourceMemory] = resource.MustParse(memory)
	}
	return list
}

// +kubebuilder:webhook:path=/validate-cache-example-com-v1alpha1-rediscluster,mutating=false,failurePolicy=fail,sideEffects=None,groups=cache.example.com,resources=redisclusters,verbs=create;update,versions=v1alpha1,name=vrediscluster-v1alpha1.kb.io,admissionReviewVersions=v1

// +kubebuilder:object:generate=false
// RedisClusterCustomValidator validates RedisCluster resources on
// create/update/delete.
type RedisClusterCustomValidator struct{}

var _ webhook.CustomValidator = &RedisClusterCustomValidator{}

// ValidateCreate implements webhook.CustomValidator.
func (v *RedisClusterCustomValidator) ValidateCreate(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	rc, ok := obj.(*RedisCluster)
	if !ok {
		return nil, fmt.Errorf("expected a RedisCluster object but got %T", obj)
	}
	redisclusterlog.Info("Validation for RedisCluster upon creation",
		"rediscluster", rc.Name, "namespace", rc.Namespace)
	return validateSpec(rc)
}

// ValidateUpdate implements webhook.CustomValidator. It enforces the
// one-way storage.size rule and warns (instead of rejecting) when
// clusterNodeTimeout changes on an already-formed cluster.
func (v *RedisClusterCustomValidator) ValidateUpdate(ctx context.Context, oldObj, newObj runtime.Object) (admission.Warnings, error) {
	rc, ok := newObj.(*RedisCluster)
	if !ok {
		return nil, fmt.Errorf("expected a RedisCluster object for the newObj but got %T", newObj)
	}
	old, ok := oldObj.(*RedisCluster)
	if !ok {
		return nil, fmt.Errorf("expected a RedisCluster object for the oldObj but got %T", oldObj)
	}
	redisclusterlog.Info("Validation for RedisCluster upon update",
		"rediscluster", rc.Name, "namespace", rc.Namespace)

	warnings, err := validateSpec(rc)
	if err != nil {
		return warnings, err
	}

	// storage.size may only grow.
	oldQty, oldErr := resource.ParseQuantity(old.Spec.Storage.Size)
	newQty, newErr := resource.ParseQuantity(rc.Spec.Storage.Size)
	if oldErr == nil && newErr == nil && newQty.Cmp(oldQty) < 0 {
		return warnings, fmt.Errorf("spec.storage.size may only be increased: %s -> %s is a shrink",
			old.Spec.Storage.Size, rc.Spec.Storage.Size)
	}

	// Auth changes on a formed cluster are rejected: rotating requirepass
	// safely needs a dual-password window (CONFIG SET on every node in the
	// right order) which is not implemented. Rejecting is honest; silently
	// rolling Pods would break replication mid-roll.
	if old.Status.ClusterState != "" && !reflect.DeepEqual(old.Spec.Auth, rc.Spec.Auth) {
		return warnings, fmt.Errorf("spec.auth cannot be changed after the cluster has formed " +
			"(password rotation is not supported yet); create a new cluster and migrate the data instead")
	}

	// clusterNodeTimeout changes on a formed cluster are allowed but take
	// effect only through (possibly repeated) rolling restarts -> Warning.
	if old.Spec.ClusterNodeTimeout != rc.Spec.ClusterNodeTimeout &&
		old.Status.ClusterState != "" {
		warnings = append(warnings,
			fmt.Sprintf("spec.clusterNodeTimeout changed from %dms to %dms; the new value only takes effect "+
				"after node Pods roll, which may require more than one rolling restart to propagate to every node",
				old.Spec.ClusterNodeTimeout, rc.Spec.ClusterNodeTimeout))
	}

	return warnings, nil
}

// ValidateDelete implements webhook.CustomValidator. Deletion itself carries
// no constraints; PVC handling is driven by spec.deletionPolicy.
func (v *RedisClusterCustomValidator) ValidateDelete(ctx context.Context, obj runtime.Object) (admission.Warnings, error) {
	rc, ok := obj.(*RedisCluster)
	if !ok {
		return nil, fmt.Errorf("expected a RedisCluster object but got %T", obj)
	}
	redisclusterlog.Info("Validation for RedisCluster upon deletion",
		"rediscluster", rc.Name, "namespace", rc.Namespace)
	return nil, nil
}

// validateSpec holds the rules shared by create and update paths.
func validateSpec(rc *RedisCluster) (admission.Warnings, error) {
	if rc.Spec.Masters < 3 {
		return nil, fmt.Errorf("spec.masters must be at least 3, got %d", rc.Spec.Masters)
	}
	if rc.Spec.Masters%2 == 0 {
		return nil, fmt.Errorf("spec.masters must be odd so the cluster keeps a quorum majority, got %d", rc.Spec.Masters)
	}
	if rc.Spec.ReplicasPerMaster < 0 || rc.Spec.ReplicasPerMaster > 3 {
		return nil, fmt.Errorf("spec.replicasPerMaster must be within [0,3], got %d", rc.Spec.ReplicasPerMaster)
	}
	if rc.Spec.Port < 1024 || rc.Spec.Port > 55535 {
		return nil, fmt.Errorf("spec.port must be within [1024,55535], got %d", rc.Spec.Port)
	}
	if _, err := resource.ParseQuantity(rc.Spec.Storage.Size); err != nil {
		return nil, fmt.Errorf("spec.storage.size %q is not a valid quantity: %w", rc.Spec.Storage.Size, err)
	}
	if err := validateRedisConfig(rc.Spec.RedisConfig); err != nil {
		return nil, err
	}
	if err := validateAuth(rc.Spec.Auth); err != nil {
		return nil, err
	}
	// Pod names are "<name>-<ordinal>"; hostname (a DNS label) caps them at
	// 63 chars. Reserve 6 chars for "-<ordinal>" (ordinals stay < 100000
	// because masters is bounded in practice by the odd-number rule and
	// replicasPerMaster <= 3).
	if len(rc.Name) > 57 {
		return nil, fmt.Errorf("metadata.name is %d chars; StatefulSet pod names add \"-<ordinal>\" and must stay within 63 characters, so the name may be at most 57", len(rc.Name))
	}
	return nil, nil
}

// validateAuth checks the Secret reference shape. Existence and content of
// the Secret are verified by the controller at reconcile time (a webhook
// must not depend on mutable cluster state it cannot re-check later).
func validateAuth(auth *AuthSpec) error {
	if auth == nil {
		return nil
	}
	if errs := utilvalidation.IsDNS1123Subdomain(auth.SecretRef.Name); len(errs) > 0 {
		return fmt.Errorf("spec.auth.secretRef.name %q is not a valid Secret name: %s",
			auth.SecretRef.Name, strings.Join(errs, "; "))
	}
	key := auth.SecretRef.Key
	if key == "" {
		key = "password" // defaulted by the CRD; tolerate direct API writes
	}
	if errs := utilvalidation.IsConfigMapKey(key); len(errs) > 0 {
		return fmt.Errorf("spec.auth.secretRef.key %q is not a valid Secret key: %s",
			key, strings.Join(errs, "; "))
	}
	return nil
}

// validateRedisConfig rejects protected redis.conf keys.
func validateRedisConfig(cfg map[string]string) error {
	for _, key := range ProtectedRedisConfigKeys {
		for userKey := range cfg {
			if strings.EqualFold(userKey, key) {
				return fmt.Errorf("spec.redisConfig key %q is protected and managed by the operator; "+
					"remove it (protected keys: %s)", userKey, strings.Join(ProtectedRedisConfigKeys, ", "))
			}
		}
	}
	return nil
}
