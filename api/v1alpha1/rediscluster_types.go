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
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
)

// Well-known labels applied to every object rendered by the operator.
const (
	// LabelName is the app.kubernetes.io/name label value.
	LabelName = "app.kubernetes.io/name"
	// LabelInstance is the app.kubernetes.io/instance label key.
	LabelInstance = "app.kubernetes.io/instance"
	// LabelManagedBy is the app.kubernetes.io/managed-by label key.
	LabelManagedBy = "app.kubernetes.io/managed-by"

	// LabelNameValue is the value of the app.kubernetes.io/name label.
	LabelNameValue = "redis-cluster"
	// LabelManagedByValue is the value of the app.kubernetes.io/managed-by label.
	LabelManagedByValue = "redis-operator"
)

// FinalizerName guards RedisCluster deletion so PVCs can honour deletionPolicy.
const FinalizerName = "rediscluster.cache.example.com/finalizer"

// BusPortOffset is added to spec.port to derive the cluster bus port.
const BusPortOffset = 10000

// ClusterPhase is the coarse lifecycle phase of a RedisCluster.
// +kubebuilder:validation:Enum=Pending;Creating;Scaling;Reconciling;Ready;Degraded;Failed
type ClusterPhase string

const (
	// PhasePending means rendered objects exist but Pods are not ready yet.
	PhasePending ClusterPhase = "Pending"
	// PhaseCreating means the cluster has not been bootstrapped yet.
	PhaseCreating ClusterPhase = "Creating"
	// PhaseScaling means the topology is changing (add/del node, reshard).
	PhaseScaling ClusterPhase = "Scaling"
	// PhaseReconciling means a drift correction or config roll is in progress.
	PhaseReconciling ClusterPhase = "Reconciling"
	// PhaseReady means cluster_state=ok and topology matches spec.
	PhaseReady ClusterPhase = "Ready"
	// PhaseDegraded means the last reconcile attempt failed; retry is scheduled.
	PhaseDegraded ClusterPhase = "Degraded"
	// PhaseFailed means the cluster cannot progress without user intervention.
	PhaseFailed ClusterPhase = "Failed"
)

// Standard condition types reported in status.conditions.
const (
	// ConditionReady aggregates overall health (True only when ClusterFormed).
	ConditionReady = "Ready"
	// ConditionProgressing is True while the operator is making progress.
	ConditionProgressing = "Progressing"
	// ConditionDegraded is True when the last reconcile attempt failed.
	ConditionDegraded = "Degraded"
	// ConditionClusterFormed is True once cluster_state=ok with full slots.
	ConditionClusterFormed = "ClusterFormed"
)

// ProtectedRedisConfigKeys are redis.conf keys owned by the operator.
// Users may not set them via spec.redisConfig; they are rendered from spec
// and cluster topology instead. requirepass and masterauth belong here because
// they are derived from spec.auth.secretRef, never from user-supplied config text.
var ProtectedRedisConfigKeys = []string{
	"cluster-enabled",
	"cluster-config-file",
	"cluster-announce-port",
	"cluster-announce-bus-port",
	"port",
	"dir",
	"dbfilename",
	"requirepass",
	"masterauth",
}

// Default values applied by the defaulting webhook when fields are unset.
const (
	DefaultImage              = "redis:7.2.4"
	DefaultPort               = int32(6379)
	DefaultClusterNodeTimeout = int32(5000)
	DefaultStorageSize        = "1Gi"
	DefaultRequestCPU         = "100m"
	DefaultRequestMemory      = "256Mi"
	DefaultLimitMemory        = "1Gi"
)

// DeletionPolicy controls what happens to PVCs when the RedisCluster is deleted.
// +kubebuilder:validation:Enum=Retain;Delete
type DeletionPolicy string

const (
	// DeletionPolicyRetain keeps PVCs after the CR is deleted.
	DeletionPolicyRetain DeletionPolicy = "Retain"
	// DeletionPolicyDelete removes PVCs through the finalizer.
	DeletionPolicyDelete DeletionPolicy = "Delete"
)

// StorageSpec configures persistent storage for every node Pod.
type StorageSpec struct {
	// size is the PVC size, e.g. "1Gi". It may only grow; shrinking is
	// rejected by the validating webhook.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:Pattern=`^([0-9]+)(\.[0-9]+)?(Ei|Pi|Ti|Gi|Mi|Ki|E|P|T|G|M|K)?$`
	Size string `json:"size"`

	// storageClassName selects a StorageClass. Empty string means the
	// cluster default StorageClass.
	// +optional
	StorageClassName string `json:"storageClassName,omitempty"`
}

// SecretKeySelector selects one key of a Secret in the RedisCluster's own
// namespace. Cross-namespace references are deliberately not supported: the
// operator must not become a confused deputy that can read arbitrary Secrets.
type SecretKeySelector struct {
	// name is the Secret name, in the same namespace as the RedisCluster.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=253
	Name string `json:"name"`

	// key is the Secret key holding the password. Defaults to "password".
	// +kubebuilder:default=password
	// +kubebuilder:validation:MinLength=1
	// +optional
	Key string `json:"key,omitempty"`
}

// AuthSpec enables requirepass/masterauth from a user-managed Secret.
//
// The password never appears in the CR, the ConfigMap, or any Pod argument:
// node Pods receive it as an environment variable and write it into a
// memory-backed runtime config at startup; probe/operation Jobs receive it
// through REDISCLI_AUTH. Rotation is not supported yet — the validating
// webhook rejects auth changes once the cluster has formed.
type AuthSpec struct {
	// secretRef points at the Secret holding the cluster password.
	// +kubebuilder:validation:Required
	SecretRef SecretKeySelector `json:"secretRef"`
}

// PodTemplateSpec injects scheduling and metadata customisation into node Pods.
type PodTemplateSpec struct {
	// annotations are merged into every node Pod.
	// +optional
	Annotations map[string]string `json:"annotations,omitempty"`

	// tolerations are added to every node Pod.
	// +optional
	Tolerations []corev1.Toleration `json:"tolerations,omitempty"`

	// nodeSelector constrains where node Pods land.
	// +optional
	NodeSelector map[string]string `json:"nodeSelector,omitempty"`

	// affinity is set verbatim on every node Pod.
	// +optional
	Affinity *corev1.Affinity `json:"affinity,omitempty"`
}

// NetworkPolicySpec toggles an optional NetworkPolicy limiting Pod traffic.
type NetworkPolicySpec struct {
	// enabled renders a NetworkPolicy restricting ingress to the cluster
	// bus and client ports. Disabled by default.
	// +kubebuilder:default=false
	// +optional
	Enabled bool `json:"enabled,omitempty"`
}

// RedisClusterSpec defines the desired state of RedisCluster.
// +kubebuilder:validation:XValidation:rule="self.masters % 2 == 1",message="masters must be an odd number"
type RedisClusterSpec struct {
	// masters is the number of primary nodes. Minimum 3 and must be odd
	// so that the cluster has a clear quorum majority.
	// +kubebuilder:validation:Minimum=3
	// +kubebuilder:validation:Required
	Masters int32 `json:"masters"`

	// replicasPerMaster is the number of replicas per primary (0..3).
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=3
	// +kubebuilder:default=1
	ReplicasPerMaster int32 `json:"replicasPerMaster"`

	// image is the Redis container image for all node Pods.
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:default="redis:7.2.4"
	// +optional
	Image string `json:"image,omitempty"`

	// imagePullPolicy is the pull policy for the Redis image.
	// +kubebuilder:validation:Enum=Always;IfNotPresent;Never
	// +kubebuilder:default=IfNotPresent
	// +optional
	ImagePullPolicy corev1.PullPolicy `json:"imagePullPolicy,omitempty"`

	// port is the client port. The cluster bus port is fixed at port+10000,
	// so port must stay within [1024, 55535].
	// +kubebuilder:validation:Minimum=1024
	// +kubebuilder:validation:Maximum=55535
	// +kubebuilder:default=6379
	// +optional
	Port int32 `json:"port,omitempty"`

	// resources is applied to every node Pod.
	// +optional
	Resources corev1.ResourceRequirements `json:"resources,omitempty"`

	// storage configures the per-node PVC (volumeClaimTemplates).
	// +kubebuilder:validation:Required
	Storage StorageSpec `json:"storage"`

	// redisConfig carries extra redis.conf entries. Protected keys (see
	// ProtectedRedisConfigKeys) are rejected by the validating webhook.
	// Rendered keys are emitted in sorted order for stable diffs.
	// +optional
	RedisConfig map[string]string `json:"redisConfig,omitempty"`

	// clusterNodeTimeout is cluster-node-timeout in milliseconds.
	// +kubebuilder:validation:Minimum=100
	// +kubebuilder:validation:Maximum=3600000
	// +kubebuilder:default=5000
	// +optional
	ClusterNodeTimeout int32 `json:"clusterNodeTimeout,omitempty"`

	// podTemplate injects annotations/tolerations/nodeSelector/affinity
	// into node Pods.
	// +optional
	PodTemplate PodTemplateSpec `json:"podTemplate,omitempty"`

	// deletionPolicy decides whether PVCs survive CR deletion.
	// +kubebuilder:default=Retain
	// +optional
	DeletionPolicy DeletionPolicy `json:"deletionPolicy,omitempty"`

	// networkPolicy toggles the optional NetworkPolicy (off by default).
	// +optional
	NetworkPolicy NetworkPolicySpec `json:"networkPolicy,omitempty"`

	// auth enables password authentication (requirepass + masterauth) from
	// a Secret in the same namespace. When unset the cluster runs without
	// authentication, which is only acceptable behind a NetworkPolicy.
	// +optional
	Auth *AuthSpec `json:"auth,omitempty"`
}

// RedisClusterStatus defines the observed state of RedisCluster.
type RedisClusterStatus struct {
	// phase is the coarse lifecycle phase.
	// +optional
	Phase ClusterPhase `json:"phase,omitempty"`

	// conditions follow the standard metav1.Condition conventions.
	// Ready and ClusterFormed are tracked independently.
	// +optional
	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`

	// observedGeneration is the metadata.generation last acted upon.
	// +optional
	ObservedGeneration int64 `json:"observedGeneration,omitempty"`

	// clusterState is the raw cluster_state value from CLUSTER INFO.
	// +optional
	ClusterState string `json:"clusterState,omitempty"`

	// clusterID is the cluster_id from CLUSTER INFO.
	// +optional
	ClusterID string `json:"clusterID,omitempty"`

	// knownNodes is cluster_known_nodes from CLUSTER INFO.
	// +optional
	KnownNodes int32 `json:"knownNodes,omitempty"`

	// masters is the number of primaries currently in the cluster.
	// +optional
	Masters int32 `json:"masters,omitempty"`

	// replicas is the number of replicas currently in the cluster.
	// +optional
	Replicas int32 `json:"replicas,omitempty"`

	// slotsAssigned is the number of hash slots covered (0..16384).
	// +optional
	SlotsAssigned int32 `json:"slotsAssigned,omitempty"`

	// endpoints lists reachable node addresses (ip:port).
	// +optional
	Endpoints []string `json:"endpoints,omitempty"`

	// lastReconcileTime records the last successful reconcile (RFC3339).
	// +optional
	LastReconcileTime string `json:"lastReconcileTime,omitempty"`
}

// BusPort returns the cluster bus port derived from spec.port.
func (s *RedisClusterSpec) BusPort() int32 {
	return s.Port + BusPortOffset
}

// TotalNodes returns the desired StatefulSet replica count.
func (s *RedisClusterSpec) TotalNodes() int32 {
	return s.Masters * (1 + s.ReplicasPerMaster)
}

// CommonLabels returns the labels stamped on every rendered object.
func (r *RedisCluster) CommonLabels() map[string]string {
	return map[string]string{
		LabelName:      LabelNameValue,
		LabelInstance:  r.Name,
		LabelManagedBy: LabelManagedByValue,
	}
}

// SelectorLabels returns the immutable selector used by Services and the
// StatefulSet. It must never change for the lifetime of the CR.
func (r *RedisCluster) SelectorLabels() map[string]string {
	return map[string]string{
		LabelName:     LabelNameValue,
		LabelInstance: r.Name,
	}
}

// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=rdc
// +kubebuilder:printcolumn:name="STATUS",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="MASTERS",type=integer,JSONPath=`.status.masters`
// +kubebuilder:printcolumn:name="READY",type=string,JSONPath=`.status.conditions[?(@.type=="Ready")].status`
// +kubebuilder:printcolumn:name="AGE",type=date,JSONPath=`.metadata.creationTimestamp`

// RedisCluster is the Schema for the redisclusters API.
type RedisCluster struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   RedisClusterSpec   `json:"spec,omitempty"`
	Status RedisClusterStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true

// RedisClusterList contains a list of RedisCluster.
type RedisClusterList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []RedisCluster `json:"items"`
}

func init() {
	SchemeBuilder.Register(&RedisCluster{}, &RedisClusterList{})
}
