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

// Package render contains pure functions that map a RedisCluster onto the
// Kubernetes objects the operator owns. Nothing here talks to the API
// server: the controller supplies OwnerReferences and applies the results
// with Server-Side Apply. Keeping rendering pure makes it unit-testable
// without envtest.
package render

import (
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/util/intstr"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
)

// Object names derived from the CR. All are deterministic so SSA converges.
const (
	// ConfigMapSuffix appends to the CR name for the redis.conf ConfigMap.
	ConfigMapSuffix = "-redis-conf"
	// HeadlessSuffix appends to the CR name for the headless (peer DNS) Service.
	HeadlessSuffix = "-headless"
	// ClientSuffix appends to the CR name for the client-facing Service.
	ClientSuffix = "-client"
	// StatefulSet and PodDisruptionBudget names equal the CR name.

	// ConfigMapKey is the key holding redis.conf inside the ConfigMap.
	ConfigMapKey = "redis.conf"
	// ConfigMountPath is where the ConfigMap is mounted in node Pods.
	ConfigMountPath = "/etc/redis"
	// ConfigFilePath is the full path to redis.conf inside node Pods.
	ConfigFilePath = "/etc/redis/redis.conf"
	// DataMountPath is the PVC mount point for RDB/AOF/nodes.conf.
	DataMountPath = "/data"
	// DataVolumeName is the volumeClaimTemplates / volume name for /data.
	DataVolumeName = "data"
	// ConfigVolumeName is the projected config volume name.
	ConfigVolumeName = "config"
	// ContainerName is the redis container name.
	ContainerName = "redis"
	// ConfigHashAnnotation rolls node Pods when redis.conf changes.
	ConfigHashAnnotation = "cache.example.com/config-hash"
	// clientPortName / busPortName are the Service+container port names.
	clientPortName = "client"
	busPortName    = "bus"

	// RuntimeConfigVolumeName is a memory-backed emptyDir holding the
	// effective redis.conf when auth is enabled (base config + password).
	RuntimeConfigVolumeName = "runtime-config"
	// RuntimeConfigMountPath is where the runtime config volume is mounted.
	RuntimeConfigMountPath = "/run/redis"
	// RuntimeConfigPath is the effective config file redis-server reads.
	RuntimeConfigPath = RuntimeConfigMountPath + "/redis.conf"
	// RedisAuthEnv is the env var carrying the password into node Pods and
	// redis-cli Jobs (redis-cli reads REDISCLI_AUTH natively since 5.0).
	RedisAuthEnv = "REDISCLI_AUTH"
)

// ConfigMap renders the redis.conf ConfigMap. The body comes from
// redis.RenderConf, which emits keys in sorted order for stable diffs.
func ConfigMap(rc *cachev1alpha1.RedisCluster, confBody string) *corev1.ConfigMap {
	return &corev1.ConfigMap{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "ConfigMap"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name + ConfigMapSuffix,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Data: map[string]string{ConfigMapKey: confBody},
	}
}

// HeadlessService renders the peer DNS Service. publishNotReadyAddresses is
// mandatory: Redis Cluster gossip must resolve Pod DNS before Pods report
// Ready, otherwise bootstrap deadlocks waiting for DNS that only appears
// after Ready.
func HeadlessService(rc *cachev1alpha1.RedisCluster) *corev1.Service {
	return &corev1.Service{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name + HeadlessSuffix,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Spec: corev1.ServiceSpec{
			ClusterIP:                corev1.ClusterIPNone,
			Selector:                 rc.SelectorLabels(),
			PublishNotReadyAddresses: true,
			Ports: []corev1.ServicePort{
				{Name: clientPortName, Port: rc.Spec.Port, TargetPort: intstr.FromString(clientPortName)},
				{Name: busPortName, Port: rc.Spec.BusPort(), TargetPort: intstr.FromString(busPortName)},
			},
		},
	}
}

// ClientService renders the ClusterIP Service used by applications and
// redis-cli. Only the client port is exposed; the cluster bus stays
// internal to the headless Service.
func ClientService(rc *cachev1alpha1.RedisCluster) *corev1.Service {
	return &corev1.Service{
		TypeMeta: metav1.TypeMeta{APIVersion: "v1", Kind: "Service"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name + ClientSuffix,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Spec: corev1.ServiceSpec{
			Type:     corev1.ServiceTypeClusterIP,
			Selector: rc.SelectorLabels(),
			Ports: []corev1.ServicePort{
				{Name: clientPortName, Port: rc.Spec.Port, TargetPort: intstr.FromString(clientPortName)},
			},
		},
	}
}

// StatefulSet renders the node StatefulSet.
//
// Design notes:
//   - podManagementPolicy Parallel: nodes are peers, sequential startup
//     would serialize gossip joins for no benefit;
//   - serviceName points at the headless Service for stable peer DNS;
//   - volumeClaimTemplates size/storageClass come from spec.storage
//     (size is append-only, enforced by the validating webhook);
//   - configHashAnnotation forces a RollingUpdate when redis.conf changes,
//     which is how clusterNodeTimeout edits eventually take effect;
//   - podTemplate extras (annotations/tolerations/nodeSelector/affinity)
//     are injected verbatim.
func StatefulSet(rc *cachev1alpha1.RedisCluster, configHash string) *appsv1.StatefulSet {
	replicas := rc.Spec.TotalNodes()

	podLabels := map[string]string{}
	for k, v := range rc.CommonLabels() {
		podLabels[k] = v
	}
	for k, v := range rc.SelectorLabels() {
		podLabels[k] = v
	}
	podAnnotations := map[string]string{ConfigHashAnnotation: configHash}
	for k, v := range rc.Spec.PodTemplate.Annotations {
		podAnnotations[k] = v
	}

	storage := corev1.PersistentVolumeClaimSpec{
		AccessModes: []corev1.PersistentVolumeAccessMode{corev1.ReadWriteOnce},
		Resources: corev1.VolumeResourceRequirements{
			Requests: corev1.ResourceList{
				corev1.ResourceStorage: resource.MustParse(rc.Spec.Storage.Size),
			},
		},
	}
	if rc.Spec.Storage.StorageClassName != "" {
		cls := rc.Spec.Storage.StorageClassName
		storage.StorageClassName = &cls
	}

	return &appsv1.StatefulSet{
		TypeMeta: metav1.TypeMeta{APIVersion: "apps/v1", Kind: "StatefulSet"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Spec: appsv1.StatefulSetSpec{
			ServiceName:         rc.Name + HeadlessSuffix,
			Replicas:            &replicas,
			PodManagementPolicy: appsv1.ParallelPodManagement,
			UpdateStrategy: appsv1.StatefulSetUpdateStrategy{
				Type: appsv1.RollingUpdateStatefulSetStrategyType,
			},
			Selector: &metav1.LabelSelector{MatchLabels: rc.SelectorLabels()},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{
					Labels:      podLabels,
					Annotations: podAnnotations,
				},
				Spec: corev1.PodSpec{
					Tolerations:  rc.Spec.PodTemplate.Tolerations,
					NodeSelector: rc.Spec.PodTemplate.NodeSelector,
					Affinity:     rc.Spec.PodTemplate.Affinity,
					Containers:   []corev1.Container{nodeContainer(rc)},
					Volumes:      nodeVolumes(rc),
				},
			},
			VolumeClaimTemplates: []corev1.PersistentVolumeClaim{{
				ObjectMeta: metav1.ObjectMeta{
					Name:   DataVolumeName,
					Labels: rc.CommonLabels(),
				},
				Spec: storage,
			}},
		},
	}
}

// authSecretKey returns the Secret key holding the password, applying the
// documented default.
func authSecretKey(auth *cachev1alpha1.AuthSpec) string {
	if auth.SecretRef.Key != "" {
		return auth.SecretRef.Key
	}
	return "password"
}

// authStartupScript is the node container command when auth is enabled.
//
// The password must not appear in the ConfigMap (readable by anyone with
// ConfigMap get), in Pod args (visible in `ps` and the Pod spec), or on the
// PVC (persisted). So the container:
//  1. copies the mounted base config into a memory-backed emptyDir,
//  2. appends requirepass/masterauth from $REDISCLI_AUTH (Secret env),
//  3. execs redis-server on the runtime copy.
//
// The password is hex-escaped (\xHH per byte) inside a double-quoted redis
// config value. This is the only encoding that is safe for EVERY byte:
// redis.conf's own parser rejects unbalanced quotes and interprets
// backslashes, so a raw password containing `"`, `'` or `\` would either
// crash the server at boot ("Unbalanced quotes in configuration line") or
// silently change the password. \xHH has been supported by the config
// parser since Redis 2.x (verified on 5.0.8 and 7.2.4). od/tr/sed are all
// present in the official redis images.
//
// masterauth is as important as requirepass: without it replicas cannot
// authenticate to their primary and replication silently stops while
// cluster_state stays "ok".
const authStartupScript = `set -eu
cp ` + ConfigFilePath + ` ` + RuntimeConfigPath + `
esc=$(printf '%s' "$REDISCLI_AUTH" | od -An -tx1 | tr -d ' \n' | sed 's/../\\x&/g')
printf 'requirepass "%s"\nmasterauth "%s"\n' "$esc" "$esc" >> ` + RuntimeConfigPath + `
exec redis-server ` + RuntimeConfigPath + `
`

// nodeContainer builds the redis container. Without auth it keeps the plain
// `redis-server <conf>` entrypoint path; with auth it wraps startup so the
// password is merged into a tmpfs config at boot.
func nodeContainer(rc *cachev1alpha1.RedisCluster) corev1.Container {
	c := corev1.Container{
		Name:            ContainerName,
		Image:           rc.Spec.Image,
		ImagePullPolicy: rc.Spec.ImagePullPolicy,
		Args:            []string{ConfigFilePath},
		Ports: []corev1.ContainerPort{
			{Name: clientPortName, ContainerPort: rc.Spec.Port},
			{Name: busPortName, ContainerPort: rc.Spec.BusPort()},
		},
		Resources: rc.Spec.Resources,
		VolumeMounts: []corev1.VolumeMount{
			{Name: ConfigVolumeName, MountPath: ConfigMountPath, ReadOnly: true},
			{Name: DataVolumeName, MountPath: DataMountPath},
		},
		// Ready must mean "redis is accepting connections", otherwise the
		// operator could bootstrap against a Pod whose container started
		// but whose server has not bound the port yet.
		ReadinessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString(clientPortName)},
			},
			InitialDelaySeconds: 2,
			PeriodSeconds:       5,
			TimeoutSeconds:      3,
			FailureThreshold:    3,
		},
		// Conservative liveness: only restart a Pod that has been unable to
		// accept connections for ~60s, so a long reshard can never trigger a
		// restart loop.
		LivenessProbe: &corev1.Probe{
			ProbeHandler: corev1.ProbeHandler{
				TCPSocket: &corev1.TCPSocketAction{Port: intstr.FromString(clientPortName)},
			},
			InitialDelaySeconds: 30,
			PeriodSeconds:       15,
			TimeoutSeconds:      5,
			FailureThreshold:    4,
		},
	}
	if auth := rc.Spec.Auth; auth != nil {
		c.Args = nil
		c.Command = []string{"sh", "-c", authStartupScript}
		c.Env = append(c.Env, corev1.EnvVar{
			Name: RedisAuthEnv,
			ValueFrom: &corev1.EnvVarSource{
				SecretKeyRef: &corev1.SecretKeySelector{
					LocalObjectReference: corev1.LocalObjectReference{Name: auth.SecretRef.Name},
					Key:                  authSecretKey(auth),
				},
			},
		})
		c.VolumeMounts = append(c.VolumeMounts, corev1.VolumeMount{
			Name: RuntimeConfigVolumeName, MountPath: RuntimeConfigMountPath,
		})
	}
	return c
}

// nodeVolumes builds the Pod volumes: the projected ConfigMap always, plus
// a memory-backed emptyDir for the runtime config when auth is enabled.
func nodeVolumes(rc *cachev1alpha1.RedisCluster) []corev1.Volume {
	vols := []corev1.Volume{{
		Name: ConfigVolumeName,
		VolumeSource: corev1.VolumeSource{
			ConfigMap: &corev1.ConfigMapVolumeSource{
				LocalObjectReference: corev1.LocalObjectReference{Name: rc.Name + ConfigMapSuffix},
				Items:                []corev1.KeyToPath{{Key: ConfigMapKey, Path: "redis.conf"}},
			},
		},
	}}
	if rc.Spec.Auth != nil {
		vols = append(vols, corev1.Volume{
			Name: RuntimeConfigVolumeName,
			VolumeSource: corev1.VolumeSource{
				EmptyDir: &corev1.EmptyDirVolumeSource{Medium: corev1.StorageMediumMemory},
			},
		})
	}
	return vols
}

// PDB renders the PodDisruptionBudget that keeps voluntary evictions from
// taking down more than quorum can tolerate: at least `masters` Pods must
// stay available.
func PDB(rc *cachev1alpha1.RedisCluster) *policyv1.PodDisruptionBudget {
	minAvailable := intstr.FromInt(int(rc.Spec.Masters))
	return &policyv1.PodDisruptionBudget{
		TypeMeta: metav1.TypeMeta{APIVersion: "policy/v1", Kind: "PodDisruptionBudget"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Spec: policyv1.PodDisruptionBudgetSpec{
			MinAvailable: &minAvailable,
			Selector:     &metav1.LabelSelector{MatchLabels: rc.SelectorLabels()},
		},
	}
}

// tcpProtocol is reused by NetworkPolicy port rules.
var tcpProtocol = corev1.ProtocolTCP

// NetworkPolicy renders an optional ingress policy allowing only the client
// port and the cluster bus port. Rendered only when
// spec.networkPolicy.enabled is true (default: off).
func NetworkPolicy(rc *cachev1alpha1.RedisCluster) *networkingv1.NetworkPolicy {
	port := intstr.FromInt(int(rc.Spec.Port))
	bus := intstr.FromInt(int(rc.Spec.BusPort()))
	return &networkingv1.NetworkPolicy{
		TypeMeta: metav1.TypeMeta{APIVersion: "networking.k8s.io/v1", Kind: "NetworkPolicy"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      rc.Name,
			Namespace: rc.Namespace,
			Labels:    rc.CommonLabels(),
		},
		Spec: networkingv1.NetworkPolicySpec{
			PodSelector: metav1.LabelSelector{MatchLabels: rc.SelectorLabels()},
			PolicyTypes: []networkingv1.PolicyType{networkingv1.PolicyTypeIngress},
			Ingress: []networkingv1.NetworkPolicyIngressRule{{
				Ports: []networkingv1.NetworkPolicyPort{
					{Protocol: &tcpProtocol, Port: &port},
					{Protocol: &tcpProtocol, Port: &bus},
				},
			}},
		},
	}
}

// ConfOptions builds the pure-logic options for redis.RenderConf from the
// CR.
func ConfOptions(rc *cachev1alpha1.RedisCluster) redis.ConfOptions {
	return redis.ConfOptions{
		Port:           int(rc.Spec.Port),
		BusPort:        int(rc.Spec.BusPort()),
		ClusterTimeout: int(rc.Spec.ClusterNodeTimeout),
	}
}
