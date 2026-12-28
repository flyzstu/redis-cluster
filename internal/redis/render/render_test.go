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

package render

import (
	"fmt"
	"os"
	"os/exec"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
)

// testCR returns a fully specified3+1 RedisCluster.
func testCR() *cachev1alpha1.RedisCluster {
	return &cachev1alpha1.RedisCluster{
		ObjectMeta: metav1.ObjectMeta{Name: "demo", Namespace: "default"},
		Spec: cachev1alpha1.RedisClusterSpec{
			Masters:            3,
			ReplicasPerMaster:  1,
			Image:              "redis:7.2.4",
			ImagePullPolicy:    corev1.PullIfNotPresent,
			Port:               6379,
			ClusterNodeTimeout: 5000,
			Storage:            cachev1alpha1.StorageSpec{Size: "1Gi"},
			RedisConfig:        map[string]string{"maxmemory-policy": "allkeys-lru"},
			DeletionPolicy:     cachev1alpha1.DeletionPolicyRetain,
		},
	}
}

func TestConfigMap(t *testing.T) {
	rc := testCR()
	cm := ConfigMap(rc, "cluster-enabled yes\n")

	if cm.Name != "demo-redis-conf" || cm.Namespace != "default" {
		t.Errorf("name/ns = %s/%s", cm.Name, cm.Namespace)
	}
	if cm.Data[ConfigMapKey] != "cluster-enabled yes\n" {
		t.Errorf("data = %v", cm.Data)
	}
	assertCommonLabels(t, cm.Labels, "demo")
	if cm.Kind != "ConfigMap" || cm.APIVersion != "v1" {
		t.Error("TypeMeta must be set for Server-Side Apply")
	}
}

func TestHeadlessService(t *testing.T) {
	rc := testCR()
	svc := HeadlessService(rc)

	if svc.Spec.ClusterIP != corev1.ClusterIPNone {
		t.Errorf("ClusterIP = %s, want None", svc.Spec.ClusterIP)
	}
	if !svc.Spec.PublishNotReadyAddresses {
		t.Error("publishNotReadyAddresses must be true: gossip needs DNS before Ready")
	}
	if len(svc.Spec.Ports) != 2 {
		t.Fatalf("ports = %d, want client+bus", len(svc.Spec.Ports))
	}
	if svc.Spec.Ports[0].Port != 6379 || svc.Spec.Ports[1].Port != 16379 {
		t.Errorf("ports = %d/%d, want 6379/16379", svc.Spec.Ports[0].Port, svc.Spec.Ports[1].Port)
	}
	if svc.Spec.Selector["app.kubernetes.io/instance"] != "demo" {
		t.Errorf("selector = %v", svc.Spec.Selector)
	}
	if svc.APIVersion != "v1" {
		t.Error("TypeMeta must be set for SSA")
	}
}

func TestClientService(t *testing.T) {
	rc := testCR()
	svc := ClientService(rc)

	if svc.Spec.Type != corev1.ServiceTypeClusterIP {
		t.Errorf("type = %s", svc.Spec.Type)
	}
	if len(svc.Spec.Ports) != 1 || svc.Spec.Ports[0].Port != 6379 {
		t.Errorf("client service must expose only 6379: %+v", svc.Spec.Ports)
	}
	if svc.Name != "demo-client" {
		t.Errorf("name = %s", svc.Name)
	}
}

func TestStatefulSet(t *testing.T) {
	rc := testCR()
	sts := StatefulSet(rc, "abc123")

	if *sts.Spec.Replicas != 6 {
		t.Errorf("replicas = %d, want 6", *sts.Spec.Replicas)
	}
	if sts.Spec.PodManagementPolicy != appsv1.ParallelPodManagement {
		t.Errorf("podManagementPolicy = %s, want Parallel", sts.Spec.PodManagementPolicy)
	}
	if sts.Spec.UpdateStrategy.Type != appsv1.RollingUpdateStatefulSetStrategyType {
		t.Errorf("updateStrategy = %s, want RollingUpdate", sts.Spec.UpdateStrategy.Type)
	}
	if sts.Spec.ServiceName != "demo-headless" {
		t.Errorf("serviceName = %s", sts.Spec.ServiceName)
	}
	if sts.Name != "demo" {
		t.Errorf("name = %s", sts.Name)
	}

	// Selector labels are the immutable pair.
	if sts.Spec.Selector.MatchLabels["app.kubernetes.io/name"] != "redis-cluster" ||
		sts.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "demo" {
		t.Errorf("selector = %v", sts.Spec.Selector.MatchLabels)
	}

	pod := sts.Spec.Template
	// Config hash annotation drives rolling updates on config change.
	if pod.Annotations[ConfigHashAnnotation] != "abc123" {
		t.Errorf("config hash annotation = %v", pod.Annotations)
	}
	// Common labels on pods.
	if pod.Labels["app.kubernetes.io/managed-by"] != "redis-operator" {
		t.Errorf("pod labels = %v", pod.Labels)
	}

	c := pod.Spec.Containers[0]
	if c.Name != ContainerName || c.Image != "redis:7.2.4" {
		t.Errorf("container = %s/%s", c.Name, c.Image)
	}
	if c.ImagePullPolicy != corev1.PullIfNotPresent {
		t.Errorf("pullPolicy = %s", c.ImagePullPolicy)
	}
	if len(c.Args) != 1 || c.Args[0] != ConfigFilePath {
		t.Errorf("args = %v, want redis.conf path", c.Args)
	}
	// Both ports exposed.
	if len(c.Ports) != 2 || c.Ports[0].ContainerPort != 6379 || c.Ports[1].ContainerPort != 16379 {
		t.Errorf("ports = %+v", c.Ports)
	}
	// Mounts: config read-only at /etc/redis, data at /data.
	if len(c.VolumeMounts) != 2 {
		t.Fatalf("volumeMounts = %d", len(c.VolumeMounts))
	}
	if c.VolumeMounts[0].MountPath != ConfigMountPath || !c.VolumeMounts[0].ReadOnly {
		t.Errorf("config mount = %+v", c.VolumeMounts[0])
	}
	if c.VolumeMounts[1].MountPath != DataMountPath {
		t.Errorf("data mount = %+v", c.VolumeMounts[1])
	}
	// ConfigMap volume references the rendered ConfigMap.
	vol := pod.Spec.Volumes[0]
	if vol.ConfigMap == nil || vol.ConfigMap.Name != "demo-redis-conf" {
		t.Errorf("config volume = %+v", vol)
	}

	// volumeClaimTemplates.
	if len(sts.Spec.VolumeClaimTemplates) != 1 {
		t.Fatalf("vct = %d", len(sts.Spec.VolumeClaimTemplates))
	}
	vct := sts.Spec.VolumeClaimTemplates[0]
	if vct.Name != DataVolumeName {
		t.Errorf("vct name = %s", vct.Name)
	}
	qty := vct.Spec.Resources.Requests[corev1.ResourceStorage]
	if qty.String() != "1Gi" {
		t.Errorf("storage = %s, want 1Gi", qty.String())
	}
	if vct.Spec.StorageClassName != nil {
		t.Errorf("storageClassName should be nil for default SC, got %s", *vct.Spec.StorageClassName)
	}
}

func TestStatefulSetStorageClassName(t *testing.T) {
	rc := testCR()
	rc.Spec.Storage.StorageClassName = "fast"
	sts := StatefulSet(rc, "h")
	if sts.Spec.VolumeClaimTemplates[0].Spec.StorageClassName == nil ||
		*sts.Spec.VolumeClaimTemplates[0].Spec.StorageClassName != "fast" {
		t.Errorf("storageClassName = %v", sts.Spec.VolumeClaimTemplates[0].Spec.StorageClassName)
	}
}

func TestStatefulSetPodTemplateInjection(t *testing.T) {
	rc := testCR()
	rc.Spec.PodTemplate = cachev1alpha1.PodTemplateSpec{
		Annotations:  map[string]string{"team": "search"},
		NodeSelector: map[string]string{"disk": "ssd"},
		Tolerations:  []corev1.Toleration{{Key: "dedicated", Operator: corev1.TolerationOpEqual, Value: "redis", Effect: corev1.TaintEffectNoSchedule}},
	}
	sts := StatefulSet(rc, "h")

	pod := sts.Spec.Template
	// User annotations merge with (do not replace) the config hash.
	if pod.Annotations["team"] != "search" {
		t.Errorf("user annotation missing: %v", pod.Annotations)
	}
	if pod.Annotations[ConfigHashAnnotation] != "h" {
		t.Errorf("config hash must survive annotation injection: %v", pod.Annotations)
	}
	if pod.Spec.NodeSelector["disk"] != "ssd" {
		t.Errorf("nodeSelector = %v", pod.Spec.NodeSelector)
	}
	if len(pod.Spec.Tolerations) != 1 || pod.Spec.Tolerations[0].Key != "dedicated" {
		t.Errorf("tolerations = %+v", pod.Spec.Tolerations)
	}
}

func TestStatefulSetZeroReplicas(t *testing.T) {
	rc := testCR()
	rc.Spec.ReplicasPerMaster = 0
	sts := StatefulSet(rc, "h")
	if *sts.Spec.Replicas != 3 {
		t.Errorf("replicas = %d, want 3", *sts.Spec.Replicas)
	}
}

func TestPDB(t *testing.T) {
	rc := testCR()
	pdb := PDB(rc)

	if pdb.Name != "demo" || pdb.Namespace != "default" {
		t.Errorf("name/ns = %s/%s", pdb.Name, pdb.Namespace)
	}
	if pdb.Spec.MinAvailable == nil || pdb.Spec.MinAvailable.IntVal != 3 {
		t.Errorf("minAvailable = %v, want 3 (masters)", pdb.Spec.MinAvailable)
	}
	if pdb.Spec.Selector.MatchLabels["app.kubernetes.io/instance"] != "demo" {
		t.Errorf("selector = %v", pdb.Spec.Selector.MatchLabels)
	}
	if pdb.APIVersion != "policy/v1" {
		t.Error("TypeMeta must be set for SSA")
	}
}

func TestNetworkPolicy(t *testing.T) {
	rc := testCR()
	np := NetworkPolicy(rc)

	if len(np.Spec.Ingress) != 1 {
		t.Fatalf("ingress rules = %d", len(np.Spec.Ingress))
	}
	ports := np.Spec.Ingress[0].Ports
	if len(ports) != 2 {
		t.Fatalf("ports = %d, want client+bus", len(ports))
	}
	if ports[0].Port.IntVal != 6379 || ports[1].Port.IntVal != 16379 {
		t.Errorf("ports = %d/%d", ports[0].Port.IntVal, ports[1].Port.IntVal)
	}
	if np.Spec.PodSelector.MatchLabels["app.kubernetes.io/name"] != "redis-cluster" {
		t.Errorf("podSelector = %v", np.Spec.PodSelector.MatchLabels)
	}
	if len(np.Spec.PolicyTypes) != 1 || np.Spec.PolicyTypes[0] != "Ingress" {
		t.Errorf("policyTypes = %v", np.Spec.PolicyTypes)
	}
}

func TestConfOptions(t *testing.T) {
	rc := testCR()
	opts := ConfOptions(rc)
	if opts.Port != 6379 || opts.BusPort != 16379 || opts.ClusterTimeout != 5000 {
		t.Errorf("opts = %+v", opts)
	}
}

func TestRenderedNamesAreDeterministic(t *testing.T) {
	rc := testCR()
	if ConfigMap(rc, "x").Name != "demo-redis-conf" {
		t.Error("ConfigMap name must be deterministic")
	}
	if HeadlessService(rc).Name != "demo-headless" {
		t.Errorf("headless = %s", HeadlessService(rc).Name)
	}
	if ClientService(rc).Name != "demo-client" {
		t.Errorf("client = %s", ClientService(rc).Name)
	}
	// Names must be deterministic; the DNS-label constraint on pod names
	// (<name>-<ordinal> <= 63) is enforced by the validating webhook.
	long := testCR()
	long.Name = strings.Repeat("a", 60)
	if StatefulSet(long, "h").Name != strings.Repeat("a", 60) {
		t.Error("StatefulSet name must equal the CR name")
	}
}

func assertCommonLabels(t *testing.T, labels map[string]string, instance string) {
	t.Helper()
	if labels["app.kubernetes.io/name"] != "redis-cluster" {
		t.Errorf("name label = %q", labels["app.kubernetes.io/name"])
	}
	if labels["app.kubernetes.io/instance"] != instance {
		t.Errorf("instance label = %q", labels["app.kubernetes.io/instance"])
	}
	if labels["app.kubernetes.io/managed-by"] != "redis-operator" {
		t.Errorf("managed-by label = %q", labels["app.kubernetes.io/managed-by"])
	}
}

func TestStatefulSetAuth(t *testing.T) {
	rc := testCR()
	rc.Spec.Auth = &cachev1alpha1.AuthSpec{
		SecretRef: cachev1alpha1.SecretKeySelector{Name: "redis-auth", Key: "pw"},
	}
	sts := StatefulSet(rc, "hash")
	c := sts.Spec.Template.Spec.Containers[0]

	// Startup must go through the wrapper, not plain args.
	if len(c.Args) != 0 {
		t.Errorf("auth container must not use plain Args, got %v", c.Args)
	}
	if len(c.Command) != 3 || c.Command[0] != "sh" || c.Command[1] != "-c" {
		t.Fatalf("command = %v", c.Command)
	}
	script := c.Command[2]
	for _, want := range []string{
		`requirepass "%s"`, `masterauth "%s"`, // both directives, printf-formatted
		"$REDISCLI_AUTH",    // password comes from env, never a literal
		"od -An -tx1",       // hex-escaped for the redis config parser
		RuntimeConfigPath,   // runtime copy is what redis-server reads
		"exec redis-server", // PID 1 stays redis-server
	} {
		if !strings.Contains(script, want) {
			t.Errorf("startup script missing %q:\n%s", want, script)
		}
	}
	// The directives must be printf-formatted from the shell variable, never
	// a literal value (the "%s" checks above prove the format; here we prove
	// the only source is the env var).
	if strings.Contains(script, `requirepass "$`) || strings.Contains(script, `masterauth "$`) {
		t.Errorf("directives must use printf %%s, not inline expansion:\n%s", script)
	}

	// Env sourced from the Secret.
	if len(c.Env) != 1 || c.Env[0].Name != RedisAuthEnv {
		t.Fatalf("env = %v", c.Env)
	}
	ref := c.Env[0].ValueFrom.SecretKeyRef
	if ref == nil || ref.Name != "redis-auth" || ref.Key != "pw" {
		t.Errorf("secretKeyRef = %+v", ref)
	}

	// Memory-backed runtime config volume + mount.
	var vol *corev1.Volume
	for i := range sts.Spec.Template.Spec.Volumes {
		if sts.Spec.Template.Spec.Volumes[i].Name == RuntimeConfigVolumeName {
			vol = &sts.Spec.Template.Spec.Volumes[i]
		}
	}
	if vol == nil || vol.EmptyDir == nil || vol.EmptyDir.Medium != corev1.StorageMediumMemory {
		t.Fatalf("runtime config volume must be a memory emptyDir, got %+v", vol)
	}
	found := false
	for _, m := range c.VolumeMounts {
		if m.Name == RuntimeConfigVolumeName && m.MountPath == RuntimeConfigMountPath {
			found = true
		}
	}
	if !found {
		t.Errorf("runtime config mount missing: %v", c.VolumeMounts)
	}
}

func TestStatefulSetAuthDefaultKey(t *testing.T) {
	rc := testCR()
	rc.Spec.Auth = &cachev1alpha1.AuthSpec{
		SecretRef: cachev1alpha1.SecretKeySelector{Name: "redis-auth"}, // Key unset
	}
	c := StatefulSet(rc, "hash").Spec.Template.Spec.Containers[0]
	if got := c.Env[0].ValueFrom.SecretKeyRef.Key; got != "password" {
		t.Errorf("default secret key = %q, want password", got)
	}
}

func TestStatefulSetNoAuthUnchanged(t *testing.T) {
	rc := testCR()
	sts := StatefulSet(rc, "hash")
	c := sts.Spec.Template.Spec.Containers[0]

	if len(c.Command) != 0 {
		t.Errorf("no-auth container must keep the image entrypoint, got command %v", c.Command)
	}
	if len(c.Args) != 1 || c.Args[0] != ConfigFilePath {
		t.Errorf("args = %v", c.Args)
	}
	if len(c.Env) != 0 {
		t.Errorf("no-auth container must have no env, got %v", c.Env)
	}
	for _, v := range sts.Spec.Template.Spec.Volumes {
		if v.Name == RuntimeConfigVolumeName {
			t.Error("no-auth pod must not carry the runtime config volume")
		}
	}
}

func TestConfigMapNeverContainsPassword(t *testing.T) {
	rc := testCR()
	rc.Spec.Auth = &cachev1alpha1.AuthSpec{
		SecretRef: cachev1alpha1.SecretKeySelector{Name: "redis-auth"},
	}
	// Even if a user smuggles requirepass through redisConfig (the webhook
	// rejects it, but defence in depth), the renderer must filter it.
	rc.Spec.RedisConfig["requirepass"] = "hunter2"
	body := redis.RenderConf(ConfOptions(rc), rc.Spec.RedisConfig)
	if strings.Contains(body, "requirepass") || strings.Contains(body, "hunter2") {
		t.Errorf("ConfigMap body must never contain credentials:\n%s", body)
	}
}

// TestAuthStartupScriptEscaping runs the generated startup shell against a
// real /bin/sh with a hostile password and verifies the emitted config lines
// are hex-escaped (the only encoding redis.conf accepts for arbitrary bytes).
func TestAuthStartupScriptEscaping(t *testing.T) {
	sh, err := exec.LookPath("sh")
	if err != nil {
		t.Skip("sh not available")
	}
	dir := t.TempDir()
	base := dir + "/base.conf"
	runtime := dir + "/redis.conf"
	if err := os.WriteFile(base, []byte("port 6379\n"), 0o600); err != nil {
		t.Fatal(err)
	}

	// Replace the fixed paths with the temp dir; keep everything else.
	script := strings.ReplaceAll(authStartupScript, ConfigFilePath, base)
	script = strings.ReplaceAll(script, RuntimeConfigPath, runtime)
	// Do not actually start a server.
	script = strings.ReplaceAll(script, "exec redis-server "+runtime, "true")

	const password = `p@ss "w'ord&$(x) 1` + "\nline2"
	cmd := exec.Command(sh, "-c", script)
	cmd.Env = append(os.Environ(), "REDISCLI_AUTH="+password)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("startup script failed: %v\n%s", err, out)
	}

	got, err := os.ReadFile(runtime)
	if err != nil {
		t.Fatal(err)
	}
	body := string(got)
	if !strings.HasPrefix(body, "port 6379\n") {
		t.Errorf("base config must be preserved:\n%s", body)
	}
	// Every byte of the password must appear as \xHH, twice (requirepass +
	// masterauth), and no raw quote may leak into the config.
	var hexed strings.Builder
	for i := 0; i < len(password); i++ {
		fmt.Fprintf(&hexed, "\\x%02x", password[i])
	}
	want := `requirepass "` + hexed.String() + `"`
	if !strings.Contains(body, want) {
		t.Errorf("requirepass not hex-escaped.\nwant substring: %s\ngot:\n%s", want, body)
	}
	if !strings.Contains(body, `masterauth "`+hexed.String()+`"`) {
		t.Errorf("masterauth not hex-escaped:\n%s", body)
	}
	if strings.Contains(body, "p@ss") {
		t.Errorf("raw password leaked into the config:\n%s", body)
	}
}
