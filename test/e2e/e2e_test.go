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

package e2e

import (
	"fmt"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"time"

	. "github.com/onsi/ginkgo/v2"
	. "github.com/onsi/gomega"

	"github.com/flyzstu/redis-cluster/internal/redis"
	"github.com/flyzstu/redis-cluster/test/utils"
)

// Names shared by every spec. The RedisCluster objects live in their own
// namespace so teardown is a single delete.
const (
	operatorNamespace = "redis-operator-system"
	testNamespace     = "redis-e2e"
	mainCluster       = "demo"
	purgeCluster      = "purge"
)

// controllerPodName is captured after deploy so failures can dump its logs.
var controllerPodName string

// kubectl runs kubectl from the project root and returns trimmed output.
func kubectl(args ...string) (string, error) {
	out, err := utils.Run(exec.Command("kubectl", args...))
	return strings.TrimSpace(out), err
}

// crStatus reads a single jsonpath expression from a RedisCluster. The
// expression must be wrapped in braces — kubectl treats a bare
// `jsonpath=.status.phase` as a literal template and echoes it back instead
// of evaluating it.
func crStatus(name, expr string) (string, error) {
	return kubectl("get", "rediscluster", name, "-n", testNamespace, "-o", "jsonpath={"+expr+"}")
}

// redisCli executes redis-cli inside a cluster Pod.
func redisCli(pod string, args ...string) (string, error) {
	full := append([]string{"exec", "-n", testNamespace, pod, "--", "redis-cli"}, args...)
	out, err := utils.Run(exec.Command("kubectl", full...))
	return strings.TrimSpace(out), err
}

// redisCliReadOnly reads a key from a replica in a single redis-cli session.
//
// A bare `redis-cli GET key` opens a non-readonly connection, so a replica
// answers MOVED instead of the value. Issuing READONLY on the same connection
// first makes the replica serve reads from its own dataset, which is exactly
// what "the replica has this data" means.
func redisCliReadOnly(pod, key string) (string, error) {
	cmd := exec.Command("kubectl", "exec", "-i", "-n", testNamespace, pod, "--", "redis-cli")
	cmd.Stdin = strings.NewReader("READONLY\nGET " + key + "\n")
	out, err := utils.Run(cmd)
	if err != nil {
		return "", err
	}
	// Output is "OK\n<value>": READONLY replies OK, then GET returns the
	// value (or an empty line when the key is not replicated yet).
	var value string
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimRight(line, "\r")
		if strings.TrimSpace(line) == "" || line == "OK" {
			continue
		}
		value = line
	}
	if value == "" {
		return "", fmt.Errorf("replica %s has not replicated key %s yet", pod, key)
	}
	return value, nil
}

// podForIP maps an advertised node address (pod IP) back to its Pod name.
func podForIP(ip string) (string, error) {
	out, err := kubectl("get", "pods", "-n", testNamespace,
		"-o", `jsonpath={range .items[*]}{.metadata.name}={.status.podIP}{"\n"}{end}`)
	if err != nil {
		return "", err
	}
	for _, line := range utils.GetNonEmptyLines(out) {
		if name, pip, ok := strings.Cut(line, "="); ok && pip == ip {
			return name, nil
		}
	}
	return "", fmt.Errorf("no pod with IP %s", ip)
}

// keySlot asks the cluster which slot a key hashes to.
func keySlot(pod, key string) (int32, error) {
	out, err := redisCli(pod, "cluster", "keyslot", key)
	if err != nil {
		return 0, err
	}
	n, err := strconv.ParseInt(strings.TrimSpace(out), 10, 32)
	if err != nil {
		return 0, fmt.Errorf("bad keyslot output %q: %w", out, err)
	}
	return int32(n), nil
}

// masterOfReplica resolves the primary a replica Pod replicates from, using
// the replica's own CLUSTER NODES view (the "myself,slave" line carries the
// master's node ID).
func masterOfReplica(replicaPod string) (redis.Node, error) {
	out, err := redisCli(replicaPod, "cluster", "nodes")
	if err != nil {
		return redis.Node{}, err
	}
	nodes, err := redis.ParseClusterNodes(out)
	if err != nil {
		return redis.Node{}, err
	}
	var masterID string
	for _, n := range nodes {
		if n.Self && n.Replica {
			masterID = n.MasterID
			break
		}
	}
	if masterID == "" {
		return redis.Node{}, fmt.Errorf("pod %s is not a replica", replicaPod)
	}
	for _, n := range nodes {
		if n.ID == masterID {
			return n, nil
		}
	}
	return redis.Node{}, fmt.Errorf("master %s of %s not found in CLUSTER NODES", masterID, replicaPod)
}

// keyForRanges returns a key whose slot falls into one of the given ranges.
// Without this, a random key would most likely belong to a *different*
// primary and the replica would answer MOVED instead of the value.
func keyForRanges(pod string, ranges []redis.SlotRange) (string, error) {
	for i := 0; i < 999; i++ {
		key := fmt.Sprintf("e2e:key-%d", i)
		slot, err := keySlot(pod, key)
		if err != nil {
			return "", err
		}
		for _, r := range ranges {
			if r.Contains(slot) {
				return key, nil
			}
		}
	}
	return "", fmt.Errorf("no key found landing in the target ranges %v", ranges)
}

// applyYAML writes yaml to a temp file and applies it.
func applyYAML(yaml string) error {
	f, err := os.CreateTemp("", "rediscluster-*.yaml")
	if err != nil {
		return err
	}
	defer func() { _ = os.Remove(f.Name()) }()
	if _, err := f.WriteString(yaml); err != nil {
		_ = f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	_, err = kubectl("apply", "-f", f.Name())
	return err
}

// clusterInfo parses `redis-cli CLUSTER INFO` into a map.
func clusterInfo(pod string) (map[string]string, error) {
	out, err := redisCli(pod, "cluster", "info")
	if err != nil {
		return nil, err
	}
	info := map[string]string{}
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if k, v, ok := strings.Cut(line, ":"); ok {
			info[k] = v
		}
	}
	if _, ok := info["cluster_state"]; !ok {
		return nil, fmt.Errorf("no cluster_state in CLUSTER INFO from %s: %s", pod, out)
	}
	return info, nil
}

// clusterNodes parses `redis-cli CLUSTER NODES` with the operator's parser.
func clusterNodes(pod string) ([]redis.Node, error) {
	out, err := redisCli(pod, "cluster", "nodes")
	if err != nil {
		return nil, err
	}
	return redis.ParseClusterNodes(out)
}

// findRolePod returns the first Pod of the instance whose
// `info replication` reports the wanted role (master|slave).
func findRolePod(instance, role string) (string, error) {
	for i := 0; i < 16; i++ {
		pod := fmt.Sprintf("%s-%d", instance, i)
		out, err := redisCli(pod, "info", "replication")
		if err != nil {
			continue
		}
		if strings.Contains(out, "role:"+role) {
			return pod, nil
		}
	}
	return "", fmt.Errorf("no %s pod found for instance %s", role, instance)
}

// assertHealthy verifies the acceptance invariants on a live node:
// cluster_state ok, expected node count, full slot coverage 0..16383.
func assertHealthy(g Gomega, pod string, wantNodes int) {
	info, err := clusterInfo(pod)
	g.Expect(err).NotTo(HaveOccurred())
	g.Expect(info["cluster_state"]).To(Equal("ok"), "cluster_state must be ok")
	g.Expect(info["cluster_known_nodes"]).To(Equal(fmt.Sprintf("%d", wantNodes)),
		"cluster_known_nodes must match the desired topology")
	g.Expect(info["cluster_slots_assigned"]).To(Equal("16384"),
		"all 16384 slots must be assigned")

	nodes, err := clusterNodes(pod)
	g.Expect(err).NotTo(HaveOccurred())
	var ranges []redis.SlotRange
	for _, n := range nodes {
		ranges = append(ranges, n.Slots...)
	}
	g.Expect(redis.CoverageComplete(ranges)).To(BeTrue(),
		"slots 0-16383 must be fully covered, got:\n%v", ranges)
}

// masterSpread returns max-min slot count across primaries; balances within
// EvenSlotSplit differ by at most 1, so anything <= 2 is converged.
func masterSpread(nodes []redis.Node) int {
	masters := redis.Masters(nodes)
	if len(masters) == 0 {
		return -1
	}
	min, max := masters[0].SlotCount(), masters[0].SlotCount()
	for _, m := range masters[1:] {
		c := m.SlotCount()
		if c < min {
			min = c
		}
		if c > max {
			max = c
		}
	}
	return int(max - min)
}

// assertPodsReady asserts exactly want Pods of the instance are
// Running with all containers ready.
func assertPodsReady(g Gomega, instance string, want int) {
	out, err := kubectl("get", "pods", "-n", testNamespace,
		"-l", "app.kubernetes.io/instance="+instance,
		"-o", `jsonpath={range .items[*]}{.status.phase}={.status.containerStatuses[0].ready}{"\n"}{end}`)
	g.Expect(err).NotTo(HaveOccurred())
	lines := utils.GetNonEmptyLines(out)
	g.Expect(lines).To(HaveLen(want), "expected %d pods, got: %v", want, lines)
	for _, line := range lines {
		g.Expect(line).To(Equal("Running=true"), "pod not ready: %s", line)
	}
}

// pvcLines returns the resource rows of a `kubectl get --no-headers` output,
// filtering kubectl's "No resources found in <ns> namespace." notice, which is
// printed on stdout and would otherwise look like one leftover resource.
func pvcLines(out string) []string {
	var rows []string
	for _, line := range utils.GetNonEmptyLines(out) {
		if strings.HasPrefix(line, "No resources found") {
			continue
		}
		rows = append(rows, line)
	}
	return rows
}

// waitReady blocks until the RedisCluster reports Ready *for the current
// spec*.
//
// Waiting on the phase alone is racy after a spec change: the previous
// reconcile already reported Ready, so the poll returns immediately and every
// follow-up assertion sees pre-change values. Requiring
// status.observedGeneration == metadata.generation first anchors the wait to
// the spec we just changed.
func waitReady(name string, timeout time.Duration) {
	Eventually(func(g Gomega) {
		generation, err := crStatus(name, ".metadata.generation")
		g.Expect(err).NotTo(HaveOccurred())
		observed, err := crStatus(name, ".status.observedGeneration")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(observed).To(Equal(generation),
			"operator has not observed the current spec yet (generation=%s observed=%s)",
			generation, observed)
	}, timeout, 2*time.Second).Should(Succeed(),
		"operator must observe generation %s", name)

	Eventually(func(g Gomega) {
		got, err := crStatus(name, ".status.phase")
		g.Expect(err).NotTo(HaveOccurred())
		g.Expect(got).To(Equal("Ready"))
	}, timeout, 2*time.Second).Should(Succeed())
}

// demoManifest is the main 3+3 cluster (deletionPolicy=Retain).
func demoManifest() string {
	return fmt.Sprintf(`apiVersion: cache.example.com/v1alpha1
kind: RedisCluster
metadata:
  name: %s
  namespace: %s
spec:
  masters: 3
  replicasPerMaster: 1
  image: redis:7.2.4
  imagePullPolicy: IfNotPresent
  port: 6379
  resources:
    requests:
      cpu: 50m
      memory: 64Mi
    limits:
      memory: 256Mi
  storage:
    size: 1Gi
  clusterNodeTimeout: 5000
  deletionPolicy: Retain
`, mainCluster, testNamespace)
}

// purgeManifest is a tiny cluster used only to prove deletionPolicy=Delete
// removes its PVCs (deletionPolicy=Retain is proven by mainCluster).
func purgeManifest() string {
	return fmt.Sprintf(`apiVersion: cache.example.com/v1alpha1
kind: RedisCluster
metadata:
  name: %s
  namespace: %s
spec:
  masters: 3
  replicasPerMaster: 0
  image: redis:7.2.4
  imagePullPolicy: IfNotPresent
  port: 6379
  storage:
    size: 1Gi
  clusterNodeTimeout: 5000
  deletionPolicy: Delete
`, purgeCluster, testNamespace)
}

var _ = Describe("RedisCluster e2e", Ordered, func() {
	SetDefaultEventuallyTimeout(2 * time.Minute)
	SetDefaultEventuallyPollingInterval(time.Second)

	BeforeAll(func() {
		By("resetting the test namespace (removes leftovers from an interrupted run)")
		_, _ = kubectl("delete", "ns", testNamespace, "--wait=true", "--timeout=3m")

		By("creating the test namespace")
		Eventually(func() error {
			_, err := kubectl("create", "ns", testNamespace)
			if err != nil && strings.Contains(err.Error(), "AlreadyExists") {
				return nil
			}
			return err
		}, 3*time.Minute, 3*time.Second).Should(Succeed())

		By("installing the CRDs")
		_, err := utils.Run(exec.Command("make", "install"))
		Expect(err).NotTo(HaveOccurred(), "failed to install CRDs")
		_, err = kubectl("wait", "--for=condition=Established",
			"crd/redisclusters.cache.example.com", "--timeout=60s")
		Expect(err).NotTo(HaveOccurred(), "CRD was not established")

		By("deploying the controller-manager")
		_, err = utils.Run(exec.Command("make", "deploy", fmt.Sprintf("IMG=%s", projectImage)))
		Expect(err).NotTo(HaveOccurred(), "failed to deploy the controller-manager")

		By("waiting for the controller-manager rollout")
		_, err = kubectl("-n", operatorNamespace, "rollout", "status",
			"deployment/redis-operator-controller-manager", "--timeout=300s")
		Expect(err).NotTo(HaveOccurred(), "controller-manager did not become available")

		out, err := kubectl("-n", operatorNamespace, "get", "pods",
			"-l", "control-plane=controller-manager",
			"-o", "jsonpath={.items[0].metadata.name}")
		Expect(err).NotTo(HaveOccurred())
		controllerPodName = strings.TrimSpace(out)

		By("waiting for the webhook serving certificate and CA injection")
		Eventually(func(g Gomega) {
			_, err := kubectl("-n", operatorNamespace, "get", "secret", "webhook-server-cert")
			g.Expect(err).NotTo(HaveOccurred(), "webhook-server-cert secret missing")

			ca, err := kubectl("get", "mutatingwebhookconfiguration",
				"redis-operator-mutating-webhook-configuration",
				"-o", "jsonpath={.webhooks[0].clientConfig.caBundle}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(len(ca)).To(BeNumerically(">", 100), "mutating webhook CA not injected")

			ca, err = kubectl("get", "validatingwebhookconfiguration",
				"redis-operator-validating-webhook-configuration",
				"-o", "jsonpath={.webhooks[0].clientConfig.caBundle}")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(len(ca)).To(BeNumerically(">", 100), "validating webhook CA not injected")
		}, 3*time.Minute, 3*time.Second).Should(Succeed())
	})

	AfterEach(func() {
		if !CurrentSpecReport().Failed() || controllerPodName == "" {
			return
		}
		By("dumping controller logs for the failed spec")
		if out, err := kubectl("-n", operatorNamespace, "logs", controllerPodName); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Controller logs:\n%s\n", out)
		}
		By("dumping cluster events for the failed spec")
		if out, err := kubectl("get", "events", "-n", testNamespace, "--sort-by=.lastTimestamp"); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "Events:\n%s\n", out)
		}
		By("dumping RedisCluster status for the failed spec")
		if out, err := kubectl("get", "redisclusters", "-n", testNamespace, "-o", "yaml"); err == nil {
			_, _ = fmt.Fprintf(GinkgoWriter, "RedisClusters:\n%s\n", out)
		}
	})

	AfterAll(func() {
		By("removing the test namespace (removes any leftover RedisClusters)")
		_, _ = kubectl("delete", "ns", testNamespace, "--wait=true", "--timeout=5m")

		By("undeploying the controller-manager")
		_, _ = utils.Run(exec.Command("make", "undeploy"))

		By("uninstalling CRDs")
		_, _ = utils.Run(exec.Command("make", "uninstall"))
	})

	It("forms a 3-master 3-replica cluster within five minutes", func() {
		By("applying the RedisCluster resource")
		// The webhook may still be warming up right after rollout; retrying
		// the apply absorbs that window without hiding validation errors.
		Eventually(func() error { return applyYAML(demoManifest()) },
			2*time.Minute, 5*time.Second).Should(Succeed())

		By("waiting for the cluster to become Ready")
		waitReady(mainCluster, 5*time.Minute)

		By("checking the printer columns expose STATUS/MASTERS/READY/AGE")
		table, err := kubectl("get", "rediscluster", mainCluster, "-n", testNamespace)
		Expect(err).NotTo(HaveOccurred())
		for _, col := range []string{"STATUS", "MASTERS", "READY", "AGE"} {
			Expect(table).To(ContainSubstring(col), "missing printer column %s:\n%s", col, table)
		}
		Expect(table).To(ContainSubstring("Ready"))

		By("verifying the operator's status view")
		Expect(crStatus(mainCluster, ".status.clusterState")).To(Equal("ok"))
		Expect(crStatus(mainCluster, ".status.knownNodes")).To(Equal("6"))
		Expect(crStatus(mainCluster, ".status.masters")).To(Equal("3"))
		Expect(crStatus(mainCluster, ".status.replicas")).To(Equal("3"))
		Expect(crStatus(mainCluster, ".status.slotsAssigned")).To(Equal("16384"))
		observed, err := crStatus(mainCluster, ".status.observedGeneration")
		Expect(err).NotTo(HaveOccurred())
		Expect(observed).To(Equal("1"))

		By("verifying the live cluster reports healthy with full slot coverage")
		Eventually(func(g Gomega) {
			assertPodsReady(g, mainCluster, 6)
			assertHealthy(g, mainCluster+"-0", 6)
		}, time.Minute, 3*time.Second).Should(Succeed())
	})

	It("writes a value on a master and reads it back from a replica", func() {
		By("finding a replica Pod and its primary")
		replica, err := findRolePod(mainCluster, "slave")
		Expect(err).NotTo(HaveOccurred())

		master, err := masterOfReplica(replica)
		Expect(err).NotTo(HaveOccurred())
		Expect(master.Slots).NotTo(BeEmpty(), "primary must own slots")
		masterPod, err := podForIP(master.Host)
		Expect(err).NotTo(HaveOccurred())
		Expect(masterPod).NotTo(Equal(replica))

		By("choosing a key that hashes into the primary's slot ranges")
		key, err := keyForRanges(replica, master.Slots)
		Expect(err).NotTo(HaveOccurred())

		value := fmt.Sprintf("e2e-value-%d", time.Now().UnixNano())

		By("writing the value on the primary " + masterPod)
		out, err := redisCli(masterPod, "SET", key, value)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("OK"))

		By("reading the value back from the replica " + replica)
		Eventually(func(g Gomega) {
			got, err := redisCliReadOnly(replica, key)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(value),
				"replica must serve the replicated value (replication lag allowed)")
		}, 30*time.Second, time.Second).Should(Succeed())
	})

	It("self-heals within 60 seconds after a Pod is deleted", func() {
		victim := mainCluster + "-1"
		By("deleting " + victim)
		_, err := kubectl("delete", "pod", victim, "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())

		By("waiting up to 60s for all Pods and the cluster to recover")
		Eventually(func(g Gomega) {
			assertPodsReady(g, mainCluster, 6)
			assertHealthy(g, mainCluster+"-0", 6)
		}, 60*time.Second, 2*time.Second).Should(Succeed(),
			"cluster must return to cluster_state=ok with 6 nodes within 60s")

		By("verifying the cluster still serves reads and writes")
		replica, err := findRolePod(mainCluster, "slave")
		Expect(err).NotTo(HaveOccurred())
		master, err := masterOfReplica(replica)
		Expect(err).NotTo(HaveOccurred())
		masterPod, err := podForIP(master.Host)
		Expect(err).NotTo(HaveOccurred())
		key, err := keyForRanges(replica, master.Slots)
		Expect(err).NotTo(HaveOccurred())
		value := fmt.Sprintf("heal-%d", time.Now().UnixNano())
		out, err := redisCli(masterPod, "SET", key, value)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("OK"))
		Eventually(func(g Gomega) {
			got, err := redisCliReadOnly(replica, key)
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(got).To(Equal(value))
		}, 30*time.Second, time.Second).Should(Succeed())

		By("waiting for the operator to converge back to Ready")
		waitReady(mainCluster, 3*time.Minute)
	})

	It("scales from 3 to 5 masters with balanced slots", func() {
		By("patching spec.masters to 5")
		_, err := kubectl("patch", "rediscluster", mainCluster, "-n", testNamespace,
			"--type=merge", "-p", `{"spec":{"masters":5}}`)
		Expect(err).NotTo(HaveOccurred())

		By("waiting for the scaled cluster to become Ready")
		waitReady(mainCluster, 5*time.Minute)

		By("verifying the new topology")
		Expect(crStatus(mainCluster, ".status.masters")).To(Equal("5"))
		Expect(crStatus(mainCluster, ".status.knownNodes")).To(Equal("10"))
		Eventually(func(g Gomega) {
			assertPodsReady(g, mainCluster, 10)
		}, time.Minute, 3*time.Second).Should(Succeed())

		By("verifying the live cluster: 5 primaries, full and balanced slots")
		Eventually(func(g Gomega) {
			assertHealthy(g, mainCluster+"-0", 10)

			info, err := clusterInfo(mainCluster + "-0")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(info["cluster_size"]).To(Equal("5"),
				"cluster_size must count exactly 5 slot-serving primaries")

			nodes, err := clusterNodes(mainCluster + "-0")
			g.Expect(err).NotTo(HaveOccurred())
			spread := masterSpread(nodes)
			g.Expect(spread).To(BeNumerically("<=", 2),
				"slot distribution across primaries must be balanced, spread=%d", spread)
		}, 2*time.Minute, 3*time.Second).Should(Succeed())
	})

	It("enforces password auth end to end", func() {
		const authCluster = "authed"
		const authSecretName = "authed-secret"
		const password = "e2e-s3cret!"

		// authed runs redis-cli with REDISCLI_AUTH passed through `env` as a
		// single argv element — no shell involved, so the password never
		// needs quoting and never lands in a shell history.
		authed := func(pod string, args ...string) (string, error) {
			full := append([]string{"exec", "-n", testNamespace, pod, "--",
				"env", "REDISCLI_AUTH=" + password, "redis-cli"}, args...)
			out, err := utils.Run(exec.Command("kubectl", full...))
			return strings.TrimSpace(out), err
		}

		By("creating the password Secret and an auth-enabled cluster")
		Eventually(func() error {
			return applyYAML(fmt.Sprintf(`apiVersion: v1
kind: Secret
metadata:
  name: %s
  namespace: %s
stringData:
  password: %s
---
apiVersion: cache.example.com/v1alpha1
kind: RedisCluster
metadata:
  name: %s
  namespace: %s
spec:
  masters: 3
  replicasPerMaster: 0
  image: redis:7.2.4
  port: 6379
  storage:
    size: 1Gi
  deletionPolicy: Delete
  auth:
    secretRef:
      name: %s
`, authSecretName, testNamespace, password, authCluster, testNamespace, authSecretName))
		}, 2*time.Minute, 5*time.Second).Should(Succeed())

		By("waiting for the auth-enabled cluster to form")
		waitReady(authCluster, 5*time.Minute)

		By("verifying unauthenticated access is refused")
		// kubectl exec inherits the container env, which carries
		// REDISCLI_AUTH — so a plain `redis-cli PING` inside the node Pod
		// auto-authenticates. Strip the variable to test truly anonymous
		// access.
		out, err := kubectl("exec", "-n", testNamespace, authCluster+"-0", "--",
			"env", "-u", "REDISCLI_AUTH", "redis-cli", "PING")
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(ContainSubstring("NOAUTH"),
			"an unauthenticated PING must be refused, got: %s", out)

		By("verifying authenticated access works")
		out, err = authed(authCluster+"-0", "PING")
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("PONG"))
		out, err = authed(authCluster+"-0", "-c", "SET", "auth:key", "auth-value")
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("OK"))
		out, err = authed(authCluster+"-0", "-c", "GET", "auth:key")
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("auth-value"))

		By("adding replicas: masterauth must let them authenticate and sync")
		_, err = kubectl("patch", "rediscluster", authCluster, "-n", testNamespace,
			"--type=merge", "-p", `{"spec":{"replicasPerMaster":1}}`)
		Expect(err).NotTo(HaveOccurred())
		waitReady(authCluster, 5*time.Minute)

		By("finding a replica and its primary")
		var replicaPod string
		Eventually(func(g Gomega) {
			for i := 0; i < 6; i++ {
				pod := fmt.Sprintf("%s-%d", authCluster, i)
				out, err := authed(pod, "info", "replication")
				if err == nil && strings.Contains(out, "role:slave") {
					replicaPod = pod
					return
				}
			}
			g.Expect(replicaPod).NotTo(BeEmpty(), "no replica found")
		}, time.Minute, 3*time.Second).Should(Succeed())

		out, err = authed(replicaPod, "cluster", "nodes")
		Expect(err).NotTo(HaveOccurred())
		nodes, err := redis.ParseClusterNodes(out)
		Expect(err).NotTo(HaveOccurred())
		var master redis.Node
		for _, n := range nodes {
			if n.Self && n.Replica {
				for _, m := range nodes {
					if m.ID == n.MasterID {
						master = m
					}
				}
			}
		}
		Expect(master.ID).NotTo(BeEmpty(), "replica must have a primary")
		masterPod, err := podForIP(master.Host)
		Expect(err).NotTo(HaveOccurred())

		By("choosing a key in the primary's slots and writing it")
		var key string
		for i := 0; i < 999 && key == ""; i++ {
			k := fmt.Sprintf("auth:e2e-%d", i)
			out, err := authed(replicaPod, "cluster", "keyslot", k)
			Expect(err).NotTo(HaveOccurred())
			slot, err := strconv.Atoi(strings.TrimSpace(out))
			Expect(err).NotTo(HaveOccurred())
			for _, r := range master.Slots {
				if r.Contains(int32(slot)) {
					key = k
					break
				}
			}
		}
		Expect(key).NotTo(BeEmpty())
		value := fmt.Sprintf("auth-repl-%d", time.Now().UnixNano())
		out, err = authed(masterPod, "SET", key, value)
		Expect(err).NotTo(HaveOccurred())
		Expect(out).To(Equal("OK"))

		By("reading the value back from the replica (proves masterauth works)")
		Eventually(func(g Gomega) {
			cmd := exec.Command("kubectl", "exec", "-i", "-n", testNamespace, replicaPod, "--",
				"env", "REDISCLI_AUTH="+password, "redis-cli")
			cmd.Stdin = strings.NewReader("READONLY\nGET " + key + "\n")
			out, err := utils.Run(cmd)
			g.Expect(err).NotTo(HaveOccurred())
			var got string
			for _, line := range strings.Split(out, "\n") {
				line = strings.TrimRight(line, "\r")
				if strings.TrimSpace(line) == "" || line == "OK" {
					continue
				}
				got = line
			}
			g.Expect(got).To(Equal(value),
				"replica must serve the replicated value; a wrong masterauth would leave it empty")
		}, 30*time.Second, time.Second).Should(Succeed())

		By("verifying the webhook rejects auth changes on a formed cluster")
		_, err = kubectl("patch", "rediscluster", authCluster, "-n", testNamespace,
			"--type=merge", "-p", `{"spec":{"auth":{"secretRef":{"name":"other-secret"}}}}`)
		Expect(err).To(HaveOccurred(), "password rotation must be rejected")

		By("cleaning up the auth cluster")
		_, err = kubectl("delete", "rediscluster", authCluster, "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			out, err := kubectl("get", "persistentvolumeclaims", "-n", testNamespace,
				"-l", "app.kubernetes.io/instance="+authCluster, "--no-headers")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvcLines(out)).To(BeEmpty())
		}, 3*time.Minute, 3*time.Second).Should(Succeed())
		_, _ = kubectl("delete", "secret", authSecretName, "-n", testNamespace)
	})

	It("removes PVCs on delete and retains them on Retain", func() {
		By("creating the deletionPolicy=Delete cluster")
		Eventually(func() error { return applyYAML(purgeManifest()) },
			2*time.Minute, 5*time.Second).Should(Succeed())

		By("waiting for its PVCs to be provisioned")
		Eventually(func(g Gomega) {
			out, err := kubectl("get", "persistentvolumeclaims", "-n", testNamespace,
				"-l", "app.kubernetes.io/instance="+purgeCluster, "--no-headers")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvcLines(out)).To(HaveLen(3),
				"expected 3 PVCs for the purge cluster, got: %s", out)
		}, 2*time.Minute, 3*time.Second).Should(Succeed())

		By("deleting the Delete-policy cluster and waiting for its PVCs to go away")
		_, err := kubectl("delete", "rediscluster", purgeCluster, "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())
		Eventually(func(g Gomega) {
			_, err := kubectl("get", "rediscluster", purgeCluster, "-n", testNamespace)
			g.Expect(err).To(HaveOccurred(), "RedisCluster should be gone")

			out, err := kubectl("get", "persistentvolumeclaims", "-n", testNamespace,
				"-l", "app.kubernetes.io/instance="+purgeCluster, "--no-headers")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvcLines(out)).To(BeEmpty(),
				"deletionPolicy=Delete must remove the PVCs, leftover: %s", out)
		}, 3*time.Minute, 3*time.Second).Should(Succeed())

		By("deleting the Retain-policy cluster")
		_, err = kubectl("delete", "rediscluster", mainCluster, "-n", testNamespace, "--wait=false")
		Expect(err).NotTo(HaveOccurred())

		By("waiting for the CR, StatefulSet and Pods to be recycled")
		Eventually(func(g Gomega) {
			_, err := kubectl("get", "rediscluster", mainCluster, "-n", testNamespace)
			g.Expect(err).To(HaveOccurred(), "RedisCluster should be gone")

			_, err = kubectl("get", "statefulset", mainCluster, "-n", testNamespace)
			g.Expect(err).To(HaveOccurred(), "StatefulSet should be cascaded away")

			out, err := kubectl("get", "pods", "-n", testNamespace,
				"-l", "app.kubernetes.io/instance="+mainCluster, "--no-headers")
			g.Expect(err).NotTo(HaveOccurred())
			g.Expect(pvcLines(out)).To(BeEmpty(), "Pods should be cascaded away")
		}, 3*time.Minute, 3*time.Second).Should(Succeed())

		By("verifying deletionPolicy=Retain kept the PVCs")
		out, err := kubectl("get", "persistentvolumeclaims", "-n", testNamespace,
			"-l", "app.kubernetes.io/instance="+mainCluster, "--no-headers")
		Expect(err).NotTo(HaveOccurred())
		// 5 primaries x (1 + 1 replica) = 10 Pods after the scale-up test,
		// so 10 volumeClaimTemplate PVCs must survive a Retain deletion.
		Expect(pvcLines(out)).To(HaveLen(10),
			"Retain must keep the 10 PVCs, got: %s", out)
	})
})
