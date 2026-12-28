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
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	corev1 "k8s.io/api/core/v1"
)

// Requeue cadences used by the state machine. They are variables so tests
// can shorten them without touching production behaviour.
var (
	// requeuePodsStarting waits for Pods to become Ready before the
	// operator touches the cluster at all.
	requeuePodsStarting = 10 * time.Second
	// requeueProbe waits for the (short-lived) probe Job to finish.
	requeueProbe = 5 * time.Second
	// requeueOperation waits for the (possibly long) operation Job.
	requeueOperation = 10 * time.Second
	// requeueSteadyState re-probes a healthy cluster so drift (a node that
	// went down without a Kubernetes event) is still noticed.
	requeueSteadyState = 2 * time.Minute
	// requeueConflict retries immediately after an optimistic-concurrency
	// conflict while writing status.
	requeueConflict = 2 * time.Second
	// requeueCleanup waits between finalizer cleanup rounds (StatefulSet
	// deletion, PVC removal).
	requeueCleanup = 5 * time.Second
	// degradedBaseDelay and degradedMaxDelay bound the exponential backoff
	// applied to repeated failures (30s, 60s, ... capped at 5m).
	degradedBaseDelay = 30 * time.Second
	degradedMaxDelay  = 5 * time.Minute
)

// backoffFor returns the requeue delay for the n-th consecutive failure
// (1-based). It doubles per failure and is capped at degradedMaxDelay.
func backoffFor(failures int) time.Duration {
	if failures < 1 {
		failures = 1
	}
	delay := degradedBaseDelay
	for i := 1; i < failures; i++ {
		delay *= 2
		if delay >= degradedMaxDelay {
			return degradedMaxDelay
		}
	}
	return delay
}

// operationTracker remembers, per RedisCluster and per action hash, how many
// operation attempts have already been used and how many consecutive
// reconcile failures happened.
//
// It is deliberately in-memory: the durable record of an attempt is the
// Kubernetes Job itself (its deterministic name encodes kind+hash+attempt),
// so losing this map only costs one redundant reconcile, never correctness.
type operationTracker struct {
	mu sync.Mutex
	// attempts maps "<ns>/<name>|<hash>" to the next attempt number.
	attempts map[string]int
	// failures maps "<ns>/<name>" to the consecutive failure count.
	failures map[string]int
	// succeeded marks action hashes whose job already reported success in
	// the current convergence streak (no-progress detection).
	succeeded map[string]bool
	// readyAt records the timestamp when a cluster last reached Ready, used as
	// NotBefore so stale finished Jobs within TTL are never mistaken for a
	// fresh convergence cycle's execution.
	readyAt map[string]time.Time
}

func newOperationTracker() *operationTracker {
	return &operationTracker{
		attempts: map[string]int{},
		failures: map[string]int{},
		readyAt:  map[string]time.Time{},
	}
}

func attemptKey(clusterKey, actionHash string) string {
	return clusterKey + "|" + actionHash
}

// Attempt returns the attempt number to use for the next job of this action.
func (t *operationTracker) Attempt(clusterKey, actionHash string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.attempts[attemptKey(clusterKey, actionHash)]
}

// Bump consumes the current attempt so a retry uses a fresh job name.
func (t *operationTracker) Bump(clusterKey, actionHash string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := attemptKey(clusterKey, actionHash)
	t.attempts[key]++
	return t.attempts[key] - 1
}

// Advance moves the next attempt number up to at least nextAttempt so retries
// never collide with skipped stale Jobs or previously failed attempts.
func (t *operationTracker) Advance(clusterKey, actionHash string, nextAttempt int) {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := attemptKey(clusterKey, actionHash)
	if nextAttempt > t.attempts[key] {
		t.attempts[key] = nextAttempt
	}
}

// NoteReadyAt records the latest Ready timestamp for clusterKey (monotonic).
func (t *operationTracker) NoteReadyAt(clusterKey string, ts time.Time) {
	if ts.IsZero() {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.readyAt == nil {
		t.readyAt = map[string]time.Time{}
	}
	if ts.After(t.readyAt[clusterKey]) {
		t.readyAt[clusterKey] = ts
	}
}

// ReadyAt returns the last recorded Ready timestamp for clusterKey.
func (t *operationTracker) ReadyAt(clusterKey string) time.Time {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.readyAt[clusterKey]
}

// Reset attempts for a cluster (called when the cluster becomes Ready or is
// deleted) so a converged cluster starts from attempt 0 again.
func (t *operationTracker) Reset(clusterKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	prefix := clusterKey + "|"
	for k := range t.attempts {
		if strings.HasPrefix(k, prefix) {
			delete(t.attempts, k)
		}
	}
	for k := range t.succeeded {
		if strings.HasPrefix(k, prefix) {
			delete(t.succeeded, k)
		}
	}
	delete(t.failures, clusterKey)
}

// MarkSucceeded records that an operation for this action hash reported
// success. It returns true when the same hash had already been marked in
// this convergence streak, i.e. the job finished but the plan did not
// change — the caller treats that as "no progress" and backs off.
func (t *operationTracker) MarkSucceeded(clusterKey, actionHash string) bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	key := attemptKey(clusterKey, actionHash)
	if t.succeeded[key] {
		return true
	}
	if t.succeeded == nil {
		t.succeeded = map[string]bool{}
	}
	t.succeeded[key] = true
	return false
}

// Forget drops every piece of state for a cluster (CR deleted).
func (t *operationTracker) Forget(clusterKey string) {
	t.Reset(clusterKey)
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.readyAt, clusterKey)
}

// Failure records one failed reconcile and returns the consecutive count.
func (t *operationTracker) Failure(clusterKey string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.failures[clusterKey]++
	return t.failures[clusterKey]
}

// Success clears the failure streak.
func (t *operationTracker) Success(clusterKey string) {
	t.mu.Lock()
	defer t.mu.Unlock()
	delete(t.failures, clusterKey)
}

// Failures returns the current consecutive failure count.
func (t *operationTracker) Failures(clusterKey string) int {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failures[clusterKey]
}

// nodePods indexes the Pods owned by a RedisCluster StatefulSet by ordinal.
type nodePods struct {
	// byOrdinal holds every Pod that carries the cluster labels and whose
	// name is "<cluster>-<ordinal>".
	byOrdinal map[int]*corev1.Pod
	// total is spec.TotalNodes() (the desired ordinal count).
	total int
}

// listNodePods fetches and indexes the cluster's Pods.
func listNodePods(pods []corev1.Pod, clusterName string, total int) nodePods {
	np := nodePods{byOrdinal: make(map[int]*corev1.Pod, len(pods)), total: total}
	for i := range pods {
		p := &pods[i]
		ord, ok := podOrdinal(p.Name, clusterName)
		if !ok {
			continue
		}
		np.byOrdinal[ord] = p
	}
	return np
}

// podOrdinal extracts N from "<prefix>-N", rejecting look-alikes such as
// "<prefix>-2-extra".
func podOrdinal(name, prefix string) (int, bool) {
	if !strings.HasPrefix(name, prefix+"-") {
		return 0, false
	}
	rest := strings.TrimPrefix(name, prefix+"-")
	ord, err := strconv.Atoi(rest)
	if err != nil || ord < 0 {
		return 0, false
	}
	return ord, true
}

// podReady reports whether a Pod is Running, has an IP, and the Ready
// condition is True. Redis Cluster cannot talk to a Pod without an IP, so
// an empty PodIP is treated as not ready even when the condition says Ready.
func podReady(p *corev1.Pod) bool {
	if p == nil || p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" {
		return false
	}
	for _, c := range p.Status.Conditions {
		if c.Type == corev1.PodReady {
			return c.Status == corev1.ConditionTrue
		}
	}
	return false
}

// desiredReady reports whether every ordinal in [0, total) has a Ready Pod.
// Surplus Pods (from a pending scale-down) are ignored on purpose: they must
// stay alive until the operator has drained and deleted them from the
// cluster, so their readiness never blocks convergence.
func (n nodePods) desiredReady() bool {
	for i := 0; i < n.total; i++ {
		if !podReady(n.byOrdinal[i]) {
			return false
		}
	}
	return true
}

// startupProblem reports image-pull / crash-loop failures for desired Pods
// (empty string when no such problem exists) so the controller can surface
// them as Degraded instead of waiting forever for a Pod that will never
// start.
func (n nodePods) startupProblem() string {
	for i := 0; i < n.total; i++ {
		p := n.byOrdinal[i]
		if p == nil {
			continue
		}
		for _, cs := range p.Status.ContainerStatuses {
			if cs.State.Waiting == nil {
				continue
			}
			switch cs.State.Waiting.Reason {
			case "ImagePullBackOff", "ErrImagePull", "InvalidImageName",
				"CreateContainerConfigError", "CreateContainerError", "CrashLoopBackOff":
				return fmt.Sprintf("pod %s container %s is not starting: %s (%s)",
					p.Name, cs.Name, cs.State.Waiting.Reason, cs.State.Waiting.Message)
			}
		}
	}
	return ""
}

// readyCount counts Ready Pods among the desired ordinals (for status
// reporting and event messages).
func (n nodePods) readyCount() int {
	count := 0
	for i := 0; i < n.total; i++ {
		if podReady(n.byOrdinal[i]) {
			count++
		}
	}
	return count
}

// probeTargets returns every Ready Pod address in ordinal order. Surplus
// Pods are included because they may still be cluster members that hold
// slots the operator has to drain.
func (n nodePods) probeTargets(port int32) []string {
	ordinals := make([]int, 0, len(n.byOrdinal))
	for ord := range n.byOrdinal {
		ordinals = append(ordinals, ord)
	}
	sort.Ints(ordinals)

	out := make([]string, 0, len(ordinals))
	for _, ord := range ordinals {
		p := n.byOrdinal[ord]
		if !podReady(p) {
			continue
		}
		out = append(out, podAddress(p, port))
	}
	return out
}

// desiredAddresses returns the addresses of ordinals [0, total). It fails
// closed (empty entry) when an ordinal is missing so callers never build a
// topology containing a bogus "":port address.
func (n nodePods) desiredAddresses(port int32) []string {
	out := make([]string, 0, n.total)
	for i := 0; i < n.total; i++ {
		p := n.byOrdinal[i]
		if !podReady(p) {
			out = append(out, "")
			continue
		}
		out = append(out, podAddress(p, port))
	}
	return out
}

// podAddress renders "ip:port" for a Pod.
func podAddress(p *corev1.Pod, port int32) string {
	return fmt.Sprintf("%s:%d", p.Status.PodIP, port)
}

// pvcName is the PVC name Kubernetes derives from a volumeClaimTemplate
// named "data" for pod "<sts>-<ordinal>".
func pvcName(stsName string, ordinal int) string {
	return fmt.Sprintf("data-%s-%d", stsName, ordinal)
}

// pvcOrdinal extracts N from "data-<sts>-N".
func pvcOrdinal(name, stsName string) (int, bool) {
	prefix := fmt.Sprintf("data-%s-", stsName)
	if !strings.HasPrefix(name, prefix) {
		return 0, false
	}
	ord, err := strconv.Atoi(strings.TrimPrefix(name, prefix))
	if err != nil || ord < 0 {
		return 0, false
	}
	return ord, true
}
