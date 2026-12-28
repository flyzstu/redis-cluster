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
	"sync"
	"testing"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"
	"sigs.k8s.io/controller-runtime/pkg/client/interceptor"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
)

// testClusterName is the CR name used by the pure helper tests.
const testClusterName = "demo"

func TestBackoffFor(t *testing.T) {
	cases := []struct {
		failures int
		want     time.Duration
	}{
		{0, 30 * time.Second},
		{1, 30 * time.Second},
		{2, 60 * time.Second},
		{3, 120 * time.Second},
		{4, 240 * time.Second},
		{5, 300 * time.Second},  // capped
		{99, 300 * time.Second}, // stays capped
	}
	for _, tc := range cases {
		if got := backoffFor(tc.failures); got != tc.want {
			t.Errorf("backoffFor(%d) = %v, want %v", tc.failures, got, tc.want)
		}
	}
}

func TestPodOrdinal(t *testing.T) {
	cases := []struct {
		name   string
		prefix string
		want   int
		ok     bool
	}{
		{"demo-0", testClusterName, 0, true},
		{"demo-12", testClusterName, 12, true},
		{"demo-2-extra", testClusterName, 0, false},
		{testClusterName, testClusterName, 0, false},
		{"other-0", testClusterName, 0, false},
		{"demo-", testClusterName, 0, false},
		{"demo--1", testClusterName, 0, false},
		{"demo-abc", testClusterName, 0, false},
	}
	for _, tc := range cases {
		got, ok := podOrdinal(tc.name, tc.prefix)
		if ok != tc.ok || (ok && got != tc.want) {
			t.Errorf("podOrdinal(%q,%q) = (%d,%v), want (%d,%v)", tc.name, tc.prefix, got, ok, tc.want, tc.ok)
		}
	}
}

func TestPVCOrdinalAndName(t *testing.T) {
	if got := pvcName(testClusterName, 3); got != "data-demo-3" {
		t.Errorf("pvcName = %q", got)
	}
	if ord, ok := pvcOrdinal("data-demo-3", testClusterName); !ok || ord != 3 {
		t.Errorf("pvcOrdinal = (%d,%v), want (3,true)", ord, ok)
	}
	if _, ok := pvcOrdinal("data-other-3", testClusterName); ok {
		t.Error("pvcOrdinal must reject a foreign cluster's PVC")
	}
	// A cluster named "demo-2" must not capture "data-demo-2-0".
	if ord, ok := pvcOrdinal("data-demo-2-0", "demo-2"); !ok || ord != 0 {
		t.Errorf("pvcOrdinal with numeric cluster name = (%d,%v), want (0,true)", ord, ok)
	}
}

func TestPodReady(t *testing.T) {
	ready := func(phase corev1.PodPhase, ip string, cond corev1.ConditionStatus) *corev1.Pod {
		p := &corev1.Pod{Status: corev1.PodStatus{Phase: phase, PodIP: ip}}
		if cond != "" {
			p.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: cond}}
		}
		return p
	}
	cases := []struct {
		name string
		pod  *corev1.Pod
		want bool
	}{
		{"nil", nil, false},
		{"running+ready", ready(corev1.PodRunning, "10.0.0.1", corev1.ConditionTrue), true},
		{"no ip", ready(corev1.PodRunning, "", corev1.ConditionTrue), false},
		{"not ready", ready(corev1.PodRunning, "10.0.0.1", corev1.ConditionFalse), false},
		{"pending", ready(corev1.PodPending, "10.0.0.1", corev1.ConditionTrue), false},
		{"no condition", ready(corev1.PodRunning, "10.0.0.1", ""), false},
	}
	for _, tc := range cases {
		if got := podReady(tc.pod); got != tc.want {
			t.Errorf("%s: podReady = %v, want %v", tc.name, got, tc.want)
		}
	}
}

func TestNodePodsReadiness(t *testing.T) {
	mk := func(name, ip string) corev1.Pod {
		return corev1.Pod{
			ObjectMeta: metav1.ObjectMeta{Name: name},
			Status: corev1.PodStatus{
				Phase: corev1.PodRunning,
				PodIP: ip,
				Conditions: []corev1.PodCondition{
					{Type: corev1.PodReady, Status: corev1.ConditionTrue},
				},
			},
		}
	}

	// Desired 3, only 2 ready, plus a surplus Pod that must be ignored.
	pods := []corev1.Pod{mk("demo-0", "10.0.0.1"), mk("demo-1", "10.0.0.2"), mk("demo-9", "10.0.0.9")}
	np := listNodePods(pods, testClusterName, 3)
	if np.desiredReady() {
		t.Error("desiredReady must be false when an ordinal is missing")
	}
	if got := np.readyCount(); got != 2 {
		t.Errorf("readyCount = %d, want 2", got)
	}
	addrs := np.desiredAddresses(6379)
	if len(addrs) != 3 || addrs[0] != "10.0.0.1:6379" || addrs[1] != "10.0.0.2:6379" || addrs[2] != "" {
		t.Errorf("desiredAddresses = %v", addrs)
	}
	// Surplus pods still participate in probing (they may hold slots).
	if got := len(np.probeTargets(6379)); got != 3 {
		t.Errorf("probeTargets = %d entries, want 3", got)
	}
}

func TestPhaseForAction(t *testing.T) {
	cases := map[redis.ActionKind]cachev1alpha1.ClusterPhase{
		redis.ActionBootstrap:   cachev1alpha1.PhaseCreating,
		redis.ActionAddNodes:    cachev1alpha1.PhaseScaling,
		redis.ActionRemoveNodes: cachev1alpha1.PhaseScaling,
		redis.ActionRotate:      cachev1alpha1.PhaseScaling,
		redis.ActionFix:         cachev1alpha1.PhaseReconciling,
		redis.ActionRebalance:   cachev1alpha1.PhaseReconciling,
	}
	for kind, want := range cases {
		if got := phaseForAction(kind); got != want {
			t.Errorf("phaseForAction(%s) = %s, want %s", kind, got, want)
		}
	}
}

func TestOperationTracker(t *testing.T) {
	tr := newOperationTracker()
	key := "default/demo"
	hash := "abc123"

	if got := tr.Attempt(key, hash); got != 0 {
		t.Errorf("initial attempt = %d, want 0", got)
	}
	if got := tr.Bump(key, hash); got != 0 {
		t.Errorf("first Bump = %d, want 0", got)
	}
	if got := tr.Attempt(key, hash); got != 1 {
		t.Errorf("attempt after bump = %d, want 1", got)
	}
	tr.Bump(key, hash)
	if got := tr.Attempt(key, hash); got != 2 {
		t.Errorf("attempt after two bumps = %d, want 2", got)
	}

	// Attempts are scoped per cluster.
	if got := tr.Attempt("default/other", hash); got != 0 {
		t.Errorf("foreign cluster attempt = %d, want 0", got)
	}

	if got := tr.Failure(key); got != 1 {
		t.Errorf("failure 1 = %d", got)
	}
	if got := tr.Failure(key); got != 2 {
		t.Errorf("failure 2 = %d", got)
	}
	tr.Success(key)
	if got := tr.Failures(key); got != 0 {
		t.Errorf("failures after success = %d, want 0", got)
	}

	tr.Reset(key)
	if got := tr.Attempt(key, hash); got != 0 {
		t.Errorf("attempt after reset = %d, want 0", got)
	}

	tr.Failure(key)
	tr.Forget(key)
	if got := tr.Failures(key); got != 0 {
		t.Errorf("failures after forget = %d, want 0", got)
	}
}

func TestStatusWriterDedupesNoOpWrites(t *testing.T) {
	// statusEqual drives the "skip the API call" optimisation.
	base := cachev1alpha1.RedisClusterStatus{
		Phase:        cachev1alpha1.PhaseReady,
		ClusterState: "ok",
		KnownNodes:   6,
		Endpoints:    []string{"10.0.0.1:6379"},
		Conditions: []metav1.Condition{{
			Type:   cachev1alpha1.ConditionReady,
			Status: metav1.ConditionTrue,
			Reason: reasonClusterFormed,
		}},
	}
	same := base
	if !statusEqual(base, same) {
		t.Error("identical status must compare equal")
	}

	changed := base
	changed.Phase = cachev1alpha1.PhaseDegraded
	if statusEqual(base, changed) {
		t.Error("phase change must be detected")
	}

	changedCond := base
	changedCond.Conditions = []metav1.Condition{{
		Type:   cachev1alpha1.ConditionReady,
		Status: metav1.ConditionFalse,
		Reason: reasonClusterFormed,
	}}
	if statusEqual(base, changedCond) {
		t.Error("condition status change must be detected")
	}

	changedEP := base
	changedEP.Endpoints = []string{"10.0.0.2:6379"}
	if statusEqual(base, changedEP) {
		t.Error("endpoint change must be detected")
	}
}

func TestAllowEventRateLimit(t *testing.T) {
	w := newStatusWriter(nil, nil)
	if !w.allowEvent("default/demo", "Boom") {
		t.Fatal("first event must be allowed")
	}
	if w.allowEvent("default/demo", "Boom") {
		t.Error("second identical event must be rate-limited")
	}
	if !w.allowEvent("default/demo", "Other") {
		t.Error("a different reason must not be rate-limited")
	}
	if !w.allowEvent("default/other", "Boom") {
		t.Error("a different cluster must not be rate-limited")
	}
}

func TestSetConditionsPreservesLastTransition(t *testing.T) {
	status := &cachev1alpha1.RedisClusterStatus{}
	old := metav1.NewTime(time.Now().Add(-time.Hour))
	status.Conditions = []metav1.Condition{{
		Type:               cachev1alpha1.ConditionReady,
		Status:             metav1.ConditionFalse,
		Reason:             "PodsStarting",
		LastTransitionTime: old,
	}}

	setConditions(status, []metav1.Condition{{
		Type:   cachev1alpha1.ConditionReady,
		Status: metav1.ConditionFalse,
		Reason: "PodsStarting",
	}})

	if len(status.Conditions) != 1 {
		t.Fatalf("conditions = %d, want 1", len(status.Conditions))
	}
	if !status.Conditions[0].LastTransitionTime.Equal(&old) {
		t.Error("an unchanged condition must keep its lastTransitionTime")
	}

	setConditions(status, []metav1.Condition{{
		Type:   cachev1alpha1.ConditionReady,
		Status: metav1.ConditionTrue,
		Reason: reasonClusterFormed,
	}})
	if status.Conditions[0].LastTransitionTime.Equal(&old) {
		t.Error("a status flip must refresh lastTransitionTime")
	}
}

func TestJobAuthEnv(t *testing.T) {
	if got := jobAuthEnv("", ""); got != nil {
		t.Errorf("no auth must produce no env, got %v", got)
	}

	env := jobAuthEnv("redis-auth", "")
	if len(env) != 1 || env[0].Name != "REDISCLI_AUTH" {
		t.Fatalf("env = %v", env)
	}
	ref := env[0].ValueFrom.SecretKeyRef
	if ref == nil || ref.Name != "redis-auth" || ref.Key != "password" {
		t.Errorf("default key must be password, got %+v", ref)
	}
	if env[0].Value != "" {
		t.Error("password must come from the Secret, never a literal Value")
	}

	env = jobAuthEnv("redis-auth", "custom")
	if env[0].ValueFrom.SecretKeyRef.Key != "custom" {
		t.Errorf("custom key not honoured: %+v", env[0].ValueFrom)
	}
}

func TestAuthSecretProjection(t *testing.T) {
	rc := &cachev1alpha1.RedisCluster{}
	if authSecretName(rc) != "" || authSecretKeyOf(rc) != "" {
		t.Error("no auth must project to empty strings")
	}
	rc.Spec.Auth = &cachev1alpha1.AuthSpec{
		SecretRef: cachev1alpha1.SecretKeySelector{Name: "s", Key: "k"},
	}
	if authSecretName(rc) != "s" || authSecretKeyOf(rc) != "k" {
		t.Errorf("projection = %q/%q", authSecretName(rc), authSecretKeyOf(rc))
	}
}

func TestAllowEventConcurrencyAndForget(t *testing.T) {
	w := newStatusWriter(nil, nil)
	var wg sync.WaitGroup
	for i := 0; i < 16; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := 0; j < 50; j++ {
				w.allowEvent("default/demo", "Boom")
				if j%10 == 0 {
					w.forget("default/demo")
				}
			}
		}()
	}
	wg.Wait()

	w.forget("default/demo")
	if !w.allowEvent("default/demo", "Boom") {
		t.Error("allowEvent must allow again after forget")
	}
}

func TestShouldHoldScaleDown(t *testing.T) {
	cases := []struct {
		name         string
		liveReplicas int32
		want         int32
		status       cachev1alpha1.RedisClusterStatus
		hold         bool
	}{
		{
			name:         "not scaling down",
			liveReplicas: 6,
			want:         6,
			status:       cachev1alpha1.RedisClusterStatus{KnownNodes: 6, SlotsAssigned: 16384, ClusterState: "ok"},
			hold:         false,
		},
		{
			name:         "never formed cluster allows immediate shrink",
			liveReplicas: 10,
			want:         6,
			status:       cachev1alpha1.RedisClusterStatus{},
			hold:         false,
		},
		{
			name:         "formed cluster still has 10 known nodes",
			liveReplicas: 10,
			want:         6,
			status:       cachev1alpha1.RedisClusterStatus{KnownNodes: 10, SlotsAssigned: 16384, ClusterState: "ok"},
			hold:         true,
		},
		{
			name:         "formed cluster with stale zero knownNodes still holds safely",
			liveReplicas: 10,
			want:         6,
			status:       cachev1alpha1.RedisClusterStatus{KnownNodes: 0, SlotsAssigned: 16384, ClusterState: "ok"},
			hold:         true,
		},
		{
			name:         "probe confirmed cluster shrunk to desired",
			liveReplicas: 10,
			want:         6,
			status:       cachev1alpha1.RedisClusterStatus{KnownNodes: 6, SlotsAssigned: 16384, ClusterState: "ok"},
			hold:         false,
		},
	}
	for _, tc := range cases {
		if got := shouldHoldScaleDown(tc.liveReplicas, tc.want, tc.status); got != tc.hold {
			t.Errorf("%s: shouldHoldScaleDown = %v, want %v", tc.name, got, tc.hold)
		}
	}
}

func TestOperationTrackerAdvanceAndReadyAt(t *testing.T) {
	tr := newOperationTracker()
	key := "default/demo"
	hash := "fixhash"

	tr.Advance(key, hash, 3)
	if got := tr.Attempt(key, hash); got != 3 {
		t.Errorf("Attempt after Advance(3) = %d, want 3", got)
	}
	// Advance must be monotonic and never go backwards.
	tr.Advance(key, hash, 1)
	if got := tr.Attempt(key, hash); got != 3 {
		t.Errorf("Attempt after Advance(1) = %d, want 3", got)
	}

	t1 := time.Date(2026, 12, 28, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)
	tr.NoteReadyAt(key, t2)
	tr.NoteReadyAt(key, t1) // older timestamp ignored
	if got := tr.ReadyAt(key); !got.Equal(t2) {
		t.Errorf("ReadyAt = %v, want %v", got, t2)
	}
	// Reset clears attempts/failures but preserves readyAt watermark.
	tr.Reset(key)
	if got := tr.ReadyAt(key); !got.Equal(t2) {
		t.Errorf("ReadyAt must survive Reset, got %v", got)
	}
	// Forget clears everything including readyAt.
	tr.Forget(key)
	if got := tr.ReadyAt(key); !got.IsZero() {
		t.Errorf("ReadyAt must be zero after Forget, got %v", got)
	}
}

func TestIsStaleCompletedJob(t *testing.T) {
	readyAt := time.Date(2026, 12, 28, 10, 0, 5, 0, time.UTC)
	before := metav1.NewTime(readyAt.Add(-2 * time.Second))
	after := metav1.NewTime(readyAt.Add(2 * time.Second))

	if isStaleCompletedJob(&batchv1.Job{Status: batchv1.JobStatus{CompletionTime: &before}}, time.Time{}) {
		t.Error("zero NotBefore must never mark a job stale")
	}
	if !isStaleCompletedJob(&batchv1.Job{Status: batchv1.JobStatus{CompletionTime: &before}}, readyAt) {
		t.Error("job completed before NotBefore must be stale")
	}
	if isStaleCompletedJob(&batchv1.Job{Status: batchv1.JobStatus{CompletionTime: &after}}, readyAt) {
		t.Error("job completed after NotBefore must not be stale")
	}
	failedOld := &batchv1.Job{
		Status: batchv1.JobStatus{
			Failed: 1,
			Conditions: []batchv1.JobCondition{{
				Type:               batchv1.JobFailed,
				LastTransitionTime: before,
			}},
		},
	}
	if !isStaleCompletedJob(failedOld, readyAt) {
		t.Error("failed job transitioned before NotBefore must be stale")
	}
}

func TestEnsureOperationSkipsStaleCompletedJobWithinTTL(t *testing.T) {
	scheme := runtime.NewScheme()
	if err := batchv1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := cachev1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}

	readyAt := time.Date(2026, 12, 28, 10, 0, 5, 0, time.UTC)
	oldCompleted := metav1.NewTime(readyAt.Add(-5 * time.Second))

	action := redis.Action{Kind: redis.ActionFix, Reason: "slot coverage incomplete"}
	req := redis.OperationRequest{
		Action:    action,
		Seed:      "10.0.0.2:6379",
		Attempt:   0,
		NotBefore: readyAt,
		Owner:     redis.OwnerRef{Name: testClusterName, Namespace: "default", UID: "uid-1"},
		Image:     "redis:7.2.4",
	}
	staleName := redis.OperationName(testClusterName, req)
	staleJob := &batchv1.Job{
		ObjectMeta: metav1.ObjectMeta{
			Name:      staleName,
			Namespace: "default",
		},
		Status: batchv1.JobStatus{
			Succeeded:      1,
			CompletionTime: &oldCompleted,
		},
	}

	// controller-runtime's fake client does not emulate SSA create-if-missing
	// by default; intercept client.Apply to match real apiserver semantics.
	ssaCreate := interceptor.Funcs{
		Patch: func(ctx context.Context, c client.WithWatch, obj client.Object, patch client.Patch, opts ...client.PatchOption) error {
			if patch == client.Apply {
				err := c.Get(ctx, client.ObjectKeyFromObject(obj), obj.DeepCopyObject().(client.Object))
				if apierrors.IsNotFound(err) {
					return c.Create(ctx, obj)
				}
			}
			return c.Patch(ctx, obj, patch, opts...)
		},
	}

	c := fake.NewClientBuilder().
		WithScheme(scheme).
		WithObjects(staleJob).
		WithInterceptorFuncs(ssaCreate).
		Build()
	exec := NewJobExecutor(c, nil, scheme)

	outcome, err := exec.EnsureOperation(context.Background(), req)
	if err != nil {
		t.Fatalf("EnsureOperation: %v", err)
	}
	if outcome.State != redis.OperationRunning {
		t.Errorf("State = %v, want OperationRunning (must skip stale a0 and create a1)", outcome.State)
	}
	if outcome.Attempt != 1 {
		t.Errorf("Attempt = %d, want 1", outcome.Attempt)
	}
	if outcome.JobName == staleName {
		t.Errorf("JobName = %q, must not reuse stale job %q", outcome.JobName, staleName)
	}

	// Stale job a0 must remain intact for audit logs, while a1 now exists.
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: staleName}, &batchv1.Job{}); err != nil {
		t.Errorf("stale job %q should be preserved for audit: %v", staleName, err)
	}
	if err := c.Get(context.Background(), client.ObjectKey{Namespace: "default", Name: outcome.JobName}, &batchv1.Job{}); err != nil {
		t.Errorf("new job %q was not created: %v", outcome.JobName, err)
	}

	// Second call with same NotBefore must idempotently observe a1 running.
	outcome2, err := exec.EnsureOperation(context.Background(), req)
	if err != nil {
		t.Fatalf("second EnsureOperation: %v", err)
	}
	if outcome2.State != redis.OperationRunning || outcome2.JobName != outcome.JobName || outcome2.Attempt != 1 {
		t.Errorf("second call = %+v, want running %q attempt 1", outcome2, outcome.JobName)
	}
}
