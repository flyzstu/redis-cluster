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
	"strings"
	"sync"
	"time"

	"github.com/go-logr/logr"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/tools/record"
	"sigs.k8s.io/controller-runtime/pkg/client"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
)

// conditionReason constants keep Event/condition text consistent.
const (
	reasonPodsStarting     = "PodsStarting"
	reasonReconciling      = "Reconciling"
	reasonClusterFormed    = "ClusterFormed"
	reasonClusterReadyMsg  = "redis cluster is formed and matches the desired topology"
	reasonProbeFailed      = "ProbeFailed"
	reasonOperationFailed  = "OperationFailed"
	reasonOperationRunning = "OperationRunning"
	reasonConflict         = "StatusConflict"
	reasonCleanupComplete  = "CleanupComplete"
	reasonPVCRetained      = "PersistentVolumesRetained"
)

// statusWriter serialises Status subresource writes.
//
// Every reconcile that writes status first fetches the latest object so the
// resourceVersion is fresh, then patches only the status subresource. The
// spec is never touched in the same request, which is what keeps status
// writes conflict-free while spec edits (SSA) happen elsewhere.
type statusWriter struct {
	client   client.Client
	recorder record.EventRecorder
	// mu 保护 lastDegradedAt，确保多并发 Reconcile 时无并发读写 panic。
	mu sync.Mutex
	// lastDegradedAt rate-limits Warning events so a permanently broken
	// cluster does not flood the event stream.
	lastDegradedAt map[string]time.Time
}

func newStatusWriter(c client.Client, recorder record.EventRecorder) *statusWriter {
	return &statusWriter{client: c, recorder: recorder, lastDegradedAt: map[string]time.Time{}}
}

// mutate fetches the newest copy of the CR, applies fn to its status and
// writes the status subresource. It returns the object it wrote so callers
// can keep logging accurate values.
//
// A stale resourceVersion (409 Conflict) is retried once with a refetch; a
// second conflict is surfaced so the controller requeues with backoff.
func (w *statusWriter) mutate(ctx context.Context, req clusterRequest, fn func(*cachev1alpha1.RedisClusterStatus)) (*cachev1alpha1.RedisCluster, error) {
	var lastErr error
	for attempt := 0; attempt < 2; attempt++ {
		rc := &cachev1alpha1.RedisCluster{}
		if err := w.client.Get(ctx, req.key, rc); err != nil {
			return nil, err
		}
		before := rc.Status
		fn(&rc.Status)
		// observedGeneration is stamped on every status write so kubectl
		// users can tell which spec generation was last acted upon.
		rc.Status.ObservedGeneration = rc.Generation
		if statusEqual(before, rc.Status) {
			return rc, nil
		}
		rc.Status.LastReconcileTime = time.Now().UTC().Format(time.RFC3339)
		if err := w.client.Status().Update(ctx, rc); err != nil {
			if apierrors.IsConflict(err) {
				lastErr = err
				continue
			}
			return nil, err
		}
		return rc, nil
	}
	return nil, lastErr
}

// statusEqual compares the fields the operator manages. Conditions are
// compared by type/status/reason so a no-op reconcile writes nothing.
func statusEqual(a, b cachev1alpha1.RedisClusterStatus) bool {
	if a.Phase != b.Phase ||
		a.ObservedGeneration != b.ObservedGeneration ||
		a.ClusterState != b.ClusterState ||
		a.ClusterID != b.ClusterID ||
		a.KnownNodes != b.KnownNodes ||
		a.Masters != b.Masters ||
		a.Replicas != b.Replicas ||
		a.SlotsAssigned != b.SlotsAssigned {
		return false
	}
	if len(a.Endpoints) != len(b.Endpoints) {
		return false
	}
	for i := range a.Endpoints {
		if a.Endpoints[i] != b.Endpoints[i] {
			return false
		}
	}
	if len(a.Conditions) != len(b.Conditions) {
		return false
	}
	for i := range a.Conditions {
		x, y := a.Conditions[i], b.Conditions[i]
		if x.Type != y.Type || x.Status != y.Status || x.Reason != y.Reason {
			return false
		}
	}
	return true
}

// setConditions replaces conditions in place. Callers pass the desired
// values; unchanged conditions keep their lastTransitionTime.
func setConditions(status *cachev1alpha1.RedisClusterStatus, conditions []metav1.Condition) {
	for _, c := range conditions {
		meta.SetStatusCondition(&status.Conditions, c)
	}
}

// applyProbeStatus records what the probe Job reported.
func applyProbeStatus(status *cachev1alpha1.RedisClusterStatus, info redis.ClusterInfo, live []redis.Node) {
	status.ClusterState = info.State
	status.ClusterID = info.ClusterID
	status.KnownNodes = int32(len(live))
	if status.KnownNodes == 0 {
		status.KnownNodes = int32(info.KnownNodes)
	}
	status.Masters = int32(len(redis.Masters(live)))
	status.Replicas = int32(len(redis.Replicas(live)))
	status.SlotsAssigned = int32(info.SlotsAssigned)
	if status.SlotsAssigned == 0 {
		var total int32
		for _, n := range live {
			total += n.SlotCount()
		}
		status.SlotsAssigned = total
	}
	endpoints := make([]string, 0, len(live))
	for _, n := range live {
		endpoints = append(endpoints, n.Address())
	}
	status.Endpoints = endpoints
}

// markReady flips the CR to Ready with all four conditions consistent.
func (w *statusWriter) markReady(ctx context.Context, req clusterRequest, rc *cachev1alpha1.RedisCluster, info redis.ClusterInfo, live []redis.Node, log logr.Logger) (*cachev1alpha1.RedisCluster, error) {
	// wasReady is read from the FRESH object inside mutate, so the
	// ClusterReady event fires only on an actual transition — never on
	// every steady-state re-probe (the caller's copy may be stale).
	wasReady := false
	out, err := w.mutate(ctx, req, func(s *cachev1alpha1.RedisClusterStatus) {
		wasReady = s.Phase == cachev1alpha1.PhaseReady
		applyProbeStatus(s, info, live)
		s.Phase = cachev1alpha1.PhaseReady
		setConditions(s, []metav1.Condition{
			{
				Type:               cachev1alpha1.ConditionClusterFormed,
				Status:             metav1.ConditionTrue,
				Reason:             reasonClusterFormed,
				Message:            reasonClusterReadyMsg,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionReady,
				Status:             metav1.ConditionTrue,
				Reason:             reasonClusterFormed,
				Message:            reasonClusterReadyMsg,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionProgressing,
				Status:             metav1.ConditionFalse,
				Reason:             reasonClusterFormed,
				Message:            "no changes in progress",
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionDegraded,
				Status:             metav1.ConditionFalse,
				Reason:             reasonClusterFormed,
				Message:            "no failures reported",
				ObservedGeneration: rc.Generation,
			},
		})
	})
	if err != nil {
		return nil, err
	}
	if !wasReady {
		w.record(rc, corev1.EventTypeNormal, reasonClusterFormed,
			"redis cluster is ready: state=%s known-nodes=%d masters=%d slots=%d",
			info.State, len(live), len(redis.Masters(live)), info.SlotsAssigned)
		log.Info("cluster is ready", "clusterState", info.State, "knownNodes", len(live))
	}
	return out, nil
}

// markProgressing records an in-flight phase (Pending/Creating/Scaling/...)
// with the Ready/ClusterFormed conditions kept False.
func (w *statusWriter) markProgressing(ctx context.Context, req clusterRequest, rc *cachev1alpha1.RedisCluster, phase cachev1alpha1.ClusterPhase, reason, message string) (*cachev1alpha1.RedisCluster, error) {
	return w.mutate(ctx, req, func(s *cachev1alpha1.RedisClusterStatus) {
		s.Phase = phase
		setConditions(s, []metav1.Condition{
			{
				Type:               cachev1alpha1.ConditionReady,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionProgressing,
				Status:             metav1.ConditionTrue,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionClusterFormed,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
		})
	})
}

// markExecuting records fresh probe results together with the phase of the
// action being dispatched to an operation Job, so status never lags behind
// the cluster view the plan was computed from.
func (w *statusWriter) markExecuting(ctx context.Context, req clusterRequest, rc *cachev1alpha1.RedisCluster, info redis.ClusterInfo, live []redis.Node, formed bool, phase cachev1alpha1.ClusterPhase, reason, message string) (*cachev1alpha1.RedisCluster, error) {
	return w.mutate(ctx, req, func(s *cachev1alpha1.RedisClusterStatus) {
		applyProbeStatus(s, info, live)
		s.Phase = phase
		formedStatus := metav1.ConditionFalse
		formedReason := "NotFormed"
		formedMsg := fmt.Sprintf("cluster_state=%s known_nodes=%d slots=%d", info.State, info.KnownNodes, info.SlotsAssigned)
		if formed {
			formedStatus = metav1.ConditionTrue
			formedReason = reasonClusterFormed
			formedMsg = reasonClusterReadyMsg
		}
		setConditions(s, []metav1.Condition{
			{
				Type:               cachev1alpha1.ConditionReady,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionProgressing,
				Status:             metav1.ConditionTrue,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionClusterFormed,
				Status:             formedStatus,
				Reason:             formedReason,
				Message:            formedMsg,
				ObservedGeneration: rc.Generation,
			},
		})
	})
}

// markDegraded records a failure and emits a (rate-limited) Warning event.
func (w *statusWriter) markDegraded(ctx context.Context, req clusterRequest, rc *cachev1alpha1.RedisCluster, reason string, err error, log logr.Logger) error {
	message := err.Error()
	_, writeErr := w.mutate(ctx, req, func(s *cachev1alpha1.RedisClusterStatus) {
		s.Phase = cachev1alpha1.PhaseDegraded
		setConditions(s, []metav1.Condition{
			{
				Type:               cachev1alpha1.ConditionDegraded,
				Status:             metav1.ConditionTrue,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionReady,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
			{
				Type:               cachev1alpha1.ConditionProgressing,
				Status:             metav1.ConditionFalse,
				Reason:             reason,
				Message:            message,
				ObservedGeneration: rc.Generation,
			},
		})
	})
	if writeErr != nil {
		log.Error(writeErr, "failed to record degraded status")
	}
	if w.allowEvent(req.clusterKey(), reason) {
		w.record(rc, corev1.EventTypeWarning, reason, "%s", message)
	}
	return writeErr
}

// allowEvent rate-limits Warning events to once per reason per minute.
func (w *statusWriter) allowEvent(clusterKey, reason string) bool {
	key := clusterKey + "|" + reason
	now := time.Now()
	w.mu.Lock()
	defer w.mu.Unlock()
	if last, ok := w.lastDegradedAt[key]; ok && now.Sub(last) < time.Minute {
		return false
	}
	w.lastDegradedAt[key] = now
	return true
}

// forget clears rate-limit entries for a deleted cluster to avoid unbounded
// map growth over long-lived operator runs.
func (w *statusWriter) forget(clusterKey string) {
	prefix := clusterKey + "|"
	w.mu.Lock()
	defer w.mu.Unlock()
	for k := range w.lastDegradedAt {
		if strings.HasPrefix(k, prefix) {
			delete(w.lastDegradedAt, k)
		}
	}
}

// record emits an event when a recorder is configured (tests may pass nil).
func (w *statusWriter) record(rc *cachev1alpha1.RedisCluster, eventType, reason, message string, args ...any) {
	if w.recorder == nil {
		return
	}
	w.recorder.Eventf(rc, eventType, reason, message, args...)
}
