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

// 本文件是 RedisCluster 控制器的主循环（Reconcile）实现，整个 operator 的入口逻辑。
//
// 核心思路：期望态 vs 实际态的收敛循环——
//   渲染 K8s 对象（SSA）→ 等 Pod Ready → 探测真实集群（probe Job）
//   → ComputePlan 算差量 → 派发第一个操作（operation Job）→ 回写 Status。
// 所有 Redis 集群变更都在短生命周期 Job 中执行，绝不在 Reconcile 内联执行。

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"sync"
	"time"

	"github.com/go-logr/logr"
	appsv1 "k8s.io/api/apps/v1"
	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	networkingv1 "k8s.io/api/networking/v1"
	policyv1 "k8s.io/api/policy/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/record"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/event"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	logf "sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
	"github.com/flyzstu/redis-cluster/internal/redis/render"
)

// 本控制器私有的 condition/event reason 常量（不与 statusWriter 共享）。
const (
	reasonProbing           = "Probing"                // 正在等待 probe Job 出结果
	reasonReconcileFailed   = "ReconcileFailed"        // 通用 reconcile 失败
	reasonCleanupFailed     = "CleanupFailed"          // finalizer 清理失败
	reasonPodStartupFailed  = "PodStartupFailed"       // Pod 启动失败（拉镜像失败/崩溃循环）
	reasonPhaseChange       = "PhaseChange"            // phase 发生切换（Normal 事件）
	reasonStorageExpandFail = "StorageExpansionFailed" // PVC 扩容失败（不阻塞收敛）
	reasonAuthSecretInvalid = "AuthSecretInvalid"      // 密码 Secret 缺失或值为空
)

// clusterRequest 在 controller-runtime 请求之上附带 trackers 和
// statusWriter 使用的字符串键。
type clusterRequest struct {
	key types.NamespacedName
}

// clusterKey 返回该请求对应的内存 tracker 键。
func (c clusterRequest) clusterKey() string {
	return clusterKey(c.key.Namespace, c.key.Name)
}

// clusterKey 构造稳定的 "<namespace>/<name>" 标识，用作内存 tracker 的键。
func clusterKey(namespace, name string) string {
	return namespace + "/" + name
}

// RedisClusterReconciler 是 RedisCluster 对象的调谐器（Reconciler）。
type RedisClusterReconciler struct {
	client.Client                      // K8s API 客户端（读写 CR 及归属对象）
	Scheme        *runtime.Scheme      // 类型注册表（SSA/ownerReference 需要）
	Recorder      record.EventRecorder // K8s 事件记录器
	Executor      redis.Executor       // 集群探测/操作执行器（生产为 Job 实现，测试为 fake）

	initMu  sync.Mutex        // 保护下面两个组件的懒初始化
	status  *statusWriter     // status 子资源写入器（独立于 spec 写）
	tracker *operationTracker // 内存中的失败计数/操作尝试次数跟踪器
}

// +kubebuilder:rbac:groups=cache.example.com,resources=redisclusters,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=cache.example.com,resources=redisclusters/status,verbs=get;update;patch
// +kubebuilder:rbac:groups=cache.example.com,resources=redisclusters/finalizers,verbs=update
// +kubebuilder:rbac:groups=apps,resources=statefulsets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=services;configmaps;pods;persistentvolumeclaims,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=pods/log,verbs=get
// +kubebuilder:rbac:groups=policy,resources=poddisruptionbudgets,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=networking.k8s.io,resources=networkpolicies,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=batch,resources=jobs,verbs=get;list;watch;create;update;patch;delete
// +kubebuilder:rbac:groups=core,resources=events,verbs=create;patch
// +kubebuilder:rbac:groups=core,resources=secrets,verbs=get;list;watch

// Reconcile 驱动一个 RedisCluster 向其期望拓扑收敛。
//
// 流程（状态机详见 docs/design.md）：
//  1. 获取 CR；正在删除的对象走 finalize() 清理逻辑；
//  2. 确保清理 finalizer 存在；
//  3. 渲染所有归属对象，并用 Server-Side Apply 应用；
//  4. 只要还有期望 Pod 未 Ready：置 phase 为 Pending/Creating，10s 后
//     requeue，期间绝不触碰 Redis 集群；
//  5. 先等待进行中的 operation Job 结束，再通过短生命周期 Job 探测集群，
//     计算收敛计划（ComputePlan），并把计划的第一个动作派发给另一个 Job；
//  6. 写 Status（始终走独立的 status 子资源，与 spec 变更分离）。
//
// Reconcile 永不返回非 nil error：所有失败都转化为 phase Degraded、
// 一条 Warning 事件和指数退避 requeue（30s..5m）。
func (r *RedisClusterReconciler) Reconcile(ctx context.Context, req ctrl.Request) (ctrl.Result, error) {
	r.ensureInitialized()

	// controller-runtime 已经在 context logger 上打了 reconcileID
	// （pkg/internal/controller），这里只补充资源标识——再加一个
	// reconcileID 会让同一次调谐出现两个互相冲突的值。
	log := logf.FromContext(ctx).WithValues(
		"rediscluster", req.Name,
		"namespace", req.Namespace,
	)
	ctx = logf.IntoContext(ctx, log)
	creq := clusterRequest{key: req.NamespacedName}
	ck := creq.clusterKey()

	// 获取 CR。对象已不存在（删除完成）则忘掉 tracker 直接结束；
	// 其他读取错误走失败计数 + 退避。
	rc := &cachev1alpha1.RedisCluster{}
	if err := r.Get(ctx, req.NamespacedName, rc); err != nil {
		if apierrors.IsNotFound(err) {
			r.tracker.Forget(ck)
			r.status.forget(ck)
			return ctrl.Result{}, nil
		}
		n := r.tracker.Failure(ck)
		delay := backoffFor(n)
		log.Error(err, "get RedisCluster", "attempt", n, "retryAfter", delay)
		return ctrl.Result{RequeueAfter: delay}, nil
	}

	// 删除中：优先执行 finalizer 清理逻辑，其他一切靠后。
	if !rc.DeletionTimestamp.IsZero() {
		done, err := r.finalize(ctx, rc, log)
		if err != nil {
			return r.fail(ctx, creq, rc, reasonCleanupFailed, err), nil
		}
		if !done {
			return ctrl.Result{RequeueAfter: requeueCleanup}, nil
		}
		return ctrl.Result{}, nil
	}

	// 执行器未装配属于配置错误，直接 Degraded。
	if r.Executor == nil {
		return r.fail(ctx, creq, rc, reasonReconcileFailed,
			fmt.Errorf("cluster executor is not configured")), nil
	}

	// 确保 finalizer 存在（删除时才有机会做清理）。写冲突单独快速重试。
	if err := r.ensureFinalizer(ctx, rc, log); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: requeueConflict}, nil
		}
		return r.fail(ctx, creq, rc, reasonReconcileFailed, err), nil
	}

	return r.reconcileCluster(ctx, creq, rc)
}

// reconcileCluster 实现正常收敛路径；它返回的每个错误都已经被
// 转换成 Degraded + 退避的结果（即调用方拿到的 error 恒为 nil）。
func (r *RedisClusterReconciler) reconcileCluster(ctx context.Context, creq clusterRequest, rc *cachev1alpha1.RedisCluster) (ctrl.Result, error) {
	log := logf.FromContext(ctx)
	ck := creq.clusterKey()
	prevPhase := rc.Status.Phase
	r.syncReadyWatermark(ck, rc)
	total := int(rc.Spec.TotalNodes())

	// --- 0. 认证预检：渲染任何对象之前，密码 Secret 必须存在且值非空。
	// 在这里失败（而不是让 Pod 以 CreateContainerConfigError 死掉）能
	// 立刻给用户一个可操作的 Degraded condition。
	if err := r.ensureAuthSecret(ctx, rc); err != nil {
		return r.fail(ctx, creq, rc, reasonAuthSecretInvalid, err), nil
	}

	// --- 1. 用 Server-Side Apply 渲染并应用所有归属对象 ---------------
	if err := r.renderOwned(ctx, rc, log); err != nil {
		return r.fail(ctx, creq, rc, reasonReconcileFailed, err), nil
	}

	// --- 2. Ready 门禁：所有 Pod Ready 之前绝不初始化集群 -------------
	pods := &corev1.PodList{}
	if err := r.List(ctx, pods,
		client.InNamespace(rc.Namespace),
		client.MatchingLabels(rc.SelectorLabels())); err != nil {
		return r.fail(ctx, creq, rc, reasonReconcileFailed,
			fmt.Errorf("list node pods: %w", err)), nil
	}
	np := listNodePods(pods.Items, rc.Name, total)
	if !np.desiredReady() {
		// 有 Pod 处于 ImagePullBackOff/CrashLoopBackOff 等启动失败状态：
		// 立即上报 Degraded，而不是无限等待。
		if msg := np.startupProblem(); msg != "" {
			return r.fail(ctx, creq, rc, reasonPodStartupFailed, fmt.Errorf("%s", msg)), nil
		}
		// 一个都没 Ready 是 Pending；已有部分 Ready 是 Creating。
		phase := cachev1alpha1.PhasePending
		if np.readyCount() > 0 {
			phase = cachev1alpha1.PhaseCreating
		}
		if _, err := r.status.markProgressing(ctx, creq, rc, phase, reasonPodsStarting,
			"waiting for all node Pods to be Ready"); err != nil {
			return r.statusFail(ctx, creq, rc, err), nil
		}
		r.notePhase(rc, prevPhase, phase)
		log.Info("waiting for Pods", "ready", np.readyCount(), "desired", total)
		return ctrl.Result{RequeueAfter: requeuePodsStarting}, nil
	}

	// --- 3. 绝不与进行中的 operation Job 竞争 -------------------------
	// 有变更 Job 在跑就只等待，避免探测/规划读到半收敛状态。
	if name, active, err := r.Executor.ActiveOperation(ctx, ownerRefOf(rc)); err != nil {
		return r.fail(ctx, creq, rc, reasonOperationFailed,
			fmt.Errorf("check active operations: %w", err)), nil
	} else if active {
		if _, err := r.status.markProgressing(ctx, creq, rc, cachev1alpha1.PhaseScaling,
			reasonOperationRunning, "waiting for job "+name); err != nil {
			return r.statusFail(ctx, creq, rc, err), nil
		}
		r.notePhase(rc, prevPhase, cachev1alpha1.PhaseScaling)
		log.Info("operation in flight; waiting", "job", name)
		return ctrl.Result{RequeueAfter: requeueOperation}, nil
	}

	// --- 4. 通过短生命周期 Job 探测真实集群 ---------------------------
	// probe Job 对每个 Pod 执行 CLUSTER INFO / CLUSTER NODES，从日志解析。
	outcome, err := r.Executor.Probe(ctx, redis.ProbeRequest{
		Targets:        np.probeTargets(rc.Spec.Port),
		Labels:         rc.CommonLabels(),
		Owner:          ownerRefOf(rc),
		Image:          rc.Spec.Image,
		PullPolicy:     string(rc.Spec.ImagePullPolicy),
		AuthSecretName: authSecretName(rc),
		AuthSecretKey:  authSecretKeyOf(rc),
	})
	if err != nil {
		return r.fail(ctx, creq, rc, reasonProbeFailed,
			fmt.Errorf("probe cluster: %w", err)), nil
	}
	switch outcome.State {
	case redis.ProbeRunning:
		// Ready 集群的周期性稳态复探还在跑时，不要扰动它的 conditions。
		if phase := rc.Status.Phase; phase != cachev1alpha1.PhaseReady {
			if phase == "" || phase == cachev1alpha1.PhasePending {
				phase = cachev1alpha1.PhaseCreating
			}
			if _, err := r.status.markProgressing(ctx, creq, rc, phase, reasonProbing,
				"waiting for the probe Job to finish"); err != nil {
				return r.statusFail(ctx, creq, rc, err), nil
			}
		}
		return ctrl.Result{RequeueAfter: requeueProbe}, nil
	case redis.ProbeFailed:
		return r.fail(ctx, creq, rc, reasonProbeFailed,
			fmt.Errorf("probe failed: %s", outcome.Message)), nil
	}

	// 取"最佳视图"及其来源地址：优先已成形（有槽位）的可达视图，避免被
	// 刚换新 PVC 的空节点视图误导（详见 ProbeResult.BestWithSource 的注释）。
	bestAddr, info, live, ok := outcome.Result.BestWithSource()
	if !ok {
		return r.fail(ctx, creq, rc, reasonProbeFailed,
			fmt.Errorf("probe returned no reachable cluster view")), nil
	}

	// --- 5. 计算收敛计划 ----------------------------------------------
	// 期望拓扑来自 spec（主节点数 × (1+副本数)），地址是当前 Pod IP。
	desiredAddrs := np.desiredAddresses(rc.Spec.Port)
	desired := redis.BuildDesiredTopology(int(rc.Spec.Masters), int(rc.Spec.ReplicasPerMaster),
		func(i int) string { return desiredAddrs[i] })

	// 期望 vs 实际 → 有序动作列表；每轮只执行第一个，完成后重新规划。
	plan := redis.ComputePlan(info, live, desired)
	action := plan.Actions[0]
	log.Info("computed plan",
		"action", string(action.Kind), "reason", action.Reason,
		"desiredNodes", desired.TotalNodes(), "liveNodes", len(live),
		"clusterState", info.State, "slotsAssigned", info.SlotsAssigned)

	// --- 6a. 已收敛 ----------------------------------------------------
	if action.Kind == redis.ActionNone && info.State == "ok" {
		return r.markClusterReady(ctx, creq, rc, info, live, log), nil
	}
	// 节点数和槽位都匹配、但集群自报状态非 ok（例如故障切换中）：
	// 执行修复而不是宣布就绪。
	if action.Kind == redis.ActionNone {
		action = redis.Action{Kind: redis.ActionFix, Reason: "cluster_state=" + info.State}
	}

	// --- 6b. 把计划的第一个动作派发给 operation Job --------------------
	return r.dispatchOperation(ctx, creq, rc, prevPhase, bestAddr, info, live, desired, action, log), nil
}

// syncReadyWatermark 在 CR 处于 Ready 且带 LastReconcileTime 时恢复水位线：
// 即使 Operator 刚重启，也能识别上一次 Ready 之前遗留在 TTL 内的旧 Job。
func (r *RedisClusterReconciler) syncReadyWatermark(ck string, rc *cachev1alpha1.RedisCluster) {
	if rc.Status.Phase != cachev1alpha1.PhaseReady || rc.Status.LastReconcileTime == "" {
		return
	}
	if readyAt, err := time.Parse(time.RFC3339, rc.Status.LastReconcileTime); err == nil {
		r.tracker.NoteReadyAt(ck, readyAt)
	}
}

// markClusterReady 在集群完全收敛时重置 tracker、写入 Ready 状态并记录
// readyAt 水位线，随后按稳态节奏 requeue。
func (r *RedisClusterReconciler) markClusterReady(
	ctx context.Context,
	creq clusterRequest,
	rc *cachev1alpha1.RedisCluster,
	info redis.ClusterInfo,
	live []redis.Node,
	log logr.Logger,
) ctrl.Result {
	ck := creq.clusterKey()
	r.tracker.Reset(ck)
	out, err := r.status.markReady(ctx, creq, rc, info, live, log)
	if err != nil {
		return r.statusFail(ctx, creq, rc, err)
	}
	readyAt := time.Now().UTC()
	if out != nil && out.Status.LastReconcileTime != "" {
		if parsed, parseErr := time.Parse(time.RFC3339, out.Status.LastReconcileTime); parseErr == nil {
			readyAt = parsed
		}
	}
	r.tracker.NoteReadyAt(ck, readyAt)
	return ctrl.Result{RequeueAfter: requeueSteadyState}
}

// dispatchOperation 更新执行中状态并把计划动作派发给确定性 operation Job。
func (r *RedisClusterReconciler) dispatchOperation(
	ctx context.Context,
	creq clusterRequest,
	rc *cachev1alpha1.RedisCluster,
	prevPhase cachev1alpha1.ClusterPhase,
	bestAddr string,
	info redis.ClusterInfo,
	live []redis.Node,
	desired redis.DesiredTopology,
	action redis.Action,
	log logr.Logger,
) ctrl.Result {
	ck := creq.clusterKey()
	phase := phaseForAction(action.Kind)
	if _, err := r.status.markExecuting(ctx, creq, rc, info, live,
		info.Formed(desired.TotalNodes()), phase, string(action.Kind), action.Reason); err != nil {
		return r.statusFail(ctx, creq, rc, err)
	}
	r.notePhase(rc, prevPhase, phase)

	// 选健康的 seed 节点驱动 redis-cli --cluster：Bootstrap 用 pod-0，
	// 已成形集群避开待加入（如丢 PVC 重建的 pod-0）、待移除和待 reset 节点。
	seed := redis.SelectSeed(action, bestAddr, desired, live)
	if seed == "" {
		return r.fail(ctx, creq, rc, reasonReconcileFailed,
			fmt.Errorf("no reachable seed node available for action %s", action.Kind))
	}
	// 确定性 Job 名 = <cr>-<kind>-<actionHash>-a<attempt>：
	// 重复派发同一动作等于查询已有 Job，而不是重复变更（幂等）。
	hash := redis.ActionHash(action)
	outcome, err := r.Executor.EnsureOperation(ctx, redis.OperationRequest{
		Action:         action,
		Seed:           seed,
		Attempt:        r.tracker.Attempt(ck, hash),
		NotBefore:      r.tracker.ReadyAt(ck),
		Labels:         rc.CommonLabels(),
		Owner:          ownerRefOf(rc),
		Image:          rc.Spec.Image,
		PullPolicy:     string(rc.Spec.ImagePullPolicy),
		AuthSecretName: authSecretName(rc),
		AuthSecretKey:  authSecretKeyOf(rc),
	})
	if err != nil {
		return r.fail(ctx, creq, rc, reasonOperationFailed,
			fmt.Errorf("start operation %s: %w", action.Kind, err))
	}

	switch outcome.State {
	case redis.OperationRunning:
		log.Info("operation running",
			"action", string(action.Kind), "job", outcome.JobName,
			"phase", string(phase), "reason", action.Reason)
		return ctrl.Result{RequeueAfter: requeueOperation}

	case redis.OperationFailed:
		// 消耗掉本次 attempt，让重试使用全新的 Job 名（失败的 Job 不会
		// 挡住自己的替代者）；使用 Advance 兼容跳过旧 Job 后的实际编号。
		r.tracker.Advance(ck, hash, outcome.Attempt+1)
		return r.fail(ctx, creq, rc, reasonOperationFailed,
			fmt.Errorf("operation %s failed: %s", action.Kind, outcome.Message))

	case redis.OperationSucceeded:
		if r.tracker.MarkSucceeded(ck, hash) {
			// Job 成功了但计划仍要求同一动作：说明变更没有生效，
			// 升级为带退避的新尝试，而不是原地空转。
			r.tracker.Advance(ck, hash, outcome.Attempt+1)
			return r.fail(ctx, creq, rc, reasonOperationFailed,
				fmt.Errorf("operation %s finished but the plan is unchanged", action.Kind))
		}
		// 该动作首次成功：快速复探，基于新状态重新规划。
		log.Info("operation completed", "action", string(action.Kind), "job", outcome.JobName)
		return ctrl.Result{RequeueAfter: requeueProbe}
	}
	return ctrl.Result{RequeueAfter: requeueOperation}
}

// renderOwned 应用 operator 拥有的全部对象：redis.conf ConfigMap、
// headless + client 两个 Service、节点 StatefulSet、PDB 以及可选的
// NetworkPolicy。存储扩容直接作用于 PVC，因为 StatefulSet 的
// volumeClaimTemplates 是不可变的。
func (r *RedisClusterReconciler) renderOwned(ctx context.Context, rc *cachev1alpha1.RedisCluster, log logr.Logger) error {
	// 生成 redis.conf 并取内容哈希前 16 位：哈希写进 Pod annotation，
	// 配置一变即触发 StatefulSet 滚动重启。
	confBody := redis.RenderConf(render.ConfOptions(rc), rc.Spec.RedisConfig)
	sum := sha256.Sum256([]byte(confBody))
	confHash := hex.EncodeToString(sum[:])[:16]

	sts := render.StatefulSet(rc, confHash)
	liveSTS := &appsv1.StatefulSet{}
	stsKey := types.NamespacedName{Namespace: rc.Namespace, Name: rc.Name}
	err := r.Get(ctx, stsKey, liveSTS)
	stsExists := err == nil
	if err != nil && !apierrors.IsNotFound(err) {
		return fmt.Errorf("get StatefulSet: %w", err)
	}
	if stsExists {
		// volumeClaimTemplates 不可变：保留最初创建时的模板
		// （扩容走 PVC 本体，见 expandPVCs）。
		if len(liveSTS.Spec.VolumeClaimTemplates) > 0 {
			sts.Spec.VolumeClaimTemplates = liveSTS.Spec.VolumeClaimTemplates
		}
		// 缩容不能与集群移除节点竞争：只要集群已成形（或存在已知节点），
		// 在探针明确确认 KnownNodes <= want 之前都按住当前副本数。
		want := rc.Spec.TotalNodes()
		if liveSTS.Spec.Replicas != nil && shouldHoldScaleDown(*liveSTS.Spec.Replicas, want, rc.Status) {
			held := *liveSTS.Spec.Replicas
			sts.Spec.Replicas = &held
			log.Info("deferring StatefulSet scale-down until the cluster shrinks",
				"heldReplicas", held, "desiredReplicas", want)
		}
	}

	objects := []client.Object{
		render.ConfigMap(rc, confBody),
		render.HeadlessService(rc),
		render.ClientService(rc),
		sts,
		render.PDB(rc),
	}
	if rc.Spec.NetworkPolicy.Enabled {
		objects = append(objects, render.NetworkPolicy(rc))
	}
	for _, obj := range objects {
		if err := r.applyOwned(ctx, rc, obj); err != nil {
			return err
		}
	}

	// 开关关闭时：删除已存在的 NetworkPolicy（渲染列表里不再包含它）。
	if !rc.Spec.NetworkPolicy.Enabled {
		np := &networkingv1.NetworkPolicy{
			ObjectMeta: metav1.ObjectMeta{Namespace: rc.Namespace, Name: rc.Name},
		}
		if err := r.Delete(ctx, np); err != nil && !apierrors.IsNotFound(err) {
			return fmt.Errorf("delete NetworkPolicy: %w", err)
		}
	}

	if err := r.expandPVCs(ctx, rc); err != nil {
		// 存储扩容绝不能阻塞集群收敛：记一条 Warning，按当前容量继续。
		log.Error(err, "PVC expansion failed; continuing on current size")
		r.status.record(rc, corev1.EventTypeWarning, reasonStorageExpandFail, "%s", err.Error())
	}
	return nil
}

// expandPVCs 把每个节点 PVC 扩到 spec.storage.size。StatefulSet 的
// volumeClaimTemplates 不可变，所以扩容直接打在 PVC 上
// （要求 StorageClass 开启 allowVolumeExpansion）。
func (r *RedisClusterReconciler) expandPVCs(ctx context.Context, rc *cachev1alpha1.RedisCluster) error {
	want, err := resource.ParseQuantity(rc.Spec.Storage.Size)
	if err != nil {
		return fmt.Errorf("parse spec.storage.size %q: %w", rc.Spec.Storage.Size, err)
	}
	pvcs := &corev1.PersistentVolumeClaimList{}
	if err := r.List(ctx, pvcs,
		client.InNamespace(rc.Namespace),
		client.MatchingLabels(rc.SelectorLabels())); err != nil {
		return fmt.Errorf("list PVCs: %w", err)
	}
	for i := range pvcs.Items {
		pvc := &pvcs.Items[i]
		cur, ok := pvc.Spec.Resources.Requests[corev1.ResourceStorage]
		// 只扩不缩：当前容量已 >= 期望值就跳过（缩小会被 webhook 拒绝）。
		if !ok || cur.Cmp(want) >= 0 {
			continue
		}
		base := pvc.DeepCopy()
		pvc.Spec.Resources.Requests[corev1.ResourceStorage] = want
		if err := r.Patch(ctx, pvc, client.MergeFrom(base)); err != nil {
			return fmt.Errorf("expand PVC %s: %w", pvc.Name, err)
		}
		r.status.record(rc, corev1.EventTypeNormal, "StorageExpanded",
			"PVC %s: %s -> %s", pvc.Name, cur.String(), want.String())
	}
	return nil
}

// fail 记录一次失败的调谐：指数退避、phase Degraded（status + 限流
// Warning 事件），以及——最关键的——返回 nil error，让
// controller-runtime 永远不会热循环（hot-loop）。
func (r *RedisClusterReconciler) fail(ctx context.Context, creq clusterRequest, rc *cachev1alpha1.RedisCluster, reason string, cause error) ctrl.Result {
	log := logf.FromContext(ctx)
	n := r.tracker.Failure(creq.clusterKey())
	delay := backoffFor(n)
	log.Error(cause, "reconcile failed", "reason", reason, "attempt", n, "retryAfter", delay)
	if rc != nil {
		if err := r.status.markDegraded(ctx, creq, rc, reason, cause, log); err != nil {
			log.Error(err, "failed to record degraded status")
		}
	}
	return ctrl.Result{RequeueAfter: delay}
}

// shouldHoldScaleDown 判定在缩容时是否必须按住 StatefulSet 当前副本数，
// 防止 kubelet 在槽位排空和 del-node 完成之前提前杀掉仍持有数据的 Pod。
//
// 仅在两种情况下允许缩减 StatefulSet：
//  1. 集群从未成形（无槽位、无状态、无已知节点，如 Pending 时用户改小规格）；
//  2. 新鲜探测已明确确认集群已知节点数 <= 期望节点数。
func shouldHoldScaleDown(liveReplicas, want int32, status cachev1alpha1.RedisClusterStatus) bool {
	if liveReplicas <= want {
		return false
	}
	if status.KnownNodes == 0 && status.SlotsAssigned == 0 && status.ClusterState == "" {
		return false
	}
	return status.KnownNodes == 0 || status.KnownNodes > want
}

// statusFail 把 status 写入错误映射为结果：对象已消失则停止调谐，
// 其他错误走统一的失败/退避路径。
func (r *RedisClusterReconciler) statusFail(ctx context.Context, creq clusterRequest, rc *cachev1alpha1.RedisCluster, err error) ctrl.Result {
	if apierrors.IsNotFound(err) {
		r.tracker.Forget(creq.clusterKey())
		r.status.forget(creq.clusterKey())
		return ctrl.Result{}
	}
	return r.fail(ctx, creq, rc, reasonReconcileFailed, err)
}

// notePhase 仅在 phase 真正变化时发一条 Normal 事件。
func (r *RedisClusterReconciler) notePhase(rc *cachev1alpha1.RedisCluster, prev, cur cachev1alpha1.ClusterPhase) {
	if prev == "" || prev == cur {
		return
	}
	r.status.record(rc, corev1.EventTypeNormal, reasonPhaseChange,
		"phase %s -> %s", prev, cur)
}

// phaseForAction 把计划动作映射到 API 的 phase 词汇表。
func phaseForAction(kind redis.ActionKind) cachev1alpha1.ClusterPhase {
	switch kind {
	case redis.ActionBootstrap:
		return cachev1alpha1.PhaseCreating
	case redis.ActionAddNodes, redis.ActionRemoveNodes, redis.ActionRotate:
		return cachev1alpha1.PhaseScaling
	default:
		return cachev1alpha1.PhaseReconciling
	}
}

// ensureInitialized 懒初始化 tracker/status 写入器，这样测试可以构造
// 裸 reconciler，SetupWithManager 再补齐其余依赖。
func (r *RedisClusterReconciler) ensureInitialized() {
	r.initMu.Lock()
	defer r.initMu.Unlock()
	if r.tracker == nil {
		r.tracker = newOperationTracker()
	}
	if r.status == nil {
		r.status = newStatusWriter(r.Client, r.Recorder)
	}
}

// ownerRefOf 把 CR 投影为执行器所需的归属引用（不含 K8s 类型）。
func ownerRefOf(rc *cachev1alpha1.RedisCluster) redis.OwnerRef {
	return redis.OwnerRef{Name: rc.Name, Namespace: rc.Namespace, UID: string(rc.UID)}
}

// authSecretName / authSecretKeyOf 把 spec.auth 投影到执行器的
// 无 K8s 依赖请求字段上（未启用认证时返回 ""）。
func authSecretName(rc *cachev1alpha1.RedisCluster) string {
	if rc.Spec.Auth == nil {
		return ""
	}
	return rc.Spec.Auth.SecretRef.Name
}

// authSecretKeyOf 返回 Secret 中密码所在的键（未启用认证时为 ""）。
func authSecretKeyOf(rc *cachev1alpha1.RedisCluster) string {
	if rc.Spec.Auth == nil {
		return ""
	}
	return rc.Spec.Auth.SecretRef.Key
}

// ensureAuthSecret 校验密码 Secret 存在且持有非空值。
// 密码本身永远不会被记日志或写进 status。
func (r *RedisClusterReconciler) ensureAuthSecret(ctx context.Context, rc *cachev1alpha1.RedisCluster) error {
	if rc.Spec.Auth == nil {
		return nil
	}
	key := rc.Spec.Auth.SecretRef.Key
	if key == "" {
		key = "password"
	}
	secret := &corev1.Secret{}
	if err := r.Get(ctx, types.NamespacedName{
		Namespace: rc.Namespace, Name: rc.Spec.Auth.SecretRef.Name,
	}, secret); err != nil {
		if apierrors.IsNotFound(err) {
			return fmt.Errorf("auth secret %q not found in namespace %q; create it before the cluster can start",
				rc.Spec.Auth.SecretRef.Name, rc.Namespace)
		}
		return fmt.Errorf("read auth secret %q: %w", rc.Spec.Auth.SecretRef.Name, err)
	}
	if len(secret.Data[key]) == 0 {
		return fmt.Errorf("auth secret %q has no non-empty value at key %q",
			rc.Spec.Auth.SecretRef.Name, key)
	}
	return nil
}

// operationJobPredicate 只允许 operation Job 通过 Owns() 触发调谐。
// probe Job 被刻意排除：它们由调谐自身创建和消费，其 create/delete
// 事件会反过来触发创建它们的那次调谐——稳态下形成无界的 probe Job
// churn（实测约每 3s 一个 Job）。probe 的进度改由显式的 RequeueAfter
// 定时器驱动。
func operationJobPredicate() predicate.Predicate {
	return predicate.Funcs{
		CreateFunc:  func(e event.CreateEvent) bool { return isOperationJob(e.Object) },
		UpdateFunc:  func(e event.UpdateEvent) bool { return isOperationJob(e.ObjectNew) },
		DeleteFunc:  func(e event.DeleteEvent) bool { return isOperationJob(e.Object) },
		GenericFunc: func(e event.GenericEvent) bool { return isOperationJob(e.Object) },
	}
}

// isOperationJob 通过 purpose 标签区分 operation Job 与 probe Job。
func isOperationJob(obj client.Object) bool {
	return obj.GetLabels()[purposeLabel] == purposeOperation
}

// redisClusterPredicate 阻止"仅 status 更新"重新触发调谐（我们自己的
// Status 写入会抬升 resourceVersion 但不抬升 generation），同时仍然
// 响应 spec 编辑和删除开始（deletionTimestamp 同样不抬升 generation）。
func redisClusterPredicate() predicate.Predicate {
	return predicate.Funcs{
		UpdateFunc: func(e event.UpdateEvent) bool {
			oldRC, okOld := e.ObjectOld.(*cachev1alpha1.RedisCluster)
			newRC, okNew := e.ObjectNew.(*cachev1alpha1.RedisCluster)
			if !okOld || !okNew {
				return true
			}
			if oldRC.Generation != newRC.Generation {
				return true
			}
			return oldRC.DeletionTimestamp.IsZero() && !newRC.DeletionTimestamp.IsZero()
		},
	}
}

// mapPodToRedisCluster 通过 operator 打上的 app.kubernetes.io 标签，
// 把节点 Pod 或 Job Pod 映射回它所属的 RedisCluster。
func mapPodToRedisCluster(_ context.Context, obj client.Object) []reconcile.Request {
	labels := obj.GetLabels()
	if labels[cachev1alpha1.LabelName] != cachev1alpha1.LabelNameValue {
		return nil
	}
	instance := labels[cachev1alpha1.LabelInstance]
	if instance == "" {
		return nil
	}
	return []reconcile.Request{{
		NamespacedName: types.NamespacedName{Namespace: obj.GetNamespace(), Name: instance},
	}}
}

// SetupWithManager 把控制器注册到 Manager：声明 watch 哪些资源、
// 用什么谓词过滤事件、Pod 事件如何映射回 CR。
func (r *RedisClusterReconciler) SetupWithManager(mgr ctrl.Manager) error {
	if r.Client == nil {
		r.Client = mgr.GetClient()
	}
	if r.Recorder == nil {
		r.Recorder = mgr.GetEventRecorderFor("redis-operator")
	}
	r.ensureInitialized()

	return ctrl.NewControllerManagedBy(mgr).
		For(&cachev1alpha1.RedisCluster{}, builder.WithPredicates(redisClusterPredicate())).
		Named("rediscluster").
		Owns(&appsv1.StatefulSet{}).
		Owns(&corev1.Service{}).
		Owns(&corev1.ConfigMap{}).
		Owns(&policyv1.PodDisruptionBudget{}).
		Owns(&networkingv1.NetworkPolicy{}).
		// watch Job 让 operation 完成立即触发下一轮调谐，而不是干等
		// 轮询 requeue。probe Job 被排除——见 operationJobPredicate。
		Owns(&batchv1.Job{}, builder.WithPredicates(operationJobPredicate())).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(mapPodToRedisCluster)).
		Complete(r)
}
