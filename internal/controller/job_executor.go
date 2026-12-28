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

// 本文件是 redis.Executor 接口的生产实现：用短生命周期 K8s Job
// 执行集群探测（probe）和变更操作（operation），即设计文档里的"方案 B"。
// 脚本内容由 internal/redis 的纯函数生成（BuildProbeScript /
// BuildOperationScript），本文件只负责 Job 的创建、状态轮询和日志读取。

import (
	"context"
	"fmt"
	"time"

	batchv1 "k8s.io/api/batch/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/resource"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/kubernetes"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/controller/controllerutil"

	cachev1alpha1 "github.com/flyzstu/redis-cluster/api/v1alpha1"
	"github.com/flyzstu/redis-cluster/internal/redis"
)

// operator 创建的 Job 上打的标签键及相关常量。
const (
	purposeLabel = "cache.example.com/purpose"
	actionLabel  = "cache.example.com/action"
	// purposeProbe / purposeOperation 用于按用途查找 Job。
	purposeProbe     = "probe"
	purposeOperation = "operation"
	// jobContainerName 是 probe/operation Job 中唯一容器的名字。
	jobContainerName = "redis-cli"
	// fieldOwner 是 operator 所有写操作的 Server-Side Apply 字段管理器。
	fieldOwner = client.FieldOwner("redis-operator")
	// probeJobSuffix 追加在 CR 名后，构成确定性的 probe Job 名。
	probeJobSuffix = "-probe"
)

// ownerObject 从 OwnerRef 重建一个最小化的 RedisCluster 对象，让 Job
// 能携带指向 CR 的合法 ownerReference（随 CR 级联删除）。
func ownerObject(ref redis.OwnerRef) *cachev1alpha1.RedisCluster {
	return &cachev1alpha1.RedisCluster{
		ObjectMeta: metav1.ObjectMeta{
			Name:      ref.Name,
			Namespace: ref.Namespace,
			UID:       types.UID(ref.UID),
		},
	}
}

// JobExecutor 通过运行短生命周期 K8s Job 实现 redis.Executor（方案 B）。
// 它绝不会让一次调谐阻塞在 reshard 上：调用方通过同一接口轮询 Job
// 状态并 requeue。
//
// Job 生命周期：
//   - probe Job 名字确定（"<name>-probe"），输出一被消费就删除，
//     保证下一次探测从全新状态开始；
//   - operation Job 命名为 "<name>-<kind>-<hash>-a<attempt>"；失败的
//     尝试会递增 attempt 计数器，坏 Job 永远挡不住自己的替代者，
//     而相同动作的重复派发只是幂等查询。
type JobExecutor struct {
	client.Client                      // controller-runtime 客户端（Job 的 SSA/查询）
	kube          kubernetes.Interface // 原生 clientset（读 Pod 日志需要）
	scheme        *runtime.Scheme      // 设置 ownerReference 用
}

// NewJobExecutor 构造基于 Job 的 redis.Executor。
func NewJobExecutor(c client.Client, kube kubernetes.Interface, scheme *runtime.Scheme) *JobExecutor {
	return &JobExecutor{Client: c, kube: kube, scheme: scheme}
}

// Probe 创建或检查新鲜度探测 Job。
// 状态机：不存在 -> 创建并返回 Running；运行中 -> Running；
// 成功 -> 读 Pod 日志、解析、删 Job，返回 Done；失败 -> 删 Job 返回 Failed。
func (e *JobExecutor) Probe(ctx context.Context, req redis.ProbeRequest) (redis.ProbeOutcome, error) {
	key := types.NamespacedName{Namespace: req.Owner.Namespace, Name: req.Owner.Name + probeJobSuffix}
	job := &batchv1.Job{}
	err := e.Get(ctx, key, job)
	switch {
	case err == nil:
		switch {
		case job.Status.Succeeded > 0:
			out, logErr := e.readPodLog(ctx, job)
			// 消费掉这个 probe，让下一次调用启动全新的探测。
			delErr := e.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
			if logErr != nil {
				return redis.ProbeOutcome{State: redis.ProbeFailed, Message: logErr.Error()}, nil
			}
			if delErr != nil && !apierrors.IsNotFound(delErr) {
				return redis.ProbeOutcome{}, delErr
			}
			parsed, parseErr := redis.ParseProbeOutput(out, req.Targets)
			if parseErr != nil {
				return redis.ProbeOutcome{State: redis.ProbeFailed, Message: parseErr.Error()}, nil
			}
			return redis.ProbeOutcome{State: redis.ProbeDone, Result: parsed}, nil
		case job.Status.Failed > 0:
			msg := jobFailureMessage(job)
			_ = e.Delete(ctx, job, client.PropagationPolicy(metav1.DeletePropagationBackground))
			return redis.ProbeOutcome{State: redis.ProbeFailed, Message: msg}, nil
		default:
			return redis.ProbeOutcome{State: redis.ProbeRunning}, nil
		}
	case !apierrors.IsNotFound(err):
		return redis.ProbeOutcome{}, err
	}

	// Job 不存在：渲染并创建，挂上指向 CR 的 controller ownerReference。
	job = e.probeJob(req)
	if err := controllerutil.SetControllerReference(ownerObject(req.Owner), job, e.scheme); err != nil {
		return redis.ProbeOutcome{}, err
	}
	if err := e.applyJob(ctx, job); err != nil {
		return redis.ProbeOutcome{}, err
	}
	return redis.ProbeOutcome{State: redis.ProbeRunning}, nil
}

// maxStaleAttemptSkips 限制 EnsureOperation 跳过旧收敛周期残留 Job
// 的最大步数，避免异常情况下无限循环。
const maxStaleAttemptSkips = 64

// EnsureOperation 创建或检查确定性命名的操作 Job。
// 同名 Job 已存在时只读状态（幂等）；若该 Job 是在 NotBefore 之前
// 完成的旧成功 Job（仍在 TTL 窗口内），则跳过它并推进 attempt，
// 保留旧 Job 的审计日志同时为本次新故障创建全新 Job。
func (e *JobExecutor) EnsureOperation(ctx context.Context, req redis.OperationRequest) (redis.OperationOutcome, error) {
	baseAttempt := req.Attempt
	for step := 0; step < maxStaleAttemptSkips; step++ {
		attempt := baseAttempt + step
		curReq := req
		curReq.Attempt = attempt
		name := redis.OperationName(req.Owner.Name, curReq)
		key := types.NamespacedName{Namespace: req.Owner.Namespace, Name: name}
		job := &batchv1.Job{}
		err := e.Get(ctx, key, job)
		switch {
		case err == nil:
			switch {
			case job.Status.Succeeded > 0:
				if isStaleCompletedJob(job, req.NotBefore) {
					continue
				}
				return redis.OperationOutcome{
					State:   redis.OperationSucceeded,
					JobName: name,
					Attempt: attempt,
				}, nil
			case job.Status.Failed > 0:
				if isStaleCompletedJob(job, req.NotBefore) {
					continue
				}
				return redis.OperationOutcome{
					State:   redis.OperationFailed,
					JobName: name,
					Attempt: attempt,
					Message: jobFailureMessage(job),
				}, nil
			default:
				return redis.OperationOutcome{
					State:   redis.OperationRunning,
					JobName: name,
					Attempt: attempt,
				}, nil
			}
		case !apierrors.IsNotFound(err):
			return redis.OperationOutcome{}, err
		}

		job, err = e.operationJob(curReq, name)
		if err != nil {
			return redis.OperationOutcome{}, err
		}
		if err := controllerutil.SetControllerReference(ownerObject(req.Owner), job, e.scheme); err != nil {
			return redis.OperationOutcome{}, err
		}
		if err := e.applyJob(ctx, job); err != nil {
			return redis.OperationOutcome{}, err
		}
		return redis.OperationOutcome{
			State:   redis.OperationRunning,
			JobName: name,
			Attempt: attempt,
		}, nil
	}
	return redis.OperationOutcome{}, fmt.Errorf("exceeded max stale attempt skips (%d) for action %s",
		maxStaleAttemptSkips, req.Action.Kind)
}

// isStaleCompletedJob 判断一个已结束的 Job 是否早于本轮 NotBefore 水位线
// （即属于集群上一次 Ready 之前的历史操作，只是还在 TTL 保留期内）。
func isStaleCompletedJob(job *batchv1.Job, notBefore time.Time) bool {
	if notBefore.IsZero() {
		return false
	}
	if job.Status.CompletionTime != nil {
		return !job.Status.CompletionTime.After(notBefore)
	}
	// 失败的 Job 没有 CompletionTime，回退检查 JobFailed condition 时间或创建时间。
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed && !c.LastTransitionTime.IsZero() {
			return !c.LastTransitionTime.After(notBefore)
		}
	}
	return !job.CreationTimestamp.After(notBefore)
}

// ActiveOperation 报告该集群是否还有正在运行的操作 Job，
// 使探测永远不会与进行中的变更竞争。
func (e *JobExecutor) ActiveOperation(ctx context.Context, owner redis.OwnerRef) (string, bool, error) {
	jobs := &batchv1.JobList{}
	if err := e.List(ctx, jobs,
		client.InNamespace(owner.Namespace),
		client.MatchingLabels{
			purposeLabel:                purposeOperation,
			cachev1alpha1.LabelInstance: owner.Name,
		},
	); err != nil {
		return "", false, err
	}
	for i := range jobs.Items {
		j := &jobs.Items[i]
		// 既没成功也没失败 = 仍在运行。
		if j.Status.Succeeded == 0 && j.Status.Failed == 0 {
			return j.Name, true, nil
		}
	}
	return "", false, nil
}

// applyJob 通过 Server-Side Apply 创建 Job。若同名 Job 已存在
// （Job 模板不可变导致 patch 被拒，或并发竞争），视为已存在：
// 调用方下一轮反正会读它的状态。
func (e *JobExecutor) applyJob(ctx context.Context, job *batchv1.Job) error {
	err := e.Patch(ctx, job, client.Apply, fieldOwner, client.ForceOwnership)
	if err == nil || apierrors.IsAlreadyExists(err) {
		return nil
	}
	existing := &batchv1.Job{}
	if getErr := e.Get(ctx, types.NamespacedName{Namespace: job.Namespace, Name: job.Name}, existing); getErr == nil {
		return nil
	}
	return err
}

// probeJob 渲染只读的 CLUSTER INFO/NODES 探测 Job。
func (e *JobExecutor) probeJob(req redis.ProbeRequest) *batchv1.Job {
	script := redis.BuildProbeScript(req.Targets)
	labels := map[string]string{}
	for k, v := range req.Labels {
		labels[k] = v
	}
	labels[purposeLabel] = purposeProbe

	backoff := int32(0) // 探测失败不重试，由控制器重新派发
	// TTL 必须长于稳态 requeue 间隔（2 分钟）：已完成的 probe 要活到
	// 下一轮调谐来消费它的输出。
	ttl := int32(300)
	deadline := int64(60)
	return &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: batchv1.SchemeGroupVersion.String(), Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      req.Owner.Name + probeJobSuffix,
			Namespace: req.Owner.Namespace,
			Labels:    labels,
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:            jobContainerName,
						Image:           req.Image,
						ImagePullPolicy: corev1.PullPolicy(req.PullPolicy),
						Command:         []string{"/bin/sh", "-c", script},
						Env:             jobAuthEnv(req.AuthSecretName, req.AuthSecretKey),
						Resources:       jobResources(),
					}},
				},
			},
		},
	}
}

// operationJob 渲染执行一次集群变更的 Job。
func (e *JobExecutor) operationJob(req redis.OperationRequest, name string) (*batchv1.Job, error) {
	script, err := redis.BuildOperationScript(req.Action, req.Seed)
	if err != nil {
		return nil, err
	}
	labels := map[string]string{}
	for k, v := range req.Labels {
		labels[k] = v
	}
	labels[purposeLabel] = purposeOperation
	labels[actionLabel] = string(req.Action.Kind)

	// 一次 Job 内部重试用于吸收瞬时的 gossip 竞争；更持久的失败交给
	// 控制器处理——它会退避并以新的 attempt 编号重试。
	backoff := int32(1)
	ttl := int32(600)
	deadline := int64(900) // reshard 可能耗时数分钟，给足 15 分钟上限
	return &batchv1.Job{
		TypeMeta: metav1.TypeMeta{APIVersion: batchv1.SchemeGroupVersion.String(), Kind: "Job"},
		ObjectMeta: metav1.ObjectMeta{
			Name:      name,
			Namespace: req.Owner.Namespace,
			Labels:    labels,
			Annotations: map[string]string{
				"cache.example.com/action-hash": redis.ActionHash(req.Action),
			},
		},
		Spec: batchv1.JobSpec{
			BackoffLimit:            &backoff,
			TTLSecondsAfterFinished: &ttl,
			ActiveDeadlineSeconds:   &deadline,
			Template: corev1.PodTemplateSpec{
				Spec: corev1.PodSpec{
					RestartPolicy: corev1.RestartPolicyNever,
					Containers: []corev1.Container{{
						Name:            jobContainerName,
						Image:           req.Image,
						ImagePullPolicy: corev1.PullPolicy(req.PullPolicy),
						Command:         []string{"/bin/sh", "-c", script},
						Env:             jobAuthEnv(req.AuthSecretName, req.AuthSecretKey),
						Resources:       jobResources(),
					}},
				},
			},
		},
	}, nil
}

// readPodLog 读取该 Job 成功 Pod 的 stdout（probe 输出就在日志里）。
func (e *JobExecutor) readPodLog(ctx context.Context, job *batchv1.Job) (string, error) {
	pods, err := e.kube.CoreV1().Pods(job.Namespace).List(ctx, metav1.ListOptions{
		LabelSelector: "job-name=" + job.Name,
	})
	if err != nil {
		return "", err
	}
	for i := range pods.Items {
		p := &pods.Items[i]
		if p.Status.Phase != corev1.PodSucceeded {
			continue
		}
		raw, err := e.kube.CoreV1().Pods(p.Namespace).GetLogs(p.Name, &corev1.PodLogOptions{
			Container: jobContainerName,
		}).Do(ctx).Raw()
		if err != nil {
			return "", fmt.Errorf("read log of pod %s: %w", p.Name, err)
		}
		return string(raw), nil
	}
	return "", fmt.Errorf("no succeeded pod found for job %s/%s", job.Namespace, job.Name)
}

// jobFailureMessage 从失败的 Job 中提取人类可读的失败原因。
func jobFailureMessage(job *batchv1.Job) string {
	for _, c := range job.Status.Conditions {
		if c.Type == batchv1.JobFailed {
			if c.Message != "" {
				return fmt.Sprintf("%s: %s", c.Reason, c.Message)
			}
			if c.Reason != "" {
				return c.Reason
			}
		}
	}
	return "job failed"
}

// jobAuthEnv 返回从密码 Secret 取值的 REDISCLI_AUTH 环境变量；
// 未启用认证时返回 nil。redis-cli（>= 5.0）原生读取 REDISCLI_AUTH，
// 因此生成的脚本和 Job 命令行里永远不会出现密码。
func jobAuthEnv(secretName, secretKey string) []corev1.EnvVar {
	if secretName == "" {
		return nil
	}
	if secretKey == "" {
		secretKey = "password"
	}
	return []corev1.EnvVar{{
		Name: "REDISCLI_AUTH",
		ValueFrom: &corev1.EnvVarSource{
			SecretKeyRef: &corev1.SecretKeySelector{
				LocalObjectReference: corev1.LocalObjectReference{Name: secretName},
				Key:                  secretKey,
			},
		},
	}}
}

// jobResources 让 probe/operation Pod 保持小而可突发：redis-cli 的
// reshard 流水线 CPU 开销低且生命周期短。
func jobResources() corev1.ResourceRequirements {
	return corev1.ResourceRequirements{
		Requests: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("50m"),
			corev1.ResourceMemory: resource.MustParse("64Mi"),
		},
		Limits: corev1.ResourceList{
			corev1.ResourceCPU:    resource.MustParse("500m"),
			corev1.ResourceMemory: resource.MustParse("256Mi"),
		},
	}
}
