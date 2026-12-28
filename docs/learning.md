# 学习文档：从零读懂 redis-operator

这份文档面向「想搞懂这个仓库到底在做什么、为什么这么做」的读者。它不是 API 手册，
而是**带你走过每一处关键设计决策**的讲解。读完之后你应该能：

- 说清一个 Operator 的 reconcile 循环到底在解决什么问题；
- 解释 `publishNotReadyAddresses`、`podManagementPolicy: Parallel` 这类字段为什么
  在 Redis Cluster 场景下是**必须**而不是「最佳实践」；
- 看懂 `internal/redis` 里那些纯函数在算什么；
- 自己动手把这个 operator 在 kind 上跑起来并观察它收敛。

建议阅读路径：第 1 节建立心智模型 → 第 2 节跟着数据流走一遍 → 第 3 节理解为什么
不用 `exec` → 第 4 节读纯逻辑 → 第 5 节动手实验 → 第 6 节看踩过的坑。

---

## 1. 心智模型：Operator 是什么

Kubernetes 的控制器本质上是**一个无限循环的比较函数**：

```
实际状态 ──读──┐
                ├──► 比较 ──► 差异 ──► 行动 ──► 写回实际状态
期望状态 ──读──┘
```

对 `kubectl rollout`、`Deployment` 这类内置控制器，期望状态来自 `spec`，实际状态来自
集群里的 Pod。**Operator 是把这套模式应用到一个「Kubernetes 不认识的东西」上**：
Redis Cluster 的拓扑（谁是主、谁是从、槽位怎么分）完全不在 Kubernetes 的数据模型里，
它只存在于 `redis-cli cluster nodes` 的输出中。

所以这个 operator 的核心任务可以一句话概括：

> **把 `redis-cli cluster nodes` 的输出（实际状态）与 `spec.masters` /
> `replicasPerMaster`（期望状态）之间的差异，翻译成一系列 redis-cli 命令并执行。**

这句话解释了整个代码结构：

| 层 | 职责 | 为什么不和别的层混在一起 |
|---|---|---|
| `api/v1alpha1` | 定义「期望状态」长什么样 + 拒绝非法输入 | 只关心 schema，不碰集群 |
| `internal/redis` | 解析实际状态、计算差异、生成命令 | **纯函数**，无 k8s 依赖，可 100% 单测 |
| `internal/redis/render` | 把 CR 翻译成 k8s 对象 | 纯函数，同样是「渲染」而非「写入」 |
| `internal/controller` | 编排：读、比、执行、写回 | 唯一有副作用的层 |

这个分层不是洁癖。Redis Cluster 的拓扑推理（槽位分配、搬迁计划、角色裁定）逻辑复杂
且容易出错，把它放进纯函数包意味着：**你可以在毫秒级的单测里验证「5 主缩到 3 主时该
搬哪些槽位」，而不需要起一个真实集群**。仓库里 `internal/redis` 的覆盖率是 96%，
`internal/redis/render` 是 100%，而 controller 只有 64%——这个分布是有意的。

---

## 2. 跟着一次 reconcile 走

打开 `internal/controller/rediscluster_controller.go` 的 `Reconcile`，它是一个
**状态机**，每次只推进一步然后 `return`。理解这一点很关键：很多初学者会把所有逻辑
写在一个函数里顺序执行，那会导致「一次 reconcile 跑 10 分钟」，期间队列被阻塞、
超时、重试风暴。这里的设计是每次 reconcile 都很快。

### 2.1 入口：只做三件事

```go
// 1. 取 CR。不存在 -> 清理内存状态后返回
rc := &RedisCluster{}
if err := r.Get(ctx, req.NamespacedName, rc); err != nil {
    if apierrors.IsNotFound(err) {
        r.tracker.Forget(clusterKey(...))
        return ctrl.Result{}, nil
    }
    ...
}

// 2. 正在删除？走 finalizer 分支，绝不继续往下
if !rc.DeletionTimestamp.IsZero() {
    done, err := r.finalize(ctx, rc, log)
    ...
}

// 3. 确保 finalizer 存在（只写一次 metadata，不碰 spec / status）
if !controllerutil.ContainsFinalizer(rc, FinalizerName) { ... }
```

**为什么 finalizer 要先加？** 因为后面可能创建 PVC。PVC 由
`volumeClaimTemplates` 创建，**没有 ownerReference**——Kubernetes 的垃圾回收器不会
删它们。如果 CR 在 PVC 创建后、finalizer 加上前被删除，那些 PVC 就永久泄漏了。
先加 finalizer 是一个「先上锁再动资源」的顺序保证。

### 2.2 渲染：SSA 而不是 CreateOrUpdate

```go
confBody := redis.RenderConf(render.ConfOptions(rc), spec.RedisConfig)
configHash := hashConf(confBody)   // 写进 Pod annotation

r.applyOwned(ctx, rc, render.ConfigMap(rc, confBody))
r.applyOwned(ctx, rc, render.HeadlessService(rc))
r.applyOwned(ctx, rc, render.ClientService(rc))
r.applyStatefulSet(ctx, rc, configHash)
r.applyOwned(ctx, rc, render.PDB(rc))
```

`applyOwned` 内部是：

```go
controllerutil.SetControllerReference(rc, obj, r.Scheme)  // 级联回收
r.Patch(ctx, obj, client.Apply, fieldOwner, client.ForceOwnership)
```

**Server-Side Apply 解决什么问题？** 传统的 `Get → 改 → Update` 有三个毛病：

1. **冲突**：别人同时改了对象，你的 Update 会被 409 拒绝，需要手写重试；
2. **覆盖**：你 Update 的字段集合是整个对象，会抹掉别人（比如 HPA 改的 `replicas`）
   写的字段；
3. **不知道差异**：你无法区分「我要设成空」和「我不关心这个字段」。

SSA 把「谁负责哪些字段」变成服务端状态：`fieldOwner("redis-operator")` 声明你只拥有
你提交的那些字段，其他 owner 的字段不动。这让渲染函数可以每次都返回**完整对象**，
而不用担心覆盖别人。

**为什么 `configHash` 要写进 annotation？** 因为 ConfigMap 内容变了不会触发 Pod 重启
（Kubernetes 不会因为挂载的 ConfigMap 变了就重建 Pod）。把 conf 的哈希写进 Pod
template annotation，哈希变了 → template 变了 → StatefulSet 触发滚动更新。这是
Kubernetes 里「配置热更新」的标准手法，但**只有把哈希放进 Pod template 才生效**，
放进 STS 自己的 annotation 是无效的。

### 2.3 门控：Pods 没 Ready 之前什么都不做

```go
if !nodes.desiredReady() {
    phase := PhasePending
    if nodes.readyCount() > 0 { phase = PhaseCreating }
    r.status.markProgressing(...)
    return ctrl.Result{RequeueAfter: requeuePodsStarting}, nil  // 10s 后再来
}
```

这一段的注释写着：*"bootstrapping a half-started cluster is the one mistake that
cannot be undone automatically"*。这不是夸张。想象 3 主 3 从只起来了 4 个 Pod，此时
执行 `--cluster create` 会用 4 个节点建一个不完整的集群，剩下 2 个 Pod 起来后
`nodes.conf` 里是别的东西，整个集群陷入「有槽位但节点数不对」的状态，需要人工介入。

所以这里有一条铁律：**任何集群操作之前，所有期望的 Pod 必须 Ready**。

`podReady` 的判断比 Kubernetes 的 `PodReady` condition 更严格：

```go
if p == nil || p.Status.Phase != corev1.PodRunning || p.Status.PodIP == "" {
    return false
}
```

**为什么要额外检查 `PodIP != ""`？** 因为 Redis Cluster 节点之间是通过 **IP:端口**
互相通告的（`cluster-announce-ip`）。一个 Running 但没有 IP 的 Pod 无法参与 gossip，
用它建集群必然失败。

### 2.4 探针：先看，再算，再动

```go
probe, _ := r.Executor.Probe(ctx, redis.ProbeRequest{
    Targets: nodes.probeTargets(spec.Port),
    ...
})
info, live, ok := probe.Result.Best()   // 解析 CLUSTER INFO + CLUSTER NODES
plan := redis.ComputePlan(info, live, desired)
```

`Probe` 返回的是一个 Job 的状态（`ProbeRunning` / `ProbeDone` / `ProbeFailed`）。
如果是 `Running`，直接 requeue 5 秒后再看。这就是「不阻塞」的核心。

探针 Job 执行的脚本是 `redis.BuildProbeScript(targets)` 生成的，对每个 Pod：

```sh
info=$(redis-cli -h "$h" -p "$p" cluster info 2>&1 || true)
case "$info" in
  *cluster_state:*) printf '##INFO %s\n%s\n' "addr" "$info";;
  *) printf '##UNREACHABLE %s\n' "addr";;
esac
```

注意 `|| true` 和 `##UNREACHABLE` 标记：**单个 Pod 不可达不能让整个探针失败**。
如果探针 Job 因为一个正在重启的 Pod 就 crash，那 operator 会永远卡在
`ProbeFailed`。

### 2.5 计划：决策树

`redis.ComputePlan` 是整个项目最核心的纯函数。它的决策树按优先级排列：

```
1. cluster_slots_assigned == 0          → Bootstrap
2. 期望地址里有 live 不知道的            → AddNodes (+ Rebalance 如果新主加入)
3. live 里有期望之外的地址，且 live 超了  → RemoveNodes (+ Rebalance)
4. 节点总数对得上但主节点数不对          → Rotate (+ Rebalance)
5. 槽位覆盖不完整                        → Fix (+ Rebalance)
6. 槽位在主之间不均衡                    → Rebalance
7. 都对得上                              → None
```

**为什么第 1 步用 `slots_assigned == 0` 而不是 `known_nodes`？** 这是踩过的坑：在
bootstrap 之前，一个 Pod 的 `CLUSTER INFO` 只会显示它自己（`known_nodes: 1`）。但
如果集群已经建好、只是 pod-0 的 PVC 丢了，pod-0 也会报 `known_nodes: 1`。两者从
节点数上看完全一样，只有槽位数能区分：**已建成的集群一定有槽位**。

`ProbeResult.Best()` 也在解决同一个问题的另一面：

```go
// 优先返回"已有槽位"的视图
for _, addr := range r.Order {
    if v.Info.SlotsAssigned > 0 && len(v.Nodes) > 0 { return v... }
}
```

一个刚换了 PVC 的 Pod 会报「单节点、零槽位」的视图。如果用它来规划，就会得出
「需要 bootstrap」的结论——而对一个已有 16384 槽位的集群执行 `--cluster create`
必然失败，operator 就永远卡在重试。

### 2.6 派发：一个 Job，然后等

```go
outcome, _ := r.Executor.EnsureOperation(ctx, redis.OperationRequest{
    Action:  action,
    Seed:    seed,
    Attempt: r.tracker.Attempt(ck, hash),
    ...
})
switch outcome.State {
case OperationRunning:   return ctrl.Result{RequeueAfter: requeueOperation}, nil
case OperationFailed:    r.tracker.Bump(ck, hash); return r.fail(...)
case OperationSucceeded: return ctrl.Result{RequeueAfter: requeueProbe}, nil  // 立刻重新探查
}
```

Job 的名字由 `redis.OperationName` 决定：

```
<cr>-<kind>-<actionHash8>-a<attempt>
demo-bs-3f2a1c07-a0
```

**这是整个幂等策略的基石。** `actionHash` 是对 Action 全部内容做的 FNV 哈希——
包括地址、角色意图、每个 slot 搬迁的源/目标/槽位列表。含义：

- 同样的计划 → 同样的名字 → 第二次调用是 `Get` 而不是 `Create`，不会重复执行；
- 计划变了 → 名字变了 → 旧 Job 不会被误认为新 Job；
- 执行失败 → attempt 加 1 → 新名字，旧 Job 不阻塞新 Job。

`attempt` 计数器存在内存的 `operationTracker` 里。**丢了会怎样？** 只会多一次
reconcile，因为持久记录是 Job 对象本身。

---

## 3. 为什么用 Job 而不是 `exec`

题目给了两个选项，这里选了 B。理由值得展开：

### 3.1 阻塞问题

`reshard` 搬 10000 个槽位可能要几分钟。如果用 `remotecommand.NewSPDYExecutor`
在 Reconcile 里直接跑，这期间：

- 该 CR 的所有事件都在队列里堆积；
- controller-runtime 的 `MaxConcurrentReconciles` 槽位被占用；
- 一旦超过 reconcile timeout（默认没有，但生产上一定会设），连接被杀，操作做了一半。

用 Job 则是：Reconcile 创建 Job 后立刻返回，10 秒后再来看状态。**任何操作都不会
超过一次 reconcile 的时长**。

### 3.2 幂等问题

`exec` 的结果是「进程的 stdout + 退出码」，进程被 kill 后你不知道它做到哪一步了。
Job 则是一个**有状态的对象**：`Succeeded` / `Failed` / `Active`，还有完整日志。

更关键的是：如果 operator 在 `exec` 中途重启，你会丢失「正在执行什么」的信息。
而 Job 的名字里编码了 `actionHash`，重启后 `Get` 这个名字就能知道上次做到哪。

### 3.3 审计问题

```bash
kubectl get jobs -l app.kubernetes.io/instance=demo
kubectl logs job/demo-bs-3f2a1c07-a0
```

每一次集群变更都有对象、有日志、有起止时间。出问题时这是唯一的一手证据。

### 3.4 但 Job 也有代价：必须自己实现幂等

probe Job 用 `backoffLimit: 0` / `activeDeadlineSeconds: 60`（失败就快速重试下一轮），
operation Job 用 `backoffLimit: 1` / `activeDeadlineSeconds: 900` / TTL 600s（给 reshard
足够时间，同时清理残留）。因为 Job 可能被重试，或者 reconcile 在 Job 创建后崩溃、
重启后又创建同一个 Job，脚本必须能安全地重复执行。所以每个脚本都以检查开头：

| Action | 前置检查 |
|---|---|
| Bootstrap | `slots_assigned != 0` → 跳过 |
| AddNodes | 该地址已在 `CLUSTER NODES` 里 → 跳过 |
| RemoveNodes | node id 已经查不到 → 跳过 |
| Rotate | flags 已经是目标角色 → 跳过 |
| Fix | 16384 槽位已满 → 跳过 |
| Rebalance | 没有要搬的槽位 → 跳过 |

这是「幂等」在两个层面的体现：**Job 层面的确定性命名** + **脚本层面的前置检查**。

---

## 4. 读纯逻辑：三个值得细看的算法

### 4.1 槽位归一化与覆盖检查

Redis Cluster 有固定的 16384 个槽位（`TotalSlots`）。`CLUSTER NODES` 每行末尾是
这个节点拥有的槽位范围，格式是 `0-5460` 或 `42`（单槽位）。

`NormalizeSlots` 的作用是把可能重叠、乱序的范围合并成有序不重叠的区间：

```
输入: [{5,10}, {0,3}, {8,12}]
输出: [{0,3}, {5,12}]
```

`CoverageComplete` 则检查合并后是否正好是 `[{0,16383}]`。这个检查很重要：如果槽位
有空洞，客户端访问空洞里的 key 会得到 `CLUSTERDOWN Hash slot not served`，整个
集群不可用——即使 `cluster_state` 显示 `ok`。

### 4.2 均衡：`PlanRebalance`

`EvenSlotSplit(n)` 把 16384 均分给 n 个主：前 `16384 % n` 个主多拿 1 个槽位，
和 `--cluster create` 的行为一致。

`PlanRebalance` 的思路是「按目标位置逐个检查」：

```go
targets := EvenSlotSplit(n)          // 每个主"应该"拥有哪些槽位
for s := 0; s < 16384; s++ {
    want := masters[desired[s]]      // 这个槽位应该归谁
    if dist.owner[s] == want.ID { continue }   // 已经对了
    // 记录「从 src 搬到 dst」的更正
}
// 按 (dst, src) 聚合，生成有最少跨主流量的搬迁批次
```

**为什么这样设计？** 另一种思路是「谁多谁少，从多的往少的搬」。但那会导致槽位在地理上
散落，而且容易在两个节点间来回震荡。按「目标位置」计算是**单调收敛**的：每个槽位
只朝它的最终归属移动，不会来回。

### 4.3 缩容：先排水再删除

`PlanDrain(victimID, survivors, dist)` 计算把一个受害者主节点的槽位全部搬走需要的
转移。`removalIntents` 决定了删除顺序：

```go
sort.SliceStable(intents, func(i, j int) bool {
    if intents[i].Master != intents[j].Master {
        return !intents[i].Master  // 副本优先删（false 排在 true 前）
    }
    return intents[i].Address < intents[j].Address  // 同角色按地址排序保证确定性
})
```

**先删副本、后删主**，因为主节点的副本如果先没了，主节点再被删时它的槽位没有备份。
而主节点删除前必须先 `PlanDrain` 把槽位搬走——这就是 `RemoveNodes` 的脚本里
reshard 排在 del-node 前面的原因。

---

## 5. 动手实验

### 5.1 跑起来

```bash
# 环境准备（macOS）
brew install kind kubectl docker

# 一键跑 e2e（会自己建 kind 集群、装 cert-manager、构建镜像）
make e2e-test
```

如果想手动观察，用 `hack/e2e.sh` 会创建集群 `redis-operator-e2e` 并保持一段时间。

### 5.2 观察一次 bootstrap

```bash
kubectl apply -f config/samples/cache_v1alpha1_rediscluster.yaml
kubectl get rdc demo -w
```

你会看到 phase 依次是 `Pending → Creating → Ready`。同时在另外两个终端：

```bash
# 终端 1：看 Job 的生命周期
kubectl get jobs -w

# 终端 2：看 operator 的决策日志
kubectl -n redis-operator-system logs -f deploy/redis-operator-controller-manager
```

operator 日志里会出现：

```
computed plan  {"action": "Bootstrap", "reason": "no hash slots assigned yet; creating the cluster", ...}
operation running {"action": "Bootstrap", "job": "demo-bs-xxxx-a0", "phase": "Creating"}
operation completed {"action": "Bootstrap", "job": "demo-bs-xxxx-a0"}
cluster is ready {"clusterState": "ok", "knownNodes": 6}
```

### 5.3 验证幂等

在 `Creating` 阶段，手动再触发一次 reconcile（改个无关的 annotation）：

```bash
kubectl annotate rdc demo manual-trigger=$(date +%s)
```

观察：不会有**第二个** bootstrap Job 被创建。因为 `actionHash` 没变，`EnsureOperation`
拿到的是同一个 Job 名字，`Get` 到了已存在的 Job。

### 5.4 制造故障

```bash
# 杀掉一个副本
kubectl delete pod demo-4

# 观察自愈
kubectl get pods -w
kubectl get rdc demo -w
```

如果 PVC 还在，`nodes.conf` 会恢复节点身份，gossip 自动重新加入，operator 什么都不用做。
如果 Pod 换了 IP（比如 PVC 也被删），新地址会出现在「期望但 live 没有」里，触发
`AddNodes`——注意是**加**不是删，那个旧 IP 的幽灵条目会被后续的 rebalance 清理。

### 5.5 观察缩容的保护

```bash
kubectl patch rdc demo --type=merge -p '{"spec":{"masters":3}}'   # 从 5 缩到 3
kubectl get sts demo -o jsonpath='{.spec.replicas}'   # 仍然是 10！
```

STS 的副本数被故意「按住」了。看代码 `renderOwned`：

```go
if liveSTS.Spec.Replicas != nil && *liveSTS.Spec.Replicas > want && rc.Status.KnownNodes > want {
    held := *liveSTS.Spec.Replicas
    sts.Spec.Replicas = &held   // 先不缩
}
```

**为什么要按住？** 因为 Pod 属于 StatefulSet，`replicas` 一减，Kubernetes 立刻开始
删 Pod。如果被删的 Pod 是带着槽位的主节点，数据就丢了。所以必须等
`--cluster reshard` 把槽位搬走、`--cluster del-node` 把它踢出集群之后，才允许 STS
缩容。

---

## 6. 踩过的坑（真实记录）

这一段是这份文档最有价值的部分——这些都不是能从文档里读到的。

### 6.1 `limits.cpu = 1Gi`

defaulting webhook 里有一行：

```go
rc.Spec.Resources.Limits = corev1ResourceList(DefaultLimitMemory, "")  // ❌
```

`corev1ResourceList(cpu, memory)` 的第一个参数是 **cpu**。传进去的
`DefaultLimitMemory` 是 `"1Gi"`，于是生成了 `limits: {cpu: 1Gi}`。containerd 计算
cgroup 时把 `1Gi` 解析成一个天文数字，写 `cpu.max` 报 `invalid argument`，
**每个 Redis Pod 都在容器创建阶段就失败**，operator 再怎么正确也没用。

这个 bug 只在真实集群上暴露——envtest 不跑 kubelet，单测也不检查生成的
`ResourceRequirements` 语义。修法是换成 `memoryOnlyResourceList(memory)`，并加了
一个断言 `limits` 里**没有** cpu 键的回归测试。

**教训**：`resource.MustParse("1Gi")` 对一个 CPU 字段不会 panic，它会老老实实存下来
一个非法的值。类型系统在这里救不了你。

### 6.2 `publishNotReadyAddresses`

headless Service 默认**只解析 Ready 的 Pod**。但 Redis Cluster 的 bootstrap 需要
所有节点先通过 DNS 互相找到对方——而它们在集群建好之前永远不会 Ready。这是一个
死锁：

```
需要 DNS 解析才能建集群 → DNS 只解析 Ready 的 Pod → 建好集群前 Pod 不会 Ready
```

`publishNotReadyAddresses: true` 打破这个环：Pod 一 Running（有 IP）就能被解析。

### 6.3 `podManagementPolicy: Parallel`

StatefulSet 默认是 `OrderedReady`：pod-0 必须 Ready 才创建 pod-1。对 Redis Cluster
这是灾难——pod-0 会一直等它的 peer 出现在 DNS 里，而 peer 还没被创建。

### 6.4 探针 Job 触发的自激循环

早期版本给 probe Job 也加了 `Owns(&batchv1.Job{})`。结果：reconcile 创建 probe Job
→ Job 的 create 事件触发 reconcile → 又创建 probe Job → ...观测到每 3 秒一个 Job。

修法是 `operationJobPredicate()`：只有 **operation** Job（带
`cache.example.com/purpose=operation` 标签）的事件才触发 reconcile，probe Job 的
进度靠显式 `RequeueAfter` 驱动。

**教训**：`Owns()` 会监听**所有**被拥有的对象，包括你自己刚刚创建的那些。创建即触发
是自激循环的经典来源。

### 6.5 用 5.0.8 跑出了一串真 bug

拿 `redis:5.0.8` 建集群时，扩容永久卡在 `Scaling` ↔ `Degraded` 振荡。三个独立缺陷：

1. **master 顺序是每个节点本地的**。`CLUSTER NODES` 按节点自己的哈希表顺序列出
   master，pod-0 看到的是 A,B,C，pod-1 看到的是 B,A,C。`PlanRebalance` 把
   `masters[i]` 对应到 `EvenSlotSplit(n)` 的第 i 段，于是**每个节点算出不同的「均衡」**，
   operator 搬完 A 眼中的均衡、换个 pod 探测、又搬回去，无限循环。
   修法：`liveMasterNodes` 按 node ID 排序。
2. **新加的 master 不 bump epoch**。`--cluster check` 在 epoch 不一致时拒绝 reshard。
   5.0.8 不会自动给新 primary 提 epoch（它是 0），所以每次 reshard 都报
   `[ERR] Nodes don't agree about configuration!`。修法：AddNodes 脚本里对新 primary
   执行 `CLUSTER BUMPEPOCH`（新版本上是无害的多一次往返）。
3. **连续 reshard 会撞上 gossip 未收敛**。每次 `--cluster reshard` 开头都有
   `--cluster check`，上一次搬迁还在传播时它就会失败。一个计划里第二次搬迁必然 abort，
   operator 重新规划、拿到略有不同的 transfer 集合、再 abort。
   修法：`writeReshardWait` 轮询**每个节点自己的**槽位视图直到一致（30 秒上限，超时
   报错而不是挂到 `activeDeadlineSeconds`）。

这里有个容易写错的细节：等待逻辑必须**跨节点**比较视图。第一版写成在单节点输出里
`sort -u | wc -l`，那永远等于「有槽位的节点数」，永远检测不到不一致——看起来在等，
其实什么都没等。

**教训**：这三个 bug 单测和 envtest 都发现不了，必须真集群 + 真 redis-cli。版本差异不
只是「新 API 有没有」，还包括同样的命令在不同版本下**失败窗口的宽窄**。

### 6.6 e2e 里的假失败

三个「测试失败」其实不是 operator 的问题：

1. **`redis-cli GET` 在副本上返回 `MOVED`**：副本默认拒绝读，必须同一连接先
   `READONLY`。测试里用 `kubectl exec -i` 喂两行命令解决。
2. **`waitPhase` 提前返回**：patch spec 后立刻查 phase，看到的是**旧的** `Ready`。
   修法是先等 `status.observedGeneration == metadata.generation`。
3. **`kubectl get --no-headers` 空结果仍打印一行**：`No resources found in redis-e2e
   namespace.` 被当成一个资源行，导致「PVC 已全部删除」的断言失败。修法是过滤这一行。

**教训**：e2e 的失败有三种——operator 的 bug、测试的 bug、环境的 bug。区分它们
需要看 `kubectl get events` 和 operator 日志，而不是直接改代码。

---

## 7. 延伸阅读顺序

如果你想深入，按这个顺序读代码：

1. `api/v1alpha1/rediscluster_types.go` —— 看懂「期望状态」的完整形状，注意每个
   `+kubebuilder:validation` marker。
2. `internal/redis/topology.go` —— 两个解析函数。这是所有推理的输入。
3. `internal/redis/plan.go` 的 `ComputePlan` —— 决策树。配合 `plan_test.go` 读，
   每个 test 就是一个场景。
4. `internal/redis/executor.go` 的 `BuildOperationScript` —— 看脚本怎么生成，特别
   注意每个 case 开头的幂等检查。
5. `internal/controller/rediscluster_controller.go` 的 `Reconcile` —— 把上面所有
   东西串起来的编排。
6. `internal/controller/status.go` —— 状态写入的细节（为什么要 `Get` 再 `Update`、
   为什么 `statusEqual` 能省掉大量写）。
7. `docs/design.md` —— 时序图和状态机图。

---

## 8. 自测题

读完应该能回答：

1. 为什么 `ComputePlan` 用 `SlotsAssigned == 0` 判断「需要 bootstrap」，而不是
   `KnownNodes == 1`？
2. 如果 operator 在执行 `--cluster reshard` 的 Job 途中被 kill，重启后会做什么？
   会不会重复搬槽位？
3. 把 `spec.storage.size` 从 `1Gi` 改成 `2Gi`，哪些对象会变？为什么 STS 不会变？
4. 一个 Pod 被删除后换了 IP，operator 为什么选择 `add-node` 新 IP 而不是
   `del-node` 旧 IP？
5. 如果把 `publishNotReadyAddresses` 去掉，集群会在哪一步卡住？日志里会看到什么？
6. 为什么 `Reconcile` 在失败时返回 `(Result{RequeueAfter: d}, nil)` 而不是
   `(Result{}, err)`？（提示：controller-runtime 对返回 error 的条目有自己的指数
   退避，会和这里 30s→5m 的策略叠加，且 `Reconcile` 的 error 还会被计入
   `controller_runtime_reconcile_errors_total` 而触发告警）

答案都在上面的章节里。答不上来的题，回去读对应的那一节。
