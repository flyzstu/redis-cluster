# redis-operator 设计文档

本文档覆盖代码中不易直接看出的设计部分：调谐状态机、幂等策略，
以及扩缩容操作的精确时序。

## 总结（TL;DR）

- **短轮次、可重入**：每轮 Reconcile 只做一件事，写下观察结果，带显式延迟
  requeue；永不阻塞在集群操作上，永不返回非 nil error（失败 = Degraded +
  指数退避 30s..5m）。
- **三层幂等**：① 内容寻址的确定性 Job 名（同计划 = 查询而非重复变更）；
  ② 每个脚本内置"已完成即跳过"预检；③ 规划基于已成形视图而非 pod-0，
  且数量相等时绝不误删换 IP 的幽灵节点。
- **时序即安全**：扩容先加节点再显式 reshard 分槽；缩容先排空槽位、
  副本先走、主节点后删，StatefulSet 副本数被按住直到集群确认收缩。
- **密码零落盘**：只经 `REDISCLI_AUTH` 环境变量注入；节点配置写内存态
  tmpfs，逐字节十六进制转义；脚本/Pod spec/日志中永不出现密码。
- **status 与 spec 分离**：status 只走子资源、写前去重，稳态下 2 分钟
  复探不产生任何写。
- **可测试性**：`redis.Executor` 是唯一接缝；纯逻辑包零 K8s 依赖
  （覆盖率 96%/100%），真实行为由 kind e2e 验证。

## 1. 调谐状态机

每一轮都短小且可重入：只做*一个*工作单元，写下观察到的状态，然后带显式
延迟 requeue。任何一轮都不会阻塞在集群上。

```mermaid
stateDiagram-v2
    state "获取 CR" as Fetch
    state "对象已消失" as Gone
    state "删除中" as Deleting
    state "补 finalizer" as Finalizer
    state "清理" as Cleanup
    state "渲染+SSA" as Render
    state "等 Pod Ready" as WaitPods
    state "等操作 Job" as WaitOp
    state "探测" as Probe
    state "规划" as Plan
    state "派发操作" as Dispatch
    state "就绪" as Ready
    state "降级" as Degraded

    [*] --> Fetch
    Fetch --> Gone: NotFound
    Fetch --> Deleting: deletionTimestamp != nil
    Fetch --> Finalizer: 缺 finalizer
    Finalizer --> Render: finalizer 已存在
    Deleting --> Cleanup
    Cleanup --> Cleanup: StatefulSet 仍在终止中
    Cleanup --> [*]: finalizer 已移除

    Render --> WaitPods: 对象已应用
    WaitPods --> WaitPods: 有期望 Pod 未 Ready（10s）
    WaitPods --> WaitOp: 所有期望 Pod Ready

    WaitOp --> WaitOp: operation Job 运行中（10s）
    WaitOp --> Probe: 无进行中的操作

    Probe --> Probe: probe Job 运行中（5s）
    Probe --> Degraded: probe Job 失败
    Probe --> Plan: probe 输出解析完成

    Plan --> Ready: ActionNone 且 cluster_state=ok（2m 后复探）
    Plan --> Dispatch: 执行计划的第一个动作

    Dispatch --> WaitOp: Job 运行中
    Dispatch --> Degraded: Job 失败（退避）
    Dispatch --> Probe: Job 成功（5s 后重新规划）

    Degraded --> Fetch: requeue 30s..5m

    Gone --> [*]
```

### Phase（阶段）

| Phase | 含义 |
| :-- | :-- |
| `Pending` | 对象已应用，还没有任何 Pod Ready |
| `Creating` | 部分 Pod Ready，集群尚未 bootstrap（`cluster_slots_assigned == 0`） |
| `Scaling` | 正在增删节点或迁移槽位 |
| `Reconciling` | 正在均衡槽位 / 修复覆盖 |
| `Ready` | `cluster_state:ok`、槽位完整、节点数与主节点数均匹配 spec |
| `Degraded` | 上一轮失败；已按退避安排重试 |
| `Failed` | 预留：需要人工介入（目前不会自动产生） |

### Conditions（条件）

`Ready` 和 `ClusterFormed` 通过 `meta.SetStatusCondition` 独立设置：

| Condition | 为 True 的条件 |
| :-- | :-- |
| `Ready` | 集群已成形*且*匹配 spec（聚合判断） |
| `ClusterFormed` | `cluster_state:ok` 且 16384 个槽位全部分配 |
| `Progressing` | 有操作正在进行 |
| `Degraded` | 上一轮失败 |

这种分离让 operator 能区分"Pod 起来了但 Redis 从未组成集群"和
"一切正常"这两种状态。

### Requeue 节奏

| 场景 | 延迟 |
| :-- | :-- |
| 等待 Pod | 10s |
| probe Job 运行中 | 5s |
| operation Job 运行中 | 10s |
| 稳态复探 | 2m |
| status 写冲突 | 2s |
| finalizer 清理轮次 | 5s |
| 失败（连续第 n 次） | `min(30s · 2^(n-1), 5m)` |

Reconcile 返回 `(Result{RequeueAfter: …}, nil)`——*绝不*返回非 nil error。
返回 error 会把控制权交给 controller-runtime 的限速器，它算出的循环
比文档节奏快得多（实际上等于热循环）。

## 2. 幂等策略

三个相互独立的层次，因为丢失一轮调谐绝不能损坏运行中的集群。

### 2.1 确定性、内容寻址的 Job 名

```
<cr-name>-<kind>-<actionHash8>-a<attempt>
```

`actionHash` 是对动作所有唯一性要素的 FNV-64 哈希：kind、reason、
副本数、地址、角色意图（intents），以及每个迁移的源/目标/槽位。推论：

- **同一计划 → 同一 Job 名 → 是查询而非重复变更。**派发后崩溃的调谐
  重试时会找到已存在的 Job。
- **不同计划 → 不同名字**，被取代的动作永远不会被误认为当前动作。
- **失败的尝试 → attempt 计数器递增**，坏 Job 永远挡不住自己的替代者。

attempt 计数器存放在内存中的 `operationTracker` 里。丢了也没关系：
持久化记录是 Job 对象本身。

### 2.2 每个脚本内置幂等预检

每个生成的脚本开头都先读真实集群，工作已完成就直接短路：

| 动作 | 预检 |
| :-- | :-- |
| Bootstrap | `cluster_slots_assigned != 0` → `skipping create` |
| AddNodes | 地址已出现在 `CLUSTER NODES` → 跳过该节点；目标已属于某集群 → 跳过 |
| RemoveNodes | 节点 id 已解析不到 → `already removed` |
| Rotate | flags 已显示目标角色 → 跳过 |
| Fix | 16384 槽全部分配 → `skipping fix` |
| Rebalance | 算不出任何迁移 → `already balanced` |

### 2.3 基于已成形视图规划，而不是 pod-0

`ProbeResult.Best()` 优先取第一个"已分配槽位"的可达视图。没有这条规则，
刚换新 PVC 重新入集群的 Pod 会汇报一个空的单节点视图，基于它规划就会
要求一次 bootstrap——而面对一个已有 16384 槽的集群，这永远不可能成功。

同理，当节点数量已经匹配时，`ComputePlan` 绝不会删除"地址只是不在期望
集合中"的节点——重启后换了 IP 的 Pod 会留下一条过期的 gossip 条目，
这条目应当被*替换*，而不是删除。

## 3. Bootstrap 时序

```mermaid
sequenceDiagram
    participant R as 调谐器
    participant K as Kubernetes
    participant J as probe Job
    participant O as operation Job
    participant N as redis 节点

    R->>K: SSA 应用 ConfigMap、headless Service、client Service、STS、PDB
    R->>R: 每 10s requeue，直到所有 Pod Ready
    R->>J: 创建 probe Job
    J->>N: CLUSTER INFO / CLUSTER NODES（每个 pod）
    J-->>R: ##INFO / ##NODES 分段（经 pod 日志）
    R->>R: ParseClusterInfo + ParseClusterNodes
    R->>R: ComputePlan -> Bootstrap（slots_assigned == 0）
    R->>R: status.phase = Creating
    R->>O: 创建 <cr>-bs-<hash>-a0
    O->>N: redis-cli --cluster create ... --cluster-replicas N --cluster-yes
    R->>R: Job 运行期间每 10s requeue
    R->>O: Job 成功 -> 5s 后 requeue
    R->>J: 全新探测
    J-->>R: cluster_state:ok、16384 槽、6 节点
    R->>R: status.phase = Ready，Ready/ClusterFormed = True
```

## 4. 扩容（masters 3 → 5）

```mermaid
sequenceDiagram
    participant R as 调谐器
    participant S as StatefulSet
    participant O as operation Job
    participant N as 集群

    R->>S: replicas = 10（5 * (1+1)）
    R->>R: 等待序号 0..9 全部 Ready
    R->>N: 探测 -> 6 节点、16384 槽
    R->>R: ComputePlan -> AddNodes(4) + Rebalance
    R->>O: 序号 6、7 作为主节点 add-node
    O->>N: redis-cli --cluster add-node
    R->>R: requeue，再次探测
    R->>O: 序号 8、9 作为副本 add-node
    O->>N: --cluster add-node --cluster-slave --cluster-master-id
    R->>O: Rebalance（对 EvenSlotSplit(5) 执行 PlanRebalance）
    O->>N: --cluster reshard（显式槽位列表）
    R->>O: 探测 -> 10 节点，槽位差 <= 1
    R->>R: phase = Ready
```

关键细节：新主节点**空手**入集群，槽位只通过显式 reshard 迁移获得。
`--cluster reshard` 总是带 `--cluster-from/--cluster-to/--cluster-slots`
调用，绝不只靠 `--cluster-yes`，因此迁移的槽位集合是确定且可重复的。

## 5. 缩容（masters 5 → 3）

时序就是全部难点：删除一个还持有槽位的主节点等于销毁数据。

```mermaid
sequenceDiagram
    participant R as 调谐器
    participant S as StatefulSet
    participant O as operation Job
    participant N as 集群

    Note over R: spec.masters = 3，STS 仍有 10 副本
    R->>R: renderOwned 把 STS 副本按住在 10<br/>只要 status.knownNodes(10) > 期望(6)
    R->>N: 探测 -> 10 节点
    R->>R: ComputePlan -> RemoveNodes(4) + Rebalance
    R->>O: 先排空迁移（PlanDrain）再 del-node
    O->>N: --cluster reshard（牺牲者 -> 幸存者）
    O->>N: --cluster del-node（副本先走，主节点最后）
    R->>R: requeue，再次探测
    R->>R: status.knownNodes(6) == 期望(6)
    R->>S: replicas = 6（此时才允许缩 StatefulSet）
    R->>R: phase = Ready
```

`removalIntents` 把牺牲者排成副本优先，保证主节点的副本先于主节点本身
离开；`drainTransfers` 为主节点计算槽位迁移。

## 6. Pod 被删后的自愈

Pod 被删除产生 `Pod` delete 事件 → `mapPodToRedisCluster` 把所属 CR
入队（owner `ownerReference` 查找替代了已废弃的
`handler.EnqueueRequestForOwner`——当前 controller-runtime 版本里
它不再接受 scheme/RESTMapper）。

1. StatefulSet 重建 `pod-N`；若 PVC 还在，`nodes.conf` 恢复节点的集群
   身份，gossip 把它重新接回。
2. 若 IP 变了，探测会看到一条过期条目 + 一个缺失的期望地址 →
   对新地址执行 `AddNodes`（绝不对幽灵条目执行 `RemoveNodes`）。
3. 若槽位覆盖被破坏（主节点死了且故障切换未完成），计划返回 `Fix` →
   `redis-cli --cluster fix`。
4. PDB（`minAvailable: masters`）防止自愿中断把仲裁打掉。

## 7. Status 写入

Status 只通过 `status` 子资源写入，且永远是独立请求：

1. 重新 `Get` CR（拿到新鲜 `resourceVersion`）；
2. 对 `status` 应用变更函数；
3. `statusEqual` 判定无变化时整个跳过写入（这正是稳态复探每 2 分钟
   跑一次却不产生写的原因）；
4. `Status().Update`；遇到 `409 Conflict` 重新取一次再重试一回。

spec 变更从不与 status 同请求携带，因此渲染对象的 SSA patch 永远不会
与 status 写冲突。

## 8. 删除与 `deletionPolicy`

```
deletionTimestamp != nil
  ├─ finalizer 不存在           -> 直接返回
  ├─ StatefulSet 存在           -> 删除它，5s 后 requeue
  ├─ deletionPolicy = Delete    -> 删除 data-<cr>-N 各 PVC
  ├─ deletionPolicy = Retain    -> 保留 PVC，发 Normal 事件
  └─ 移除 finalizer             -> CR 消失
```

来自 `volumeClaimTemplates` 的 PVC **没有** `ownerReference`，垃圾回收器
不会动它们。这是刻意的：默认 `Retain`，因为静默丢失 Redis PVC 比泄漏
一个 PVC 更糟。`Delete` 只删名字精确匹配 `data-<cr>-<ordinal>` 的 PVC，
绝不会碰别的集群。

## 8.5 认证

`spec.auth.secretRef` 指向同命名空间的 Secret。设计约束：

1. **密码绝不落进任何可读对象。**不在 CR 里（只有引用）、不在 ConfigMap
   里（渲染器过滤 `requirepass`）、不在 Pod 参数或 Job 脚本里
   （这些在 `ps` / Pod spec / 日志中可见）。
2. **节点 Pod**：从 Secret 注入 `REDISCLI_AUTH` 环境变量；容器命令把挂载
   的基础配置拷到 tmpfs emptyDir，追加 `requirepass`/`masterauth`，密码
   **逐字节十六进制转义**（每字节 `\xHH`，经 `od | tr | sed`）。裸密码
   并不安全：redis.conf 自己的解析器会拒绝不配对的引号（"Unbalanced
   quotes in configuration line"——含 `"` 的密码实测触发），所以十六
   进制转义是对任意字节都有效的唯一编码。`exec redis-server` 保持 PID 1
   语义。运行时副本只存在于内存，绝不写 PVC。
3. **Job**：同一个环境变量；`redis-cli`（5.0 起）原生读取
   `REDISCLI_AUTH`，所有 `--cluster` 子命令无需改脚本即可认证。
4. **masterauth 是必选项**：没有它副本无法向主节点认证，复制会静默
   停止，而 `cluster_state` 依然是 `ok`。
5. **预检**：控制器在*渲染任何对象之前*校验 Secret 存在且键值非空；
   失败表现为 `Degraded` + `AuthSecretInvalid`，而不是 Pod 以
   `CreateContainerConfigError` 死掉。
6. **暂不支持轮换**：一旦 `status.clusterState` 已设置，webhook 拒绝
   `spec.auth` 变更。安全轮换需要在双密码窗口内对每个节点执行
   `CONFIG SET requirepass`；直接拒绝是诚实的做法，静默滚动 Pod 会在
   滚动中途打断复制。

## 9. 存储扩容

`volumeClaimTemplates` 不可变，所以应用 StatefulSet 时保留**线上**模板，
扩容直接打在 PVC 上（`expandPVCs`），要求 StorageClass 开启
`allowVolumeExpansion: true`。扩容失败只是一条 `Warning` 事件，绝不导致
调谐失败：其他方面健康的集群必须继续收敛。

校验 webhook 保证 `storage.size` 单调递增。

## 10. 可测试性

`redis.Executor` 是控制器与集群之间唯一的接缝：

```go
type Executor interface {
    Probe(ctx, ProbeRequest) (ProbeOutcome, error)
    EnsureOperation(ctx, OperationRequest) (OperationOutcome, error)
    ActiveOperation(ctx, OwnerRef) (string, bool, error)
}
```

生产使用 `JobExecutor`。单测覆盖纯逻辑和控制器辅助函数（退避、tracker、
status 去重、Ready 门禁）；真实集群行为——成形、自愈、扩容、认证、
webhook 拒绝、两种删除策略——由基于 kind 的 e2e 套件验证
（`make e2e-test`）。`internal/redis` 和 `internal/redis/render` 完全不
持有 K8s 客户端，这正是它们能达到 96% / 100% 覆盖率的原因。
