<img src="assets/icon.svg" width="64" height="64" alt="">

# redis-operator

一个生产级的 Kubernetes Operator，用于管理 [Redis Cluster](https://redis.io/docs/management/scaling/)：创建、扩缩容、自愈、重配置与状态上报——全部通过 `RedisCluster` 自定义资源完成。

- API 组/版本：`cache.example.com/v1alpha1`
- Kubebuilder v4 布局：`cmd/main.go` + `api/` + `internal/controller/`
- controller-runtime `v0.20.4`，Go `1.23`
- 所有写操作走 **Server-Side Apply**（`client.Apply` + `FieldOwner`）
- 所有 Redis 集群变更都在**短生命周期 Job** 中执行——绝不在 Reconcile 内联执行

## 架构

```mermaid
flowchart TB
    subgraph API["Kubernetes API"]
        CR["RedisCluster CR<br/>cache.example.com/v1alpha1"]
        WH["准入 Webhook<br/>default + validate"]
    end

    subgraph OP["redis-operator"]
        RC["RedisClusterReconciler"]
        REN["internal/redis/render<br/>ConfigMap · Service · STS · PDB · NetPol"]
        PLAN["internal/redis<br/>topology · slots · plan · conf · scripts"]
        EX["JobExecutor<br/>redis.Executor 实现"]
    end

    subgraph WORK["集群工作负载"]
        STS["StatefulSet (Parallel)"]
        PODS["redis Pod + PVC"]
        PROBE["probe Job<br/>CLUSTER INFO/NODES"]
        OPS["operation Job<br/>create / add-node / reshard / del-node"]
    end

    CR -->|watch| RC
    CR --> WH
    RC --> REN -->|SSA| STS
    STS --> PODS
    RC --> PLAN
    RC --> EX
    EX --> PROBE
    EX --> OPS
    PROBE -->|logs| EX
    OPS -->|status| EX
    PODS -->|gossip| PODS
    RC -->|Status subresource| CR
```

### 为什么用 Job 而不是 `exec`

集群操作（`--cluster create`、`reshard`、`del-node`）可能耗时数分钟。如果通过 SPDY `exec` 在 Reconcile 里跑，会阻塞工作队列，让 operator 失去响应。方案 B——带 `ttlSecondsAfterFinished` 的 Job——带来：

- **不阻塞**：Reconcile 只负责派发、requeue，稍后再读 Job 状态；
- **可审计**：每次变更都是一个带 label、annotation 和日志的 Job 对象；
- **可测试**：`redis.Executor` 是接口，单测中用 fake 实现；真实集群行为由 kind e2e 验证；
- **幂等**：Job 名字是确定性的（`<cr>-<kind>-<actionHash>-a<attempt>`），
  重复派发等于一次查询，而不是一次重复变更。

## 快速开始

```bash
# 1. 构建镜像并创建 kind 集群
make docker-build IMG=example.com/redis-operator:v0.0.1
kind create cluster --name redis-op

# 2. 安装 CRD + operator（webhook 需要 cert-manager）
make install
make deploy IMG=example.com/redis-operator:v0.0.1

# 3. 创建 3 主 3 从集群
kubectl apply -f config/samples/cache_v1alpha1_rediscluster.yaml

# 4. 观察收敛过程
kubectl get rediscluster demo -w
# NAME   STATUS   MASTERS   READY   AGE
# demo   Ready    3         True    95s
```

然后连接集群：

```bash
kubectl run redis-cli --rm -it --image=redis:7.2.4 --restart=Never -- \
  redis-cli -h demo-client -c cluster info
```

## CRUD 操作一览

| 操作 | 命令 |
| :-- | :-- |
| **C**reate | `kubectl apply -f config/samples/cache_v1alpha1_rediscluster.yaml` |
| **R**ead | `kubectl get rdc demo -o yaml`（短名 `rdc`） |
| **U**pdate | `kubectl patch rdc demo --type=merge -p '{"spec":{"masters":5}}'` |
| **D**elete | `kubectl delete rdc demo`（PVC 按 `spec.deletionPolicy` 处理） |

扩容（`masters: 3 → 5`）会新增 4 个 Pod、让两个新主节点入集群、各挂一个副本，然后 reshard 到均匀分布。缩容则相反：先排空多余主节点的槽位**再** `del-node`，且 StatefulSet 的副本数会被刻意按住，直到集群确认缩容完成。

修改 `spec.redisConfig` 或 `spec.clusterNodeTimeout` 会重写 ConfigMap；其内容哈希写入 Pod annotation，触发 StatefulSet 滚动重启，每个节点加载新配置。

## API

```yaml
apiVersion: cache.example.com/v1alpha1
kind: RedisCluster
metadata:
  name: demo
spec:
  masters: 3                  # >= 3，必须为奇数
  replicasPerMaster: 1        # 0..3
  image: redis:7.2.4          # 任何 >= 5.0 且支持 cluster 的 Redis
  imagePullPolicy: IfNotPresent
  port: 6379                  # cluster bus 是 port+10000 -> [1024,55535]
  resources:
    requests: { cpu: 100m, memory: 256Mi }
    limits:   { memory: 1Gi }
  storage:
    size: 1Gi                 # 只能扩大；缩小会被拒绝
    storageClassName: ""
  redisConfig:                # 受保护的键会被拒绝
    maxmemory-policy: allkeys-lru
    appendonly: "yes"
  clusterNodeTimeout: 5000
  podTemplate:
    annotations: {}
    tolerations: []
  deletionPolicy: Retain      # Retain | Delete
  networkPolicy:
    enabled: false
```

Status 上报的是集群的真实状态，不是猜测：

```yaml
status:
  phase: Ready                # Pending|Creating|Scaling|Reconciling|Ready|Degraded|Failed
  conditions:                 # Ready / Progressing / Degraded / ClusterFormed
  observedGeneration: 1
  clusterState: ok            # 原样透出 cluster_state
  clusterID: 3f8c...
  knownNodes: 6
  masters: 3
  replicas: 3
  slotsAssigned: 16384
  endpoints: [10.244.1.5:6379, ...]
  lastReconcileTime: "2026-01-02T03:04:05Z"
```

### 密码认证

```bash
kubectl create secret generic demo-auth --from-literal=password='s3cret'
```

```yaml
spec:
  auth:
    secretRef:
      name: demo-auth   # 与 RedisCluster 同一命名空间
      key: password     # 可省略，默认 "password"
```

之后 operator 会在每个节点上设置 `requirepass` **和** `masterauth`。
密码不会出现在 CR、ConfigMap 或任何 Pod 参数里：

- 节点 Pod 通过 `REDISCLI_AUTH`（Secret 注入的环境变量）拿到密码，启动时
  合入**内存态**运行时配置（tmpfs emptyDir 上的 `/run/redis/redis.conf`），
  密码逐字节十六进制转义（`\xHH`），引号、空格、换行都安全，
  也永远不会写到 PVC 上；
- probe/operation Job 拿到同样的环境变量，`redis-cli`（>= 5.0）原生读取，
  生成的脚本里不含任何密码。

限制（有意为之，由 webhook 强制）：

- 集群成形后（formed），`spec.auth` 不能新增、删除或修改——安全的密码
  轮换需要双密码窗口，暂未实现。请新建集群后迁移数据。
- 集群启动前 Secret 必须存在且值非空；否则 CR 报
  `Degraded`，原因为 `AuthSecretInvalid`。
- `spec.redisConfig` 里的 `requirepass` 依旧被拒绝：请使用 `spec.auth`。

不配置 `spec.auth` 时集群无认证运行——只有在 NetworkPolicy 之后才可接受。

### 受保护的 `redis.conf` 键

`cluster-enabled`、`cluster-config-file`、`cluster-announce-port`、
`cluster-announce-bus-port`、`port`、`dir`、`dbfilename`、`requirepass`。

校验 webhook 会带字段级错误信息拒绝它们；渲染器会再过滤一遍，作为纵深防御。

## 渲染出来的对象

都带 `app.kubernetes.io/{name=redis-cluster,instance=<cr>,managed-by=redis-operator}`、
controller `ownerReference`，并通过 SSA 应用：

| 对象 | 说明 |
| :-- | :-- |
| ConfigMap `<cr>-redis-conf` | `redis.conf`，键排序输出保证 diff 稳定 |
| Service `<cr>-headless` | `clusterIP: None`，`publishNotReadyAddresses: true` |
| Service `<cr>-client` | 客户端端口的 ClusterIP |
| StatefulSet `<cr>` | `podManagementPolicy: Parallel`，`serviceName` → headless，`volumeClaimTemplates` 来自 `spec.storage` |
| PodDisruptionBudget `<cr>` | `minAvailable: spec.masters` |
| NetworkPolicy `<cr>` | 仅当 `spec.networkPolicy.enabled` |

`publishNotReadyAddresses` 不是装饰：没有它，peer DNS 要等 Pod Ready 后才能解析，
而节点恰恰要等 gossip 通了才可能 Ready——经典的 bootstrap 死锁。

## 故障处理

- Reconcile **永不返回 Go error**：失败会变成 `phase: Degraded`、一条限流的
  `Warning` 事件，并按 `30s, 60s, 120s, 240s, 300s` 指数退避 requeue（5 分钟封顶）。
- `Ready` 和 `ClusterFormed` 是两个独立 condition，"Pod 起来了但集群没成形"
  这种状态可以精确表达。
- Status 通过 `status` subresource 写，与 spec 写分离，写前 re-fetch 避免冲突。
- 节点 Pod 出现 `ImagePullBackOff` / `CrashLoopBackOff` 时立即上报
  `Degraded`，不会无限等待。

## 开发

```bash
make manifests generate   # 生成 CRD/RBAC/webhook + deepcopy
make test                 # 纯单测（无需任何集群/控制面二进制）
make lint                 # golangci-lint
make e2e-test             # 基于 kind 的端到端测试（集成验证都在这）
```

刚接触 Operator 或刚进这个代码库？先读 [`docs/learning.md`](docs/learning.md)——
它讲解了设计决策、踩过的真实 bug（包括一个 `limits.cpu: 1Gi` 的默认值让所有节点
Pod 调度失败的案例），并附了一组动手实验。

纯逻辑包的测试覆盖率是最直观的质量信号：

```bash
go test -cover ./internal/redis/... 
# internal/redis         96.1%
# internal/redis/render 100.0%
```

## 故障排查

| 症状 | 可能原因 | 处理 |
| :-- | :-- | :-- |
| `phase: Pending` 卡住，没有 probe Job | Pod 未 Ready | `kubectl describe pod <cr>-0`；检查镜像拉取、PVC 绑定、资源限制 |
| `phase: Degraded`，事件 `PodStartupFailed` | `ImagePullBackOff` / `CrashLoopBackOff` | 修正 `spec.image` 或节点资源 |
| `phase: Degraded`，事件 `ProbeFailed` | probe Job 连不上 Redis | 检查 NetworkPolicy（`spec.networkPolicy.enabled`）、端口 `6379`、DNS |
| 丢节点后 `cluster_state:fail` | 主节点数不足以仲裁 | 恢复 Pod；operator 会重新加回并跑 `--cluster fix` |
| 缩容卡在 `Scaling` | 槽位还在多余节点上 | 看 operation Job 日志：`kubectl logs job/<cr>-rn-<hash>-a0` |
| Redis 5.x 扩容在 `Scaling` 里循环 | reshard 报 `Nodes don't agree about configuration!` | 已处理：新主节点执行 `CLUSTER BUMPEPOCH`，脚本在每次槽位转移间等待 gossip 收敛。旧版本构建已卡住的集群需手动 bump epoch 后等待收敛 |
| CR 卡在 `DeletionTimestamp` | finalizer 在等 StatefulSet | `kubectl get sts,pvc -n <ns>`；检查 PVC protection finalizer 是否卡住 |

## 目录结构

```
cmd/main.go                                  manager + webhook 装配
api/v1alpha1/                                CRD 类型、webhook、deepcopy
internal/controller/                         reconcile 主循环、status、job 管理
internal/redis/                              纯逻辑：topology、slots、plan、conf
internal/redis/render/                       所有对象的纯渲染函数
config/                                      kustomize：crd、rbac、webhook、manager
test/e2e/                                    kind 端到端测试
docs/design.md                               状态机、幂等性、时序图
docs/learning.md                             导览：心智模型、踩坑记录、练习
```
