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

package redis

// 本文件定义集群探测/操作的执行抽象（Executor 接口）及其全部纯逻辑：
// 请求/结果类型、probe 脚本生成与输出解析、operation 脚本生成、
// 确定性 Job 命名。真正的 K8s Job 创建在 internal/controller/job_executor.go。
// 本包不依赖任何 K8s 类型，因此可以脱离集群做单元测试。

import (
	"context"
	"fmt"
	"hash/fnv"
	"strconv"
	"strings"
	"time"
)

// BuildProbeScript 输出的 probe 分段标记。
const (
	probeSectionInfo  = "info"
	probeSectionNodes = "nodes"
)

// ProbeState 描述一次集群探测的生命周期。
type ProbeState int

const (
	// ProbeRunning：probe Job 已创建但尚未结束。
	ProbeRunning ProbeState = iota
	// ProbeDone：拿到了新鲜且可解析的输出。
	ProbeDone
	// ProbeFailed：probe Job 失败（拉镜像失败、崩溃等）。
	ProbeFailed
)

// OperationState 描述一个集群操作 Job 的生命周期。
type OperationState int

const (
	// OperationRunning：Job 存在且尚未结束。
	OperationRunning OperationState = iota
	// OperationSucceeded：Job 成功完成。
	OperationSucceeded
	// OperationFailed：Job 失败；控制器退避后以新的确定性名字
	// （attempt 计数器递增）重试。
	OperationFailed
)

// OwnerRef 标识拥有这些渲染 Job 的 RedisCluster，使 Job 随 CR 一起
// 被垃圾回收。刻意不含 K8s 类型，让本包保持零依赖。
type OwnerRef struct {
	Name      string
	Namespace string
	UID       string
}

// ProbeRequest 请求从每个目标地址读取新鲜的 CLUSTER INFO + CLUSTER NODES。
type ProbeRequest struct {
	// Targets 是按 StatefulSet 序号排列的 ip:port 地址。
	Targets []string
	// Labels 打在 probe Job 上（公共标签 + purpose）。
	Labels map[string]string
	// Owner 指向所属 RedisCluster。
	Owner OwnerRef
	// Image 是提供 redis-cli 的 redis 镜像。
	Image string
	// PullPolicy 作用于 probe 容器。
	PullPolicy string
	// AuthSecretName 非空时指定 Secret 名（与 Owner 同命名空间），
	// 其 AuthSecretKey 键持有密码，以 REDISCLI_AUTH 环境变量注入。
	AuthSecretName string
	// AuthSecretKey 是 Secret 中的键；空表示 "password"。
	AuthSecretKey string
}

// ProbeOutcome 是检查/启动一次探测的结果。
type ProbeOutcome struct {
	State   ProbeState
	Result  ProbeResult
	Message string
}

// ClusterView 是单个 Pod 汇报的集群视图。
type ClusterView struct {
	Info  ClusterInfo
	Nodes []Node
	// Unreachable 为 true 表示该 Pod 没有给出可用输出。
	Unreachable bool
	// ParseErr 携带非致命的解析失败信息。
	ParseErr string
}

// ProbeResult 按探测顺序聚合各 Pod 的视图。
type ProbeResult struct {
	// Order 保留目标（Pod 序号）顺序。
	Order []string
	// Views 把每个目标地址映射到它的视图。
	Views map[string]ClusterView
}

// Best 返回应当驱动规划的那个视图：第一个"已分配槽位（集群已成形）"
// 的可达视图；若没有，则退而取第一个可达视图。
//
// 优先已成形视图是"PVC 丢失后 Pod 重新入集群"场景能正确恢复的关键：
// pod-0 可能汇报一个空的单节点视图，而集群其余部分完全健康——
// 若按 pod-0 的视图规划，就会错误地要求一次永远不可能成功的 bootstrap。
func (r ProbeResult) Best() (ClusterInfo, []Node, bool) {
	_, info, nodes, ok := r.BestWithSource()
	return info, nodes, ok
}

// BestWithSource 与 Best 相同，但同时返回提供该视图的节点地址，
// 供控制器为后续操作 Job 选择健康的 seed 节点（避免 pod-0 换新 PVC
// 时把空节点自己当成 seed）。
func (r ProbeResult) BestWithSource() (string, ClusterInfo, []Node, bool) {
	for _, addr := range r.Order {
		v, ok := r.Views[addr]
		if !ok || v.Unreachable || v.ParseErr != "" {
			continue
		}
		if v.Info.SlotsAssigned > 0 && len(v.Nodes) > 0 {
			return addr, v.Info, v.Nodes, true
		}
	}
	for _, addr := range r.Order {
		v, ok := r.Views[addr]
		if !ok || v.Unreachable || v.ParseErr != "" {
			continue
		}
		if len(v.Nodes) > 0 {
			return addr, v.Info, v.Nodes, true
		}
	}
	return "", ClusterInfo{}, nil, false
}

// SelectSeed 为操作 Job 选择驱动 redis-cli --cluster 的 seed 地址。
//
// 规则：
//   - Bootstrap 时尚无成形集群，直接使用第一个非空期望地址（pod-0）；
//   - 其他动作必须避开本次待加入（可能是空 PVC 的 pod-0）、待移除、
//     或即将执行 cluster reset hard 的节点，优先复用刚刚给出已成形
//     视图的 preferredAddr，其次在 live 且健康的节点中选择。
func SelectSeed(action Action, preferredAddr string, desired DesiredTopology, live []Node) string {
	if action.Kind == ActionBootstrap {
		for _, addr := range desired.Addresses {
			if addr != "" {
				return addr
			}
		}
		return preferredAddr
	}

	excluded := make(map[string]bool, len(action.Addrs)+len(action.Intents))
	switch action.Kind {
	case ActionAddNodes, ActionRemoveNodes:
		for _, a := range action.Addrs {
			excluded[a] = true
		}
		for _, in := range action.Intents {
			excluded[in.Address] = true
		}
	case ActionRotate:
		for _, in := range action.Intents {
			if in.Master {
				// 升主节点会执行 del-node + cluster reset hard，绝不能当 seed。
				excluded[in.Address] = true
			}
		}
	}

	healthyLive := make(map[string]bool, len(live))
	anyLive := make(map[string]bool, len(live))
	for _, n := range live {
		addr := n.Address()
		anyLive[addr] = true
		if !n.Failed {
			healthyLive[addr] = true
		}
	}

	if preferredAddr != "" && !excluded[preferredAddr] && healthyLive[preferredAddr] {
		return preferredAddr
	}
	for _, addr := range desired.Addresses {
		if addr != "" && !excluded[addr] && healthyLive[addr] {
			return addr
		}
	}
	for _, n := range live {
		addr := n.Address()
		if addr != "" && !excluded[addr] && !n.Failed {
			return addr
		}
	}
	if preferredAddr != "" && !excluded[preferredAddr] && anyLive[preferredAddr] {
		return preferredAddr
	}
	for _, addr := range desired.Addresses {
		if addr != "" && !excluded[addr] {
			return addr
		}
	}
	if len(desired.Addresses) > 0 {
		return desired.Addresses[0]
	}
	return preferredAddr
}

// AnyReachable 报告是否至少有一个目标给出了应答。
func (r ProbeResult) AnyReachable() bool {
	for _, addr := range r.Order {
		if v, ok := r.Views[addr]; ok && !v.Unreachable {
			return true
		}
	}
	return false
}

// ParseProbeOutput 解析 BuildProbeScript 生成的脚本输出。
//
// 输出格式（按目标顺序，每个目标一段）：
//
//	##INFO <addr>
//	<cluster info 各行>
//	##NODES <addr>
//	<cluster nodes 各行>
//	##UNREACHABLE <addr>
func ParseProbeOutput(out string, targets []string) (ProbeResult, error) {
	res := ProbeResult{
		Order: append([]string(nil), targets...),
		Views: map[string]ClusterView{},
	}
	// 默认所有目标不可达，解析到有效输出才翻转。
	for _, t := range targets {
		res.Views[t] = ClusterView{Unreachable: true}
	}

	var (
		curAddr    string
		curSection string // probeSectionInfo | probeSectionNodes | ""
		infoBuf    strings.Builder
		nodesBuf   strings.Builder
		sawMarker  bool
	)

	// flush 把当前缓冲的段解析进对应地址的视图。
	flush := func() {
		if curAddr == "" {
			return
		}
		v := res.Views[curAddr]
		if curSection == probeSectionInfo && infoBuf.Len() > 0 {
			info, err := ParseClusterInfo(infoBuf.String())
			if err != nil {
				v.ParseErr = err.Error()
			} else {
				v.Info = info
				v.Unreachable = false
			}
		}
		if curSection == probeSectionNodes && nodesBuf.Len() > 0 {
			nodes, err := ParseClusterNodes(nodesBuf.String())
			if err != nil {
				if v.ParseErr == "" {
					v.ParseErr = err.Error()
				}
			} else {
				v.Nodes = nodes
				v.Unreachable = false
			}
		}
		res.Views[curAddr] = v
		infoBuf.Reset()
		nodesBuf.Reset()
	}

	// 逐行状态机：遇到分段标记就 flush 上一段并切换当前段。
	for _, line := range strings.Split(out, "\n") {
		switch {
		case strings.HasPrefix(line, "##INFO "):
			flush()
			sawMarker = true
			curAddr = strings.TrimSpace(strings.TrimPrefix(line, "##INFO "))
			curSection = probeSectionInfo
			infoBuf.Reset()
			nodesBuf.Reset()
		case strings.HasPrefix(line, "##NODES "):
			flush()
			sawMarker = true
			curAddr = strings.TrimSpace(strings.TrimPrefix(line, "##NODES "))
			curSection = probeSectionNodes
			infoBuf.Reset()
			nodesBuf.Reset()
		case strings.HasPrefix(line, "##UNREACHABLE "):
			flush()
			sawMarker = true
			curAddr = strings.TrimSpace(strings.TrimPrefix(line, "##UNREACHABLE "))
			curSection = ""
			res.Views[curAddr] = ClusterView{Unreachable: true}
		default:
			if curAddr == "" {
				continue
			}
			switch curSection {
			case probeSectionInfo:
				infoBuf.WriteString(line)
				infoBuf.WriteByte('\n')
			case probeSectionNodes:
				nodesBuf.WriteString(line)
				nodesBuf.WriteByte('\n')
			}
		}
	}
	flush()

	if !sawMarker {
		return res, fmt.Errorf("probe output has no section markers")
	}
	return res, nil
}

// BuildProbeScript 渲染 probe Job 执行的 shell 脚本。它查询每个目标，
// 且绝不因单个 Pod 不可达而让 Job 失败：失败按目标逐个上报，
// 一个正在重启的 Pod 不能破坏对整个集群的探测。
func BuildProbeScript(targets []string) string {
	var b strings.Builder
	b.WriteString("set -u\n")
	for _, t := range targets {
		host, port := splitHostPort(t)
		fmt.Fprintf(&b, "h=%q; p=%q\n", host, port)
		b.WriteString("info=$(redis-cli -h \"$h\" -p \"$p\" cluster info 2>&1 || true)\n")
		b.WriteString("case \"$info\" in\n")
		b.WriteString("  *cluster_state:*) printf '##INFO %s\\n%s\\n' " + fmt.Sprintf("%q", t) + " \"$info\";;\n")
		b.WriteString("  *) printf '##UNREACHABLE %s\\n' " + fmt.Sprintf("%q", t) + ";;\n")
		b.WriteString("esac\n")
		b.WriteString("case \"$info\" in\n")
		b.WriteString("  *cluster_state:*)\n")
		b.WriteString("    nodes=$(redis-cli -h \"$h\" -p \"$p\" cluster nodes 2>&1 || true)\n")
		b.WriteString("    case \"$nodes\" in\n")
		b.WriteString("      *myself*) printf '##NODES %s\\n%s\\n' " + fmt.Sprintf("%q", t) + " \"$nodes\";;\n")
		b.WriteString("      *) printf '##UNREACHABLE %s\\n' " + fmt.Sprintf("%q", t) + ";;\n")
		b.WriteString("    esac\n")
		b.WriteString("    ;;\n")
		b.WriteString("esac\n")
	}
	b.WriteString("exit 0\n")
	return b.String()
}

// OperationRequest 描述要运行的一个集群操作 Job。
type OperationRequest struct {
	Action Action
	// Seed 是驱动 redis-cli --cluster 的集群内地址
	// （永远选一个不会被移除的期望 Pod）。
	Seed string
	// Attempt 区分同一动作的多次重试，失败的 Job 永远不会挡住
	// 自己的替代者。
	Attempt int
	// NotBefore 非零时，完成时间不晚于 NotBefore 的旧成功 Job 视为
	// 上一收敛周期的历史残留（仍在 TTL 期内），EnsureOperation 会
	// 跳过它们并推进 attempt 编号，避免像 ActionFix 这类固定哈希动作
	// 在 600s TTL 内二次触发时误命中旧成功 Job。
	NotBefore time.Time
	// Labels 打在 Job 上。
	Labels map[string]string
	// Owner 指向所属 RedisCluster。
	Owner OwnerRef
	// Image 是提供 redis-cli 的 redis 镜像。
	Image string
	// PullPolicy 作用于操作容器。
	PullPolicy string
	// AuthSecretName / AuthSecretKey 与 ProbeRequest 一致：设置后 Job
	// 容器从 Secret 获得 REDISCLI_AUTH，所有 redis-cli 调用（包括
	// --cluster 子命令）都能认证，而密码绝不出现在脚本或 Pod spec 里。
	AuthSecretName string
	// AuthSecretKey 是 Secret 中的键；空表示 "password"。
	AuthSecretKey string
}

// OperationOutcome 是检查/启动一次操作的结果。
type OperationOutcome struct {
	State   OperationState
	JobName string
	Attempt int
	Message string
}

// ActionHash 返回动作所有唯一性要素的稳定短哈希；它构成确定性
// Job 名的一部分，使相同动作的重复派发是幂等查询而非重复 Job。
func ActionHash(a Action) string {
	h := fnv.New64a()
	// hash.Hash.Write 永不返回错误，这里显式丢弃返回值，
	// 而不是让 errcheck 静默忽略。
	write := func(format string, args ...any) {
		_, _ = fmt.Fprintf(h, format, args...)
	}
	write("%s|%s|%d|", a.Kind, a.Reason, a.ReplicaCount)
	for _, x := range a.Addrs {
		write("a:%s,", x)
	}
	for _, in := range a.Intents {
		write("i:%s/%v/%s,", in.Address, in.Master, in.MasterAddress)
	}
	for _, t := range a.Transfers {
		write("t:%s>%s#%d,", t.SourceID, t.TargetID, len(t.Slots))
		for _, s := range t.Slots {
			write("%d.", s)
		}
	}
	return fmt.Sprintf("%08x", h.Sum64()&0xffffffff)
}

// OperationName 生成一次操作尝试的确定性 Job 名。
//
// K8s 会把 Job 的 Pod 名派生为 "<job>-<5 个随机字符>"，而 Pod 名必须
// 装进一个 DNS label（63 字符），所以 CR 名会被截断，给
// "-<kind>-<hash8>-a<attempt>" 加 Pod 后缀（6 字符）留出空间。
// 预算按 attempt 的实际位数计算，attempt 很大的重试也绝不会超限。
func OperationName(rcName string, req OperationRequest) string {
	kind := map[ActionKind]string{
		ActionBootstrap:   "bs",
		ActionAddNodes:    "an",
		ActionRemoveNodes: "rn",
		ActionRotate:      "ro",
		ActionFix:         "fx",
		ActionRebalance:   "rb",
	}[req.Action.Kind]
	if kind == "" {
		kind = "op"
	}
	suffix := fmt.Sprintf("-%s-%s-a%d", kind, ActionHash(req.Action), req.Attempt)
	const maxPodName = 63
	const podSuffix = 6 // "-<5 个随机字符>"
	base := rcName
	if budget := maxPodName - podSuffix - len(suffix); budget > 0 && len(base) > budget {
		base = base[:budget]
	}
	return base + suffix
}

// BuildOperationScript 渲染一个集群操作的 shell 脚本。
// 每个脚本都以基于 CLUSTER INFO / CLUSTER NODES 的幂等预检开头，
// 使重试（或已收敛的集群）成为 no-op，而不是重复变更。
func BuildOperationScript(action Action, seed string) (string, error) {
	seedHost, seedPort := splitHostPort(seed)
	if seedHost == "" || seedPort == "" {
		return "", fmt.Errorf("invalid seed address %q: want ip:port", seed)
	}

	var b strings.Builder
	b.WriteString("set -eu\n")
	fmt.Fprintf(&b, "SEED_HOST=%q\nSEED_PORT=%q\n", seedHost, seedPort)
	b.WriteString(`seed_info() { redis-cli -h "$SEED_HOST" -p "$SEED_PORT" cluster info 2>&1 || true; }
seed_nodes() { redis-cli -h "$SEED_HOST" -p "$SEED_PORT" cluster nodes 2>&1 || true; }
# lookup_id <addr> -> cluster node id as seen from the seed
lookup_id() { seed_nodes | awk -v a="$1" 'index($2, a "@") == 1 {print $1; exit}'; }
# lookup_flags <addr> -> flag field as seen from the seed
lookup_flags() { seed_nodes | awk -v a="$1" 'index($2, a "@") == 1 {print $3; exit}'; }
slots_assigned() { seed_info | tr -d '\r' | awk -F: '/^cluster_slots_assigned/{print $2}'; }
`)
	b.WriteString("case \"$(slots_assigned)\" in ''|*[!0-9]*) echo \"cannot read cluster state\" >&2; exit 1;; esac\n")

	switch action.Kind {
	case ActionBootstrap:
		// 幂等预检：已有槽位说明集群已创建，直接跳过。
		fmt.Fprintf(&b, "if [ \"$(slots_assigned)\" != \"0\" ]; then echo \"cluster already has slots; skipping create\"; exit 0; fi\n")
		b.WriteString("redis-cli --cluster create")
		for _, a := range action.Addrs {
			fmt.Fprintf(&b, " %s", a)
		}
		fmt.Fprintf(&b, " --cluster-replicas %d --cluster-yes\n", action.ReplicaCount)

	case ActionAddNodes:
		if len(action.Intents) == 0 {
			return "", fmt.Errorf("AddNodes requires intents")
		}
		b.WriteString("seed_id() { lookup_id \"$1\"; }\n")
		for _, in := range action.Intents {
			fmt.Fprintf(&b, "echo 'joining %s'\n", in.Address)
			// 幂等：从 seed 视图看已是集群成员 -> 跳过。
			fmt.Fprintf(&b, "if [ -n \"$(lookup_id %q)\" ]; then echo 'already a member: %s'; fi\n", in.Address, in.Address)
			fmt.Fprintf(&b, "if [ -z \"$(lookup_id %q)\" ]; then\n", in.Address)
			host, port := splitHostPort(in.Address)
			// 目标自己已知 >1 个节点说明它已属于别的集群，不能再加入。
			fmt.Fprintf(&b, "  tn=$(redis-cli -h %q -p %q cluster info 2>/dev/null | tr -d '\\r' | awk -F: '/^cluster_known_nodes/{print $2}' || true)\n", host, port)
			fmt.Fprintf(&b, "  if [ \"${tn:-1}\" -gt 1 ] 2>/dev/null; then echo 'target already clustered: %s'; else\n", in.Address)
			if in.Master {
				fmt.Fprintf(&b, "    redis-cli --cluster add-node %q %q\n", in.Address, seed)
				// 新加入的主节点 configEpoch 从 0 开始。Redis 的
				// `--cluster check` 在节点间配置不一致时拒绝 reshard，
				// 而旧版本服务端（5.0.8 实测）不会自动抬升新节点的
				// epoch：只认显式的 CLUSTER BUMPEPOCH。少了这一步，
				// 每次 reshard 都以 "[ERR] Nodes don't agree about
				// configuration!" 中止，operator 永远循环重规划同一批
				// 迁移。对新版本服务端 bump 无害：只是多花一轮。
				fmt.Fprintf(&b, "    redis-cli -h %q -p %q cluster bumpepoch >/dev/null || true\n", host, port)
			} else {
				if in.MasterAddress == "" {
					return "", fmt.Errorf("replica intent for %s has no master address", in.Address)
				}
				fmt.Fprintf(&b, "    mid=$(lookup_id %q)\n", in.MasterAddress)
				fmt.Fprintf(&b, "    if [ -z \"$mid\" ]; then echo 'master %s not found in cluster' >&2; exit 1; fi\n", in.MasterAddress)
				fmt.Fprintf(&b, "    redis-cli --cluster add-node %q %q --cluster-slave --cluster-master-id \"$mid\"\n", in.Address, seed)
			}
			b.WriteString("  fi\nfi\n")
		}

	case ActionRemoveNodes:
		if len(action.Intents) == 0 {
			return "", fmt.Errorf("RemoveNodes requires intents")
		}
		// 先排空主节点槽位（reshard），再逐个 del-node。
		if err := writeReshardTransfers(&b, action.Transfers); err != nil {
			return "", err
		}
		for _, in := range action.Intents {
			fmt.Fprintf(&b, "id=$(lookup_id %q)\n", in.Address)
			fmt.Fprintf(&b, "if [ -z \"$id\" ]; then echo 'already removed: %s'; else\n", in.Address)
			fmt.Fprintf(&b, "  redis-cli --cluster del-node %q \"$id\"\n", seed)
			b.WriteString("fi\n")
		}

	case ActionRotate:
		if len(action.Intents) == 0 {
			return "", fmt.Errorf("rotate requires intents")
		}
		// 先排空：降级绝不能留下一个还持有槽位的主节点。
		if err := writeReshardTransfers(&b, action.Transfers); err != nil {
			return "", err
		}
		for _, in := range action.Intents {
			host, port := splitHostPort(in.Address)
			if in.Master {
				// 提升：先 forget 旧条目，hard reset 让节点丢掉副本
				// 身份（和过期数据），再作为主节点重新加入。数据会在
				// 后续 rebalance 的槽位迁移中回来。
				fmt.Fprintf(&b, "echo 'promoting %s'\n", in.Address)
				fmt.Fprintf(&b, "id=$(lookup_id %q)\n", in.Address)
				fmt.Fprintf(&b, "flags=$(lookup_flags %q)\n", in.Address)
				fmt.Fprintf(&b, "case \"$flags\" in *master*) echo 'already a primary: %s';; *)\n", in.Address)
				fmt.Fprintf(&b, "  if [ -n \"$id\" ]; then redis-cli --cluster del-node %q \"$id\"; fi\n", seed)
				fmt.Fprintf(&b, "  redis-cli -h %q -p %q cluster reset hard\n", host, port)
				b.WriteString("  sleep 1\n")
				fmt.Fprintf(&b, "  redis-cli --cluster add-node %q %q\n", in.Address, seed)
				// 与 AddNodes 保持一致：显式抬升新主节点 configEpoch，防止
				// Redis 5.x 后续 reshard 因 configEpoch=0 报配置不一致。
				fmt.Fprintf(&b, "  redis-cli -h %q -p %q cluster bumpepoch >/dev/null || true\n", host, port)
				b.WriteString("esac\n")
			} else {
				// 降级：槽位已在上面排空，现在挂为副本。
				if in.MasterAddress == "" {
					return "", fmt.Errorf("demote intent for %s has no master address", in.Address)
				}
				fmt.Fprintf(&b, "echo 'demoting %s'\n", in.Address)
				fmt.Fprintf(&b, "mid=$(lookup_id %q)\n", in.MasterAddress)
				fmt.Fprintf(&b, "if [ -z \"$mid\" ]; then echo 'master %s not found' >&2; exit 1; fi\n", in.MasterAddress)
				fmt.Fprintf(&b, "redis-cli -h %q -p %q cluster replicate \"$mid\"\n", host, port)
			}
		}

	case ActionFix:
		// 幂等预检：16384 槽全覆盖就无需修复。
		fmt.Fprintf(&b, "if [ \"$(slots_assigned)\" = \"%d\" ]; then echo 'coverage already complete; skipping fix'; exit 0; fi\n", TotalSlots)
		fmt.Fprintf(&b, "redis-cli --cluster fix %q\n", seed)

	case ActionRebalance:
		// 迁移列表为空说明规划器认为需要 rebalance 但算不出任何移动
		// （已经均衡）：按 no-op 成功处理。
		if len(action.Transfers) == 0 {
			b.WriteString("echo 'cluster already balanced; nothing to move'\nexit 0\n")
			break
		}
		if err := writeReshardTransfers(&b, action.Transfers); err != nil {
			return "", err
		}

	default:
		return "", fmt.Errorf("unknown action kind %q", action.Kind)
	}

	b.WriteString("echo 'operation done'\nexit 0\n")
	return b.String(), nil
}

// writeReshardTransfers 为每个迁移生成一步 reshard。管道喂入 `yes`
// 是因为 --cluster reshard 带显式 from/to/slots 运行时会要求确认；
// redis-cli 不需要确认时会忽略 stdin。
func writeReshardTransfers(b *strings.Builder, transfers []TransferPlan) error {
	// 每次 `--cluster reshard` 都先跑 `--cluster check`，而上一次
	// reshard 的拓扑变更还在通过 gossip 传播时，check 会以
	// "[ERR] Nodes don't agree about configuration!" 中止。
	//
	// 因此背靠背连续多次 reshard 会在第二次失败（7.2.4 和 5.0.8 均
	// 复现；5.0.8 的窗口只是更宽）。operator 随后重新规划、算出略
	// 有不同的迁移集合，永远循环。在迁移之间等待共识收敛，正是
	// 多步 reshard 可靠的关键。
	writeReshardWait(b)
	for _, t := range transfers {
		if t.SourceID == "" || t.TargetID == "" {
			return fmt.Errorf("transfer missing endpoints: %+v", t)
		}
		if len(t.Slots) == 0 {
			continue
		}
		fmt.Fprintf(b, "echo 'resharding %d slots %s -> %s'\n", len(t.Slots), t.SourceID, t.TargetID)
		fmt.Fprintf(b, "printf 'yes\\n' | redis-cli --cluster reshard \"$SEED_HOST:$SEED_PORT\" --cluster-from %s --cluster-to %s --cluster-slots %d --cluster-pipeline 64\n",
			t.SourceID, t.TargetID, len(t.Slots))
		writeReshardWait(b)
	}
	return nil
}

// writeReshardWait 生成一段有界等待，直到集群中每个节点汇报的
// 槽位映射完全一致。
//
// 为什么需要：`redis-cli --cluster reshard` 开头会跑 `--cluster check`，
// 而上一次 reshard 的拓扑变更还在 gossip 传播时，check 会以
// "[ERR] Nodes don't agree about configuration!" 中止。背靠背连续
// 多次 reshard 因此在第二次失败（7.2.4 和 5.0.8 均复现；5.0.8 的
// gossip 窗口只是更宽），operator 对着半收敛的视图重新规划、算出
// 不同的迁移集合，永远循环。
//
// 签名是"逐节点"计算的（seed 的 CLUSTER NODES 给出所有节点地址，
// 再逐个询问每个节点自己的视图）然后互相比对：只在单个节点的输出
// 内部比对的话，每个持槽节点永远各占一行，根本检测不出分歧。
//
// 等待有上界，真正坏掉的集群会让 Job 响亮地失败，而不是挂到
// activeDeadlineSeconds 超时。
func writeReshardWait(b *strings.Builder) {
	attempts := itoa(clusterConfigWaitAttempts)
	b.WriteString("i=0; while [ $i -lt " + attempts + " ]; do ")
	// 逐节点签名："<nodeid>:<slots>,..."（仅持槽节点），排序后比对。
	b.WriteString(`sigs=""; `)
	b.WriteString(`for addr in $(seed_nodes | awk '{print $2}' | sed 's/@.*//'); do `)
	b.WriteString(`h=${addr%:*}; p=${addr#*:}; `)
	b.WriteString(`s=$(redis-cli -h "$h" -p "$p" cluster nodes 2>/dev/null | `)
	b.WriteString(`awk '{n=$1; s=""; for(i=9;i<=NF;i++) if(substr($i,1,1)!="[") s=s (s==""?"":",") $i; if(s!="") print n":"s}' | sort | tr '
' '/'); `)
	b.WriteString(`sigs="$sigs$s
"; done; `)
	b.WriteString(`n=$(printf "%b" "$sigs" | grep -c . ); u=$(printf "%b" "$sigs" | grep . | sort -u | wc -l | tr -d ' '); `)
	b.WriteString(`if [ "$u" -le 1 ] && [ "$n" -ge 1 ]; then break; fi; sleep 1; i=$((i+1)); done`)
	b.WriteString("\n")
	b.WriteString("if [ $i -ge " + attempts + " ]; then echo 'cluster config did not converge' >&2; exit 1; fi\n")
}

// itoa 是个小助手，让生成的 shell 常量保持可读。
func itoa(n int) string { return strconv.Itoa(n) }

// clusterConfigWaitAttempts 限定脚本在两次 reshard 之间等待 gossip
// 收敛的最长时间（秒）。
const clusterConfigWaitAttempts = 30

// splitHostPort 从右侧切分 "ip:port"，使 IPv6 字面量也能正确处理。
func splitHostPort(addr string) (string, string) {
	idx := strings.LastIndexByte(addr, ':')
	if idx < 0 {
		return addr, ""
	}
	return addr[:idx], addr[idx+1:]
}

// Executor 抽象集群探测与操作执行，使控制器既能对着 fake 做测试，
// 也能在生产中跑真实 K8s Job（方案 B：带 TTL 的 Job，绝不让
// reshard 阻塞调谐循环）。
type Executor interface {
	// Probe 创建/检查新鲜度探测 Job 并返回其状态。
	Probe(ctx context.Context, req ProbeRequest) (ProbeOutcome, error)
	// EnsureOperation 创建或检查确定性命名的操作 Job。
	EnsureOperation(ctx context.Context, req OperationRequest) (OperationOutcome, error)
	// ActiveOperation 报告该集群是否还有操作 Job 在运行，
	// 使探测永远不会与进行中的变更竞争。
	ActiveOperation(ctx context.Context, owner OwnerRef) (string, bool, error)
}
