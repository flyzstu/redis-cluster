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

// 本文件是收敛规划器（纯逻辑，不依赖 K8s API）：
// 输入"真实集群视图（CLUSTER INFO/NODES）+ 期望拓扑（spec 推导）"，
// 输出一个有序动作列表 Plan。控制器每轮只执行第一个动作，完成后重新规划。

import (
	"fmt"
	"sort"
)

// ActionKind 枚举控制器可执行的所有顶层收敛动作。
type ActionKind string

const (
	// ActionBootstrap 在全新集群上执行 `redis-cli --cluster create`。
	ActionBootstrap ActionKind = "Bootstrap"
	// ActionAddNodes 把缺失的 Pod 加入集群（新主节点和新副本）。
	// 也覆盖 PVC 丢失后 Pod 重新入集群的场景。
	ActionAddNodes ActionKind = "AddNodes"
	// ActionRemoveNodes 缩容：先排空主节点槽位，再逐个 del-node。
	ActionRemoveNodes ActionKind = "RemoveNodes"
	// ActionRotate 改变已在集群内节点的角色（仅当 masters 和 replicas
	// 反向变化、总节点数不变时才需要）。
	ActionRotate ActionKind = "Rotate"
	// ActionFix 修复槽位覆盖（bootstrap 中断、故障切换残留等）。
	ActionFix ActionKind = "Fix"
	// ActionRebalance 在现有主节点间均匀重分布槽位。
	ActionRebalance ActionKind = "Rebalance"
	// ActionNone 表示真实集群已经与期望状态一致。
	ActionNone ActionKind = "None"
)

// NodeIntent 描述一个节点应当以何种身份存在于集群中。
type NodeIntent struct {
	// Address 是 Pod 的 ip:port（来自 K8s API 的当前 Pod IP）。
	Address string
	// Master 为 true 表示该节点必须持有槽位（主节点）。
	Master bool
	// MasterAddress 仅副本使用：它必须挂到的主节点地址。
	MasterAddress string
}

// DesiredTopology 是从 RedisClusterSpec 推导的目标拓扑。它只钉死
// 节点"数量"和地址；哪个真实节点担任哪个角色，要对照真实集群决定，
// 这样已有节点永远不会翻转角色（翻转需要 del-node + cluster reset +
// 重新加入，代价极大）。
type DesiredTopology struct {
	Masters           int
	ReplicasPerMaster int
	// Addresses 按 StatefulSet 序号顺序存放当前 Pod IP。
	Addresses []string
}

// TotalNodes 返回期望节点总数：masters × (1 + replicasPerMaster)。
func (d DesiredTopology) TotalNodes() int {
	return d.Masters * (1 + d.ReplicasPerMaster)
}

// BuildDesiredTopology 记录期望数量和按序号排列的 Pod 地址。
// address(i) 必须返回 pod-<i> 的"当前" ip:port。
func BuildDesiredTopology(masters, replicasPerMaster int, address func(index int) string) DesiredTopology {
	d := DesiredTopology{
		Masters:           masters,
		ReplicasPerMaster: replicasPerMaster,
	}
	total := masters * (1 + replicasPerMaster)
	for i := 0; i < total; i++ {
		d.Addresses = append(d.Addresses, address(i))
	}
	return d
}

// Action 是控制器要执行的一个工作单元。
type Action struct {
	Kind ActionKind
	// Addrs 是涉及的地址，按 Pod 序号排列。
	Addrs []string
	// Intents 为 AddNodes/RemoveNodes/Rotate 携带角色与挂载目标。
	Intents []NodeIntent
	// ReplicaCount 在 bootstrap 时传给 --cluster-replicas。
	ReplicaCount int
	// Transfers 是显式的槽位迁移步骤（reshard），用于
	// RemoveNodes（排空）、Rotate（降级前排空）和 Rebalance。
	Transfers []TransferPlan
	// Reason 是供事件/日志使用的人类可读解释。
	Reason string
}

// Plan 是一轮调谐的完整收敛计划。控制器按顺序执行动作，
// 每完成一个就重新规划。
type Plan struct {
	Actions []Action
	// Desired 是本计划瞄准的拓扑。
	Desired DesiredTopology
}

// String 输出计划摘要，供日志使用。
func (p Plan) String() string {
	if len(p.Actions) == 0 {
		return "plan: nothing to do"
	}
	kinds := make([]string, 0, len(p.Actions))
	for _, a := range p.Actions {
		kinds = append(kinds, string(a.Kind))
	}
	return fmt.Sprintf("plan: %v", kinds)
}

// ComputePlan 检查真实集群，返回使其收敛到 desired 所需的动作。
//
// 决策树（与控制器状态机一一对应）：
//  1. 任何地方都没有分配槽位            -> Bootstrap
//  2. 期望地址在真实集群中缺失          -> AddNodes（有新主节点加入时
//     追加 Rebalance）。覆盖扩容、PVC 丢失后重新入集群、从未入过集群
//     的新 Pod。
//  3. 真实地址不在期望集合中            -> RemoveNodes（+ Rebalance）。
//     仅当真实数量超过期望数量、或所有缺失 Pod 都已重新加入时才会
//     走到这里——因此"只是重启换了 IP 的 Pod"（残留 gossip 幽灵条目）
//     永远不会被误删。
//  4. 总数匹配但主节点数不对            -> Rotate（+ Rebalance）。
//     只在 masters/replicas 组合变更时发生。
//  5. 槽位覆盖不完整                    -> Fix（+ Rebalance）
//  6. 主节点间槽位不均                  -> Rebalance
//  7. 一切匹配                          -> None
//
// 探测注意：控制器从单个 Pod 读取 CLUSTER INFO / CLUSTER NODES；
// bootstrap 之前该视图只含这一个 Pod，所以 bootstrap 判定依据是
// SlotsAssigned，绝不能依据节点数量。
func ComputePlan(info ClusterInfo, live []Node, desired DesiredTopology) Plan {
	plan := Plan{Desired: desired}
	liveCount := len(live)
	liveAddrs := addressSet(live)
	liveMasters := liveMasterNodes(live)

	// 1. 全新集群：Pod 以 cluster-enabled 运行，但还没有任何槽位。
	if info.SlotsAssigned == 0 {
		plan.Actions = append(plan.Actions, Action{
			Kind:         ActionBootstrap,
			Addrs:        append([]string(nil), desired.Addresses...),
			ReplicaCount: desired.ReplicasPerMaster,
			Reason:       "no hash slots assigned yet; creating the cluster",
		})
		return plan
	}

	// 2. 缺失 Pod：扩容或重新入集群。
	missing := missingAddrs(desired, liveAddrs)
	if len(missing) > 0 {
		intents := assignRoles(missing, desired, liveMasters)
		newPrimaries := 0
		for _, in := range intents {
			if in.Master {
				newPrimaries++
			}
		}
		plan.Actions = append(plan.Actions, Action{
			Kind:         ActionAddNodes,
			Addrs:        missing,
			Intents:      intents,
			ReplicaCount: desired.ReplicasPerMaster,
			Reason: fmt.Sprintf("%d/%d nodes present; joining %d missing node(s)",
				liveCount, desired.TotalNodes(), len(missing)),
		})
		// 有新主节点加入才需要 rebalance 给它们分槽位。
		if newPrimaries > 0 {
			plan.Actions = append(plan.Actions, Action{
				Kind:   ActionRebalance,
				Reason: "give slots to the new primaries",
			})
		}
		return plan
	}

	// 3. 多余 Pod：缩容。数量相等时那些"多余"条目只是换了 IP 的 Pod
	// 留下的 gossip 幽灵；只有替代者已入集群（分支 2 处理过）、即
	// 真实数量超过期望数量时，才允许移除。
	extra := extraAddrs(desired, liveAddrs)
	if len(extra) > 0 && liveCount > desired.TotalNodes() {
		intents := removalIntents(extra, live)
		plan.Actions = append(plan.Actions, Action{
			Kind:      ActionRemoveNodes,
			Addrs:     extra,
			Intents:   intents,
			Transfers: drainTransfers(intents, live),
			Reason:    fmt.Sprintf("%d/%d nodes present; removing %d surplus node(s)", liveCount, desired.TotalNodes(), len(extra)),
		})
		plan.Actions = append(plan.Actions, Action{
			Kind:   ActionRebalance,
			Reason: "even out slots after removals",
		})
		return plan
	}
	// 数量相等时幽灵条目不可能走到这里：missing==0 意味着每个期望地址
	// 都在场，liveCount == desired 就没有多余条目的容身之处；
	// liveCount > desired 的多余条目已在上面处理。

	// 4. 数量匹配但角色不对：在角色之间轮转节点。
	if len(liveMasters) != desired.Masters {
		plan.Actions = append(plan.Actions, rotateAction(desired, live, liveMasters))
		plan.Actions = append(plan.Actions, Action{
			Kind:   ActionRebalance,
			Reason: "settle slots after role changes",
		})
		return plan
	}

	// 5. 槽位覆盖完整性。
	if !CoverageComplete(allRanges(live)) {
		plan.Actions = append(plan.Actions, Action{
			Kind:   ActionFix,
			Reason: "slot coverage incomplete; running --cluster fix",
		})
		plan.Actions = append(plan.Actions, Action{
			Kind:   ActionRebalance,
			Reason: "even out slots after fix",
		})
		return plan
	}

	// 6. 槽位均衡。
	if !slotsEven(live) {
		transfers := PlanRebalance(liveMasterNodes(live), NewSlotDistribution(live))
		plan.Actions = append(plan.Actions, Action{
			Kind:      ActionRebalance,
			Transfers: transfers,
			Reason:    "slot coverage complete but uneven across masters",
		})
		return plan
	}

	// 7. 健康：与期望拓扑完全一致。
	plan.Actions = append(plan.Actions, Action{
		Kind:   ActionNone,
		Reason: "cluster matches desired topology",
	})
	return plan
}

// addressSet 把真实节点地址建成索引集合。
func addressSet(live []Node) map[string]bool {
	set := make(map[string]bool, len(live))
	for _, n := range live {
		set[n.Address()] = true
	}
	return set
}

// liveMasterNodes 返回标记为主节点的真实节点（包含 failed 的：
// 在运维介入之前它们仍然持有自己的槽位）。
//
// 返回的切片按节点 ID 排序，因此是一个"稳定"的、与观察节点无关的
// 顺序。这一点至关重要：`CLUSTER NODES` 按每个节点本地哈希表顺序
// 列出主节点，各节点、各次重启都不一样。凡是把主节点映射到固定目标
// 槽位区间的调用方（PlanRebalance 的 EvenSlotSplit 索引）必须在
// 任何地方都看到同一顺序——否则每个节点算出的"正确"分布都不同，
// operator 会把槽位永远来回 reshard。
func liveMasterNodes(live []Node) []Node {
	var out []Node
	for _, n := range live {
		if n.Master {
			out = append(out, n)
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out
}

// missingAddrs 返回期望地址中不在真实集群里的那些，按序号顺序。
// 空地址（Pod 还没有 IP）跳过。
func missingAddrs(d DesiredTopology, live map[string]bool) []string {
	var missing []string
	for _, addr := range d.Addresses {
		if addr == "" {
			continue
		}
		if !live[addr] {
			missing = append(missing, addr)
		}
	}
	return missing
}

// extraAddrs 返回真实地址中不属于当前 Pod 地址的那些（排序保证确定性）。
func extraAddrs(d DesiredTopology, live map[string]bool) []string {
	want := make(map[string]bool, len(d.Addresses))
	for _, addr := range d.Addresses {
		if addr != "" {
			want[addr] = true
		}
	}
	var extra []string
	for addr := range live {
		if !want[addr] {
			extra = append(extra, addr)
		}
	}
	sort.Strings(extra)
	return extra
}

// assignRoles 决定缺失 Pod 如何入集群：spec 还缺多少主节点就补多少
// 新主节点，其余全部作为副本，轮询（round-robin）挂到所有主节点
// （已有 + 新增）上。已有节点永远不变角色。
func assignRoles(missing []string, d DesiredTopology, liveMasters []Node) []NodeIntent {
	needPrimaries := d.Masters - len(liveMasters)
	if needPrimaries < 0 {
		needPrimaries = 0
	}
	if needPrimaries > len(missing) {
		needPrimaries = len(missing)
	}

	primaries := make([]string, 0, d.Masters)
	for _, m := range liveMasters {
		primaries = append(primaries, m.Address())
	}

	intents := make([]NodeIntent, 0, len(missing))
	for i, addr := range missing {
		if i < needPrimaries {
			// 前 needPrimaries 个作为新主节点，并加入主节点池。
			primaries = append(primaries, addr)
			intents = append(intents, NodeIntent{Address: addr, Master: true})
			continue
		}
		// 其余作为副本，轮询挂到主节点池上。
		intents = append(intents, NodeIntent{
			Address:       addr,
			Master:        false,
			MasterAddress: primaries[(i-needPrimaries)%len(primaries)],
		})
	}
	return intents
}

// removalIntents 给待删除节点排序：副本在前（必须先于其主节点离开），
// 主节点在后，并记录主节点的槽位要排空到哪里。
func removalIntents(extra []string, live []Node) []NodeIntent {
	byAddr := map[string]Node{}
	for _, n := range live {
		byAddr[n.Address()] = n
	}
	var intents []NodeIntent
	for _, addr := range extra {
		n, ok := byAddr[addr]
		if !ok {
			continue
		}
		intents = append(intents, NodeIntent{Address: addr, Master: n.Master})
	}
	sort.SliceStable(intents, func(i, j int) bool {
		// 副本优先，其次按地址排序保证确定性。
		if intents[i].Master != intents[j].Master {
			return !intents[i].Master
		}
		return intents[i].Address < intents[j].Address
	})
	return intents
}

// drainTransfers 计算删除 intents 中每个主节点之前必须完成的槽位
// 迁移：每个"牺牲者"的槽位分摊到幸存主节点上。
func drainTransfers(intents []NodeIntent, live []Node) []TransferPlan {
	var victims []Node
	victimAddr := map[string]bool{}
	for _, in := range intents {
		if !in.Master {
			continue
		}
		victimAddr[in.Address] = true
		for _, n := range live {
			if n.Address() == in.Address {
				victims = append(victims, n)
			}
		}
	}
	if len(victims) == 0 {
		return nil
	}
	var survivors []Node
	for _, n := range live {
		if n.Master && !victimAddr[n.Address()] {
			survivors = append(survivors, n)
		}
	}
	// 没有幸存主节点就无处排空（调用方需保证缩容后仍 >= 3 主）。
	if len(survivors) == 0 {
		return nil
	}
	sort.Slice(survivors, func(i, j int) bool { return survivors[i].Address() < survivors[j].Address() })

	dist := NewSlotDistribution(live)
	var transfers []TransferPlan
	for _, v := range victims {
		transfers = append(transfers, PlanDrain(v.ID, survivors, dist)...)
	}
	return transfers
}

// rotateAction 在总节点数不变的前提下，让节点在主/副本角色之间转换
// （masters/replicas 组合变更 spec 的场景）。
func rotateAction(d DesiredTopology, live []Node, liveMasters []Node) Action {
	byAddr := map[string]Node{}
	for _, n := range live {
		byAddr[n.Address()] = n
	}

	// 主节点不够：把副本提升为主节点。
	if len(liveMasters) < d.Masters {
		need := d.Masters - len(liveMasters)
		var replicas []Node
		for _, n := range live {
			if n.Replica {
				replicas = append(replicas, n)
			}
		}
		sort.Slice(replicas, func(i, j int) bool { return replicas[i].Address() < replicas[j].Address() })
		if need > len(replicas) {
			need = len(replicas)
		}
		intents := make([]NodeIntent, 0, need)
		for _, r := range replicas[:need] {
			intents = append(intents, NodeIntent{Address: r.Address(), Master: true})
		}
		return Action{
			Kind:    ActionRotate,
			Addrs:   intentAddrs(intents),
			Intents: intents,
			Reason:  fmt.Sprintf("promoting %d replica(s) to primary", need),
		}
	}

	// 主节点过多：把主节点降级为副本，降级前必须先排空其槽位。
	need := len(liveMasters) - d.Masters
	sorted := append([]Node(nil), liveMasters...)
	// 按地址倒序挑选牺牲者：优先降级序号大的 Pod，确定性且可预期。
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Address() > sorted[j].Address() })
	if need > len(sorted) {
		need = len(sorted)
	}
	victims := sorted[:need]

	survivors := make([]Node, 0, len(liveMasters)-len(victims))
	victimAddrs := map[string]bool{}
	for _, v := range victims {
		victimAddrs[v.Address()] = true
	}
	for _, m := range liveMasters {
		if !victimAddrs[m.Address()] {
			survivors = append(survivors, m)
		}
	}
	sort.Slice(survivors, func(i, j int) bool { return survivors[i].Address() < survivors[j].Address() })

	dist := NewSlotDistribution(live)
	var transfers []TransferPlan
	var intents []NodeIntent
	for i, v := range victims {
		// 先排空槽位，再轮询挂到幸存主节点上作副本。
		transfers = append(transfers, PlanDrain(v.ID, survivors, dist)...)
		intents = append(intents, NodeIntent{
			Address:       v.Address(),
			Master:        false,
			MasterAddress: survivors[i%len(survivors)].Address(),
		})
	}
	return Action{
		Kind:      ActionRotate,
		Addrs:     intentAddrs(intents),
		Intents:   intents,
		Transfers: transfers,
		Reason:    fmt.Sprintf("demoting %d primary(ies) to replica", need),
	}
}

// intentAddrs 提取 intents 中的地址列表。
func intentAddrs(intents []NodeIntent) []string {
	addrs := make([]string, 0, len(intents))
	for _, n := range intents {
		addrs = append(addrs, n.Address)
	}
	return addrs
}

// allRanges 收集所有真实主节点持有的槽位区间。刻意包含 failed 的
// 主节点：它们仍然持有槽位，排除它们会让滚动重启期间的健康集群
// 看起来槽位不均。
func allRanges(live []Node) []SlotRange {
	var ranges []SlotRange
	for _, n := range live {
		if n.Master {
			ranges = append(ranges, n.Slots...)
		}
	}
	return ranges
}

// slotsEven 判断每个真实主节点持有的槽位数是否都在理想份额
// （TotalSlots/主节点数）的 ±1 之内。容差 1 个槽位用于覆盖
// EvenSlotSplit 的余数分配。包含 failed 主节点——见 allRanges。
func slotsEven(live []Node) bool {
	masters := liveMasterNodes(live)
	if len(masters) == 0 {
		return false
	}
	ideal := TotalSlots / len(masters)
	for _, m := range masters {
		diff := int(m.SlotCount()) - ideal
		if diff < 0 {
			diff = -diff
		}
		if diff > 1 {
			return false
		}
	}
	return true
}
