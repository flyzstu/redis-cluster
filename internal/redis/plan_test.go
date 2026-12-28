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

import (
	"fmt"
	"testing"
)

// addr builds a deterministic pod address for topology tests: pod-<i> ->
// 10.0.0.<i+1>:6379.
func addr(index int) string {
	return fmt.Sprintf("10.0.0.%d:6379", index+1)
}

func TestBuildDesiredTopology(t *testing.T) {
	d := BuildDesiredTopology(3, 1, addr)
	if d.TotalNodes() != 6 {
		t.Errorf("TotalNodes = %d, want 6", d.TotalNodes())
	}
	if len(d.Addresses) != 6 {
		t.Fatalf("len(Addresses) = %d, want 6", len(d.Addresses))
	}
	if d.Addresses[0] != "10.0.0.1:6379" || d.Addresses[5] != "10.0.0.6:6379" {
		t.Errorf("addresses = %v", d.Addresses)
	}

	d9 := BuildDesiredTopology(3, 2, addr)
	if d9.TotalNodes() != 9 || len(d9.Addresses) != 9 {
		t.Errorf("TotalNodes = %d, len = %d", d9.TotalNodes(), len(d9.Addresses))
	}

	d0 := BuildDesiredTopology(3, 0, addr)
	if d0.TotalNodes() != 3 {
		t.Errorf("TotalNodes = %d, want 3", d0.TotalNodes())
	}
}

// liveView simulates what pod-0 would report for a cluster of `masters`
// primaries with `replicasPerMaster` replicas each, using the same address
// mapping as BuildDesiredTopology(3,1,...) unless overridden.
func liveView(masters, replicasPerMaster int) []Node {
	splits := EvenSlotSplit(masters)
	var nodes []Node
	for m := 0; m < masters; m++ {
		n := Node{
			ID:     fmt.Sprintf("id-%d", m),
			Host:   fmt.Sprintf("10.0.0.%d", m+1),
			Port:   6379,
			Master: true,
			Self:   m == 0,
		}
		n.Slots = []SlotRange{splits[m]}
		nodes = append(nodes, n)
	}
	for r := 0; r < replicasPerMaster; r++ {
		for m := 0; m < masters; m++ {
			idx := masters + r*masters + m
			nodes = append(nodes, Node{
				ID:       fmt.Sprintf("id-%d", idx),
				Host:     fmt.Sprintf("10.0.0.%d", idx+1),
				Port:     6379,
				Replica:  true,
				MasterID: fmt.Sprintf("id-%d", m),
			})
		}
	}
	return nodes
}

func TestComputePlanBootstrap(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)

	// Pre-bootstrap: pod-0 sees only itself, no slots.
	info := ClusterInfo{State: "", KnownNodes: 1, SlotsAssigned: 0}
	live := []Node{{ID: "id-0", Host: "10.0.0.1", Port: 6379, Master: true, Self: true}}

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 1 {
		t.Fatalf("actions = %d, want 1: %v", len(plan.Actions), plan)
	}
	a := plan.Actions[0]
	if a.Kind != ActionBootstrap {
		t.Errorf("kind = %s, want Bootstrap", a.Kind)
	}
	if len(a.Addrs) != 6 {
		t.Errorf("addrs = %d, want 6", len(a.Addrs))
	}
	if a.ReplicaCount != 1 {
		t.Errorf("replica count = %d, want 1", a.ReplicaCount)
	}
	if a.Addrs[0] != addr(0) {
		t.Errorf("first addr = %s", a.Addrs[0])
	}
}

// Scaling masters 3 -> 5: 4 pods are missing. The two newest must join as
// primaries, the rest as replicas; existing nodes keep their roles.
func TestComputePlanScaleUpNewPrimaries(t *testing.T) {
	desired := BuildDesiredTopology(5, 1, addr)
	info := ClusterInfo{State: "ok", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := liveView(3, 1)

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 2 {
		t.Fatalf("actions = %d, want 2: %v", len(plan.Actions), plan)
	}
	if plan.Actions[0].Kind != ActionAddNodes {
		t.Errorf("action0 = %s, want AddNodes", plan.Actions[0].Kind)
	}
	if plan.Actions[1].Kind != ActionRebalance {
		t.Errorf("action1 = %s, want Rebalance", plan.Actions[1].Kind)
	}

	intents := plan.Actions[0].Intents
	if len(intents) != 4 {
		t.Fatalf("intents = %d, want 4", len(intents))
	}
	// Existing3 primaries + 2 new = 5 needed -> exactly 2 new primaries.
	newPrimaries := 0
	for _, in := range intents {
		if in.Master {
			newPrimaries++
		}
	}
	if newPrimaries != 2 {
		t.Errorf("new primaries = %d, want 2", newPrimaries)
	}
	// The two missing addresses are pods 6..9; first two join as primaries.
	if !intents[0].Master || intents[0].Address != addr(6) {
		t.Errorf("intent0 = %+v, want primary addr(6)", intents[0])
	}
	if !intents[1].Master || intents[1].Address != addr(7) {
		t.Errorf("intent1 = %+v, want primary addr(7)", intents[1])
	}
	// Replicas attach round-robin over primaries (3 old + 2 new).
	if intents[2].Master || intents[2].MasterAddress == "" {
		t.Errorf("intent2 = %+v, want replica with master", intents[2])
	}
	if intents[3].Master {
		t.Errorf("intent3 = %+v, want replica", intents[3])
	}
}

// Scaling replicas only (masters unchanged): all missing pods join as
// replicas, no rebalance needed.
func TestComputePlanScaleUpReplicasOnly(t *testing.T) {
	desired := BuildDesiredTopology(3, 2, addr)
	info := ClusterInfo{State: "ok", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := liveView(3, 1)

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 1 {
		t.Fatalf("actions = %d, want 1: %v", len(plan.Actions), plan)
	}
	a := plan.Actions[0]
	if a.Kind != ActionAddNodes {
		t.Errorf("kind = %s, want AddNodes", a.Kind)
	}
	for _, in := range a.Intents {
		if in.Master {
			t.Errorf("no new primaries expected: %+v", in)
		}
		if in.MasterAddress == "" {
			t.Errorf("replica without master: %+v", in)
		}
	}
}

func TestComputePlanScaleDown(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	info := ClusterInfo{State: "ok", KnownNodes: 10, SlotsAssigned: TotalSlots}
	live := liveView(5, 1)

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 2 {
		t.Fatalf("actions = %d, want 2: %v", len(plan.Actions), plan)
	}
	if plan.Actions[0].Kind != ActionRemoveNodes {
		t.Errorf("action0 = %s, want RemoveNodes", plan.Actions[0].Kind)
	}
	intents := plan.Actions[0].Intents
	if len(intents) != 4 {
		t.Fatalf("intents = %d, want 4", len(intents))
	}
	// The surplus pods are ordinals 6..9 (addresses 7..10), all replicas
	// in the 5+1 layout, so every removal is a replica and no drain is
	// needed.
	for _, in := range intents {
		if in.Master {
			t.Errorf("surplus replicas only in this scenario, got primary: %+v", in)
		}
	}
	// None of the desired addresses may be touched.
	for _, in := range intents {
		if in.Address == addr(0) || in.Address == addr(1) || in.Address == addr(2) {
			t.Errorf("desired primary %s must not be removed", in.Address)
		}
	}
	if plan.Actions[1].Kind != ActionRebalance {
		t.Errorf("action1 = %s, want Rebalance", plan.Actions[1].Kind)
	}
}

// Scaling masters 5 -> 3 with replicas removed too (10 -> 6 pods where the
// STS deletes the last ordinals): primaries among the surplus must be
// drained before deletion.
func TestComputePlanScaleDownRemovesPrimariesWithDrain(t *testing.T) {
	desired := BuildDesiredTopology(3, 0, addr) // only 3 pods: addresses 1..3
	info := ClusterInfo{State: "ok", KnownNodes: 8, SlotsAssigned: TotalSlots}
	live := liveView(5, 1) // 10 nodes; 8 still present after STS shrink

	// Simulate STS already having deleted ordinals 7..9 (addresses 8..10).
	live = live[:7] // addresses 1..7 remain (primaries 1..5, replicas 6,7)

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) < 1 || plan.Actions[0].Kind != ActionRemoveNodes {
		t.Fatalf("plan = %v, want RemoveNodes first", plan)
	}
	intents := plan.Actions[0].Intents
	// extra = addresses 4..7 (not in desired 1..3)
	if len(intents) != 4 {
		t.Fatalf("intents = %d, want 4: %+v", len(intents), intents)
	}
	// Replicas (6,7) must be listed before primaries (4,5).
	if intents[0].Master || intents[1].Master {
		t.Errorf("replicas must be removed first: %+v", intents)
	}
	if !intents[2].Master || !intents[3].Master {
		t.Errorf("primaries removed last: %+v", intents)
	}
	// Draining the two surplus primaries requires slot transfers.
	transfers := plan.Actions[0].Transfers
	if len(transfers) == 0 {
		t.Fatal("expected drain transfers for surplus primaries")
	}
	total := 0
	for _, tr := range transfers {
		total += len(tr.Slots)
	}
	if total == 0 {
		t.Error("drain transfers should move slots")
	}
}

// A pod whose PVC was lost rejoins as a fresh node: its address is missing
// from the live view even though counts match. It must be re-added (as a
// replica, since primaries are still filled by live entries).
func TestComputePlanRejoinAfterPVCLoss(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	// 6 entries in the cluster but one is the ghost of the old pod-4 IP;
	// the new pod-4 address is absent. Wait: ghost means liveCount stays 6
	// while one desired address is missing -> one extra address too.
	info := ClusterInfo{State: "ok", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := liveView(3, 1)
	// Simulate: pod-4 (replica, 10.0.0.5) restarted with new IP 10.0.0.55;
	// cluster still reports the old IP as a (failing) entry.
	live[4].Host = "10.0.0.55"
	live[4].Failed = true

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) < 1 || plan.Actions[0].Kind != ActionAddNodes {
		t.Fatalf("plan = %v, want AddNodes (rejoin)", plan)
	}
	intents := plan.Actions[0].Intents
	if len(intents) != 1 || intents[0].Address != addr(4) {
		t.Fatalf("intents = %+v, want rejoin of %s", intents, addr(4))
	}
	if intents[0].Master {
		t.Error("rejoining replica must not become a primary")
	}
	if intents[0].MasterAddress == "" {
		t.Error("rejoining replica needs a master to attach to")
	}
}

// Combined spec change where the node COUNT stays equal but the master
// count does not: 3 masters x (1+2 replicas) = 9 pods vs 9 masters x
// (1+0) = 9 pods. Counts match, master count does not -> Rotate.
func TestComputePlanRotateWhenCountsMatch(t *testing.T) {
	desired := BuildDesiredTopology(9, 0, addr) // 9 pods, all primaries
	info := ClusterInfo{State: "ok", KnownNodes: 9, SlotsAssigned: TotalSlots}
	live := liveView(3, 2) // 3 primaries + 6 replicas = 9 nodes

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) < 1 || plan.Actions[0].Kind != ActionRotate {
		t.Fatalf("plan = %v, want Rotate", plan)
	}
	intents := plan.Actions[0].Intents
	if len(intents) != 6 {
		t.Fatalf("rotate intents = %d, want 6 (replicas promoted to primaries)", len(intents))
	}
	for _, in := range intents {
		if !in.Master {
			t.Errorf("rotate should promote: %+v", in)
		}
	}
	if len(plan.Actions) < 2 || plan.Actions[1].Kind != ActionRebalance {
		t.Errorf("rotate should be followed by rebalance: %v", plan)
	}
}

// The reverse direction: 9 primaries demote down to 3 primaries + 6
// replicas; demotions must drain their slots first.
func TestComputePlanRotateDemoteDrainsSlots(t *testing.T) {
	desired := BuildDesiredTopology(3, 2, addr) // 9 pods: 3 primaries + 6 replicas
	info := ClusterInfo{State: "ok", KnownNodes: 9, SlotsAssigned: TotalSlots}
	live := liveView(9, 0) // 9 primaries, no replicas

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) < 1 || plan.Actions[0].Kind != ActionRotate {
		t.Fatalf("plan = %v, want Rotate", plan)
	}
	a := plan.Actions[0]
	if len(a.Intents) != 6 {
		t.Fatalf("demote intents = %d, want 6", len(a.Intents))
	}
	for _, in := range a.Intents {
		if in.Master {
			t.Errorf("rotate should demote: %+v", in)
		}
		if in.MasterAddress == "" {
			t.Errorf("demoted node needs an attach target: %+v", in)
		}
	}
	if len(a.Transfers) == 0 {
		t.Error("demotions must drain slots first")
	}
}

func TestComputePlanRebalanceNeeded(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	info := ClusterInfo{State: "ok", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := []Node{
		{ID: "id-0", Host: "10.0.0.1", Port: 6379, Master: true, Slots: []SlotRange{{0, 9999}}},
		{ID: "id-1", Host: "10.0.0.2", Port: 6379, Master: true, Slots: []SlotRange{{10000, 13000}}},
		{ID: "id-2", Host: "10.0.0.3", Port: 6379, Master: true, Slots: []SlotRange{{13001, 16383}}},
		{ID: "id-3", Host: "10.0.0.4", Port: 6379, Replica: true},
		{ID: "id-4", Host: "10.0.0.5", Port: 6379, Replica: true},
		{ID: "id-5", Host: "10.0.0.6", Port: 6379, Replica: true},
	}
	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 1 || plan.Actions[0].Kind != ActionRebalance {
		t.Fatalf("plan = %v, want single Rebalance", plan)
	}
}

func TestComputePlanBrokenCoverage(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	info := ClusterInfo{State: "fail", KnownNodes: 6, SlotsAssigned: 10000}
	live := []Node{
		{ID: "id-0", Host: "10.0.0.1", Port: 6379, Master: true, Slots: []SlotRange{{0, 5000}}},
		{ID: "id-1", Host: "10.0.0.2", Port: 6379, Master: true, Slots: []SlotRange{{5001, 9999}}},
		{ID: "id-2", Host: "10.0.0.3", Port: 6379, Master: true},
		{ID: "id-3", Host: "10.0.0.4", Port: 6379, Replica: true},
		{ID: "id-4", Host: "10.0.0.5", Port: 6379, Replica: true},
		{ID: "id-5", Host: "10.0.0.6", Port: 6379, Replica: true},
	}
	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) < 1 || plan.Actions[0].Kind != ActionFix {
		t.Fatalf("plan = %v, want Fix first", plan)
	}
}

func TestComputePlanHealthy(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	info := ClusterInfo{State: "ok", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := liveView(3, 1)

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 1 || plan.Actions[0].Kind != ActionNone {
		t.Fatalf("plan = %v, want None", plan)
	}
}

// A failed primary still owns its slots; the planner must not call for a
// rebalance just because a pod is mid-restart.
func TestComputePlanIgnoresFailedPrimaryForBalance(t *testing.T) {
	desired := BuildDesiredTopology(3, 1, addr)
	info := ClusterInfo{State: "fail", KnownNodes: 6, SlotsAssigned: TotalSlots}
	live := liveView(3, 1)
	live[0].Failed = true

	plan := ComputePlan(info, live, desired)
	if len(plan.Actions) != 1 || plan.Actions[0].Kind != ActionNone {
		t.Fatalf("plan = %v, want None (failed primary still owns slots)", plan)
	}
}

func TestPlanString(t *testing.T) {
	p := Plan{}
	if p.String() != "plan: nothing to do" {
		t.Errorf("empty plan String() = %q", p.String())
	}
	p.Actions = []Action{{Kind: ActionNone}}
	if p.String() != "plan: [None]" {
		t.Errorf("String() = %q", p.String())
	}
}

func TestAssignRolesRoundRobin(t *testing.T) {
	d := DesiredTopology{Masters: 3, ReplicasPerMaster: 1}
	liveMasters := []Node{{Host: "10.0.0.1", Port: 6379}, {Host: "10.0.0.2", Port: 6379}}
	// need 1 more primary, then 2 replicas
	intents := assignRoles([]string{"10.0.0.9:6379", "10.0.0.10:6379", "10.0.0.11:6379"}, d, liveMasters)
	if len(intents) != 3 {
		t.Fatalf("intents = %d", len(intents))
	}
	if !intents[0].Master {
		t.Errorf("first missing should become primary: %+v", intents[0])
	}
	if intents[1].Master || intents[2].Master {
		t.Errorf("rest should be replicas: %+v", intents)
	}
	if intents[1].MasterAddress == "" || intents[2].MasterAddress == "" {
		t.Error("replicas need master addresses")
	}

	// No primary slots left: all become replicas.
	intents = assignRoles([]string{"10.0.0.12:6379"}, DesiredTopology{Masters: 2}, liveMasters)
	if intents[0].Master {
		t.Error("no primary slot should remain")
	}

	// Degenerate: no live primaries and no room -> guard against div by zero.
	intents = assignRoles([]string{"10.0.0.13:6379"}, DesiredTopology{Masters: 1}, nil)
	if !intents[0].Master {
		t.Error("lone missing node with no primaries must be primary")
	}
}

func TestRemovalIntentsOrdering(t *testing.T) {
	live := []Node{
		{Host: "10.0.0.7", Port: 6379, Master: true},
		{Host: "10.0.0.8", Port: 6379, Replica: true},
		{Host: "10.0.0.9", Port: 6379, Master: true},
	}
	intents := removalIntents([]string{"10.0.0.9:6379", "10.0.0.8:6379", "10.0.0.7:6379"}, live)
	if len(intents) != 3 {
		t.Fatalf("intents = %d", len(intents))
	}
	if intents[0].Master {
		t.Errorf("replica must be first: %+v", intents[0])
	}
	if !intents[1].Master || !intents[2].Master {
		t.Errorf("primaries after replica: %+v", intents)
	}
}
