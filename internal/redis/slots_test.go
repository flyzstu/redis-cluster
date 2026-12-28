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

import "testing"

func TestParseSlotRange(t *testing.T) {
	r, err := ParseSlotRange("0-5460")
	if err != nil {
		t.Fatalf("ParseSlotRange: %v", err)
	}
	if r.Start != 0 || r.End != 5460 || r.Len() != 5461 {
		t.Errorf("range = %+v len=%d", r, r.Len())
	}

	single, err := ParseSlotRange("42")
	if err != nil {
		t.Fatalf("ParseSlotRange single: %v", err)
	}
	if single.Start != 42 || single.End != 42 || single.Len() != 1 {
		t.Errorf("single = %+v", single)
	}
	if single.String() != "42" {
		t.Errorf("String() = %q", single.String())
	}
	if r.String() != "0-5460" {
		t.Errorf("String() = %q", r.String())
	}

	for _, bad := range []string{"", "abc", "-1", "16384", "5-3", "16383-16384", "x-y"} {
		if _, err := ParseSlotRange(bad); err == nil {
			t.Errorf("ParseSlotRange(%q) should fail", bad)
		}
	}
}

func TestCountSlotsAndNormalize(t *testing.T) {
	ranges := []SlotRange{{0, 100}, {50, 200}, {201, 300}}
	if got := CountSlots(ranges); got != 301 {
		t.Errorf("CountSlots = %d, want 301 (overlaps merged)", got)
	}
	merged := NormalizeSlots(ranges)
	if len(merged) != 1 || merged[0].Start != 0 || merged[0].End != 300 {
		t.Errorf("merged = %+v", merged)
	}
	if got := CountSlots(nil); got != 0 {
		t.Errorf("CountSlots(nil) = %d", got)
	}
	if NormalizeSlots(nil) != nil {
		t.Error("NormalizeSlots(nil) should be nil")
	}
}

func TestCoverageComplete(t *testing.T) {
	if !CoverageComplete(EvenSlotSplit(3)) {
		t.Error("EvenSlotSplit(3) should be complete")
	}
	if !CoverageComplete(EvenSlotSplit(7)) {
		t.Error("EvenSlotSplit(7) should be complete")
	}
	if CoverageComplete([]SlotRange{{0, 16382}}) {
		t.Error("missing last slot should be incomplete")
	}
	if CoverageComplete([]SlotRange{{1, 16383}}) {
		t.Error("missing first slot should be incomplete")
	}
	if CoverageComplete(nil) {
		t.Error("nil ranges should be incomplete")
	}
	// Adjacent ranges must merge into full coverage.
	if !CoverageComplete([]SlotRange{{0, 100}, {101, 16383}}) {
		t.Error("adjacent ranges covering 0-16383 should be complete")
	}
}

func TestEvenSlotSplit(t *testing.T) {
	if EvenSlotSplit(0) != nil {
		t.Error("EvenSlotSplit(0) should be nil")
	}
	if EvenSlotSplit(-1) != nil {
		t.Error("EvenSlotSplit(-1) should be nil")
	}

	for _, n := range []int{1, 2, 3, 5, 6, 7} {
		ranges := EvenSlotSplit(n)
		if len(ranges) != n {
			t.Fatalf("n=%d: got %d ranges", n, len(ranges))
		}
		if !CoverageComplete(ranges) {
			t.Errorf("n=%d: coverage incomplete", n)
		}
		var total int32
		min, max := int32(1<<30), int32(0)
		for _, r := range ranges {
			l := r.Len()
			total += l
			if l < min {
				min = l
			}
			if l > max {
				max = l
			}
		}
		if total != TotalSlots {
			t.Errorf("n=%d: total = %d", n, total)
		}
		if max-min > 1 {
			t.Errorf("n=%d: spread %d-%d too large", n, min, max)
		}
	}
}

func TestSlotDistribution(t *testing.T) {
	nodes := []Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 99}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{100, 16383}}},
	}
	dist := NewSlotDistribution(nodes)
	if dist.OwnerOf(50) != "m1" {
		t.Errorf("OwnerOf(50) = %q", dist.OwnerOf(50))
	}
	if dist.OwnerOf(1000) != "m2" {
		t.Errorf("OwnerOf(1000) = %q", dist.OwnerOf(1000))
	}
	if dist.UnassignedCount() != 0 {
		t.Errorf("UnassignedCount = %d", dist.UnassignedCount())
	}
	owned := dist.OwnedBy("m1")
	if len(owned) != 100 || owned[0] != 0 || owned[99] != 99 {
		t.Errorf("OwnedBy(m1) = %d slots [%d..%d]", len(owned), owned[0], owned[len(owned)-1])
	}

	// gap: slot 150..151 missing
	gapped := []Node{{ID: "m1", Master: true, Slots: []SlotRange{{0, 149}}}, {ID: "m2", Master: true, Slots: []SlotRange{{152, 16383}}}}
	if got := NewSlotDistribution(gapped).UnassignedCount(); got != 2 {
		t.Errorf("UnassignedCount = %d, want 2", got)
	}
}

func TestPlanRebalanceEvenCluster(t *testing.T) {
	masters := []Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 5461}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{5462, 10922}}},
		{ID: "m3", Master: true, Slots: []SlotRange{{10923, 16383}}},
	}
	dist := NewSlotDistribution(masters)
	plans := PlanRebalance(masters, dist)
	// Even distribution for 3 masters: 5462/5461/5461 -> already balanced
	// within tolerance, but exact target ranges may shift a slot; accept
	// either zero plans or tiny plans summing to < 3 slots moved.
	total := 0
	for _, p := range plans {
		total += len(p.Slots)
	}
	if total > 3 {
		t.Errorf("balanced cluster moved %d slots, want <= 3", total)
	}
}

func TestPlanRebalanceNewMaster(t *testing.T) {
	// 3 masters hold everything; a 4th master (m4) has joined with 0 slots.
	masters := []Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 5460}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{5461, 10922}}},
		{ID: "m3", Master: true, Slots: []SlotRange{{10923, 16383}}},
		{ID: "m4", Master: true},
	}
	dist := NewSlotDistribution(masters)
	plans := PlanRebalance(masters, dist)

	moved := 0
	toM4 := 0
	for _, p := range plans {
		moved += len(p.Slots)
		if p.TargetID == "m4" {
			toM4 = len(p.Slots)
		}
	}
	ideal := TotalSlots / 4 // 4096
	if toM4 < ideal || toM4 > ideal+1 {
		t.Errorf("m4 receives %d slots, want ~%d", toM4, ideal)
	}
	if moved == 0 {
		t.Error("expected slots to move to m4")
	}

	// Verify full coverage after applying the plan.
	final := map[int32]string{}
	for id, owner := range dist.owner {
		final[id] = owner
	}
	for _, p := range plans {
		for _, s := range p.Slots {
			final[s] = p.TargetID
		}
	}
	counts := map[string]int{}
	for _, owner := range final {
		counts[owner]++
	}
	for id, c := range counts {
		if c < ideal || c > ideal+1 {
			t.Errorf("after rebalance, %s has %d slots, want %d..%d", id, c, ideal, ideal+1)
		}
	}
	if len(final) != TotalSlots {
		t.Errorf("final coverage = %d", len(final))
	}
}

func TestPlanRebalanceEdgeCases(t *testing.T) {
	if PlanRebalance(nil, nil) != nil {
		t.Error("PlanRebalance(nil) should be nil")
	}
}

// Slots owned by a master outside the candidate list (e.g. a failed primary
// mid-restart) must be left alone: moving them from an arbitrary source
// would corrupt the balance, and the node may come back.
func TestPlanRebalanceSkipsUnknownOwners(t *testing.T) {
	masters := []Node{
		{ID: "m1", Master: true},
		{ID: "m2", Master: true},
	}
	// dist has m1 owning 0..9999, a failed "mX" owning 10000..12000, m2 the rest.
	dist := NewSlotDistribution([]Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 9999}}},
		{ID: "mX", Master: true, Slots: []SlotRange{{10000, 12000}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{12001, 16383}}},
	})
	plans := PlanRebalance(masters, dist)
	for _, p := range plans {
		if p.SourceID == "mX" || p.TargetID == "mX" {
			t.Errorf("plan must not involve unknown owner mX: %s", p)
		}
		for _, s := range p.Slots {
			if s >= 10000 && s <= 12000 {
				t.Errorf("slot %d owned by failed mX must not move", s)
			}
		}
	}
	// And no slot owned by a listed master may be skipped as "unknown".
	for _, p := range plans {
		if p.SourceID != "m1" && p.SourceID != "m2" {
			t.Errorf("unexpected source %s", p.SourceID)
		}
	}
}

func TestPlanDrain(t *testing.T) {
	victim := Node{ID: "m3", Master: true, Slots: []SlotRange{{10923, 16383}}}
	survivors := []Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 5460}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{5461, 10922}}},
	}
	dist := NewSlotDistribution([]Node{
		{ID: "m1", Master: true, Slots: []SlotRange{{0, 5460}}},
		{ID: "m2", Master: true, Slots: []SlotRange{{5461, 10922}}},
		victim,
	})

	plans := PlanDrain("m3", survivors, dist)
	if len(plans) == 0 {
		t.Fatal("expected drain plans")
	}
	total := 0
	for _, p := range plans {
		if p.SourceID != "m3" {
			t.Errorf("source = %s, want m3", p.SourceID)
		}
		total += len(p.Slots)
	}
	if total != int(victim.SlotCount()) {
		t.Errorf("draining %d slots, want %d", total, victim.SlotCount())
	}

	// Empty victim -> no plans.
	if got := PlanDrain("m3", survivors, NewSlotDistribution(survivors)); len(got) != 0 {
		t.Errorf("empty victim produced %d plans", len(got))
	}
	// No survivors -> nil.
	if got := PlanDrain("m3", nil, dist); got != nil {
		t.Error("no survivors should yield nil")
	}
}

func TestTransferPlanString(t *testing.T) {
	p := TransferPlan{SourceID: "a", TargetID: "b", Slots: []int32{1, 2, 3}}
	if p.String() != "a -> b: 3 slots" {
		t.Errorf("String() = %q", p.String())
	}
}

// TestRebalanceIsNodeOrderIndependent is the regression test for an infinite
// reshard loop observed on Redis 5.0.8:
//
// `CLUSTER NODES` lists masters in each node's local hash-table order, which
// differs per node. PlanRebalance maps masters[i] onto the i-th slice of an
// even split, so if the caller does not normalise the order, every node
// computes a DIFFERENT "even" distribution. The operator then reshards slots
// to pod A's idea of even, re-probes pod B, and reshards them straight back.
func TestRebalanceIsNodeOrderIndependent(t *testing.T) {
	build := func(order []string) ([]Node, *SlotDistribution) {
		nodes := make([]Node, 0, len(order))
		for _, addr := range order {
			host, port := addr, 6379
			for j := len(addr) - 1; j >= 0; j-- {
				if addr[j] == ':' {
					host = addr[:j]
					port = 0
					for _, c := range addr[j+1:] {
						port = port*10 + int(c-'0')
					}
					break
				}
			}
			nodes = append(nodes, Node{
				// The ID is derived from the ADDRESS, so the same node has
				// the same ID regardless of the order it was reported in.
				ID:     "id-" + host,
				Host:   host,
				Port:   port,
				Master: true,
			})
		}
		// Give one unlucky master everything: maximally unbalanced. Chosen by
		// address so both report orders describe the same live cluster.
		for i := range nodes {
			if nodes[i].Host == "10.0.0.2" {
				nodes[i].Slots = []SlotRange{{Start: 0, End: TotalSlots - 1}}
			}
		}
		return nodes, NewSlotDistribution(nodes)
	}

	// Same three primaries, two different report orders.
	orderA := []string{"10.0.0.1:6379", "10.0.0.2:6379", "10.0.0.3:6379"}
	orderB := []string{"10.0.0.3:6379", "10.0.0.1:6379", "10.0.0.2:6379"}

	_, distA := build(orderA)
	nodesA, _ := build(orderA)
	_, distB := build(orderB)
	nodesB, _ := build(orderB)

	// The planner must not depend on report order: normalise through
	// liveMasterNodes (which sorts by ID) at the API boundary.
	plansA := PlanRebalance(sortedMasters(nodesA), distA)
	plansB := PlanRebalance(sortedMasters(nodesB), distB)

	if len(plansA) != len(plansB) {
		t.Fatalf("plan size depends on node order: %d vs %d transfers", len(plansA), len(plansB))
	}
	for i := range plansA {
		if plansA[i].TargetID != plansB[i].TargetID || plansA[i].SourceID != plansB[i].SourceID {
			t.Fatalf("transfer %d differs by report order: %+v vs %+v",
				i, plansA[i], plansB[i])
		}
		if len(plansA[i].Slots) != len(plansB[i].Slots) {
			t.Fatalf("transfer %d slot count differs: %d vs %d",
				i, len(plansA[i].Slots), len(plansB[i].Slots))
		}
	}
}

// sortedMasters mimics the normalisation the planner requires.
func sortedMasters(nodes []Node) []Node {
	return liveMasterNodes(nodes)
}

// TestLiveMasterNodesIsOrderStable pins the normalisation itself.
func TestLiveMasterNodesIsOrderStable(t *testing.T) {
	mk := func(id string) Node { return Node{ID: id, Host: id, Port: 6379, Master: true} }

	a := liveMasterNodes([]Node{mk("c"), mk("a"), mk("b"), {ID: "r", Replica: true}})
	b := liveMasterNodes([]Node{mk("b"), mk("c"), mk("a")})

	if len(a) != 3 || len(b) != 3 {
		t.Fatalf("expected 3 masters each, got %d and %d", len(a), len(b))
	}
	for i := range a {
		if a[i].ID != b[i].ID {
			t.Fatalf("liveMasterNodes order differs: %v vs %v", ids(a), ids(b))
		}
	}
	if a[0].ID != "a" || a[1].ID != "b" || a[2].ID != "c" {
		t.Errorf("expected ID-sorted output, got %v", ids(a))
	}
}

func ids(nodes []Node) []string {
	out := make([]string, 0, len(nodes))
	for _, n := range nodes {
		out = append(out, n.ID)
	}
	return out
}
