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
	"sort"
	"strconv"
	"strings"
)

// TotalSlots is the fixed Redis Cluster hash slot count.
const TotalSlots = 16384

// SlotRange is an inclusive [Start, End] hash slot interval.
type SlotRange struct {
	Start int32
	End   int32
}

// Len returns the number of slots in the range.
func (r SlotRange) Len() int32 {
	if r.End < r.Start {
		return 0
	}
	return r.End - r.Start + 1
}

// Contains reports whether slot s falls inside the range.
func (r SlotRange) Contains(s int32) bool {
	return s >= r.Start && s <= r.End
}

// String renders the range in Redis CLI notation ("5461-10922" or "42").
func (r SlotRange) String() string {
	if r.Start == r.End {
		return strconv.FormatInt(int64(r.Start), 10)
	}
	return fmt.Sprintf("%d-%d", r.Start, r.End)
}

// ParseSlotRange parses "42" or "0-5460".
func ParseSlotRange(s string) (SlotRange, error) {
	if strings.Contains(s, "-") {
		parts := strings.SplitN(s, "-", 2)
		start, err := strconv.ParseInt(parts[0], 10, 32)
		if err != nil {
			return SlotRange{}, fmt.Errorf("invalid slot range %q: %w", s, err)
		}
		end, err := strconv.ParseInt(parts[1], 10, 32)
		if err != nil {
			return SlotRange{}, fmt.Errorf("invalid slot range %q: %w", s, err)
		}
		r := SlotRange{Start: int32(start), End: int32(end)}
		if r.Start < 0 || r.End >= TotalSlots || r.Start > r.End {
			return SlotRange{}, fmt.Errorf("slot range %q out of [0,%d]", s, TotalSlots-1)
		}
		return r, nil
	}
	single, err := strconv.ParseInt(s, 10, 32)
	if err != nil {
		return SlotRange{}, fmt.Errorf("invalid slot %q: %w", s, err)
	}
	if single < 0 || single >= TotalSlots {
		return SlotRange{}, fmt.Errorf("slot %q out of [0,%d]", s, TotalSlots-1)
	}
	return SlotRange{Start: int32(single), End: int32(single)}, nil
}

// CountSlots returns the total number of slots covered by ranges, counting
// overlaps only once.
func CountSlots(ranges []SlotRange) int32 {
	if len(ranges) == 0 {
		return 0
	}
	merged := NormalizeSlots(ranges)
	var total int32
	for _, r := range merged {
		total += r.Len()
	}
	return total
}

// NormalizeSlots sorts ranges and merges overlapping/adjacent ones so the
// result is a canonical, gap-free representation.
func NormalizeSlots(ranges []SlotRange) []SlotRange {
	if len(ranges) == 0 {
		return nil
	}
	sorted := make([]SlotRange, len(ranges))
	copy(sorted, ranges)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Start < sorted[j].Start })

	merged := []SlotRange{sorted[0]}
	for _, r := range sorted[1:] {
		last := &merged[len(merged)-1]
		if r.Start <= last.End+1 {
			if r.End > last.End {
				last.End = r.End
			}
			continue
		}
		merged = append(merged, r)
	}
	return merged
}

// CoverageComplete reports whether the ranges together cover 0..16383 with
// no gap and no overlap.
func CoverageComplete(ranges []SlotRange) bool {
	merged := NormalizeSlots(ranges)
	if len(merged) == 0 {
		return false
	}
	if merged[0].Start != 0 {
		return false
	}
	var prevEnd int32 = -1
	for _, r := range merged {
		if r.Start != prevEnd+1 {
			return false
		}
		prevEnd = r.End
	}
	return prevEnd == TotalSlots-1
}

// EvenSlotSplit divides the 16384 slots as evenly as possible across n
// masters, returning one contiguous range per master in order. The first
// (TotalSlots % n) masters each receive one extra slot, mirroring what
// `redis-cli --cluster create` does.
func EvenSlotSplit(n int) []SlotRange {
	if n <= 0 {
		return nil
	}
	base := TotalSlots / n
	extra := TotalSlots % n
	ranges := make([]SlotRange, 0, n)
	var next int32
	for i := 0; i < n; i++ {
		size := int32(base)
		if i < extra {
			size++
		}
		r := SlotRange{Start: next, End: next + size - 1}
		ranges = append(ranges, r)
		next = r.End + 1
	}
	return ranges
}

// SlotDistribution is the per-master view of slot ownership used by the
// rebalance planner.
type SlotDistribution struct {
	// Owner maps a slot to the node ID currently serving it.
	// Slots not owned by any node map to "".
	owner map[int32]string
}

// NewSlotDistribution builds a distribution from parsed CLUSTER NODES data.
func NewSlotDistribution(nodes []Node) *SlotDistribution {
	d := &SlotDistribution{owner: make(map[int32]string, TotalSlots)}
	for _, n := range nodes {
		for _, r := range n.Slots {
			for s := r.Start; s <= r.End; s++ {
				d.owner[s] = n.ID
			}
		}
	}
	return d
}

// OwnerOf returns the node ID owning slot s ("" when unassigned).
func (d *SlotDistribution) OwnerOf(s int32) string {
	return d.owner[s]
}

// OwnedBy returns all slots owned by a node, ascending.
func (d *SlotDistribution) OwnedBy(nodeID string) []int32 {
	var slots []int32
	for s, owner := range d.owner {
		if owner == nodeID {
			slots = append(slots, s)
		}
	}
	sort.Slice(slots, func(i, j int) bool { return slots[i] < slots[j] })
	return slots
}

// UnassignedCount returns how many of the 16384 slots have no owner.
func (d *SlotDistribution) UnassignedCount() int {
	count := 0
	for s := int32(0); s < TotalSlots; s++ {
		if d.owner[s] == "" {
			count++
		}
	}
	return count
}

// TransferPlan is one `redis-cli --cluster fix/balance` step: move the listed
// slots from SourceID to TargetID.
type TransferPlan struct {
	SourceID string
	TargetID string
	Slots    []int32
}

// String renders the transfer for logging.
func (t TransferPlan) String() string {
	return fmt.Sprintf("%s -> %s: %d slots", t.SourceID, t.TargetID, len(t.Slots))
}

// PlanRebalance computes the minimal set of slot transfers that brings the
// current distribution as close as possible to EvenSlotSplit(len(masters)),
// given fixed masters in the order supplied.
//
// Strategy: walk the target ranges left to right; every slot that belongs in
// target range i but is owned by a different node is moved to master i.
// This yields full coverage with minimal cross-master traffic and no
// oscillation.
func PlanRebalance(masters []Node, dist *SlotDistribution) []TransferPlan {
	n := len(masters)
	if n == 0 || dist == nil {
		return nil
	}
	targets := EvenSlotSplit(n)

	// Only move slots that are actually owned by a listed master. Unassigned
	// slots are repaired by ActionFix first, and slots owned by nodes outside
	// the list (failed masters mid-restart) are left alone: they may come
	// back, and moving them from an arbitrary source would corrupt balance.
	known := make(map[string]bool, len(masters))
	for _, m := range masters {
		known[m.ID] = true
	}

	// desired[s] = master index that should own slot s
	desired := make([]int, TotalSlots)
	for i, r := range targets {
		for s := r.Start; s <= r.End; s++ {
			desired[s] = i
		}
	}

	// bucket corrections per (source, target) pair
	type pair struct{ src, dst int }
	buckets := map[pair][]int32{}

	for s := int32(0); s < TotalSlots; s++ {
		want := masters[desired[s]]
		owner := dist.owner[s]
		if owner == want.ID {
			continue
		}
		if owner == "" || !known[owner] {
			continue
		}
		srcIdx := -1
		for i, m := range masters {
			if m.ID == owner {
				srcIdx = i
				break
			}
		}
		if srcIdx < 0 {
			continue
		}
		key := pair{src: srcIdx, dst: desired[s]}
		buckets[key] = append(buckets[key], s)
	}

	plans := make([]TransferPlan, 0, len(buckets))
	for key, slots := range buckets {
		if key.src == key.dst {
			continue
		}
		plans = append(plans, TransferPlan{
			SourceID: masters[key.src].ID,
			TargetID: masters[key.dst].ID,
			Slots:    slots,
		})
	}
	sort.Slice(plans, func(i, j int) bool {
		if plans[i].TargetID != plans[j].TargetID {
			return plans[i].TargetID < plans[j].TargetID
		}
		return plans[i].SourceID < plans[j].SourceID
	})
	return plans
}

// PlanDrain computes the transfers required to move every slot off victimID,
// distributing them evenly across the surviving masters. Used before
// `redis-cli --cluster del-node`.
func PlanDrain(victimID string, survivors []Node, dist *SlotDistribution) []TransferPlan {
	if len(survivors) == 0 {
		return nil
	}
	victimSlots := dist.OwnedBy(victimID)
	if len(victimSlots) == 0 {
		return nil
	}
	targets := EvenSlotSplit(len(survivors))

	// Assign each victim slot to the survivor whose target range contains it,
	// falling back to the survivor with the fewest currently-assigned slots.
	assigned := make([][]int32, len(survivors))
	for i, r := range targets {
		for _, s := range victimSlots {
			if r.Contains(s) {
				assigned[i] = append(assigned[i], s)
			}
		}
	}
	// Any leftovers (victim owned slots outside all target ranges) go to the
	// survivor with the smallest load.
	covered := map[int32]bool{}
	for _, list := range assigned {
		for _, s := range list {
			covered[s] = true
		}
	}
	for _, s := range victimSlots {
		if covered[s] {
			continue
		}
		minIdx := 0
		for i, list := range assigned {
			if len(list) < len(assigned[minIdx]) {
				minIdx = i
			}
		}
		assigned[minIdx] = append(assigned[minIdx], s)
	}

	plans := make([]TransferPlan, 0, len(survivors))
	for i, slots := range assigned {
		if len(slots) == 0 {
			continue
		}
		sort.Slice(slots, func(a, b int) bool { return slots[a] < slots[b] })
		plans = append(plans, TransferPlan{
			SourceID: victimID,
			TargetID: survivors[i].ID,
			Slots:    slots,
		})
	}
	return plans
}
