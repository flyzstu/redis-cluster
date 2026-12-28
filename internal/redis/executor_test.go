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
	"strings"
	"testing"
)

const probeInfoOut = `cluster_enabled:1
cluster_state:ok
cluster_slots_assigned:16384
cluster_slots_ok:16384
cluster_known_nodes:6
cluster_size:3
cluster_current_epoch:4
cluster_id:deadbeefcafebabe000000000000000000000001
`

const probeNodesOut = `07c37dfeb235213a872192d90877d0cd55635b91 10.0.0.1:6379@16379 myself,master - 0 0 1 connected 0-5460
2c3e4f5a6b7c8d9e0f1a2b3c4d5e6f7081920a1b 10.0.0.2:6379@16379 master - 0 0 2 connected 5461-10922
3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021b2c 10.0.0.3:6379@16379 master - 0 0 3 connected 10923-16383
4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021c3d4e 10.0.0.4:6379@16379 slave 07c37dfeb235213a872192d90877d0cd55635b91 0 0 1 connected
5f6a7b8c9d0e1f2a3b4c5d6e7f8091021d4e5f6a 10.0.0.5:6379@16379 slave 2c3e4f5a6b7c8d9e0f1a2b3c4d5e6f7081920a1b 0 0 2 connected
6a7b8c9d0e1f2a3b4c5d6e7f8091021e5f6a7b8c 10.0.0.6:6379@16379 slave 3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021b2c 0 0 3 connected
`

func TestParseProbeOutput(t *testing.T) {
	targets := []string{"10.0.0.1:6379", "10.0.0.2:6379"}
	out := "##INFO 10.0.0.1:6379\n" + probeInfoOut +
		"##NODES 10.0.0.1:6379\n" + probeNodesOut +
		"##UNREACHABLE 10.0.0.2:6379\n"

	res, err := ParseProbeOutput(out, targets)
	if err != nil {
		t.Fatalf("ParseProbeOutput: %v", err)
	}
	if len(res.Order) != 2 {
		t.Fatalf("order = %v", res.Order)
	}
	v1 := res.Views["10.0.0.1:6379"]
	if v1.Unreachable {
		t.Error("10.0.0.1 should be reachable")
	}
	if v1.Info.State != "ok" || v1.Info.SlotsAssigned != TotalSlots {
		t.Errorf("info = %+v", v1.Info)
	}
	if len(v1.Nodes) != 6 {
		t.Errorf("nodes = %d, want 6", len(v1.Nodes))
	}
	v2 := res.Views["10.0.0.2:6379"]
	if !v2.Unreachable {
		t.Error("10.0.0.2 should be unreachable")
	}
	if !res.AnyReachable() {
		t.Error("AnyReachable should be true")
	}
}

func TestParseProbeOutputErrors(t *testing.T) {
	if _, err := ParseProbeOutput("garbage with no markers", []string{"a:1"}); err == nil {
		t.Error("expected error for output without markers")
	}
	// Malformed info content -> ParseErr, not a panic.
	res, err := ParseProbeOutput("##INFO a:1\nnot-a-real-info\n", []string{"a:1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Views["a:1"].ParseErr == "" {
		t.Error("expected ParseErr for malformed info")
	}
	// Malformed nodes content -> ParseErr.
	res, err = ParseProbeOutput("##NODES a:1\ntoo short\n", []string{"a:1"})
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
	if res.Views["a:1"].ParseErr == "" {
		t.Error("expected ParseErr for malformed nodes")
	}
}

func TestProbeResultBestPrefersFormedView(t *testing.T) {
	targets := []string{"10.0.0.1:6379", "10.0.0.2:6379"}
	// pod-0 restarted with a fresh PVC: its own view is a 1-node, no-slot
	// cluster. pod-1 still sees the formed cluster.
	freshInfo := "cluster_enabled:1\ncluster_state:fail\ncluster_slots_assigned:0\ncluster_known_nodes:1\ncluster_size:0\n"
	freshNodes := "aaaa 10.0.0.1:6379@16379 myself,master - 0 0 0 connected\n"
	out := "##INFO 10.0.0.1:6379\n" + freshInfo +
		"##NODES 10.0.0.1:6379\n" + freshNodes +
		"##INFO 10.0.0.2:6379\n" + probeInfoOut +
		"##NODES 10.0.0.2:6379\n" + probeNodesOut

	res, err := ParseProbeOutput(out, targets)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	src, info, nodes, ok := res.BestWithSource()
	if !ok {
		t.Fatal("BestWithSource should find a view")
	}
	if src != "10.0.0.2:6379" {
		t.Errorf("BestWithSource src = %q, want 10.0.0.2:6379", src)
	}
	if info.SlotsAssigned != TotalSlots {
		t.Errorf("Best picked the fresh pod's view (slots=%d); must prefer the formed view", info.SlotsAssigned)
	}
	if len(nodes) != 6 {
		t.Errorf("nodes = %d", len(nodes))
	}
	// Best() stays consistent with BestWithSource().
	info2, _, ok2 := res.Best()
	if !ok2 || info2.SlotsAssigned != info.SlotsAssigned {
		t.Errorf("Best() mismatch with BestWithSource()")
	}
}

func TestProbeResultBestFallbackAndFailure(t *testing.T) {
	// No formed view: fall back to first reachable.
	targets := []string{"10.0.0.1:6379"}
	freshInfo := "cluster_state:fail\ncluster_slots_assigned:0\ncluster_known_nodes:1\n"
	freshNodes := "aaaa 10.0.0.1:6379@16379 myself,master - 0 0 0 connected\n"
	res, err := ParseProbeOutput("##INFO 10.0.0.1:6379\n"+freshInfo+"##NODES 10.0.0.1:6379\n"+freshNodes, targets)
	if err != nil {
		t.Fatal(err)
	}
	info, _, ok := res.Best()
	if !ok || info.SlotsAssigned != 0 {
		t.Errorf("fallback Best = %+v ok=%v", info, ok)
	}

	// Nothing reachable at all.
	res = ProbeResult{Order: []string{"x:1"}, Views: map[string]ClusterView{"x:1": {Unreachable: true}}}
	if _, _, ok := res.Best(); ok {
		t.Error("Best must fail when nothing is reachable")
	}
	if res.AnyReachable() {
		t.Error("AnyReachable must be false")
	}
}

func TestBuildProbeScript(t *testing.T) {
	script := BuildProbeScript([]string{"10.0.0.1:6379", "10.0.0.2:6379"})
	for _, want := range []string{
		"cluster info",
		"cluster nodes",
		"##INFO",
		"##NODES",
		"##UNREACHABLE",
		"exit 0",
	} {
		if !strings.Contains(script, want) {
			t.Errorf("probe script missing %q", want)
		}
	}
	// One unreachable pod must not fail the job: no set -e.
	if strings.Contains(script, "set -e\n") {
		t.Error("probe script must not use set -e (single pod failures are expected)")
	}
}

func TestActionHashStability(t *testing.T) {
	a := Action{Kind: ActionBootstrap, Addrs: []string{"a:1", "b:2"}, ReplicaCount: 1}
	b := Action{Kind: ActionBootstrap, Addrs: []string{"a:1", "b:2"}, ReplicaCount: 1}
	if ActionHash(a) != ActionHash(b) {
		t.Error("identical actions must hash identically")
	}
	c := Action{Kind: ActionBootstrap, Addrs: []string{"a:1", "b:2"}, ReplicaCount: 2}
	if ActionHash(a) == ActionHash(c) {
		t.Error("different replica counts must hash differently")
	}
	d := Action{Kind: ActionAddNodes, Addrs: []string{"a:1", "b:2"}}
	if ActionHash(a) == ActionHash(d) {
		t.Error("different kinds must hash differently")
	}
	e := Action{
		Kind:      ActionRebalance,
		Transfers: []TransferPlan{{SourceID: "s", TargetID: "t", Slots: []int32{1, 2, 3}}},
	}
	f := Action{
		Kind:      ActionRebalance,
		Transfers: []TransferPlan{{SourceID: "s", TargetID: "t", Slots: []int32{1, 2, 4}}},
	}
	if ActionHash(e) == ActionHash(f) {
		t.Error("different slot sets must hash differently")
	}
}

func TestOperationName(t *testing.T) {
	req := OperationRequest{Action: Action{Kind: ActionBootstrap, Addrs: []string{"a:1"}}}
	n1 := OperationName("demo", req)
	n2 := OperationName("demo", req)
	if n1 != n2 {
		t.Error("operation name must be deterministic")
	}
	if !strings.HasPrefix(n1, "demo-bs-") {
		t.Errorf("name = %s, want demo-bs-...", n1)
	}
	req.Attempt = 3
	if OperationName("demo", req) == n1 {
		t.Error("attempt must change the name so failed jobs never block retries")
	}
	// Large attempt numbers must still fit the pod DNS label budget.
	req.Attempt = 123456789
	long := OperationName(strings.Repeat("x", 50), req)
	if len(long)+6 > 63 {
		t.Errorf("job name %q (%d chars) overflows the 63-char pod name limit", long, len(long))
	}
	// Very short CR names keep their full identity.
	short := OperationName("a", req)
	if !strings.HasPrefix(short, "a-") {
		t.Errorf("short name mangled: %s", short)
	}
	if len(n1)+6 > 63 {
		t.Errorf("baseline name too long: %s", n1)
	}
}

func TestBuildOperationScriptBootstrap(t *testing.T) {
	a := Action{Kind: ActionBootstrap, Addrs: []string{"10.0.0.1:6379", "10.0.0.2:6379"}, ReplicaCount: 1}
	s, err := BuildOperationScript(a, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("BuildOperationScript: %v", err)
	}
	for _, want := range []string{
		"cluster_slots_assigned",
		"--cluster create 10.0.0.1:6379 10.0.0.2:6379",
		"--cluster-replicas 1",
		"--cluster-yes",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("bootstrap script missing %q in:\n%s", want, s)
		}
	}
	// Idempotency pre-check must come before the create.
	if strings.Index(s, "slots_assigned") > strings.Index(s, "--cluster create") {
		t.Error("pre-check must precede cluster create")
	}
}

func TestBuildOperationScriptAddNodes(t *testing.T) {
	a := Action{
		Kind: ActionAddNodes,
		Intents: []NodeIntent{
			{Address: "10.0.0.7:6379", Master: true},
			{Address: "10.0.0.8:6379", Master: false, MasterAddress: "10.0.0.1:6379"},
		},
	}
	s, err := BuildOperationScript(a, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("BuildOperationScript: %v", err)
	}
	if !strings.Contains(s, `redis-cli --cluster add-node "10.0.0.7:6379" "10.0.0.1:6379"`) {
		t.Errorf("missing primary add-node:\n%s", s)
	}
	if !strings.Contains(s, "--cluster-slave --cluster-master-id") {
		t.Errorf("missing slave add-node:\n%s", s)
	}
	if !strings.Contains(s, "already a member") {
		t.Errorf("missing idempotency guard:\n%s", s)
	}
	// A new primary must bump its configEpoch, otherwise older servers
	// refuse every following reshard with
	// "[ERR] Nodes don't agree about configuration!".
	if !strings.Contains(s, `redis-cli -h "10.0.0.7" -p "6379" cluster bumpepoch`) {
		t.Errorf("new primary must bump its configEpoch:\n%s", s)
	}
	// A replica must NOT bump: it inherits the primary's epoch.
	if strings.Contains(s, `redis-cli -h "10.0.0.8" -p "6379" cluster bumpepoch`) {
		t.Errorf("replica must not bump its configEpoch:\n%s", s)
	}

	// Replica intent without a master address is a programming error.
	bad := Action{Kind: ActionAddNodes, Intents: []NodeIntent{{Address: "x:6379"}}}
	if _, err := BuildOperationScript(bad, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for replica intent without master")
	}
	// No intents at all.
	if _, err := BuildOperationScript(Action{Kind: ActionAddNodes}, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for AddNodes without intents")
	}
}

func TestBuildOperationScriptRemoveNodes(t *testing.T) {
	a := Action{
		Kind: ActionRemoveNodes,
		Intents: []NodeIntent{
			{Address: "10.0.0.8:6379"},
			{Address: "10.0.0.7:6379", Master: true},
		},
		Transfers: []TransferPlan{{SourceID: "oldmaster", TargetID: "keeper", Slots: []int32{1, 2, 3}}},
	}
	s, err := BuildOperationScript(a, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("BuildOperationScript: %v", err)
	}
	// Drain must happen before del-node.
	if strings.Index(s, "reshard") > strings.Index(s, "del-node") {
		t.Error("slots must be drained before del-node")
	}
	// Every reshard must be followed by a wait for gossip convergence: a
	// second reshard issued while the first is still propagating aborts with
	// "[ERR] Nodes don't agree about configuration!".
	// One wait before the first transfer, one after each transfer.
	want := 1 + strings.Count(s, "--cluster reshard")
	if got := strings.Count(s, "cluster config did not converge"); got != want {
		t.Errorf("expected %d convergence waits, got %d:\n%s", want, got, s)
	}
	if strings.Contains(s, "n=$((seed_nodes") {
		t.Errorf("convergence wait must use $() not $(( )) arithmetic expansion:\n%s", s)
	}
	if !strings.Contains(s, "sort -u | wc -l") {
		t.Errorf("convergence wait must compare per-node signatures:\n%s", s)
	}
	if !strings.Contains(s, "exit 1") {
		t.Errorf("convergence wait must fail rather than hang:\n%s", s)
	}
	if !strings.Contains(s, "--cluster del-node") {
		t.Errorf("missing del-node:\n%s", s)
	}
	if !strings.Contains(s, "already removed") {
		t.Errorf("missing idempotency guard:\n%s", s)
	}

	if _, err := BuildOperationScript(Action{Kind: ActionRemoveNodes}, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for RemoveNodes without intents")
	}
}

func TestBuildOperationScriptRotate(t *testing.T) {
	// Promote path.
	promote := Action{
		Kind:    ActionRotate,
		Intents: []NodeIntent{{Address: "10.0.0.4:6379", Master: true}},
	}
	s, err := BuildOperationScript(promote, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("promote: %v", err)
	}
	for _, want := range []string{
		"cluster reset hard",
		"--cluster add-node",
		"cluster bumpepoch",
		"already a primary",
	} {
		if !strings.Contains(s, want) {
			t.Errorf("promote script missing %q:\n%s", want, s)
		}
	}

	// Demote path: drain first, then replicate.
	demote := Action{
		Kind: ActionRotate,
		Intents: []NodeIntent{
			{Address: "10.0.0.5:6379", Master: false, MasterAddress: "10.0.0.1:6379"},
		},
		Transfers: []TransferPlan{{SourceID: "demoted", TargetID: "keeper", Slots: []int32{9, 10}}},
	}
	s, err = BuildOperationScript(demote, "10.0.0.1:6379")
	if err != nil {
		t.Fatalf("demote: %v", err)
	}
	if !strings.Contains(s, "cluster replicate") {
		t.Errorf("demote script missing replicate:\n%s", s)
	}
	if strings.Index(s, "reshard") > strings.Index(s, "cluster replicate") {
		t.Error("demote must drain slots before replicate")
	}

	// Demote without master address -> error.
	bad := Action{Kind: ActionRotate, Intents: []NodeIntent{{Address: "x:6379"}}}
	if _, err := BuildOperationScript(bad, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for demote without master address")
	}
	if _, err := BuildOperationScript(Action{Kind: ActionRotate}, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for Rotate without intents")
	}
}

func TestBuildOperationScriptFixAndRebalance(t *testing.T) {
	fix := Action{Kind: ActionFix}
	s, err := BuildOperationScript(fix, "10.0.0.1:6379")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s, "--cluster fix") {
		t.Errorf("fix script missing --cluster fix:\n%s", s)
	}

	// Rebalance with no moves is a successful no-op.
	empty := Action{Kind: ActionRebalance}
	s, err = BuildOperationScript(empty, "10.0.0.1:6379")
	if err != nil {
		t.Fatal(err)
	}
	if !strings.Contains(s, "nothing to move") {
		t.Errorf("empty rebalance should be a no-op:\n%s", s)
	}

	// Rebalance with transfers emits one reshard per transfer with a
	// confirmation pipe.
	rb := Action{
		Kind: ActionRebalance,
		Transfers: []TransferPlan{
			{SourceID: "m1", TargetID: "m2", Slots: []int32{1, 2}},
			{SourceID: "m3", TargetID: "m2", Slots: []int32{3}},
		},
	}
	s, err = BuildOperationScript(rb, "10.0.0.1:6379")
	if err != nil {
		t.Fatal(err)
	}
	if got := strings.Count(s, "--cluster reshard"); got != 2 {
		t.Errorf("reshard count = %d, want 2:\n%s", got, s)
	}
	if !strings.Contains(s, "printf 'yes\\n' |") {
		t.Error("reshard must pipe confirmation")
	}

	// Transfer without endpoints -> error.
	bad := Action{Kind: ActionRebalance, Transfers: []TransferPlan{{Slots: []int32{1}}}}
	if _, err := BuildOperationScript(bad, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for transfer without endpoints")
	}
}

func TestBuildOperationScriptErrors(t *testing.T) {
	if _, err := BuildOperationScript(Action{Kind: "Bogus"}, "10.0.0.1:6379"); err == nil {
		t.Error("expected error for unknown action kind")
	}
	if _, err := BuildOperationScript(Action{Kind: ActionFix}, "no-port"); err == nil {
		t.Error("expected error for seed without port")
	}
}

func TestSplitHostPort(t *testing.T) {
	host, port := splitHostPort("10.0.0.1:6379")
	if host != "10.0.0.1" || port != "6379" {
		t.Errorf("got %q %q", host, port)
	}
	host, port = splitHostPort("[fd00::1]:6379")
	if host != "[fd00::1]" || port != "6379" {
		t.Errorf("got %q %q", host, port)
	}
	host, port = splitHostPort("broken")
	if host != "broken" || port != "" {
		t.Errorf("got %q %q", host, port)
	}
}

func TestSelectSeed(t *testing.T) {
	desired := DesiredTopology{
		Masters:           3,
		ReplicasPerMaster: 1,
		Addresses: []string{
			"10.0.0.1:6379", "10.0.0.2:6379", "10.0.0.3:6379",
			"10.0.0.4:6379", "10.0.0.5:6379", "10.0.0.6:6379",
		},
	}
	live := []Node{
		{ID: "n2", Host: "10.0.0.2", Port: 6379, Master: true},
		{ID: "n3", Host: "10.0.0.3", Port: 6379, Master: true},
		{ID: "n4", Host: "10.0.0.4", Port: 6379, Replica: true},
	}

	// Bootstrap uses pod-0 directly.
	if got := SelectSeed(Action{Kind: ActionBootstrap}, "", desired, nil); got != "10.0.0.1:6379" {
		t.Errorf("bootstrap seed = %q, want 10.0.0.1:6379", got)
	}

	// When pod-0 lost its PVC and is being re-added, seed must NOT be pod-0.
	addPod0 := Action{
		Kind:    ActionAddNodes,
		Addrs:   []string{"10.0.0.1:6379"},
		Intents: []NodeIntent{{Address: "10.0.0.1:6379", Master: true}},
	}
	if got := SelectSeed(addPod0, "10.0.0.2:6379", desired, live); got != "10.0.0.2:6379" {
		t.Errorf("re-add pod-0 seed = %q, want 10.0.0.2:6379", got)
	}

	// RemoveNodes must never select a node being removed as seed.
	rm := Action{
		Kind:    ActionRemoveNodes,
		Addrs:   []string{"10.0.0.2:6379"},
		Intents: []NodeIntent{{Address: "10.0.0.2:6379", Master: true}},
	}
	if got := SelectSeed(rm, "10.0.0.2:6379", desired, live); got != "10.0.0.3:6379" {
		t.Errorf("remove seed = %q, want 10.0.0.3:6379", got)
	}

	// Rotate promote runs cluster reset hard on the target; must not pick it as seed.
	rot := Action{
		Kind:    ActionRotate,
		Intents: []NodeIntent{{Address: "10.0.0.2:6379", Master: true}},
	}
	if got := SelectSeed(rot, "10.0.0.2:6379", desired, live); got != "10.0.0.3:6379" {
		t.Errorf("rotate promote seed = %q, want 10.0.0.3:6379", got)
	}

	// Fallback to a healthy live node outside desired addresses (e.g. during shrink).
	liveExtra := []Node{{ID: "n9", Host: "10.0.0.9", Port: 6379, Master: true}}
	if got := SelectSeed(Action{Kind: ActionFix}, "", desired, liveExtra); got != "10.0.0.9:6379" {
		t.Errorf("live fallback seed = %q, want 10.0.0.9:6379", got)
	}

	// Fallback when all live nodes are marked failed: still prefers preferredAddr over nothing.
	allFailed := []Node{{ID: "n2", Host: "10.0.0.2", Port: 6379, Master: true, Failed: true}}
	if got := SelectSeed(Action{Kind: ActionFix}, "10.0.0.2:6379", desired, allFailed); got != "10.0.0.2:6379" {
		t.Errorf("failed fallback seed = %q, want 10.0.0.2:6379", got)
	}

	// Empty live list falls back to desired addresses.
	if got := SelectSeed(Action{Kind: ActionFix}, "", desired, nil); got != "10.0.0.1:6379" {
		t.Errorf("desired fallback seed = %q, want 10.0.0.1:6379", got)
	}
}
