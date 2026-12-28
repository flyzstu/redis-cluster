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
	"testing"
)

const sampleClusterInfo = `cluster_enabled:1
cluster_state:ok
cluster_slots_assigned:16384
cluster_slots_ok:16384
cluster_slots_pfail:0
cluster_slots_fail:0
cluster_known_nodes:6
cluster_size:3
cluster_current_epoch:6
cluster_my_epoch:3
cluster_stats_messages_sent:1000
cluster_stats_messages_received:999
total_cluster_links_buffer_limit_exceeded:0
cluster_id:aca334857d478336a0f9e903a4796ed926d0da69
`

const sampleClusterNodes = `07c37dfeb235213a872192d90877d0cd55635b91 10.244.0.5:6379@16379 myself,master - 0 0 1 connected 0-5460
2c3e4f5a6b7c8d9e0f1a2b3c4d5e6f7081920a1b 10.244.0.6:6379@16379 master - 0 1470000000000 2 connected 5461-10922
3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021b2c 10.244.0.7:6379@16379 master - 0 1470000000001 3 connected 10923-16383
4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021c3d4e 10.244.0.8:6379@16379 slave 07c37dfeb235213a872192d90877d0cd55635b91 0 1470000000002 1 connected
5f6a7b8c9d0e1f2a3b4c5d6e7f8091021d4e5f6a 10.244.0.9:6379@16379 slave 2c3e4f5a6b7c8d9e0f1a2b3c4d5e6f7081920a1b 0 1470000000003 2 connected
6a7b8c9d0e1f2a3b4c5d6e7f8091021e5f6a7b8c 10.244.0.10:6379@16379 slave 3d4e5f6a7b8c9d0e1f2a3b4c5d6e7f8091021b2c 0 1470000000004 3 connected
`

func TestParseClusterInfo(t *testing.T) {
	info, err := ParseClusterInfo(sampleClusterInfo)
	if err != nil {
		t.Fatalf("ParseClusterInfo: %v", err)
	}
	if info.State != "ok" {
		t.Errorf("State = %q, want ok", info.State)
	}
	if info.KnownNodes != 6 {
		t.Errorf("KnownNodes = %d, want 6", info.KnownNodes)
	}
	if info.SlotsAssigned != TotalSlots {
		t.Errorf("SlotsAssigned = %d, want %d", info.SlotsAssigned, TotalSlots)
	}
	if info.ClusterSize != 3 {
		t.Errorf("ClusterSize = %d, want 3", info.ClusterSize)
	}
	if info.ClusterID != "aca334857d478336a0f9e903a4796ed926d0da69" {
		t.Errorf("ClusterID = %q", info.ClusterID)
	}
	if !info.Formed(6) {
		t.Error("Formed(6) = false, want true")
	}
	if info.Formed(3) {
		t.Error("Formed(3) = true, want false")
	}
}

func TestParseClusterInfoErrors(t *testing.T) {
	if _, err := ParseClusterInfo("no state here\n"); err == nil {
		t.Error("expected error for missing cluster_state")
	}
	if _, err := ParseClusterInfo("cluster_state:ok\ncluster_known_nodes:abc\n"); err == nil {
		t.Error("expected error for bad known_nodes")
	}
	if _, err := ParseClusterInfo("cluster_state:ok\ncluster_slots_assigned:x\n"); err == nil {
		t.Error("expected error for bad slots_assigned")
	}
	if _, err := ParseClusterInfo("cluster_state:ok\ncluster_size:x\n"); err == nil {
		t.Error("expected error for bad cluster_size")
	}
	if _, err := ParseClusterInfo("cluster_state:ok\ncluster_slots_ok:x\n"); err == nil {
		t.Error("expected error for bad slots_ok")
	}
	if _, err := ParseClusterInfo("cluster_state:ok\ncluster_current_epoch:x\n"); err == nil {
		t.Error("expected error for bad epoch")
	}
}

func TestParseClusterNodes(t *testing.T) {
	nodes, err := ParseClusterNodes(sampleClusterNodes)
	if err != nil {
		t.Fatalf("ParseClusterNodes: %v", err)
	}
	if len(nodes) != 6 {
		t.Fatalf("got %d nodes, want 6", len(nodes))
	}

	masters := Masters(nodes)
	if len(masters) != 3 {
		t.Errorf("Masters = %d, want 3", len(masters))
	}
	replicas := Replicas(nodes)
	if len(replicas) != 3 {
		t.Errorf("Replicas = %d, want 3", len(replicas))
	}

	self := nodes[0]
	if !self.Self || !self.Master {
		t.Errorf("node 0 flags: self=%v master=%v", self.Self, self.Master)
	}
	if self.Host != "10.244.0.5" || self.Port != 6379 {
		t.Errorf("node 0 address = %s:%d", self.Host, self.Port)
	}
	if got := self.SlotCount(); got != 5461 {
		t.Errorf("node 0 slots = %d, want 5461", got)
	}
	if self.Address() != "10.244.0.5:6379" {
		t.Errorf("Address() = %q", self.Address())
	}

	replica := nodes[3]
	if replica.MasterID != "07c37dfeb235213a872192d90877d0cd55635b91" {
		t.Errorf("replica MasterID = %q", replica.MasterID)
	}

	if _, ok := NodeByID(nodes, "2c3e4f5a6b7c8d9e0f1a2b3c4d5e6f7081920a1b"); !ok {
		t.Error("NodeByID failed to find known node")
	}
	if _, ok := NodeByID(nodes, "missing"); ok {
		t.Error("NodeByID found a missing node")
	}
}

func TestParseClusterNodesErrors(t *testing.T) {
	if _, err := ParseClusterNodes(""); err == nil {
		t.Error("expected error for empty output")
	}
	if _, err := ParseClusterNodes("only three fields here\n"); err == nil {
		t.Error("expected error for short line")
	}
	if _, err := ParseClusterNodes("id not-an-addr flags - 0 0 1 connected\n"); err == nil {
		t.Error("expected error for bad address")
	}
	if _, err := ParseClusterNodes("id 1.2.3.4:99999@1 flags - 0 0 1 connected\n"); err == nil {
		t.Error("expected error for bad port")
	}
	if _, err := ParseClusterNodes("id 1.2.3.4:6379@1 flags - 0 0 1 connected 99999\n"); err == nil {
		t.Error("expected error for out-of-range slot")
	}
}

func TestParseClusterNodesSkipsMigrationMarkers(t *testing.T) {
	out := "id1 1.2.3.4:6379@1 myself,master - 0 0 1 connected 0-100 [101->-id2]\n" +
		"id2 1.2.3.5:6379@1 master - 0 0 2 connected 101-16383\n"
	nodes, err := ParseClusterNodes(out)
	if err != nil {
		t.Fatalf("ParseClusterNodes: %v", err)
	}
	if got := nodes[0].SlotCount(); got != 101 {
		t.Errorf("slots = %d, want 101 (marker skipped)", got)
	}
}

func TestSortNodes(t *testing.T) {
	nodes := []Node{
		{Host: "10.0.0.2", Port: 6379},
		{Host: "10.0.0.1", Port: 6380},
		{Host: "10.0.0.1", Port: 6379},
	}
	SortNodes(nodes)
	if nodes[0].Host != "10.0.0.1" || nodes[0].Port != 6379 {
		t.Errorf("first = %s:%d", nodes[0].Host, nodes[0].Port)
	}
	if nodes[2].Host != "10.0.0.2" {
		t.Errorf("last = %s", nodes[2].Host)
	}
}
