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

// Package redis contains pure Redis Cluster topology logic: parsing
// CLUSTER INFO / CLUSTER NODES output, computing hash slot distribution,
// and deriving the action plan needed to converge the live cluster towards
// the desired topology. Nothing in this package (except executor.go, which
// is clearly marked) talks to Kubernetes or the network, so everything is
// unit-testable without a cluster.
package redis

import (
	"fmt"
	"sort"
	"strconv"
	"strings"
)

// ClusterInfo mirrors the subset of CLUSTER INFO that the operator acts on.
type ClusterInfo struct {
	// State is the raw cluster_state value ("ok", "fail", "" when the node
	// is not in cluster mode yet).
	State string
	// ClusterID is the cluster_id from CLUSTER INFO.
	ClusterID string
	// KnownNodes is cluster_known_nodes.
	KnownNodes int
	// SlotsAssigned is cluster_slots_assigned (0..16384).
	SlotsAssigned int
	// ClusterSize is the number of masters serving slots (cluster_size).
	ClusterSize int
	// SlotsOK is cluster_slots_ok.
	SlotsOK int
	// CurrentEpoch is cluster_current_epoch.
	CurrentEpoch int64
}

// Formed reports whether the cluster is fully healthy: state ok, every slot
// covered, and no unknown node count.
func (i ClusterInfo) Formed(desiredNodes int) bool {
	return i.State == "ok" &&
		i.SlotsAssigned == TotalSlots &&
		i.KnownNodes == desiredNodes
}

// ParseClusterInfo parses the key:value lines emitted by `redis-cli CLUSTER INFO`.
func ParseClusterInfo(out string) (ClusterInfo, error) {
	var info ClusterInfo
	found := false
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || !strings.Contains(line, ":") {
			continue
		}
		key, value, _ := strings.Cut(line, ":")
		key = strings.TrimSpace(key)
		value = strings.TrimSpace(value)
		switch key {
		case "cluster_state":
			info.State = value
			found = true
		case "cluster_id":
			info.ClusterID = value
		case "cluster_known_nodes":
			n, err := strconv.Atoi(value)
			if err != nil {
				return info, fmt.Errorf("cluster_known_nodes: %w", err)
			}
			info.KnownNodes = n
		case "cluster_slots_assigned":
			n, err := strconv.Atoi(value)
			if err != nil {
				return info, fmt.Errorf("cluster_slots_assigned: %w", err)
			}
			info.SlotsAssigned = n
		case "cluster_size":
			n, err := strconv.Atoi(value)
			if err != nil {
				return info, fmt.Errorf("cluster_size: %w", err)
			}
			info.ClusterSize = n
		case "cluster_slots_ok":
			n, err := strconv.Atoi(value)
			if err != nil {
				return info, fmt.Errorf("cluster_slots_ok: %w", err)
			}
			info.SlotsOK = n
		case "cluster_current_epoch":
			n, err := strconv.ParseInt(value, 10, 64)
			if err != nil {
				return info, fmt.Errorf("cluster_current_epoch: %w", err)
			}
			info.CurrentEpoch = n
		}
	}
	if !found {
		return info, fmt.Errorf("CLUSTER INFO output has no cluster_state line")
	}
	return info, nil
}

// Node mirrors one line of `redis-cli CLUSTER NODES`.
type Node struct {
	ID string
	// Host and Port come from the ip:port@cport announcement.
	Host string
	Port int
	// Master, Replica, Self, Failed and Handshake are derived from flags.
	Master    bool
	Replica   bool
	Self      bool
	Failed    bool
	Handshake bool
	// MasterID points at the owning master for replicas.
	MasterID string
	// Slots are the hash slots served by this node (masters only).
	Slots []SlotRange
	// LinkState is "connected" or "disconnected".
	LinkState string
	// Epoch is the config epoch.
	Epoch int64
}

// Address returns "host:port" suitable for redis-cli --cluster arguments.
func (n Node) Address() string {
	return fmt.Sprintf("%s:%d", n.Host, n.Port)
}

// SlotCount returns the number of slots served by this node.
func (n Node) SlotCount() int32 {
	var total int32
	for _, r := range n.Slots {
		total += r.Len()
	}
	return total
}

// ParseClusterNodes parses `redis-cli CLUSTER NODES` output.
//
// Line format:
//
//	<id> <ip:port@cport> <flags> <master> <ping-sent> <pong-recv> <epoch> <link> [<slot>...]
func ParseClusterNodes(out string) ([]Node, error) {
	var nodes []Node
	for _, line := range strings.Split(out, "\n") {
		line = strings.TrimSpace(line)
		if line == "" {
			continue
		}
		fields := strings.Fields(line)
		if len(fields) < 8 {
			return nil, fmt.Errorf("cluster nodes line has %d fields, want >= 8: %q", len(fields), line)
		}

		node := Node{ID: fields[0]}
		addr := fields[1]
		host, port, err := splitAddress(addr)
		if err != nil {
			return nil, fmt.Errorf("node %s: %w", fields[0], err)
		}
		node.Host = host
		node.Port = port

		for _, flag := range strings.Split(fields[2], ",") {
			switch flag {
			case "myself":
				node.Self = true
			case "master":
				node.Master = true
			case "slave":
				node.Replica = true
			case "fail":
				node.Failed = true
			case "handshake":
				node.Handshake = true
			}
		}
		if fields[3] != "-" {
			node.MasterID = fields[3]
		}
		node.Epoch, _ = strconv.ParseInt(fields[6], 10, 64)
		node.LinkState = fields[7]

		for _, slotSpec := range fields[8:] {
			// Skip migration/import markers like [5461->-otherid].
			if strings.HasPrefix(slotSpec, "[") {
				continue
			}
			r, err := ParseSlotRange(slotSpec)
			if err != nil {
				return nil, fmt.Errorf("node %s: %w", fields[0], err)
			}
			node.Slots = append(node.Slots, r)
		}
		nodes = append(nodes, node)
	}
	if len(nodes) == 0 {
		return nil, fmt.Errorf("cluster nodes output is empty")
	}
	return nodes, nil
}

// Masters returns the subset of nodes that serve slots (excluding failed ones).
func Masters(nodes []Node) []Node {
	var out []Node
	for _, n := range nodes {
		if n.Master && !n.Failed {
			out = append(out, n)
		}
	}
	return out
}

// Replicas returns the subset of nodes flagged as replicas.
func Replicas(nodes []Node) []Node {
	var out []Node
	for _, n := range nodes {
		if n.Replica {
			out = append(out, n)
		}
	}
	return out
}

// NodeByID looks a node up by its cluster node ID.
func NodeByID(nodes []Node, id string) (Node, bool) {
	for _, n := range nodes {
		if n.ID == id {
			return n, true
		}
	}
	return Node{}, false
}

// SortNodes orders nodes by host:port so plans and logs are deterministic.
func SortNodes(nodes []Node) {
	sort.Slice(nodes, func(i, j int) bool {
		if nodes[i].Host != nodes[j].Host {
			return nodes[i].Host < nodes[j].Host
		}
		return nodes[i].Port < nodes[j].Port
	})
}

// splitAddress parses "ip:port@cport" (the @cport suffix is optional).
func splitAddress(addr string) (string, int, error) {
	if at := strings.IndexByte(addr, '@'); at >= 0 {
		addr = addr[:at]
	}
	host, portStr, err := splitHostPortLast(addr)
	if err != nil {
		return "", 0, err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil {
		return "", 0, fmt.Errorf("invalid port in %q: %w", addr, err)
	}
	if port < 1 || port > 65535 {
		return "", 0, fmt.Errorf("port %d out of [1,65535] in %q", port, addr)
	}
	return host, port, nil
}

// splitHostPortLast splits on the last ':' so IPv6 literals keep working.
func splitHostPortLast(s string) (string, string, error) {
	idx := strings.LastIndexByte(s, ':')
	if idx < 0 {
		return "", "", fmt.Errorf("address %q has no port", s)
	}
	return s[:idx], s[idx+1:], nil
}
