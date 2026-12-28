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
	"sort"
	"strings"
	"testing"
)

func TestIsProtectedKey(t *testing.T) {
	for _, k := range ProtectedKeys() {
		if !IsProtectedKey(k) {
			t.Errorf("%s should be protected", k)
		}
		if !IsProtectedKey(strings.ToUpper(k)) {
			t.Errorf("%s should be protected case-insensitively", strings.ToUpper(k))
		}
	}
	for _, k := range []string{"maxmemory-policy", "appendonly", "cluster-node-timeout", "tls-port"} {
		if IsProtectedKey(k) {
			t.Errorf("%s should NOT be protected", k)
		}
	}
}

func TestProtectedKeysIsACopy(t *testing.T) {
	keys := ProtectedKeys()
	keys[0] = "hacked"
	if !IsProtectedKey("cluster-enabled") {
		t.Error("ProtectedKeys must return a defensive copy")
	}
}

func TestRenderConfBasics(t *testing.T) {
	opts := ConfOptions{Port: 6379, BusPort: 16379, ClusterTimeout: 5000}
	body := RenderConf(opts, nil)

	cfg := ParseConf(body)
	want := map[string]string{
		"cluster-enabled":           "yes",
		"cluster-config-file":       "/data/nodes.conf",
		"dir":                       "/data",
		"dbfilename":                "dump.rdb",
		"port":                      "6379",
		"cluster-announce-port":     "6379",
		"cluster-announce-bus-port": "16379",
		"cluster-node-timeout":      "5000",
	}
	for k, v := range want {
		if cfg[k] != v {
			t.Errorf("%s = %q, want %q", k, cfg[k], v)
		}
	}
	if len(cfg) != len(want) {
		t.Errorf("got %d keys, want %d: %v", len(cfg), len(want), cfg)
	}
}

func TestRenderConfSortedStable(t *testing.T) {
	opts := ConfOptions{Port: 6379, BusPort: 16379, ClusterTimeout: 5000}
	user := map[string]string{
		"maxmemory-policy": "allkeys-lru",
		"appendonly":       "yes",
		"timeout":          "300",
	}
	body1 := RenderConf(opts, user)
	body2 := RenderConf(opts, user)
	if body1 != body2 {
		t.Error("render must be deterministic")
	}

	// Keys must appear in sorted order.
	lines := strings.Split(strings.TrimSpace(body1), "\n")
	keys := make([]string, 0, len(lines))
	for _, line := range lines {
		k, _, _ := strings.Cut(line, " ")
		keys = append(keys, k)
	}
	if !sort.StringsAreSorted(keys) {
		t.Errorf("keys not sorted: %v", keys)
	}
	// No trailing whitespace on any line.
	for i, line := range strings.Split(body1, "\n") {
		if line != strings.TrimRight(line, " \t") && line != "" {
			t.Errorf("line %d has trailing whitespace: %q", i, line)
		}
	}
}

func TestRenderConfFiltersProtectedUserKeys(t *testing.T) {
	opts := ConfOptions{Port: 6379, BusPort: 16379, ClusterTimeout: 5000}
	user := map[string]string{
		"cluster-enabled":     "no",    // must be overridden by operator
		"port":                "9999",  // must be overridden
		"dir":                 "/evil", // must be overridden
		"CLUSTER-CONFIG-FILE": "/evil", // case-insensitive filter
		"requirepass":         "leak",  // must be filtered
		"masterauth":          "leak",  // must be filtered
		"maxmemory-policy":    "allkeys-lru",
	}
	body := RenderConf(opts, user)
	cfg := ParseConf(body)

	if cfg["cluster-enabled"] != "yes" {
		t.Errorf("cluster-enabled = %q, want yes", cfg["cluster-enabled"])
	}
	if cfg["port"] != "6379" {
		t.Errorf("port = %q, want 6379", cfg["port"])
	}
	if cfg["dir"] != "/data" {
		t.Errorf("dir = %q, want /data", cfg["dir"])
	}
	if cfg["cluster-config-file"] != "/data/nodes.conf" {
		t.Errorf("cluster-config-file = %q", cfg["cluster-config-file"])
	}
	if cfg["maxmemory-policy"] != "allkeys-lru" {
		t.Errorf("maxmemory-policy = %q", cfg["maxmemory-policy"])
	}
	if _, ok := cfg["CLUSTER-CONFIG-FILE"]; ok {
		t.Error("case-variant protected key leaked into config")
	}
	if _, ok := cfg["requirepass"]; ok {
		t.Error("requirepass must be filtered from user redisConfig")
	}
	if _, ok := cfg["masterauth"]; ok {
		t.Error("masterauth must be filtered from user redisConfig")
	}
}

func TestRenderConfAnnounceHost(t *testing.T) {
	opts := ConfOptions{Port: 6379, BusPort: 16379, ClusterTimeout: 5000, AnnounceHost: "demo-0.demo-headless"}
	cfg := ParseConf(RenderConf(opts, nil))
	if cfg["cluster-announce-hostname"] != "demo-0.demo-headless" {
		t.Errorf("announce hostname = %q", cfg["cluster-announce-hostname"])
	}
}

func TestParseConfSkipsCommentsAndBlanks(t *testing.T) {
	cfg := ParseConf("# comment\n\nmaxmemory 100mb\n  appendonly yes  \n")
	if cfg["maxmemory"] != "100mb" {
		t.Errorf("maxmemory = %q", cfg["maxmemory"])
	}
	if cfg["appendonly"] != "yes" {
		t.Errorf("appendonly = %q", cfg["appendonly"])
	}
	if len(cfg) != 2 {
		t.Errorf("cfg = %v", cfg)
	}
}
