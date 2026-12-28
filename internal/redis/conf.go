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
	"strings"
)

// protectedKeys are redis.conf directives owned by the operator. Users may
// not override them through spec.redisConfig; they are derived from the spec
// and the cluster topology instead.
var protectedKeys = []string{
	"cluster-enabled",
	"cluster-config-file",
	"cluster-announce-port",
	"cluster-announce-bus-port",
	"port",
	"dir",
	"dbfilename",
	"requirepass",
	"masterauth",
}

// ProtectedKeys returns a copy of the protected redis.conf key list.
func ProtectedKeys() []string {
	out := make([]string, len(protectedKeys))
	copy(out, protectedKeys)
	return out
}

// IsProtectedKey reports whether a redis.conf key is operator-managed
// (case-insensitive, matching redis.conf semantics).
func IsProtectedKey(key string) bool {
	for _, p := range protectedKeys {
		if strings.EqualFold(key, p) {
			return true
		}
	}
	return false
}

// ConfOptions are the operator-derived redis.conf settings that must win
// over anything the user supplies.
type ConfOptions struct {
	Port           int
	BusPort        int
	AnnounceHost   string
	ClusterTimeout int
}

// RenderConf merges operator defaults, protected settings and user extras
// into a stable redis.conf body.
//
// Guarantees:
//   - protected keys always carry the operator value, even if (somehow)
//     present in user config;
//   - keys are emitted in sorted order so ConfigMap diffs are stable;
//   - every line is "key value" with no trailing whitespace.
func RenderConf(opts ConfOptions, userConfig map[string]string) string {
	merged := map[string]string{
		// Cluster identity and topology files live under /data so the
		// StatefulSet PVC keeps node identity across restarts.
		"cluster-enabled":           "yes",
		"cluster-config-file":       "/data/nodes.conf",
		"dir":                       "/data",
		"dbfilename":                "dump.rdb",
		"port":                      fmt.Sprintf("%d", opts.Port),
		"cluster-announce-port":     fmt.Sprintf("%d", opts.Port),
		"cluster-announce-bus-port": fmt.Sprintf("%d", opts.BusPort),
		"cluster-node-timeout":      fmt.Sprintf("%d", opts.ClusterTimeout),
	}
	if opts.AnnounceHost != "" {
		merged["cluster-announce-hostname"] = opts.AnnounceHost
	}

	// User entries last, skipping protected keys (defense in depth: the
	// validating webhook already rejects them).
	for k, v := range userConfig {
		if IsProtectedKey(k) {
			continue
		}
		merged[k] = v
	}

	keys := make([]string, 0, len(merged))
	for k := range merged {
		keys = append(keys, k)
	}
	sort.Strings(keys)

	var sb strings.Builder
	for _, k := range keys {
		sb.WriteString(k)
		sb.WriteByte(' ')
		sb.WriteString(strings.TrimSpace(merged[k]))
		sb.WriteByte('\n')
	}
	return sb.String()
}

// ParseConf parses a redis.conf body back into a map (for tests and for
// diffing rendered ConfigMaps against live expectations).
func ParseConf(body string) map[string]string {
	out := map[string]string{}
	for _, line := range strings.Split(body, "\n") {
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		key, value, _ := strings.Cut(line, " ")
		out[key] = strings.TrimSpace(value)
	}
	return out
}
