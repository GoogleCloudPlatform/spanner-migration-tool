// Copyright 2026 Google LLC
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//      http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package model

import (
	"crypto/sha256"
	"encoding/hex"
	"testing"
)

func TestActiveSourceTargetKey(t *testing.T) {
	t.Parallel()

	tgt := TargetConfig{InstanceID: "inst-1", DatabaseID: "db-1"}
	baseShards := []Shard{
		{Host: "db1.internal", Port: 3306, DBName: "users"},
		{Host: "10.0.0.2", Port: 3306, DBName: "orders"},
	}
	base := ActiveSourceTargetKey(SourceConfig{Shards: baseShards}, tgt, "proj-a")

	// Pin the persisted SHA-256 key format so accidental format changes fail loudly.
	wantRaw := "10.0.0.2:3306/orders,db1.internal:3306/users->proj-a/inst-1/db-1"
	wantSum := sha256.Sum256([]byte(wantRaw))
	if wantHex := hex.EncodeToString(wantSum[:]); base != wantHex {
		t.Fatalf("golden ActiveSourceTargetKey = %q, want %q", base, wantHex)
	}

	// Equivalent shard order, host/db case, default port, and duplicate shard entries produce the same key.
	reordered := ActiveSourceTargetKey(SourceConfig{Shards: []Shard{
		{Host: "10.0.0.2", Port: 0, DBName: "Orders"},
		{Host: "DB1.INTERNAL", Port: 3306, DBName: "Users"},
		{Host: "db1.internal", Port: 0, DBName: "users"},
	}}, tgt, "proj-a")
	if base != reordered {
		t.Errorf("equivalent input produced different key:\n base=%s\n got =%s", base, reordered)
	}

	// Any change to shard set, port, project, instance, or database produces a distinct key.
	diffs := []struct {
		name   string
		shards []Shard
		target TargetConfig
		proj   string
	}{
		{"DifferentShardSet", []Shard{{Host: "db1.internal", Port: 3306, DBName: "users"}}, tgt, "proj-a"},
		{"DifferentPort", []Shard{{Host: "db1.internal", Port: 3307, DBName: "users"}, {Host: "10.0.0.2", Port: 3306, DBName: "orders"}}, tgt, "proj-a"},
		{"DifferentProject", baseShards, tgt, "proj-b"},
		{"DifferentInstance", baseShards, TargetConfig{InstanceID: "inst-2", DatabaseID: "db-1"}, "proj-a"},
		{"DifferentDatabase", baseShards, TargetConfig{InstanceID: "inst-1", DatabaseID: "db-2"}, "proj-a"},
	}
	for _, tc := range diffs {
		if got := ActiveSourceTargetKey(SourceConfig{Shards: tc.shards}, tc.target, tc.proj); got == base {
			t.Errorf("%s produced identical key %s", tc.name, got)
		}
	}
}
