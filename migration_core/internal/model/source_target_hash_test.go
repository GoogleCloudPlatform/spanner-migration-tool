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
	"errors"
	"testing"
)

func TestSourceTargetHash(t *testing.T) {
	t.Parallel()

	users := Shard{Host: "db1.internal", Port: 3306, DBName: "users"}
	orders := Shard{Host: "10.0.0.2", Port: 3306, DBName: "orders"}
	target := TargetConfig{InstanceID: "inst-1", DatabaseID: "db-1"}

	// Hashes are stored in the state database, so the format must not change by accident.
	sum := sha256.Sum256([]byte("mysql|10.0.0.2:3306/orders,db1.internal:3306/users->proj-a/inst-1/db-1"))
	want := hex.EncodeToString(sum[:])

	tests := []struct {
		name     string
		shards   []Shard
		target   TargetConfig
		project  string
		wantSame bool
	}{
		{"SameShards", []Shard{users, orders}, target, "proj-a", true},
		{"DifferentOrder", []Shard{orders, users}, target, "proj-a", true},
		{"RepeatedShard", []Shard{users, orders, {Host: "DB1.INTERNAL", DBName: "Users"}}, target, "proj-a", true},
		{"MissingShard", []Shard{users}, target, "proj-a", false},
		{"DifferentPort", []Shard{{Host: "db1.internal", Port: 3307, DBName: "users"}, orders}, target, "proj-a", false},
		{"DifferentProject", []Shard{users, orders}, target, "proj-b", false},
		{"DifferentInstance", []Shard{users, orders}, TargetConfig{InstanceID: "inst-2", DatabaseID: "db-1"}, "proj-a", false},
		{"DifferentDatabase", []Shard{users, orders}, TargetConfig{InstanceID: "inst-1", DatabaseID: "db-2"}, "proj-a", false},
	}

	for _, tc := range tests {
		got, err := SourceTargetHash(SourceConfig{DatabaseType: SourceDatabaseMySQL, Shards: tc.shards}, tc.target, tc.project)
		if err != nil {
			t.Errorf("%s: SourceTargetHash() error = %v", tc.name, err)
		}
		if (got == want) != tc.wantSame {
			t.Errorf("%s: SourceTargetHash() = %q, want same as %q: %v", tc.name, got, want, tc.wantSame)
		}
	}
}

func TestSourceTargetHashUnsupportedDatabase(t *testing.T) {
	t.Parallel()

	for _, databaseType := range []SourceDatabaseType{"", "unknown"} {
		got, err := SourceTargetHash(SourceConfig{DatabaseType: databaseType}, TargetConfig{}, "proj-a")
		var appErr *AppError
		if got != "" || !errors.As(err, &appErr) || appErr.Code != "UNSUPPORTED_SOURCE_DATABASE" {
			t.Errorf("SourceTargetHash(database type %q) = %q, %v; want an UNSUPPORTED_SOURCE_DATABASE error", databaseType, got, err)
		}
	}
}
