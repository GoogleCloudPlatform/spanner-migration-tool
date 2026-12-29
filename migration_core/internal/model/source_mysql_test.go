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

import "testing"

func TestMySQLShardIdentity(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		shard Shard
		want  string
	}{
		{"AllFieldsSet", Shard{Host: "db1.internal", Port: 3307, DBName: "users"}, "db1.internal:3307/users"},
		{"DefaultPort", Shard{Host: "db1.internal", DBName: "users"}, "db1.internal:3306/users"},
		{"IgnoresCase", Shard{Host: "DB1.Internal", Port: 3306, DBName: "Users"}, "db1.internal:3306/users"},
	}

	for _, tc := range tests {
		if got := mysqlShardIdentity(tc.shard); got != tc.want {
			t.Errorf("%s: mysqlShardIdentity(%+v) = %q, want %q", tc.name, tc.shard, got, tc.want)
		}
	}
}
