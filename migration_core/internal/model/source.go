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
	"fmt"
	"slices"
	"strings"
)

const defaultSourcePort = 3306

// SourceConfig describes the source shards persisted in Migrations.ConfigJson.
type SourceConfig struct {
	Shards []Shard `json:"shards"`
}

// Shard identifies one physical source primary database.
type Shard struct {
	Host   string `json:"host"`
	Port   int    `json:"port,omitempty"`
	DBName string `json:"db_name"`
}

// ActiveSourceTargetKey returns a canonical SHA-256 hex deduplication key over the unique
// sorted source primaries and the target Spanner database in projectID.
func ActiveSourceTargetKey(src SourceConfig, tgt TargetConfig, projectID string) string {
	shardParts := make([]string, 0, len(src.Shards))
	for _, sh := range src.Shards {
		port := sh.Port
		if port <= 0 {
			port = defaultSourcePort
		}
		// Fold db_name case conservatively so case-insensitive MySQL setups cannot bypass dedup.
		shardParts = append(shardParts, fmt.Sprintf(
			"%s:%d/%s",
			strings.ToLower(sh.Host),
			port,
			strings.ToLower(sh.DBName),
		))
	}
	slices.Sort(shardParts)
	shardParts = slices.Compact(shardParts)
	raw := fmt.Sprintf("%s->%s/%s/%s", strings.Join(shardParts, ","), projectID, tgt.InstanceID, tgt.DatabaseID)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}
