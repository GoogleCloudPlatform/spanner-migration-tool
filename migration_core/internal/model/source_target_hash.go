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

// SourceTargetHash returns a hash of the source shards and the target database. Two migrations with
// the same source and target get the same hash. Core stores it only while a migration is active, and
// the OneActiveMigrationPerSourceTarget index rejects a second active migration with the same hash.
//
// targetProjectID is the project of the target database. SourceTargetHash returns a bad request
// error if the source database type is missing or unsupported.
func SourceTargetHash(source SourceConfig, target TargetConfig, targetProjectID string) (string, error) {
	// Each source database has its own rules for when two shards are the same.
	var shardIdentity func(shard Shard) string
	switch source.DatabaseType {
	case SourceDatabaseMySQL:
		shardIdentity = mysqlShardIdentity
	default:
		return "", BadRequest("UNSUPPORTED_SOURCE_DATABASE", fmt.Sprintf("unsupported source database type %q", source.DatabaseType), nil)
	}

	shards := make([]string, 0, len(source.Shards))
	for _, shard := range source.Shards {
		shards = append(shards, shardIdentity(shard))
	}
	// The order of the shards and repeated shards must not change the hash.
	slices.Sort(shards)
	shards = slices.Compact(shards)
	raw := fmt.Sprintf("%s|%s->%s/%s/%s", source.DatabaseType, strings.Join(shards, ","), targetProjectID, target.InstanceID, target.DatabaseID)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:]), nil
}
