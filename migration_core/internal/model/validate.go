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
	"encoding/json"
	jsonv2 "encoding/json/v2"
	"fmt"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

var (
	migrationIDRegex    = regexp.MustCompile(`^[a-z][a-z0-9-]{0,44}$`)
	secretURIRegex      = regexp.MustCompile(`^projects/[^/\s]+/secrets/[^/\s]+(/versions/[^/\s]+)?$`)
	machineVCPURegex    = regexp.MustCompile(`^[a-z0-9]+-(?:standard|highmem|highcpu)-(\d+)$`)
	logicalShardIDRegex = regexp.MustCompile(`^[a-zA-Z0-9_-]{1,32}$`)
	gcsObjectURIRegex   = regexp.MustCompile(`^gs://[a-z0-9][a-z0-9._-]{1,220}/\S+$`)
)

// DecodeStrictJSON rejects duplicate object names, plaintext password keys,
// unknown struct fields, and trailing JSON tokens before decoding into dst.
func DecodeStrictJSON(data []byte, dst any) error {
	if err := ValidateNoPasswordKey(data); err != nil {
		return err
	}
	if err := jsonv2.Unmarshal(data, dst, jsonv2.RejectUnknownMembers(true)); err != nil {
		return BadRequest("INVALID_JSON", fmt.Sprintf("invalid JSON payload: %v", err), nil)
	}
	return nil
}

// ValidateNoPasswordKey recursively rejects JSON objects containing password, passwd, or *_password keys,
// and rejects duplicate object member names or malformed JSON via encoding/json/v2.
func ValidateNoPasswordKey(rawJSON []byte) error {
	var v any
	if err := jsonv2.Unmarshal(rawJSON, &v); err != nil {
		return BadRequest("INVALID_JSON", fmt.Sprintf("invalid JSON payload: %v", err), nil)
	}
	if containsPasswordField(v) {
		return BadRequest(
			"PLAINTEXT_PASSWORD_FORBIDDEN",
			"plaintext password fields are forbidden; pass Secret Manager URIs via secret_manager_uri only",
			nil,
		)
	}
	return nil
}

func containsPasswordField(v any) bool {
	switch t := v.(type) {
	case map[string]any:
		for k, child := range t {
			lk := strings.ToLower(strings.TrimSpace(k))
			if lk == "password" || lk == "passwd" || strings.HasSuffix(lk, "_password") {
				return true
			}
			if containsPasswordField(child) {
				return true
			}
		}
	case []any:
		for _, item := range t {
			if containsPasswordField(item) {
				return true
			}
		}
	}
	return false
}

// ValidateMigrationID validates that id matches ^[a-z][a-z0-9-]{0,44}$.
func ValidateMigrationID(id string) error {
	if strings.TrimSpace(id) == "" {
		return BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	if !migrationIDRegex.MatchString(id) {
		return BadRequest(
			"INVALID_MIGRATION_ID",
			fmt.Sprintf("migration_id %q must be 1-45 lowercase alphanumeric/hyphen characters starting with a letter", id),
			map[string]string{"migration_id": id},
		)
	}
	return nil
}

// ValidateJourneyAndMode verifies that any specified journey and mode are supported values.
func ValidateJourneyAndMode(journey JourneyType, mode MigrationMode) error {
	if journey != "" && !journey.Valid() {
		return BadRequest("INVALID_JOURNEY", fmt.Sprintf("unsupported journey %q", journey), map[string]string{"journey": string(journey)})
	}
	if mode != "" && !mode.Valid() {
		return BadRequest("INVALID_MODE", fmt.Sprintf("unsupported mode %q", mode), map[string]string{"mode": string(mode)})
	}
	return nil
}

// ValidateSecretManagerURI checks that uri matches projects/<project>/secrets/<secret>[/versions/<version>].
// The rejected input is never echoed in the error envelope so accidentally pasted secrets are not leaked.
func ValidateSecretManagerURI(uri string) error {
	if !secretURIRegex.MatchString(strings.TrimSpace(uri)) {
		return BadRequest(
			"INVALID_SECRET_URI",
			"secret_manager_uri must match projects/<project>/secrets/<secret>[/versions/<version>]",
			nil,
		)
	}
	return nil
}

// NormalizeSecretVersionURI appends /versions/latest when a 4-segment Secret Manager URI omits the version suffix.
func NormalizeSecretVersionURI(uri string) string {
	u := strings.TrimSpace(uri)
	if u == "" {
		return ""
	}
	parts := strings.Split(u, "/")
	if len(parts) == 4 && parts[0] == "projects" && parts[2] == "secrets" {
		return u + "/versions/latest"
	}
	return u
}

// ValidateWorkerMachineType enforces the >=4 vCPU floor required by published Dataflow templates.
func ValidateWorkerMachineType(mt string) error {
	mt = strings.TrimSpace(mt)
	if mt == "" {
		return BadRequest("INVALID_MACHINE_TYPE", "worker_machine_type is required and must have at least 4 vCPUs", nil)
	}
	m := machineVCPURegex.FindStringSubmatch(mt)
	if m == nil {
		return BadRequest(
			"INVALID_MACHINE_TYPE",
			fmt.Sprintf("worker_machine_type %q must match <family>-(standard|highmem|highcpu)-<vcpus>", mt),
			nil,
		)
	}
	vcpus, err := strconv.Atoi(m[1])
	if err != nil || vcpus < 4 {
		return BadRequest(
			"MACHINE_TYPE_BELOW_4_VCPU_FLOOR",
			fmt.Sprintf("worker_machine_type %q has fewer than 4 vCPUs (minimum is 4)", mt),
			nil,
		)
	}
	return nil
}

// ValidateTargetConfig ensures target instance/database are set and metadata DB is distinct from serving DB.
// Omitted ProjectID and MetadataDatabaseID are resolved from Environment/service defaults during plan_migration.
func ValidateTargetConfig(tgt TargetConfig) error {
	inst := strings.TrimSpace(tgt.InstanceID)
	db := strings.TrimSpace(tgt.DatabaseID)
	if inst == "" || db == "" {
		return BadRequest("INVALID_TARGET", "target.instance_id and target.database_id are required", nil)
	}
	metaDB := strings.TrimSpace(tgt.MetadataDatabaseID)
	if metaDB != "" && strings.EqualFold(metaDB, db) && strings.EqualFold(tgt.EffectiveMetadataInstanceID(), inst) {
		return BadRequest(
			"INVALID_TARGET",
			"target.metadata_database_id must be separate from target.database_id on the same instance",
			nil,
		)
	}
	return nil
}

// ValidateSourceConfig validates source shards, unique logical IDs and physical primaries,
// Secret Manager URIs, ports, replica settings, and multi-shard session file URIs.
func ValidateSourceConfig(src SourceConfig) error {
	if len(src.Shards) == 0 {
		return BadRequest("MISSING_SOURCE", "source must include at least 1 shard", nil)
	}
	seenIDs := make(map[string]bool, len(src.Shards))
	seenEndpoints := make(map[string]bool, len(src.Shards))
	for i, sh := range src.Shards {
		id := strings.TrimSpace(sh.LogicalShardID)
		if !logicalShardIDRegex.MatchString(id) {
			return BadRequest(
				"INVALID_LOGICAL_SHARD_ID",
				fmt.Sprintf("shards[%d].logical_shard_id %q must match ^[a-zA-Z0-9_-]{1,32}$", i, sh.LogicalShardID),
				map[string]string{"logical_shard_id": sh.LogicalShardID},
			)
		}
		if seenIDs[id] {
			return BadRequest(
				"DUPLICATE_LOGICAL_SHARD_ID",
				fmt.Sprintf("logical_shard_id %q is used by more than one shard", id),
				map[string]string{"logical_shard_id": id},
			)
		}
		seenIDs[id] = true

		if strings.TrimSpace(sh.Host) == "" || strings.TrimSpace(sh.User) == "" || strings.TrimSpace(sh.DBName) == "" {
			return BadRequest("INCOMPLETE_SHARD_ENTRY", fmt.Sprintf("shards[%d] (%s) requires host, user, and db_name", i, id), nil)
		}
		if err := ValidateSecretManagerURI(sh.SecretManagerURI); err != nil {
			return err
		}
		if sh.DatastreamFromReplica && strings.TrimSpace(sh.BulkHost) == "" {
			return BadRequest(
				"MISSING_BULK_HOST",
				fmt.Sprintf("shard %s sets datastream_from_replica=true but has no bulk_host", id),
				map[string]string{"logical_shard_id": id},
			)
		}
		if !validOptionalPort(sh.Port) || !validOptionalPort(sh.BulkPort) || !validOptionalPort(sh.DatastreamPort) {
			return BadRequest("INVALID_PORT", fmt.Sprintf("shard %s ports must be between 0 and 65535", id), map[string]string{"logical_shard_id": id})
		}

		endpoint := normalizedShardPrimary(sh)
		if seenEndpoints[endpoint] {
			return BadRequest(
				"DUPLICATE_SOURCE_ENDPOINT",
				fmt.Sprintf("shards[%d] (%s) duplicates physical primary %s", i, id, endpoint),
				map[string]string{"logical_shard_id": id},
			)
		}
		seenEndpoints[endpoint] = true
	}

	uri := strings.TrimSpace(src.SessionFileGCSURI)
	if uri == "" && len(src.Shards) > 1 {
		return BadRequest(
			"MISSING_SESSION_FILE",
			fmt.Sprintf("source.session_file_gcs_uri is required for multi-shard sources (%d shards)", len(src.Shards)),
			map[string]int{"shard_count": len(src.Shards)},
		)
	}
	if uri != "" && !gcsObjectURIRegex.MatchString(uri) {
		return BadRequest("INVALID_SESSION_FILE_URI", fmt.Sprintf("source.session_file_gcs_uri %q must match gs://<bucket>/<object>", uri), nil)
	}
	return nil
}

func normalizedShardPrimary(sh Shard) string {
	return fmt.Sprintf(
		"%s:%d/%s",
		strings.ToLower(strings.TrimSpace(sh.Host)),
		sh.EffectivePort(),
		strings.ToLower(strings.TrimSpace(sh.DBName)),
	)
}

func validOptionalPort(p int) bool {
	return p >= 0 && p <= 65535
}

func invalidTuning(field, msg string) error {
	return BadRequest("INVALID_TUNING", fmt.Sprintf("execution_config.%s %s", field, msg), map[string]string{"field": field})
}

func validateWorkerTuning(block string, wt WorkerTuning) error {
	if strings.TrimSpace(wt.WorkerMachineType) != "" {
		if err := ValidateWorkerMachineType(wt.WorkerMachineType); err != nil {
			return err
		}
	}
	if wt.NumWorkers < 0 || wt.MaxWorkers < 0 {
		return invalidTuning(block+".num_workers", "and max_workers must not be negative")
	}
	if wt.NumWorkers > 0 && wt.MaxWorkers > 0 && wt.MaxWorkers < wt.NumWorkers {
		return invalidTuning(block+".max_workers", fmt.Sprintf("(%d) must be >= num_workers (%d)", wt.MaxWorkers, wt.NumWorkers))
	}
	if wt.DiskSizeGB != 0 && wt.DiskSizeGB < 30 {
		return invalidTuning(block+".disk_size_gb", fmt.Sprintf("(%d) must be 0 or >= 30", wt.DiskSizeGB))
	}
	switch strings.ToUpper(strings.TrimSpace(wt.SpannerPriority)) {
	case "", "LOW", "MEDIUM", "HIGH":
	default:
		return invalidTuning(block+".spanner_priority", fmt.Sprintf("%q must be LOW, MEDIUM, or HIGH", wt.SpannerPriority))
	}
	return nil
}

// ValidateExecutionConfig validates top-level and per-stage Dataflow sizing, cross-level worker caps,
// Datastream rotation, and lag thresholds. Omitted WorkerMachineType is defaulted during plan_migration.
func ValidateExecutionConfig(c ExecutionConfig) error {
	if strings.TrimSpace(c.WorkerMachineType) != "" {
		if err := ValidateWorkerMachineType(c.WorkerMachineType); err != nil {
			return err
		}
	}
	if c.NumWorkers < 0 || c.MaxWorkers < 0 {
		return invalidTuning("num_workers", "and max_workers must not be negative")
	}
	if c.NumWorkers > 0 && c.MaxWorkers > 0 && c.MaxWorkers < c.NumWorkers {
		return invalidTuning("max_workers", fmt.Sprintf("(%d) must be >= num_workers (%d)", c.MaxWorkers, c.NumWorkers))
	}
	if c.DowntimeTargetSeconds < 0 {
		return invalidTuning("downtime_target_seconds", "must not be negative")
	}
	if t := c.BulkCopyTuning; t != nil {
		if err := validateWorkerTuning("bulk_copy_tuning", t.WorkerTuning); err != nil {
			return err
		}
		if t.NumPartitions < 0 || t.MaxConnections < 0 || t.FetchSize < 0 || t.BatchSizeForSpannerMutations < 0 {
			return invalidTuning("bulk_copy_tuning", "counts and batch size must not be negative")
		}
	}
	if t := c.ValidationTuning; t != nil {
		if err := validateWorkerTuning("validation_tuning", t.WorkerTuning); err != nil {
			return err
		}
	}
	if t := c.LiveReplicationTuning; t != nil {
		if err := validateWorkerTuning("live_replication_tuning", t.WorkerTuning); err != nil {
			return err
		}
		if t.FileReadConcurrency < 0 {
			return invalidTuning("live_replication_tuning.file_read_concurrency", "must not be negative")
		}
		if t.MaxConcurrentCDCTasks < 0 || t.MaxConcurrentCDCTasks > 50 {
			return invalidTuning("live_replication_tuning.max_concurrent_cdc_tasks", fmt.Sprintf("(%d) must be between 0 and 50", t.MaxConcurrentCDCTasks))
		}
		if t.FileRotationMB < 0 || t.FileRotationMB > 100 {
			return invalidTuning("live_replication_tuning.file_rotation_mb", fmt.Sprintf("(%d) must be between 0 and 100", t.FileRotationMB))
		}
		if iv := strings.TrimSpace(t.FileRotationInterval); iv != "" {
			if _, err := parseFileRotationInterval(iv); err != nil {
				return invalidTuning("live_replication_tuning.file_rotation_interval", err.Error())
			}
		}
	}
	if t := c.ReverseTuning; t != nil {
		if err := validateWorkerTuning("reverse_tuning", t.WorkerTuning); err != nil {
			return err
		}
		if t.MaxShardConnections < 0 {
			return invalidTuning("reverse_tuning.max_shard_connections", "must not be negative")
		}
	}
	stageBlocks := []struct {
		stage StageType
		block string
	}{
		{StageBulkCopy, "bulk_copy_tuning"},
		{StageValidation, "validation_tuning"},
		{StageLiveReplication, "live_replication_tuning"},
		{StageReverseReplication, "reverse_tuning"},
	}
	for _, sb := range stageBlocks {
		sizing := c.EffectiveStageSizing(sb.stage)
		if sizing.MaxWorkers > 0 && sizing.MaxWorkers < sizing.NumWorkers {
			return invalidTuning(
				sb.block+".max_workers",
				fmt.Sprintf("effective max_workers (%d) must be >= effective num_workers (%d)", sizing.MaxWorkers, sizing.NumWorkers),
			)
		}
	}
	if c.LagThresholdSeconds < 0 {
		return invalidTuning("lag_threshold_seconds", "must not be negative")
	}
	if minLag := c.MinLagThresholdSeconds(); c.LagThresholdSeconds > 0 && c.LagThresholdSeconds < minLag {
		return invalidTuning("lag_threshold_seconds", fmt.Sprintf("(%d) must be >= %d for file rotation interval %s", c.LagThresholdSeconds, minLag, c.FileRotationInterval()))
	}
	return nil
}

// ActiveSourceTargetKey returns a canonical SHA-256 hex key identifying the unique sorted source primaries
// and target database. Callers must resolve TargetConfig.ProjectID (defaulting from Environment.ProjectID) first.
func ActiveSourceTargetKey(src SourceConfig, tgt TargetConfig) string {
	shardParts := make([]string, 0, len(src.Shards))
	for _, sh := range src.Shards {
		shardParts = append(shardParts, normalizedShardPrimary(sh))
	}
	slices.Sort(shardParts)
	shardParts = slices.Compact(shardParts)
	raw := fmt.Sprintf(
		"%s->%s/%s/%s",
		strings.Join(shardParts, ","),
		strings.ToLower(strings.TrimSpace(tgt.ProjectID)),
		strings.ToLower(strings.TrimSpace(tgt.InstanceID)),
		strings.ToLower(strings.TrimSpace(tgt.DatabaseID)),
	)
	sum := sha256.Sum256([]byte(raw))
	return hex.EncodeToString(sum[:])
}

// ComputeRequestHash returns a deterministic SHA-256 hex digest over opType and the JSON encoding of req.
func ComputeRequestHash(opType string, req any) (string, error) {
	b, err := json.Marshal(req)
	if err != nil {
		return "", fmt.Errorf("marshal request for hash: %w", err)
	}
	h := sha256.New()
	h.Write([]byte(opType))
	h.Write([]byte{'|'})
	h.Write(b)
	return hex.EncodeToString(h.Sum(nil)), nil
}
