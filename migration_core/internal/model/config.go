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
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// DefaultFileRotationInterval is the default Datastream GCS file rotation interval.
const DefaultFileRotationInterval = 15 * time.Second

const defaultMySQLPort = 3306

var fileRotationIntervalRegex = regexp.MustCompile(`^([0-9]+)s$`)

// SourceConfig describes the source database topology and sharding metadata.
type SourceConfig struct {
	Dialect           string   `json:"dialect"`
	InScopeTables     []string `json:"in_scope_tables,omitempty"`
	Shards            []Shard  `json:"shards"`
	SessionFileGCSURI string   `json:"session_file_gcs_uri,omitempty"`
}

// Shard describes connection endpoints and Secret Manager credentials for one source shard.
type Shard struct {
	LogicalShardID        string `json:"logical_shard_id"`
	Host                  string `json:"host"`
	DatastreamHost        string `json:"datastream_host,omitempty"`
	Port                  int    `json:"port"`
	BulkHost              string `json:"bulk_host,omitempty"`
	BulkPort              int    `json:"bulk_port,omitempty"`
	DatastreamPort        int    `json:"datastream_port,omitempty"`
	DatastreamFromReplica bool   `json:"datastream_from_replica,omitempty"`
	User                  string `json:"user"`
	SecretManagerURI      string `json:"secret_manager_uri"`
	DBName                string `json:"db_name"`
	ConnectionProperties  string `json:"connection_properties,omitempty"`
}

// EffectivePort returns Port if positive, defaulting to the MySQL default (3306).
func (s Shard) EffectivePort() int {
	if s.Port > 0 {
		return s.Port
	}
	return defaultMySQLPort
}

// EffectiveBulkHost returns BulkHost if set, falling back to Host.
func (s Shard) EffectiveBulkHost() string {
	if h := strings.TrimSpace(s.BulkHost); h != "" {
		return h
	}
	return strings.TrimSpace(s.Host)
}

// EffectiveBulkPort returns BulkPort if positive, falling back to EffectivePort.
func (s Shard) EffectiveBulkPort() int {
	if s.BulkPort > 0 {
		return s.BulkPort
	}
	return s.EffectivePort()
}

// EffectiveDatastreamHost resolves the host Datastream connects to for change capture
// using precedence: DatastreamHost > EffectiveBulkHost (when DatastreamFromReplica) > Host.
// Host and port resolve independently.
func (s Shard) EffectiveDatastreamHost() string {
	if h := strings.TrimSpace(s.DatastreamHost); h != "" {
		return h
	}
	if s.DatastreamFromReplica {
		return s.EffectiveBulkHost()
	}
	return strings.TrimSpace(s.Host)
}

// EffectiveDatastreamPort resolves the port Datastream connects to for change capture
// using precedence: DatastreamPort > EffectiveBulkPort (when DatastreamFromReplica) > EffectivePort.
// Host and port resolve independently.
func (s Shard) EffectiveDatastreamPort() int {
	if s.DatastreamPort > 0 {
		return s.DatastreamPort
	}
	if s.DatastreamFromReplica {
		return s.EffectiveBulkPort()
	}
	return s.EffectivePort()
}

// TargetConfig identifies the target Spanner serving database and separate metadata database.
type TargetConfig struct {
	ProjectID          string `json:"project_id"`
	InstanceID         string `json:"instance_id"`
	DatabaseID         string `json:"database_id"`
	MetadataInstanceID string `json:"metadata_instance_id,omitempty"`
	MetadataDatabaseID string `json:"metadata_database_id,omitempty"`
	ChangeStreamName   string `json:"change_stream_name,omitempty"`
}

// EffectiveMetadataInstanceID returns MetadataInstanceID if set, else InstanceID.
func (t TargetConfig) EffectiveMetadataInstanceID() string {
	if s := strings.TrimSpace(t.MetadataInstanceID); s != "" {
		return s
	}
	return strings.TrimSpace(t.InstanceID)
}

// Environment describes the customer GCP project, networking, service accounts, and artifact locations.
type Environment struct {
	ProjectID                   string `json:"project_id"`
	Region                      string `json:"region"`
	Network                     string `json:"network"`
	Subnetwork                  string `json:"subnetwork"`
	DatastreamPrivateConnection string `json:"datastream_private_connection,omitempty"`
	WorkerServiceAccount        string `json:"worker_service_account"`
	InfraManagerServiceAccount  string `json:"infra_manager_service_account,omitempty"`
	ArtifactBucket              string `json:"artifact_bucket"`
	BigQueryValidationDataset   string `json:"bigquery_validation_dataset"`
}

// ExecutionConfig holds job sizing, operational thresholds, and per-stage tuning overrides.
type ExecutionConfig struct {
	WorkerMachineType     string                 `json:"worker_machine_type"`
	NumWorkers            int32                  `json:"num_workers"`
	MaxWorkers            int32                  `json:"max_workers"`
	SkipValidation        bool                   `json:"skip_validation"`
	WaivedTables          []string               `json:"waived_tables,omitempty"`
	LagThresholdSeconds   int64                  `json:"lag_threshold_seconds"`
	DowntimeTargetSeconds int64                  `json:"downtime_target_seconds"`
	BulkCopyTuning        *BulkCopyTuning        `json:"bulk_copy_tuning,omitempty"`
	ValidationTuning      *ValidationTuning      `json:"validation_tuning,omitempty"`
	LiveReplicationTuning *LiveReplicationTuning `json:"live_replication_tuning,omitempty"`
	ReverseTuning         *ReverseTuning         `json:"reverse_tuning,omitempty"`
}

// WorkerTuning holds Dataflow worker sizing overrides shared across stage tuning blocks.
type WorkerTuning struct {
	WorkerMachineType string `json:"worker_machine_type,omitempty"`
	NumWorkers        int32  `json:"num_workers,omitempty"`
	MaxWorkers        int32  `json:"max_workers,omitempty"`
	DiskSizeGB        int32  `json:"disk_size_gb,omitempty"`
	// SpannerPriority is LOW, MEDIUM, or HIGH (empty uses template default).
	SpannerPriority string `json:"spanner_priority,omitempty"`
}

// BulkCopyTuning configures bulk copy Dataflow job parameters.
type BulkCopyTuning struct {
	WorkerTuning
	NumPartitions                int32 `json:"num_partitions,omitempty"`
	MaxConnections               int32 `json:"max_connections,omitempty"`
	FetchSize                    int32 `json:"fetch_size,omitempty"`
	BatchSizeForSpannerMutations int64 `json:"batch_size_for_spanner_mutations,omitempty"`
	// InsertOnlyMode overrides template insert-only mode; nil uses the template default.
	InsertOnlyMode *bool `json:"insert_only_mode,omitempty"`
}

// ValidationTuning configures validation Dataflow job parameters.
type ValidationTuning struct {
	WorkerTuning
	// EnableShuffleService overrides Dataflow Shuffle Service; nil uses the template default.
	EnableShuffleService *bool `json:"enable_shuffle_service,omitempty"`
}

// LiveReplicationTuning configures Datastream file rotation and streaming apply parameters.
type LiveReplicationTuning struct {
	WorkerTuning
	FileReadConcurrency   int32 `json:"file_read_concurrency,omitempty"`
	MaxConcurrentCDCTasks int32 `json:"max_concurrent_cdc_tasks,omitempty"`
	FileRotationMB        int32 `json:"file_rotation_mb,omitempty"`
	// FileRotationInterval is a whole-second duration between "15s" and "60s" (default "15s").
	FileRotationInterval string `json:"file_rotation_interval,omitempty"`
}

// ReverseTuning configures reverse replication Dataflow job parameters.
type ReverseTuning struct {
	WorkerTuning
	MaxShardConnections int64 `json:"max_shard_connections,omitempty"`
}

// StageSizing is the resolved Dataflow worker sizing for one migration stage.
type StageSizing struct {
	MachineType     string
	NumWorkers      int32
	MaxWorkers      int32
	DiskSizeGB      int32
	SpannerPriority string
}

// EffectiveStageSizing resolves a stage's worker sizing by applying stage tuning overrides
// over top-level defaults. Unknown or non-Dataflow stages (such as StageChangeCapture) return
// top-level defaults. MaxWorkers defaults to NumWorkers only when unset at both levels;
// explicit caps are preserved and cross-level max < num conflicts are rejected by ValidateExecutionConfig.
func (c ExecutionConfig) EffectiveStageSizing(stage StageType) StageSizing {
	var wt WorkerTuning
	switch stage {
	case StageBulkCopy:
		if c.BulkCopyTuning != nil {
			wt = c.BulkCopyTuning.WorkerTuning
		}
	case StageValidation:
		if c.ValidationTuning != nil {
			wt = c.ValidationTuning.WorkerTuning
		}
	case StageLiveReplication:
		if c.LiveReplicationTuning != nil {
			wt = c.LiveReplicationTuning.WorkerTuning
		}
	case StageReverseReplication:
		if c.ReverseTuning != nil {
			wt = c.ReverseTuning.WorkerTuning
		}
	}
	out := StageSizing{
		MachineType:     strings.TrimSpace(wt.WorkerMachineType),
		NumWorkers:      wt.NumWorkers,
		MaxWorkers:      wt.MaxWorkers,
		DiskSizeGB:      wt.DiskSizeGB,
		SpannerPriority: strings.ToUpper(strings.TrimSpace(wt.SpannerPriority)),
	}
	if out.MachineType == "" {
		out.MachineType = strings.TrimSpace(c.WorkerMachineType)
	}
	if out.NumWorkers <= 0 {
		out.NumWorkers = c.NumWorkers
	}
	if out.NumWorkers <= 0 {
		out.NumWorkers = 1
	}
	if out.MaxWorkers <= 0 {
		out.MaxWorkers = c.MaxWorkers
	}
	if out.MaxWorkers <= 0 {
		out.MaxWorkers = out.NumWorkers
	}
	return out
}

func parseFileRotationInterval(raw string) (time.Duration, error) {
	iv := strings.TrimSpace(raw)
	mm := fileRotationIntervalRegex.FindStringSubmatch(iv)
	if mm == nil {
		return 0, fmt.Errorf("%q must be a whole-second duration between 15s and 60s", iv)
	}
	secs, err := strconv.Atoi(mm[1])
	if err != nil || secs < 15 || secs > 60 {
		return 0, fmt.Errorf("%q must be between 15s and 60s", iv)
	}
	return time.Duration(secs) * time.Second, nil
}

// FileRotationInterval returns the configured Datastream file rotation interval ("15s"-"60s"),
// falling back to DefaultFileRotationInterval (15s) when unset or invalid.
func (c ExecutionConfig) FileRotationInterval() time.Duration {
	if c.LiveReplicationTuning != nil {
		if d, err := parseFileRotationInterval(c.LiveReplicationTuning.FileRotationInterval); err == nil {
			return d
		}
	}
	return DefaultFileRotationInterval
}

// MinLagThresholdSeconds returns the minimum valid lag threshold given the file rotation interval.
// Live replication watermarks have a steady-state floor of ~46-50s at a 15s rotation interval,
// so thresholds below max(rotation+45s, 60s) would block start_reverse.
func (c ExecutionConfig) MinLagThresholdSeconds() int64 {
	return max(int64(c.FileRotationInterval()/time.Second)+45, 60)
}
