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

import "time"

// StageType identifies one of the five data migration stages.
type StageType string

// Supported migration stages.
const (
	StageChangeCapture      StageType = "change_capture"
	StageBulkCopy           StageType = "bulk_copy"
	StageValidation         StageType = "validation"
	StageLiveReplication    StageType = "live_replication"
	StageReverseReplication StageType = "reverse_replication"
)

// StageState is the independent execution state of one stage.
type StageState string

// Supported stage execution states.
const (
	StageStateNotStarted StageState = "not_started"
	StageStateRunning    StageState = "running"
	StageStateSucceeded  StageState = "succeeded"
	StageStateFailed     StageState = "failed"
	StageStateStopped    StageState = "stopped"
)

// StageRecords persists provisioned resource handles and in-flight operation state in StagesJson.
type StageRecords struct {
	ChangeCapture      ChangeCaptureStage      `json:"change_capture"`
	BulkCopy           BulkCopyStage           `json:"bulk_copy"`
	Validation         ValidationStage         `json:"validation"`
	LiveReplication    LiveReplicationStage    `json:"live_replication"`
	ReverseReplication ReverseReplicationStage `json:"reverse_replication"`
	ActiveOpState      ActiveOpState           `json:"active_op_state,omitzero"`
}

// ChangeCaptureStage records Datastream, GCS, Pub/Sub, and dashboard resources for capture.
type ChangeCaptureStage struct {
	DeploymentName        string            `json:"deployment_name,omitempty"`
	PlumbingSubmittedAt   time.Time         `json:"plumbing_submitted_at,omitzero"`
	StreamID              string            `json:"stream_id,omitempty"`
	SourceProfileID       string            `json:"source_profile_id,omitempty"`
	StreamIDs             []string          `json:"stream_ids,omitempty"`
	ShardStreamIDs        map[string]string `json:"shard_stream_ids,omitempty"`
	SourceProfileIDs      []string          `json:"source_profile_ids,omitempty"`
	ShardingConfigGCSURI  string            `json:"sharding_config_gcs_uri,omitempty"`
	DestProfileID         string            `json:"dest_profile_id,omitempty"`
	GCSRootPath           string            `json:"gcs_root_path,omitempty"`
	PubSubTopic           string            `json:"pubsub_topic,omitempty"`
	PubSubSubscription    string            `json:"pubsub_subscription,omitempty"`
	TopicRetentionEnabled bool              `json:"topic_retention_enabled,omitempty"`
	SubscriptionCreatedAt time.Time         `json:"subscription_created_at,omitzero"`
	StartedAt             time.Time         `json:"started_at,omitzero"`
	DashboardName         string            `json:"dashboard_name,omitempty"`
}

// BulkCopyStage records Dataflow bulk copy job handles and GCS paths.
type BulkCopyStage struct {
	JobID               string   `json:"job_id,omitempty"`
	RetryJobIDs         []string `json:"retry_job_ids,omitempty"`
	ShardConfigGCSURI   string   `json:"shard_config_gcs_uri,omitempty"`
	OutputDirectory     string   `json:"output_directory,omitempty"`
	AvroOutputDirectory string   `json:"avro_output_directory,omitempty"`
	DLQDirectory        string   `json:"dlq_directory,omitempty"`
}

// ValidationStage records validation job handles and BigQuery report targets.
type ValidationStage struct {
	JobID             string   `json:"job_id,omitempty"`
	RunID             string   `json:"run_id,omitempty"`
	BigQueryDatasetID string   `json:"bigquery_dataset_id,omitempty"`
	ValidatedTables   []string `json:"validated_tables,omitempty"`
}

// LiveReplicationStage records streaming forward-replication job handles and DLQ locations.
type LiveReplicationStage struct {
	JobID                 string   `json:"job_id,omitempty"`
	JobIDs                []string `json:"job_ids,omitempty"`
	RetryJobIDs           []string `json:"retry_job_ids,omitempty"`
	DLQDirectory          string   `json:"dlq_directory,omitempty"`
	DLQPubSubSubscription string   `json:"dlq_pubsub_subscription,omitempty"`
	DashboardName         string   `json:"dashboard_name,omitempty"`
	IngestionMode         string   `json:"ingestion_mode,omitempty"`
	ShadowTablePrefix     string   `json:"shadow_table_prefix,omitempty"`
}

// ReverseReplicationStage records reverse-replication job handles and Spanner metadata tables.
type ReverseReplicationStage struct {
	JobID                 string   `json:"job_id,omitempty"`
	JobIDs                []string `json:"job_ids,omitempty"`
	RetryJobIDs           []string `json:"retry_job_ids,omitempty"`
	ShardConfigGCSURI     string   `json:"shard_config_gcs_uri,omitempty"`
	StartTimestamp        string   `json:"start_timestamp,omitempty"`
	DLQDirectory          string   `json:"dlq_directory,omitempty"`
	DLQPubSubSubscription string   `json:"dlq_pubsub_subscription,omitempty"`
	ShadowTablePrefix     string   `json:"shadow_table_prefix,omitempty"`
	PreLaunchMetaTables   []string `json:"pre_launch_meta_tables,omitempty"`
	OwnedMetadataTables   []string `json:"owned_metadata_tables,omitempty"`
}
