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
	"encoding/json"
	"testing"
	"time"

	"github.com/google/go-cmp/cmp"
)

func TestShardEffectiveEndpoints(t *testing.T) {
	t.Parallel()

	t.Run("DefaultsToPrimary", func(t *testing.T) {
		t.Parallel()
		s := Shard{Host: " 10.0.0.1 "}
		if got := s.EffectivePort(); got != 3306 {
			t.Errorf("EffectivePort() = %d, want 3306", got)
		}
		if got := s.EffectiveBulkHost(); got != "10.0.0.1" {
			t.Errorf("EffectiveBulkHost() = %q, want 10.0.0.1", got)
		}
		if got := s.EffectiveBulkPort(); got != 3306 {
			t.Errorf("EffectiveBulkPort() = %d, want 3306", got)
		}
		if got := s.EffectiveDatastreamHost(); got != "10.0.0.1" {
			t.Errorf("EffectiveDatastreamHost() = %q, want 10.0.0.1", got)
		}
		if got := s.EffectiveDatastreamPort(); got != 3306 {
			t.Errorf("EffectiveDatastreamPort() = %d, want 3306", got)
		}
	})

	t.Run("ReplicaFallbackAndExplicitOverrides", func(t *testing.T) {
		t.Parallel()
		s := Shard{
			Host:                  "10.0.0.1",
			Port:                  3307,
			BulkHost:              "10.0.0.2",
			BulkPort:              3308,
			DatastreamFromReplica: true,
		}
		if got := s.EffectivePort(); got != 3307 {
			t.Errorf("EffectivePort() = %d, want 3307", got)
		}
		if got := s.EffectiveBulkHost(); got != "10.0.0.2" {
			t.Errorf("EffectiveBulkHost() = %q, want 10.0.0.2", got)
		}
		if got := s.EffectiveBulkPort(); got != 3308 {
			t.Errorf("EffectiveBulkPort() = %d, want 3308", got)
		}
		if got := s.EffectiveDatastreamHost(); got != "10.0.0.2" {
			t.Errorf("EffectiveDatastreamHost() = %q, want 10.0.0.2", got)
		}
		if got := s.EffectiveDatastreamPort(); got != 3308 {
			t.Errorf("EffectiveDatastreamPort() = %d, want 3308", got)
		}

		s.DatastreamHost = "10.0.0.3"
		s.DatastreamPort = 3309
		if got := s.EffectiveDatastreamHost(); got != "10.0.0.3" {
			t.Errorf("EffectiveDatastreamHost(explicit) = %q, want 10.0.0.3", got)
		}
		if got := s.EffectiveDatastreamPort(); got != 3309 {
			t.Errorf("EffectiveDatastreamPort(explicit) = %d, want 3309", got)
		}
	})

	t.Run("DatastreamHostWithoutReplicaFlag", func(t *testing.T) {
		t.Parallel()
		s := Shard{Host: "10.0.0.1", Port: 3307, DatastreamHost: "10.0.0.9"}
		if got := s.EffectiveDatastreamHost(); got != "10.0.0.9" {
			t.Errorf("EffectiveDatastreamHost() = %q, want 10.0.0.9", got)
		}
		if got := s.EffectiveDatastreamPort(); got != 3307 {
			t.Errorf("EffectiveDatastreamPort() = %d, want 3307", got)
		}
	})

	t.Run("ReplicaFlagWithEmptyBulkHostFallsBackToPrimary", func(t *testing.T) {
		t.Parallel()
		s := Shard{Host: "10.0.0.1", Port: 3307, DatastreamFromReplica: true}
		if got := s.EffectiveDatastreamHost(); got != "10.0.0.1" {
			t.Errorf("EffectiveDatastreamHost() = %q, want 10.0.0.1", got)
		}
		if got := s.EffectiveDatastreamPort(); got != 3307 {
			t.Errorf("EffectiveDatastreamPort() = %d, want 3307", got)
		}
	})
}

func TestTargetEffectiveMetadataInstanceID(t *testing.T) {
	t.Parallel()

	tgt := TargetConfig{InstanceID: " prod "}
	if got := tgt.EffectiveMetadataInstanceID(); got != "prod" {
		t.Errorf("EffectiveMetadataInstanceID() = %q, want prod", got)
	}
	tgt.MetadataInstanceID = " meta-inst "
	if got := tgt.EffectiveMetadataInstanceID(); got != "meta-inst" {
		t.Errorf("EffectiveMetadataInstanceID(explicit) = %q, want meta-inst", got)
	}
}

func TestEffectiveStageSizing(t *testing.T) {
	t.Parallel()

	cfg := ExecutionConfig{
		WorkerMachineType: " n2-standard-4 ",
		NumWorkers:        2,
		MaxWorkers:        8,
		BulkCopyTuning: &BulkCopyTuning{
			WorkerTuning: WorkerTuning{WorkerMachineType: "n2-highmem-8", NumWorkers: 6, MaxWorkers: 12, DiskSizeGB: 100, SpannerPriority: "low"},
		},
		ValidationTuning: &ValidationTuning{
			WorkerTuning: WorkerTuning{NumWorkers: 4, DiskSizeGB: 50, SpannerPriority: "medium"},
		},
		LiveReplicationTuning: &LiveReplicationTuning{
			WorkerTuning: WorkerTuning{MaxWorkers: 16, SpannerPriority: "HIGH"},
		},
		ReverseTuning: &ReverseTuning{
			WorkerTuning: WorkerTuning{NumWorkers: 4, MaxWorkers: 6},
		},
	}

	tests := []struct {
		name  string
		cfg   ExecutionConfig
		stage StageType
		want  StageSizing
	}{
		{
			name:  "BulkOverridesAllFields",
			cfg:   cfg,
			stage: StageBulkCopy,
			want:  StageSizing{MachineType: "n2-highmem-8", NumWorkers: 6, MaxWorkers: 12, DiskSizeGB: 100, SpannerPriority: "LOW"},
		},
		{
			name:  "ValidationOverridesWorkersAndPriority",
			cfg:   cfg,
			stage: StageValidation,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 4, MaxWorkers: 8, DiskSizeGB: 50, SpannerPriority: "MEDIUM"},
		},
		{
			name:  "LiveOverridesMaxAndPriority",
			cfg:   cfg,
			stage: StageLiveReplication,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 2, MaxWorkers: 16, SpannerPriority: "HIGH"},
		},
		{
			name:  "ReverseOverridesWorkers",
			cfg:   cfg,
			stage: StageReverseReplication,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 4, MaxWorkers: 6},
		},
		{
			name:  "NonDataflowStageReturnsTopLevel",
			cfg:   cfg,
			stage: StageChangeCapture,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 2, MaxWorkers: 8},
		},
		{
			name:  "UnsetMaxDefaultsToNum",
			cfg:   ExecutionConfig{WorkerMachineType: "n2-standard-4", BulkCopyTuning: &BulkCopyTuning{WorkerTuning: WorkerTuning{NumWorkers: 6}}},
			stage: StageBulkCopy,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 6, MaxWorkers: 6},
		},
		{
			name: "ExplicitStageCapPreservedWhenBelowInheritedNum",
			cfg: ExecutionConfig{
				WorkerMachineType: "n2-standard-4",
				NumWorkers:        8,
				MaxWorkers:        10,
				BulkCopyTuning:    &BulkCopyTuning{WorkerTuning: WorkerTuning{MaxWorkers: 4}},
			},
			stage: StageBulkCopy,
			want:  StageSizing{MachineType: "n2-standard-4", NumWorkers: 8, MaxWorkers: 4},
		},
		{
			name:  "ZeroConfigDefaultsToSingleWorker",
			cfg:   ExecutionConfig{},
			stage: StageBulkCopy,
			want:  StageSizing{NumWorkers: 1, MaxWorkers: 1},
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if diff := cmp.Diff(tc.want, tc.cfg.EffectiveStageSizing(tc.stage)); diff != "" {
				t.Errorf("EffectiveStageSizing(%q) mismatch (-want +got):\n%s", tc.stage, diff)
			}
		})
	}
}

func TestFileRotationInterval(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want time.Duration
	}{
		{"Unset", "", DefaultFileRotationInterval},
		{"Minimum15s", "15s", 15 * time.Second},
		{"Valid30s", "30s", 30 * time.Second},
		{"Trimmed30s", " 30s ", 30 * time.Second},
		{"Maximum60s", "60s", 60 * time.Second},
		{"ZeroFallsBack", "0s", DefaultFileRotationInterval},
		{"BelowFloorFallsBack", "10s", DefaultFileRotationInterval},
		{"AboveCeilingFallsBack", "61s", DefaultFileRotationInterval},
		{"MinutesUnitFallsBack", "1m", DefaultFileRotationInterval},
		{"OverflowFallsBack", "9223372036854775807s", DefaultFileRotationInterval},
		{"MalformedFallsBack", "bad", DefaultFileRotationInterval},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			cfg := ExecutionConfig{
				LiveReplicationTuning: &LiveReplicationTuning{FileRotationInterval: tc.raw},
			}
			if got := cfg.FileRotationInterval(); got != tc.want {
				t.Errorf("FileRotationInterval(%q) = %v, want %v", tc.raw, got, tc.want)
			}
		})
	}

	if got := (ExecutionConfig{}).FileRotationInterval(); got != DefaultFileRotationInterval {
		t.Errorf("FileRotationInterval(nil tuning) = %v, want %v", got, DefaultFileRotationInterval)
	}
}

func TestMinLagThresholdSeconds(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		rotation string
		want     int64
	}{
		{"Default15s", "", 60},
		{"Rotation30s", "30s", 75},
		{"Rotation60s", "60s", 105},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var cfg ExecutionConfig
			if tc.rotation != "" {
				cfg.LiveReplicationTuning = &LiveReplicationTuning{FileRotationInterval: tc.rotation}
			}
			if got := cfg.MinLagThresholdSeconds(); got != tc.want {
				t.Errorf("MinLagThresholdSeconds(%q) = %d, want %d", tc.rotation, got, tc.want)
			}
		})
	}
}

func TestExecutionConfigJSONRoundTrip(t *testing.T) {
	t.Parallel()

	insertOnly := true
	shuffle := false
	in := ExecutionConfig{
		WorkerMachineType:   "n2-standard-4",
		NumWorkers:          2,
		MaxWorkers:          8,
		LagThresholdSeconds: 90,
		BulkCopyTuning: &BulkCopyTuning{
			WorkerTuning:   WorkerTuning{WorkerMachineType: "n2-highmem-8", NumWorkers: 4, MaxWorkers: 12, DiskSizeGB: 50, SpannerPriority: "HIGH"},
			NumPartitions:  16,
			InsertOnlyMode: &insertOnly,
		},
		ValidationTuning: &ValidationTuning{
			WorkerTuning:         WorkerTuning{NumWorkers: 2},
			EnableShuffleService: &shuffle,
		},
	}

	raw, err := json.Marshal(in)
	if err != nil {
		t.Fatalf("json.Marshal(ExecutionConfig): %v", err)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatalf("json.Unmarshal into map: %v", err)
	}
	bulkMap, ok := m["bulk_copy_tuning"].(map[string]any)
	if !ok {
		t.Fatalf("bulk_copy_tuning missing or wrong type: %T", m["bulk_copy_tuning"])
	}
	if bulkMap["num_workers"] != float64(4) || bulkMap["worker_machine_type"] != "n2-highmem-8" {
		t.Errorf("embedded WorkerTuning not flattened in JSON: %+v", bulkMap)
	}

	var out ExecutionConfig
	if err := json.Unmarshal(raw, &out); err != nil {
		t.Fatalf("json.Unmarshal(ExecutionConfig): %v", err)
	}
	if diff := cmp.Diff(in, out); diff != "" {
		t.Errorf("ExecutionConfig round-trip mismatch (-want +got):\n%s", diff)
	}
}
