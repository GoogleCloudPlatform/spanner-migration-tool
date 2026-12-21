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
	"errors"
	"strings"
	"testing"

	"github.com/google/go-cmp/cmp"
)

func appErrCode(err error) string {
	if err == nil {
		return ""
	}
	var appErr *AppError
	if errors.As(err, &appErr) {
		return appErr.Code
	}
	return "<non-app-error>"
}

func TestDecodeStrictJSONAndPasswordRejection(t *testing.T) {
	t.Parallel()

	type sample struct {
		Name             string `json:"name"`
		SecretManagerURI string `json:"secret_manager_uri"`
	}

	tests := []struct {
		name     string
		raw      string
		want     sample
		wantCode string
	}{
		{
			name: "ValidPayloadWithSecretURI",
			raw:  `{"name":"orders","secret_manager_uri":"projects/p/secrets/s/versions/1"}`,
			want: sample{Name: "orders", SecretManagerURI: "projects/p/secrets/s/versions/1"},
		},
		{
			name:     "TopLevelPassword",
			raw:      `{"name":"orders","password":"secret"}`,
			wantCode: "PLAINTEXT_PASSWORD_FORBIDDEN",
		},
		{
			name:     "NestedPasswd",
			raw:      `{"nested":{"PASSWD":"secret"}}`,
			wantCode: "PLAINTEXT_PASSWORD_FORBIDDEN",
		},
		{
			name:     "ArraySuffixPassword",
			raw:      `{"shards":[{"mysql_password":"secret"}]}`,
			wantCode: "PLAINTEXT_PASSWORD_FORBIDDEN",
		},
		{
			name:     "CustomSuffixPassword",
			raw:      `{"source_password":"secret"}`,
			wantCode: "PLAINTEXT_PASSWORD_FORBIDDEN",
		},
		{
			name:     "DuplicateTopLevelName",
			raw:      `{"name":"orders","name":"other"}`,
			wantCode: "INVALID_JSON",
		},
		{
			name:     "DuplicatePasswordKey",
			raw:      `{"password":"secret","password":"other"}`,
			wantCode: "INVALID_JSON",
		},
		{
			name:     "NestedDuplicateKey",
			raw:      `{"nested":{"a":1,"a":2}}`,
			wantCode: "INVALID_JSON",
		},
		{
			name:     "UnknownField",
			raw:      `{"name":"orders","extra":true}`,
			wantCode: "INVALID_JSON",
		},
		{
			name:     "TrailingJSON",
			raw:      `{"name":"orders"}{"name":"two"}`,
			wantCode: "INVALID_JSON",
		},
		{
			name:     "MalformedJSON",
			raw:      `{"name":`,
			wantCode: "INVALID_JSON",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			var got sample
			err := DecodeStrictJSON([]byte(tc.raw), &got)
			if gotCode := appErrCode(err); gotCode != tc.wantCode {
				t.Fatalf("DecodeStrictJSON() code = %q (err=%v), want %q", gotCode, err, tc.wantCode)
			}
			if tc.wantCode == "" {
				if diff := cmp.Diff(tc.want, got); diff != "" {
					t.Errorf("decoded mismatch (-want +got):\n%s", diff)
				}
			}
		})
	}
}

func TestValidateMigrationID(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		id       string
		wantCode string
	}{
		{"ValidSingleChar", "a", ""},
		{"ValidMaxLen", "a" + strings.Repeat("0", 44), ""},
		{"ValidHyphenated", "orders-prod-2026", ""},
		{"Empty", "", "MISSING_MIGRATION_ID"},
		{"Whitespace", "   ", "MISSING_MIGRATION_ID"},
		{"TooLong", "a" + strings.Repeat("0", 45), "INVALID_MIGRATION_ID"},
		{"StartsWithDigit", "1orders", "INVALID_MIGRATION_ID"},
		{"Uppercase", "Orders", "INVALID_MIGRATION_ID"},
		{"Underscore", "orders_prod", "INVALID_MIGRATION_ID"},
		{"LeadingSpace", " orders", "INVALID_MIGRATION_ID"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateMigrationID(tc.id)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateMigrationID(%q) code = %q (err=%v), want %q", tc.id, got, err, tc.wantCode)
			}
		})
	}
}

func TestValidateJourneyAndMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		journey  JourneyType
		mode     MigrationMode
		wantCode string
	}{
		{"EmptyDefaults", "", "", ""},
		{"OfflineTest", JourneyOffline, ModeTest, ""},
		{"LiveOnlyProd", JourneyLiveOnly, ModeProduction, ""},
		{"BadJourney", JourneyType("warp"), ModeProduction, "INVALID_JOURNEY"},
		{"BadMode", JourneyOnlineWithFallback, MigrationMode("staging"), "INVALID_MODE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateJourneyAndMode(tc.journey, tc.mode)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateJourneyAndMode(%q, %q) code = %q (err=%v), want %q", tc.journey, tc.mode, got, err, tc.wantCode)
			}
		})
	}
}

func TestSecretManagerURI(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		uri      string
		wantNorm string
		wantCode string
	}{
		{"WithoutVersion", "projects/p/secrets/s", "projects/p/secrets/s/versions/latest", ""},
		{"ProjectNamedVersions", "projects/versions/secrets/s", "projects/versions/secrets/s/versions/latest", ""},
		{"WithVersion", "projects/p/secrets/s/versions/3", "projects/p/secrets/s/versions/3", ""},
		{"Empty", "", "", "INVALID_SECRET_URI"},
		{"PlaintextSecret", "hunter2", "hunter2", "INVALID_SECRET_URI"},
		{"MissingSecretName", "projects/p/secrets/", "", "INVALID_SECRET_URI"},
		{"TrailingSlashVersion", "projects/p/secrets/s/versions/", "", "INVALID_SECRET_URI"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateSecretManagerURI(tc.uri)
			if got := appErrCode(err); got != tc.wantCode {
				t.Fatalf("ValidateSecretManagerURI(%q) code = %q (err=%v), want %q", tc.uri, got, err, tc.wantCode)
			}
			if tc.wantCode == "" {
				if got := NormalizeSecretVersionURI(tc.uri); got != tc.wantNorm {
					t.Errorf("NormalizeSecretVersionURI(%q) = %q, want %q", tc.uri, got, tc.wantNorm)
				}
			}
		})
	}

	// Ensure rejected plaintext input is never echoed in the serialized error envelope.
	err := ValidateSecretManagerURI("super-secret-plaintext")
	var appErr *AppError
	if !errors.As(err, &appErr) {
		t.Fatalf("expected *AppError, got %T", err)
	}
	raw, marshalErr := json.Marshal(appErr)
	if marshalErr != nil {
		t.Fatalf("json.Marshal(AppError): %v", marshalErr)
	}
	if strings.Contains(string(raw), "super-secret-plaintext") {
		t.Errorf("INVALID_SECRET_URI envelope leaked rejected input: %s", raw)
	}
	if got := NormalizeSecretVersionURI("  "); got != "" {
		t.Errorf("NormalizeSecretVersionURI(blank) = %q, want empty", got)
	}
}

func TestValidateWorkerMachineType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		mt       string
		wantCode string
	}{
		{"Standard4", "n2-standard-4", ""},
		{"Highmem16", "n2d-highmem-16", ""},
		{"Highcpu8", "c3-highcpu-8", ""},
		{"Empty", "", "INVALID_MACHINE_TYPE"},
		{"BadFormat", "custom-4-16384", "INVALID_MACHINE_TYPE"},
		{"TwoVCPU", "n2-standard-2", "MACHINE_TYPE_BELOW_4_VCPU_FLOOR"},
		{"OneVCPU", "n1-standard-1", "MACHINE_TYPE_BELOW_4_VCPU_FLOOR"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateWorkerMachineType(tc.mt)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateWorkerMachineType(%q) code = %q (err=%v), want %q", tc.mt, got, err, tc.wantCode)
			}
		})
	}
}

func TestValidateTargetConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		tgt      TargetConfig
		wantCode string
	}{
		{
			name: "ValidSeparateMetadataDB",
			tgt:  TargetConfig{InstanceID: "prod", DatabaseID: "orders", MetadataDatabaseID: "orders-meta"},
		},
		{
			name: "ValidSameDBNameDifferentInstance",
			tgt:  TargetConfig{InstanceID: "prod", DatabaseID: "orders", MetadataInstanceID: "meta-inst", MetadataDatabaseID: "orders"},
		},
		{
			name:     "SameDBOnSameInstance",
			tgt:      TargetConfig{InstanceID: "prod", DatabaseID: "orders", MetadataDatabaseID: "orders"},
			wantCode: "INVALID_TARGET",
		},
		{
			name:     "MissingInstance",
			tgt:      TargetConfig{DatabaseID: "orders"},
			wantCode: "INVALID_TARGET",
		},
		{
			name:     "MissingDatabase",
			tgt:      TargetConfig{InstanceID: "prod"},
			wantCode: "INVALID_TARGET",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateTargetConfig(tc.tgt)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateTargetConfig() code = %q (err=%v), want %q", got, err, tc.wantCode)
			}
		})
	}
}

func validShard(id, host string) Shard {
	return Shard{
		LogicalShardID:   id,
		Host:             host,
		Port:             3306,
		DBName:           "orders",
		User:             "mig",
		SecretManagerURI: "projects/p/secrets/s/versions/1",
	}
}

func TestValidateSourceConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		src      SourceConfig
		wantCode string
	}{
		{
			name: "ValidSingleShard",
			src:  SourceConfig{Dialect: "mysql", Shards: []Shard{validShard("shard1", "10.0.0.5")}},
		},
		{
			name: "ValidMultiShardWithSession",
			src: SourceConfig{
				Dialect:           "mysql",
				Shards:            []Shard{validShard("s1", "10.0.0.5"), validShard("s2", "10.0.0.6")},
				SessionFileGCSURI: "gs://my-bucket/dir/session.json",
			},
		},
		{
			name:     "EmptyShards",
			src:      SourceConfig{Dialect: "mysql"},
			wantCode: "MISSING_SOURCE",
		},
		{
			name:     "InvalidShardID",
			src:      SourceConfig{Shards: []Shard{validShard("bad shard!", "10.0.0.5")}},
			wantCode: "INVALID_LOGICAL_SHARD_ID",
		},
		{
			name:     "DuplicateShardID",
			src:      SourceConfig{Shards: []Shard{validShard("s1", "10.0.0.5"), validShard("s1", "10.0.0.6")}, SessionFileGCSURI: "gs://b/s.json"},
			wantCode: "DUPLICATE_LOGICAL_SHARD_ID",
		},
		{
			name: "DuplicatePhysicalPrimary",
			src: SourceConfig{
				Shards: []Shard{
					validShard("s1", "10.0.0.5"),
					func() Shard {
						s := validShard("s2", "10.0.0.5")
						s.Port = 0
						s.DBName = "ORDERS"
						return s
					}(),
				},
				SessionFileGCSURI: "gs://b/s.json",
			},
			wantCode: "DUPLICATE_SOURCE_ENDPOINT",
		},
		{
			name:     "MissingHost",
			src:      SourceConfig{Shards: []Shard{validShard("s1", "")}},
			wantCode: "INCOMPLETE_SHARD_ENTRY",
		},
		{
			name: "InvalidSecretURI",
			src: SourceConfig{Shards: []Shard{func() Shard {
				s := validShard("s1", "10.0.0.5")
				s.SecretManagerURI = "raw-password"
				return s
			}()}},
			wantCode: "INVALID_SECRET_URI",
		},
		{
			name: "DatastreamFromReplicaRequiresBulkHost",
			src: SourceConfig{Shards: []Shard{func() Shard {
				s := validShard("s1", "10.0.0.5")
				s.DatastreamFromReplica = true
				return s
			}()}},
			wantCode: "MISSING_BULK_HOST",
		},
		{
			name: "PortOutOfRange",
			src: SourceConfig{Shards: []Shard{func() Shard {
				s := validShard("s1", "10.0.0.5")
				s.BulkPort = 70000
				return s
			}()}},
			wantCode: "INVALID_PORT",
		},
		{
			name: "NegativePort",
			src: SourceConfig{Shards: []Shard{func() Shard {
				s := validShard("s1", "10.0.0.5")
				s.DatastreamPort = -1
				return s
			}()}},
			wantCode: "INVALID_PORT",
		},
		{
			name:     "MultiShardMissingSessionURI",
			src:      SourceConfig{Shards: []Shard{validShard("s1", "10.0.0.5"), validShard("s2", "10.0.0.6")}},
			wantCode: "MISSING_SESSION_FILE",
		},
		{
			name:     "InvalidSessionURI",
			src:      SourceConfig{Shards: []Shard{validShard("s1", "10.0.0.5")}, SessionFileGCSURI: "https://example.com/s.json"},
			wantCode: "INVALID_SESSION_FILE_URI",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateSourceConfig(tc.src)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateSourceConfig() code = %q (err=%v), want %q", got, err, tc.wantCode)
			}
		})
	}
}

func TestValidateExecutionConfig(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		cfg      ExecutionConfig
		wantCode string
	}{
		{
			name: "ValidFullConfig",
			cfg: ExecutionConfig{
				WorkerMachineType:   "n2-standard-4",
				NumWorkers:          2,
				MaxWorkers:          10,
				LagThresholdSeconds: 90,
				BulkCopyTuning: &BulkCopyTuning{
					WorkerTuning: WorkerTuning{DiskSizeGB: 50, SpannerPriority: "HIGH"},
				},
				LiveReplicationTuning: &LiveReplicationTuning{
					MaxConcurrentCDCTasks: 20,
					FileRotationMB:        50,
					FileRotationInterval:  "30s",
				},
			},
		},
		{
			name:     "TopLevelBelow4VCPU",
			cfg:      ExecutionConfig{WorkerMachineType: "e2-standard-2"},
			wantCode: "MACHINE_TYPE_BELOW_4_VCPU_FLOOR",
		},
		{
			name:     "TopLevelMaxLessThanNum",
			cfg:      ExecutionConfig{NumWorkers: 8, MaxWorkers: 4},
			wantCode: "INVALID_TUNING",
		},
		{
			name: "CrossLevelStageMaxBelowInheritedNum",
			cfg: ExecutionConfig{
				NumWorkers:     8,
				MaxWorkers:     10,
				BulkCopyTuning: &BulkCopyTuning{WorkerTuning: WorkerTuning{MaxWorkers: 4}},
			},
			wantCode: "INVALID_TUNING",
		},
		{
			name: "CrossLevelStageNumAboveInheritedMax",
			cfg: ExecutionConfig{
				NumWorkers:     2,
				MaxWorkers:     8,
				BulkCopyTuning: &BulkCopyTuning{WorkerTuning: WorkerTuning{NumWorkers: 12}},
			},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "StageDiskTooSmall",
			cfg:      ExecutionConfig{BulkCopyTuning: &BulkCopyTuning{WorkerTuning: WorkerTuning{DiskSizeGB: 20}}},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "InvalidPriority",
			cfg:      ExecutionConfig{ValidationTuning: &ValidationTuning{WorkerTuning: WorkerTuning{SpannerPriority: "URGENT"}}},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "CDCTasksOutOfBounds",
			cfg:      ExecutionConfig{LiveReplicationTuning: &LiveReplicationTuning{MaxConcurrentCDCTasks: 51}},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "FileRotationMBOutOfBounds",
			cfg:      ExecutionConfig{LiveReplicationTuning: &LiveReplicationTuning{FileRotationMB: 101}},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "FileRotationIntervalTooLow",
			cfg:      ExecutionConfig{LiveReplicationTuning: &LiveReplicationTuning{FileRotationInterval: "10s"}},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "FileRotationIntervalTooHigh",
			cfg:      ExecutionConfig{LiveReplicationTuning: &LiveReplicationTuning{FileRotationInterval: "90s"}},
			wantCode: "INVALID_TUNING",
		},
		{
			name: "LagBelowRotationFloor",
			cfg: ExecutionConfig{
				LagThresholdSeconds:   70,
				LiveReplicationTuning: &LiveReplicationTuning{FileRotationInterval: "30s"},
			},
			wantCode: "INVALID_TUNING",
		},
		{
			name:     "NegativeReverseConnections",
			cfg:      ExecutionConfig{ReverseTuning: &ReverseTuning{MaxShardConnections: -1}},
			wantCode: "INVALID_TUNING",
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			err := ValidateExecutionConfig(tc.cfg)
			if got := appErrCode(err); got != tc.wantCode {
				t.Errorf("ValidateExecutionConfig() code = %q (err=%v), want %q", got, err, tc.wantCode)
			}
		})
	}
}

func TestActiveSourceTargetKeyAndRequestHash(t *testing.T) {
	t.Parallel()

	srcA := SourceConfig{Shards: []Shard{
		{Host: "10.0.0.2", Port: 0, DBName: "Orders"},
		{Host: " 10.0.0.1 ", Port: 3306, DBName: "users"},
	}}
	srcB := SourceConfig{Shards: []Shard{
		{Host: "10.0.0.1", Port: 0, DBName: "USERS"},
		{Host: "10.0.0.2", Port: 3306, DBName: "orders"},
	}}
	tgtA := TargetConfig{ProjectID: "Proj", InstanceID: "Inst", DatabaseID: "DB"}
	tgtB := TargetConfig{ProjectID: "proj", InstanceID: "inst", DatabaseID: "db"}

	keyA := ActiveSourceTargetKey(srcA, tgtA)
	keyB := ActiveSourceTargetKey(srcB, tgtB)
	if len(keyA) != 64 || keyA != keyB {
		t.Fatalf("ActiveSourceTargetKey normalization failed: %q vs %q", keyA, keyB)
	}

	// Duplicate physical primaries compact to the same active key as a single primary.
	singleSrc := SourceConfig{Shards: []Shard{{Host: "10.0.0.1", Port: 3306, DBName: "orders"}}}
	dupSrc := SourceConfig{Shards: []Shard{
		{Host: "10.0.0.1", Port: 3306, DBName: "orders"},
		{Host: "10.0.0.1", Port: 0, DBName: "ORDERS"},
	}}
	if ActiveSourceTargetKey(singleSrc, tgtB) != ActiveSourceTargetKey(dupSrc, tgtB) {
		t.Error("ActiveSourceTargetKey did not compact duplicate physical primaries")
	}

	tgtDiff := TargetConfig{ProjectID: "proj", InstanceID: "inst", DatabaseID: "other"}
	if ActiveSourceTargetKey(srcA, tgtDiff) == keyA {
		t.Error("ActiveSourceTargetKey collided for different target DB")
	}

	req1 := map[string]any{"b": 2, "a": 1}
	req2 := map[string]any{"a": 1, "b": 2}
	h1, err := ComputeRequestHash("plan_migration", req1)
	if err != nil {
		t.Fatalf("ComputeRequestHash(req1): %v", err)
	}
	h2, err := ComputeRequestHash("plan_migration", req2)
	if err != nil {
		t.Fatalf("ComputeRequestHash(req2): %v", err)
	}
	if len(h1) != 64 || h1 != h2 {
		t.Fatalf("ComputeRequestHash not deterministic: %q vs %q", h1, h2)
	}
	hDiff, err := ComputeRequestHash("cleanup", req1)
	if err != nil {
		t.Fatalf("ComputeRequestHash(cleanup): %v", err)
	}
	if hDiff == h1 {
		t.Error("ComputeRequestHash ignored opType")
	}
	if _, err := ComputeRequestHash("bad", make(chan int)); err == nil {
		t.Error("ComputeRequestHash(chan) expected error, got nil")
	}
}
