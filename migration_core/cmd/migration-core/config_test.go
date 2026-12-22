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

package main

import (
	"io"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

func TestParseConfig(t *testing.T) {
	t.Parallel()

	t.Run("CoreDefaultsAndIgnoresDatabaseRole", func(t *testing.T) {
		t.Parallel()
		cfg, err := parseConfig(nil, io.Discard, testEnv(map[string]string{
			"CORE_SPANNER_DATABASE_ROLE": store.ApproverDatabaseRole,
		}))
		if err != nil {
			t.Fatalf("parseConfig: %v", err)
		}
		if cfg.Mode != modeCore || cfg.ApprovalMode != approvalModeOOB || cfg.Port != defaultPort || cfg.SpannerRole != "" {
			t.Errorf("unexpected core cfg: %+v", cfg)
		}
	})

	t.Run("CoreBooleanApprovalMode", func(t *testing.T) {
		t.Parallel()
		cfg, err := parseConfig(nil, io.Discard, testEnv(map[string]string{
			"CORE_APPROVAL_MODE": "boolean",
			"PORT":               "9090",
		}))
		if err != nil {
			t.Fatalf("parseConfig: %v", err)
		}
		if cfg.ApprovalMode != approvalModeBoolean || cfg.Port != "9090" {
			t.Errorf("unexpected cfg: %+v", cfg)
		}
	})

	t.Run("ApproverDefaultsRoleAndAllowsCustomRole", func(t *testing.T) {
		t.Parallel()
		cfg, err := parseConfig([]string{"--mode=approver"}, io.Discard, testEnv(nil))
		if err != nil {
			t.Fatalf("parseConfig approver default role: %v", err)
		}
		if cfg.Mode != modeApprover || cfg.SpannerRole != store.ApproverDatabaseRole {
			t.Errorf("approver cfg = %+v, want role=%s", cfg, store.ApproverDatabaseRole)
		}

		custom, err := parseConfig([]string{"--mode=approver"}, io.Discard, testEnv(map[string]string{
			"CORE_SPANNER_DATABASE_ROLE": "custom_approver",
		}))
		if err != nil || custom.SpannerRole != "custom_approver" {
			t.Fatalf("custom role cfg = (%+v, %v)", custom, err)
		}
	})

	t.Run("MigrateSchemaFallbackProject", func(t *testing.T) {
		t.Parallel()
		cfg, err := parseConfig([]string{"--migrate-schema"}, io.Discard, testEnv(map[string]string{
			"CORE_PROJECT_ID":      "",
			"GOOGLE_CLOUD_PROJECT": "fallback-proj",
		}))
		if err != nil || !cfg.MigrateSchema || cfg.ProjectID != "fallback-proj" {
			t.Fatalf("migrate-schema cfg = (%+v, %v)", cfg, err)
		}
	})

	t.Run("Errors", func(t *testing.T) {
		t.Parallel()
		cases := []struct {
			name    string
			args    []string
			env     map[string]string
			wantSub string
		}{
			{"UnknownFlag", []string{"--nope"}, nil, "flag provided but not defined"},
			{"PositionalArg", []string{"extra"}, nil, "unexpected positional arguments"},
			{"InvalidMode", []string{"--mode=worker"}, nil, "invalid --mode"},
			{"UppercaseModeRejected", []string{"--mode=CORE"}, nil, "invalid --mode"},
			{"MissingSpanner", nil, map[string]string{"CORE_PROJECT_ID": ""}, "missing required Spanner configuration"},
			{"InvalidApprovalMode", nil, map[string]string{"CORE_APPROVAL_MODE": "magic"}, "invalid CORE_APPROVAL_MODE"},
		}
		for _, tc := range cases {
			t.Run(tc.name, func(t *testing.T) {
				t.Parallel()
				_, err := parseConfig(tc.args, io.Discard, testEnv(tc.env))
				if err == nil || !strings.Contains(err.Error(), tc.wantSub) {
					t.Errorf("parseConfig(%v) err = %v, want substring %q", tc.args, err, tc.wantSub)
				}
			})
		}
	})
}
