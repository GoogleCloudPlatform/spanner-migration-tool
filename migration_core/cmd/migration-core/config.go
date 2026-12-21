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
	"flag"
	"fmt"
	"io"
	"strings"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/store"
)

const defaultPort = "8080"

type serverMode string

const (
	modeCore     serverMode = "core"
	modeApprover serverMode = "approver"
)

type approvalMode string

const (
	approvalModeOOB     approvalMode = "oob"
	approvalModeBoolean approvalMode = "boolean"
)

type serverConfig struct {
	Mode            serverMode
	MigrateSchema   bool
	Port            string
	ProjectID       string
	SpannerInstance string
	SpannerDatabase string
	SpannerRole     string
	ApprovalMode    approvalMode
}

func parseConfig(args []string, usageOut io.Writer, getenv func(string) string) (serverConfig, error) {
	fs := flag.NewFlagSet("migration-core", flag.ContinueOnError)
	fs.SetOutput(usageOut)
	modeRaw := fs.String("mode", string(modeCore), "service mode: core or approver")
	migrateSchema := fs.Bool("migrate-schema", false, "create Core's 3 internal Spanner state tables and exit")
	if err := fs.Parse(args); err != nil {
		return serverConfig{}, err
	}
	if fs.NArg() > 0 {
		return serverConfig{}, fmt.Errorf("unexpected positional arguments: %v", fs.Args())
	}

	mode := serverMode(*modeRaw)
	if mode != modeCore && mode != modeApprover {
		return serverConfig{}, fmt.Errorf("invalid --mode %q (must be %q or %q)", *modeRaw, modeCore, modeApprover)
	}

	projectID := strings.TrimSpace(getenv("CORE_PROJECT_ID"))
	if projectID == "" {
		projectID = strings.TrimSpace(getenv("GOOGLE_CLOUD_PROJECT"))
	}
	instanceID := strings.TrimSpace(getenv("CORE_SPANNER_INSTANCE"))
	databaseID := strings.TrimSpace(getenv("CORE_SPANNER_DATABASE"))
	if projectID == "" || instanceID == "" || databaseID == "" {
		return serverConfig{}, fmt.Errorf("missing required Spanner configuration: CORE_PROJECT_ID=%q CORE_SPANNER_INSTANCE=%q CORE_SPANNER_DATABASE=%q",
			projectID, instanceID, databaseID)
	}

	cfg := serverConfig{
		Mode:            mode,
		MigrateSchema:   *migrateSchema,
		ProjectID:       projectID,
		SpannerInstance: instanceID,
		SpannerDatabase: databaseID,
	}
	if cfg.MigrateSchema {
		return cfg, nil
	}

	cfg.Port = getenv("PORT")
	if cfg.Port == "" {
		cfg.Port = defaultPort
	}

	// Only approver mode uses a Spanner database role; core uses the service account's own permissions.
	if cfg.Mode == modeApprover {
		cfg.SpannerRole = strings.TrimSpace(getenv("CORE_SPANNER_DATABASE_ROLE"))
		if cfg.SpannerRole == "" {
			cfg.SpannerRole = store.ApproverDatabaseRole
		}
		return cfg, nil
	}

	apprModeRaw := getenv("CORE_APPROVAL_MODE")
	if apprModeRaw == "" {
		cfg.ApprovalMode = approvalModeOOB
	} else {
		cfg.ApprovalMode = approvalMode(apprModeRaw)
	}
	if cfg.ApprovalMode != approvalModeOOB && cfg.ApprovalMode != approvalModeBoolean {
		return serverConfig{}, fmt.Errorf("invalid CORE_APPROVAL_MODE %q (must be %q or %q)", apprModeRaw, approvalModeOOB, approvalModeBoolean)
	}
	return cfg, nil
}
