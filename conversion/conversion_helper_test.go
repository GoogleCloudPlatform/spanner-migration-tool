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

package conversion

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	go_ora "github.com/sijms/go-ora/v2"
	"github.com/stretchr/testify/assert"
)

func TestGetDbNameFromSQLConnectionStrOracle(t *testing.T) {
	tests := []struct {
		name string
		user string
	}{
		{"plain user", "SMT_USER"},
		{"common user with #", "C##SMT_TEST_USER"},
		{"user with #", "APP#1"},
		{"user with $", "HR$OWNER"},
		{"lower case user", "smt_user"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			// Same connection string format as profiles.GetSQLConnectionStr for Oracle.
			connStr := go_ora.BuildUrl("127.0.0.1", 1521, "XEPDB1", tc.user, "p@ss:w#rd", nil)
			assert.Equal(t, tc.user, getDbNameFromSQLConnectionStr(constants.ORACLE, connStr))
		})
	}
}

func TestGetOracleSchemaOwner(t *testing.T) {
	connStr := go_ora.BuildUrl("127.0.0.1", 1521, "ORCLPDB1", "c##mig_ro", "secret", nil)
	tests := []struct {
		name     string
		schema   string
		expected string
	}{
		{"explicit schema overrides login user", "app_schema", "APP_SCHEMA"},
		{"whitespace-trimmed explicit schema", "  App_Schema  ", "APP_SCHEMA"},
		{"empty schema falls back to login user", "", "C##MIG_RO"},
		{"whitespace-only schema falls back to login user", "   ", "C##MIG_RO"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sp := profiles.SourceProfile{
				Driver: constants.ORACLE,
				Conn: profiles.SourceProfileConnection{
					Ty: profiles.SourceProfileConnectionTypeOracle,
					Oracle: profiles.SourceProfileConnectionOracle{
						User:   "c##mig_ro",
						Db:     "ORCLPDB1",
						Schema: tc.schema,
					},
				},
			}
			assert.Equal(t, tc.expected, getOracleSchemaOwner(sp, connStr))
		})
	}
}

func TestGetDbNameFromSQLConnectionStrSqlServer(t *testing.T) {
	tests := []struct {
		name     string
		connStr  string
		expected string
	}{
		{
			name:     "plain connection string",
			connStr:  "sqlserver://user:password@localhost:1433?database=testdb",
			expected: "testdb",
		},
		{
			name:     "connection string with additional parameters",
			connStr:  "sqlserver://user:password@localhost:1433?database=testdb&encrypt=true",
			expected: "testdb",
		},
		{
			name:     "database name with spaces and special characters URL encoded",
			connStr:  "sqlserver://user%231:p%40ss%23word@localhost:1433?database=my+test%23db&encrypt=true",
			expected: "my test#db",
		},
		{
			name:     "database name with percent-encoded space",
			connStr:  "sqlserver://user:password@localhost:1433?database=my%20test%20db",
			expected: "my test db",
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, getDbNameFromSQLConnectionStr(constants.SQLSERVER, tc.connStr))
		})
	}
}
