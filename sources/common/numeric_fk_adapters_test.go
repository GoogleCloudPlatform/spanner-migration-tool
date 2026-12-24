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

package common_test

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/mysql"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/oracle"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/postgres"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/sqlserver"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

// TestRealSourceAdapters_NumericFKAndPGIndexes exercises SchemaToSpannerDDL
// end-to-end with the real oracle, sqlserver, postgres, and mysql ToDdlImpl
// adapters across both GoogleSQL and PostgreSQL Spanner dialects.
func TestRealSourceAdapters_NumericFKAndPGIndexes(t *testing.T) {
	adapters := []struct {
		name           string
		toddl          common.ToDdl
		parentNumType  schema.Type // Maps to NUMERIC in GoogleSQL, VARCHAR in PG PK
		childIntType   schema.Type // Maps to INT64
		plainNumType   schema.Type // Maps to NUMERIC (non-key)
		wantNumCleared bool        // Adapter emits internal.Numeric on parentNumType in GoogleSQL
	}{
		{
			name:           "oracle",
			toddl:          oracle.ToDdlImpl{},
			parentNumType:  schema.Type{Name: "NUMBER"},
			childIntType:   schema.Type{Name: "NUMBER", Mods: []int64{18, 0}},
			plainNumType:   schema.Type{Name: "NUMBER", Mods: []int64{10, 2}},
			wantNumCleared: true,
		},
		{
			name:          "sqlserver",
			toddl:         sqlserver.ToDdlImpl{},
			parentNumType: schema.Type{Name: "numeric", Mods: []int64{19, 0}},
			childIntType:  schema.Type{Name: "bigint"},
			plainNumType:  schema.Type{Name: "decimal", Mods: []int64{10, 2}},
		},
		{
			name:          "postgres",
			toddl:         postgres.ToDdlImpl{},
			parentNumType: schema.Type{Name: "numeric", Mods: []int64{20, 0}},
			childIntType:  schema.Type{Name: "bigint"},
			plainNumType:  schema.Type{Name: "numeric", Mods: []int64{10, 2}},
		},
		{
			name:          "mysql",
			toddl:         mysql.ToDdlImpl{},
			parentNumType: schema.Type{Name: "decimal", Mods: []int64{20, 0}},
			childIntType:  schema.Type{Name: "bigint"},
			plainNumType:  schema.Type{Name: "decimal", Mods: []int64{10, 2}},
		},
	}

	for _, adapter := range adapters {
		for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
			t.Run(adapter.name+"/"+dialect, func(t *testing.T) {
				conv := internal.MakeConv()
				conv.SpDialect = dialect
				conv.SetSchemaMode()

				conv.SrcSchema["t1"] = schema.Table{
					Id: "t1", Name: "parent_tbl", ColIds: []string{"p1", "p2"},
					PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
					ColDefs: map[string]schema.Column{
						"p1": {Id: "p1", Name: "id", NotNull: true, Type: adapter.parentNumType},
						"p2": {Id: "p2", Name: "uq_code", NotNull: true, Type: adapter.parentNumType},
					},
					Indexes: []schema.Index{
						{Id: "i_uq", Name: "uq_parent_code", Unique: true, Keys: []schema.Key{{ColId: "p2", Order: 1}}},
					},
				}
				conv.SrcSchema["t_parent_int"] = schema.Table{
					Id: "t_parent_int", Name: "parent_int_tbl", ColIds: []string{"pi1"},
					PrimaryKeys: []schema.Key{{ColId: "pi1", Order: 1}},
					ColDefs: map[string]schema.Column{
						"pi1": {Id: "pi1", Name: "id", NotNull: true, Type: adapter.childIntType},
					},
				}
				conv.SrcSchema["t2"] = schema.Table{
					Id: "t2", Name: "child_tbl", ColIds: []string{"c1", "c2", "c3", "c4", "c5"},
					PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
					ColDefs: map[string]schema.Column{
						"c1": {Id: "c1", Name: "id", NotNull: true, Type: adapter.childIntType},
						"c2": {Id: "c2", Name: "pid_num", Type: adapter.parentNumType},
						"c3": {Id: "c3", Name: "pid_int", Type: adapter.childIntType},
						"c4": {Id: "c4", Name: "price", Type: adapter.plainNumType},
						"c5": {Id: "c5", Name: "pid_narrow", Type: adapter.parentNumType},
					},
					Indexes: []schema.Index{
						{Id: "i_pid", Name: "ix_child_pid", Unique: false, Keys: []schema.Key{{ColId: "c2", Order: 1}}},
						{Id: "i_price", Name: "ix_child_price", Unique: false, Keys: []schema.Key{{ColId: "c4", Order: 1}}},
					},
					ForeignKeys: []schema.ForeignKey{
						{Id: "fk1", Name: "fk_child_num", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
						{Id: "fk2", Name: "fk_child_int", ColIds: []string{"c3"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
						{Id: "fk3", Name: "fk_child_narrow", ColIds: []string{"c5"}, ReferTableId: "t_parent_int", ReferColumnIds: []string{"pi1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
					},
				}

				ss := &common.SchemaToSpannerImpl{}
				assert.NoError(t, ss.SchemaToSpannerDDL(conv, adapter.toddl, internal.AdditionalSchemaAttributes{}))

				// All 3 FKs and the UNIQUE index must survive in both dialects.
				assert.Len(t, conv.SpSchema["t1"].Indexes, 1, "UNIQUE index on NUMERIC must survive")
				assert.Len(t, conv.SpSchema["t2"].ForeignKeys, 3, "widened, PG-aligned, and narrowed FKs must survive")
				assert.Empty(t, conv.SkippedForeignKeys["t2"])
				assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t2"].ColDefs["c5"].T)
				assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c5"], internal.ForeignKeyColumnTypeAligned)
				if adapter.wantNumCleared {
					assert.NotContains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c5"], internal.Numeric)
				}

				if dialect == constants.DIALECT_POSTGRESQL {
					wantStr := ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
					assert.Equal(t, wantStr, conv.SpSchema["t1"].ColDefs["p1"].T)
					assert.Equal(t, wantStr, conv.SpSchema["t1"].ColDefs["p2"].T)
					assert.Equal(t, wantStr, conv.SpSchema["t2"].ColDefs["c2"].T)
					assert.Equal(t, wantStr, conv.SpSchema["t2"].ColDefs["c3"].T)
					assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t2"].ColDefs["c4"].T)

					assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["p2"], internal.NumericPKNotSupported)
					assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c2"], internal.ForeignKeyColumnTypeAligned)
					assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c3"], internal.ForeignKeyColumnTypeAligned)

					// ix_child_pid kept (aligned to VARCHAR), ix_child_price skipped with recorded metadata.
					if assert.Len(t, conv.SpSchema["t2"].Indexes, 1) {
						assert.Equal(t, "ix_child_pid", conv.SpSchema["t2"].Indexes[0].Name)
					}
					assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)
					if assert.Len(t, conv.SkippedNumericIndexes["t2"], 1) {
						assert.Equal(t, "ix_child_price", conv.SkippedNumericIndexes["t2"][0].Name)
						assert.Equal(t, []string{"price"}, conv.SkippedNumericIndexes["t2"][0].Columns)
					}
				} else {
					wantNum := ddl.Type{Name: ddl.Numeric}
					assert.Equal(t, wantNum, conv.SpSchema["t1"].ColDefs["p1"].T)
					assert.Equal(t, wantNum, conv.SpSchema["t1"].ColDefs["p2"].T)
					assert.Equal(t, wantNum, conv.SpSchema["t2"].ColDefs["c2"].T)
					assert.Equal(t, wantNum, conv.SpSchema["t2"].ColDefs["c3"].T)
					assert.Equal(t, wantNum, conv.SpSchema["t2"].ColDefs["c4"].T)

					assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c3"], internal.ForeignKeyColumnTypeAligned)
					assert.Len(t, conv.SpSchema["t2"].Indexes, 2, "GoogleSQL keeps both secondary indexes")
					assert.Empty(t, conv.SkippedNumericIndexes["t2"])
				}
			})
		}
	}
}
