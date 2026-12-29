// Copyright 2025 Google LLC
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

package utilities

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/session"
	"github.com/stretchr/testify/assert"
)

func TestGetType(t *testing.T) {
	tableId := "t1"
	colId := "c1"

	testCases := []struct {
		name       string
		driver     string
		source     string
		dialect    string
		srcCol     schema.Column
		newType    string
		wantType   ddl.Type
		wantErr    bool
		wantIssues []internal.SchemaIssue
	}{
		{
			name:       "MySQL simple type",
			driver:     constants.MYSQL,
			source:     constants.MYSQL,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "int"}},
			newType:    "",
			wantType:   ddl.Type{Name: ddl.Int64},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.Widened},
		},
		{
			name:       "PostgreSQL array type with PG dialect",
			driver:     constants.POSTGRES,
			source:     constants.POSTGRES,
			dialect:    constants.DIALECT_POSTGRESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "text", ArrayBounds: []int64{-1}}},
			newType:    "",
			wantType:   ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: true},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.ArrayTypeNotSupported},
		},
		{
			name:       "PostgreSQL multi-dimensional array",
			driver:     constants.POSTGRES,
			source:     constants.POSTGRES,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "text", ArrayBounds: []int64{-1, -1}}},
			newType:    "",
			wantType:   ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: false},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.MultiDimensionalArray, internal.MultiDimensionalArray},
		},
		{
			name:     "Cassandra array type",
			driver:   constants.CASSANDRA,
			source:   constants.CASSANDRA,
			dialect:  constants.DIALECT_GOOGLESQL,
			srcCol:   schema.Column{Name: "col1", Type: schema.Type{Name: "list<text>"}},
			newType:  "",
			wantType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: true},
			wantErr:  false,
		},
		{
			name:       "SQL Server simple type",
			driver:     constants.SQLSERVER,
			source:     constants.SQLSERVER,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "int"}},
			newType:    "",
			wantType:   ddl.Type{Name: ddl.Int64},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.Widened},
		},
		{
			name:     "Oracle simple type",
			driver:   constants.ORACLE,
			source:   constants.ORACLE,
			dialect:  constants.DIALECT_GOOGLESQL,
			srcCol:   schema.Column{Name: "col1", Type: schema.Type{Name: "NUMBER"}},
			newType:  "",
			wantType: ddl.Type{Name: ddl.Numeric},
			wantErr:  false,
			// Unconstrained NUMBER can exceed GoogleSQL NUMERIC's (38,9).
			wantIssues: []internal.SchemaIssue{internal.Numeric},
		},
		{
			name:    "Unsupported driver",
			driver:  "unsupported_driver",
			source:  "unsupported_driver",
			dialect: constants.DIALECT_GOOGLESQL,
			srcCol:  schema.Column{Name: "col1", Type: schema.Type{Name: "int"}},
			newType: "",
			wantErr: true,
		},
		{
			name:       "MySQL with ignored flags",
			driver:     constants.MYSQL,
			source:     constants.MYSQL,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "int"}, Ignored: schema.Ignored{Default: true, AutoIncrement: true}},
			newType:    "",
			wantType:   ddl.Type{Name: ddl.Int64},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.Widened, internal.DefaultValue, internal.AutoIncrement},
		},
		{
			name:       "SQL Server collated column keeps collation issue after type change",
			driver:     constants.SQLSERVER,
			source:     constants.SQLSERVER,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}, Collation: "Latin1_General_CS_AS"},
			newType:    ddl.Bytes,
			wantType:   ddl.Type{Name: ddl.Bytes, Len: 50},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.CollationNotMigrated},
		},
		{
			name:       "SQL Server masked column keeps masking issue after type change",
			driver:     constants.SQLSERVER,
			source:     constants.SQLSERVER,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "col1", Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}, MaskingFunction: "default()"},
			newType:    ddl.Bytes,
			wantType:   ddl.Type{Name: ddl.Bytes, Len: 50},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.MaskingNotMigrated},
		},
		{
			name:       "Oracle RANGE partition key keeps TTL suggestion when TIMESTAMP",
			driver:     constants.ORACLE,
			source:     constants.ORACLE,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "event_ts", Type: schema.Type{Name: "TIMESTAMP(6)"}, IsRangePartitionKey: true},
			newType:    ddl.Timestamp,
			wantType:   ddl.Type{Name: ddl.Timestamp},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.Datetime, internal.RowDeletionPolicySuggestion},
		},
		{
			name:       "Oracle RANGE partition key drops TTL suggestion when changed to STRING",
			driver:     constants.ORACLE,
			source:     constants.ORACLE,
			dialect:    constants.DIALECT_GOOGLESQL,
			srcCol:     schema.Column{Name: "event_ts", Type: schema.Type{Name: "TIMESTAMP(6)"}, IsRangePartitionKey: true},
			newType:    ddl.String,
			wantType:   ddl.Type{Name: ddl.String, Len: ddl.MaxLength},
			wantErr:    false,
			wantIssues: []internal.SchemaIssue{internal.Widened},
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sessionState := session.GetSessionState()
			sessionState.Driver = tc.driver

			conv := &internal.Conv{
				SpSchema: map[string]ddl.CreateTable{
					tableId: {Id: tableId, Name: "t1"},
				},
				SrcSchema: map[string]schema.Table{
					tableId: {
						Id:   tableId,
						Name: "t1",
						ColDefs: map[string]schema.Column{
							colId: tc.srcCol,
						},
						ColIds: []string{colId},
					},
				},
				SchemaIssues: map[string]internal.TableIssues{
					tableId: {
						ColumnLevelIssues: make(map[string][]internal.SchemaIssue),
					},
				},
				SpDialect: tc.dialect,
				Source:    tc.source,
			}

			_, gotType, gotErr := GetType(conv, tc.newType, tableId, colId)

			if tc.wantErr {
				assert.Error(t, gotErr)
			} else {
				assert.NoError(t, gotErr)
				assert.Equal(t, tc.wantType, gotType)
				if tc.wantIssues != nil {
					assert.ElementsMatch(t, tc.wantIssues, conv.SchemaIssues[tableId].ColumnLevelIssues[colId])
				} else {
					assert.Empty(t, conv.SchemaIssues[tableId].ColumnLevelIssues[colId])
				}
			}
		})
	}
}

func TestGetType_PGDialectUniqueNumericConvertsToVarchar(t *testing.T) {
	sessionState := session.GetSessionState()
	sessionState.Driver = constants.ORACLE

	t.Run("SpSchema UNIQUE index on scalar NUMERIC converts to VARCHAR", func(t *testing.T) {
		conv := &internal.Conv{
			SpDialect: constants.DIALECT_POSTGRESQL,
			Source:    constants.ORACLE,
			SpSchema: map[string]ddl.CreateTable{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					Indexes: []ddl.CreateIndex{{Id: "i1", Name: "ITEMS_CODE_UK", Unique: true, Keys: []ddl.IndexKey{{ColId: "c1", Order: 1}}}},
				},
			},
			SrcSchema: map[string]schema.Table{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					ColIds:  []string{"c1"},
					ColDefs: map[string]schema.Column{"c1": {Id: "c1", Name: "CODE", Type: schema.Type{Name: "NUMBER"}}},
				},
			},
			SchemaIssues: map[string]internal.TableIssues{
				"t1": {ColumnLevelIssues: map[string][]internal.SchemaIssue{}},
			},
		}
		_, gotType, err := GetType(conv, "", "t1", "c1")
		assert.NoError(t, err)
		assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, gotType)
		assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.NumericPKNotSupported)
	})

	t.Run("UNIQUE index deleted from SpSchema keeps NUMERIC", func(t *testing.T) {
		conv := &internal.Conv{
			SpDialect: constants.DIALECT_POSTGRESQL,
			Source:    constants.ORACLE,
			SpSchema:  map[string]ddl.CreateTable{"t1": {Id: "t1", Name: "ITEMS"}},
			SrcSchema: map[string]schema.Table{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					ColIds:  []string{"c1"},
					ColDefs: map[string]schema.Column{"c1": {Id: "c1", Name: "CODE", Type: schema.Type{Name: "NUMBER"}}},
					Indexes: []schema.Index{{Id: "i1", Name: "ITEMS_CODE_UK", Unique: true, Keys: []schema.Key{{ColId: "c1", Order: 1}}}},
				},
			},
			SchemaIssues: map[string]internal.TableIssues{
				"t1": {ColumnLevelIssues: map[string][]internal.SchemaIssue{}},
			},
		}
		_, gotType, err := GetType(conv, "", "t1", "c1")
		assert.NoError(t, err)
		assert.Equal(t, ddl.Type{Name: ddl.Numeric}, gotType)
		assert.NotContains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.NumericPKNotSupported)
	})

	t.Run("Array column does not emit NumericPKNotSupported", func(t *testing.T) {
		conv := &internal.Conv{
			SpDialect: constants.DIALECT_POSTGRESQL,
			Source:    constants.ORACLE,
			SpSchema: map[string]ddl.CreateTable{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					Indexes: []ddl.CreateIndex{{Id: "i1", Name: "ITEMS_CODE_UK", Unique: true, Keys: []ddl.IndexKey{{ColId: "c1", Order: 1}}}},
				},
			},
			SrcSchema: map[string]schema.Table{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					ColIds:  []string{"c1"},
					ColDefs: map[string]schema.Column{"c1": {Id: "c1", Name: "CODE", Type: schema.Type{Name: "NUMBER", ArrayBounds: []int64{1}}}},
				},
			},
			SchemaIssues: map[string]internal.TableIssues{
				"t1": {ColumnLevelIssues: map[string][]internal.SchemaIssue{}},
			},
		}
		_, _, err := GetType(conv, "", "t1", "c1")
		assert.NoError(t, err)
		assert.NotContains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.NumericPKNotSupported)
	})

	t.Run("UNIQUE index promoted to SpSchema PrimaryKeys converts to VARCHAR", func(t *testing.T) {
		conv := &internal.Conv{
			SpDialect: constants.DIALECT_POSTGRESQL,
			Source:    constants.ORACLE,
			SpSchema: map[string]ddl.CreateTable{
				"t1": {
					Id:          "t1",
					Name:        "ITEMS",
					PrimaryKeys: []ddl.IndexKey{{ColId: "c1", Order: 1}},
				},
			},
			SrcSchema: map[string]schema.Table{
				"t1": {
					Id:      "t1",
					Name:    "ITEMS",
					ColIds:  []string{"c1"},
					ColDefs: map[string]schema.Column{"c1": {Id: "c1", Name: "CODE", Type: schema.Type{Name: "NUMBER"}}},
					Indexes: []schema.Index{{Id: "i1", Name: "ITEMS_CODE_UK", Unique: true, Keys: []schema.Key{{ColId: "c1", Order: 1}}}},
				},
			},
			SchemaIssues: map[string]internal.TableIssues{
				"t1": {ColumnLevelIssues: map[string][]internal.SchemaIssue{}},
			},
		}
		_, gotType, err := GetType(conv, "", "t1", "c1")
		assert.NoError(t, err)
		assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, gotType)
		assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.NumericPKNotSupported)
	})

	t.Run("Oracle leading PK with sequence trigger keeps SequenceHotspot after type change", func(t *testing.T) {
		conv := &internal.Conv{
			SpDialect: constants.DIALECT_GOOGLESQL,
			Source:    constants.ORACLE,
			SpSchema: map[string]ddl.CreateTable{
				"t1": {
					Id:   "t1",
					Name: "EVENTS",
					ColDefs: map[string]ddl.ColumnDef{
						"c1": {Id: "c1", Name: "ID", T: ddl.Type{Name: ddl.Int64}},
						"c2": {Id: "c2", Name: "TENANT_ID", T: ddl.Type{Name: ddl.Int64}},
					},
					PrimaryKeys: []ddl.IndexKey{{ColId: "c2", Order: 2}, {ColId: "c1", Order: 1}},
				},
			},
			SrcSchema: map[string]schema.Table{
				"t1": {
					Id:     "t1",
					Name:   "EVENTS",
					ColIds: []string{"c1", "c2"},
					ColDefs: map[string]schema.Column{
						"c1": {Id: "c1", Name: "ID", Type: schema.Type{Name: "NUMBER", Mods: []int64{10}}, SequenceTrigger: "TRG_EVENTS_BI"},
						"c2": {Id: "c2", Name: "TENANT_ID", Type: schema.Type{Name: "NUMBER", Mods: []int64{10}}},
					},
				},
			},
			SchemaIssues: map[string]internal.TableIssues{
				"t1": {ColumnLevelIssues: map[string][]internal.SchemaIssue{}},
			},
		}
		_, _, err := GetType(conv, ddl.String, "t1", "c1")
		assert.NoError(t, err)
		assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.SequenceHotspot)

		// Non-leading PK column must not receive SequenceHotspot.
		_, _, err = GetType(conv, ddl.String, "t1", "c2")
		assert.NoError(t, err)
		assert.NotContains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c2"], internal.SequenceHotspot)
	})
}
