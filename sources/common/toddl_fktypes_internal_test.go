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

package common

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

// fkAlignConv returns a conv with a parent table P (ID INT64) and a child
// table C whose column P_ID (of type childType) references it, with the given
// source indexes on C.
func fkAlignConv(dialect string, childType ddl.Type, childIndexes []schema.Index) *internal.Conv {
	conv := internal.MakeConv()
	conv.SpDialect = dialect
	conv.SrcSchema["p"] = schema.Table{Id: "p", Name: "P", ColIds: []string{"p_id"},
		ColDefs: map[string]schema.Column{"p_id": {Id: "p_id", Name: "ID", Type: schema.Type{Name: "bigint"}}}}
	conv.SrcSchema["c"] = schema.Table{Id: "c", Name: "C", ColIds: []string{"c_p_id"},
		ColDefs:     map[string]schema.Column{"c_p_id": {Id: "c_p_id", Name: "P_ID", Type: schema.Type{Name: "numeric"}}},
		Indexes:     childIndexes,
		ForeignKeys: []schema.ForeignKey{{Id: "fk", Name: "C_P_FK", ColIds: []string{"c_p_id"}, ReferTableId: "p", ReferColumnIds: []string{"p_id"}}}}
	conv.SpSchema["p"] = ddl.CreateTable{Id: "p", Name: "P", ColIds: []string{"p_id"},
		ColDefs:     map[string]ddl.ColumnDef{"p_id": {Id: "p_id", Name: "ID", T: ddl.Type{Name: ddl.Int64}}},
		PrimaryKeys: []ddl.IndexKey{{ColId: "p_id", Order: 1}}}
	conv.SpSchema["c"] = ddl.CreateTable{Id: "c", Name: "C", ColIds: []string{"c_p_id"},
		ColDefs:     map[string]ddl.ColumnDef{"c_p_id": {Id: "c_p_id", Name: "P_ID", T: childType}},
		PrimaryKeys: []ddl.IndexKey{{ColId: "c_p_id", Order: 1}},
		ForeignKeys: []ddl.Foreignkey{{Id: "fk", Name: "C_P_FK", ColIds: []string{"c_p_id"}, ReferTableId: "p", ReferColumnIds: []string{"p_id"}}}}
	return conv
}

// alignForeignKeyColumnTypes does not panic when conv.SchemaIssues is nil,
// whether it changes a column type or drops a foreign key.
func TestAlignForeignKeyColumnTypes_NilSchemaIssues(t *testing.T) {
	conv := fkAlignConv(constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Numeric}, nil)
	conv.SchemaIssues = nil
	assert.NotPanics(t, func() { alignForeignKeyColumnTypes(conv, nil, []string{"c", "p"}, "") })
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["c"].ColDefs["c_p_id"].T)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeAligned}, conv.SchemaIssues["c"].ColumnLevelIssues["c_p_id"])

	conv = fkAlignConv(constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.String, Len: 10}, nil)
	conv.SchemaIssues = nil
	assert.NotPanics(t, func() { alignForeignKeyColumnTypes(conv, nil, []string{"c", "p"}, "") })
	assert.Empty(t, conv.SpSchema["c"].ForeignKeys)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeMismatch}, conv.SchemaIssues["c"].TableLevelIssues)
}

// A source unique index that AddPrimaryKeys promoted to the primary key is not
// added back as an index when its NUMERIC key column is aligned, while a
// skipped non-unique index on that column is.
func TestAlignForeignKeyColumnTypes_SkipsPromotedUniqueIndex(t *testing.T) {
	indexes := []schema.Index{
		{Id: "uk", Name: "C_UK", Unique: true, Keys: []schema.Key{{ColId: "c_p_id", Order: 1}}},
		{Id: "ix", Name: "C_IX", Keys: []schema.Key{{ColId: "c_p_id", Order: 1}}},
	}
	conv := fkAlignConv(constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.Numeric}, indexes)
	conv.UniquePKey["c"] = []string{"c_p_id"}

	alignForeignKeyColumnTypes(conv, nil, []string{"c", "p"}, "")

	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["c"].ColDefs["c_p_id"].T)
	var names []string
	for _, index := range conv.SpSchema["c"].Indexes {
		names = append(names, index.Name)
	}
	assert.Equal(t, []string{"C_IX"}, names)
}
