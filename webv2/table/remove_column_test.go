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

package table

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/proto/migration"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/session"
	"github.com/stretchr/testify/assert"
)

// dropTestConv returns a conv with a parent table (t1: region_id, item_id) and
// a child table (t2: id, region_id, item_id, lo, hi, note) that has the given
// foreign keys and check constraints.
func dropTestConv(dialect string, fks []ddl.Foreignkey, checks []string) *internal.Conv {
	srcCols := func(names map[string]string) map[string]schema.Column {
		cols := map[string]schema.Column{}
		for id, name := range names {
			cols[id] = schema.Column{Id: id, Name: name, Type: schema.Type{Name: "int"}}
		}
		return cols
	}
	spCols := func(names map[string]string) map[string]ddl.ColumnDef {
		cols := map[string]ddl.ColumnDef{}
		for id, name := range names {
			cols[id] = ddl.ColumnDef{Id: id, Name: name, T: ddl.Type{Name: ddl.Int64}}
		}
		return cols
	}
	parent := map[string]string{"p1": "region_id", "p2": "item_id"}
	child := map[string]string{"c1": "id", "c2": "region_id", "c3": "item_id", "c4": "lo", "c5": "hi", "c6": "note"}
	var ccs []ddl.CheckConstraint
	for i, expr := range checks {
		ccs = append(ccs, ddl.CheckConstraint{Id: "ck" + string(rune('1'+i)), Name: "items_ck" + string(rune('1'+i)), Expr: expr})
	}
	conv := internal.MakeConv()
	conv.SpDialect = dialect
	conv.Audit = internal.Audit{MigrationType: migration.MigrationData_SCHEMA_ONLY.Enum()}
	conv.SrcSchema = map[string]schema.Table{
		"t1": {Id: "t1", Name: "parent", ColIds: []string{"p1", "p2"}, ColDefs: srcCols(parent), PrimaryKeys: []schema.Key{{ColId: "p1"}, {ColId: "p2"}}},
		"t2": {Id: "t2", Name: "child", ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6"}, ColDefs: srcCols(child), PrimaryKeys: []schema.Key{{ColId: "c1"}}},
	}
	conv.SpSchema = map[string]ddl.CreateTable{
		"t1": {Id: "t1", Name: "parent", ColIds: []string{"p1", "p2"}, ColDefs: spCols(parent), PrimaryKeys: []ddl.IndexKey{{ColId: "p1", Order: 1}, {ColId: "p2", Order: 2}}},
		"t2": {Id: "t2", Name: "child", ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6"}, ColDefs: spCols(child), PrimaryKeys: []ddl.IndexKey{{ColId: "c1", Order: 1}},
			ForeignKeys: fks, CheckConstraints: ccs},
	}
	conv.SchemaIssues = map[string]internal.TableIssues{"t1": {}, "t2": {}}
	conv.UsedNames = internal.ComputeUsedNames(conv)
	return conv
}

func compositeFk() ddl.Foreignkey {
	return ddl.Foreignkey{Id: "f1", Name: "CHILD_FK", ColIds: []string{"c2", "c3"}, ReferTableId: "t1", ReferColumnIds: []string{"p1", "p2"}}
}

func regionFk() ddl.Foreignkey {
	return ddl.Foreignkey{Id: "f2", Name: "child_region_fk", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}}
}

func noteFk() ddl.Foreignkey {
	return ddl.Foreignkey{Id: "f3", Name: "child_note_fk", ColIds: []string{"c6"}, ReferTableId: "t1", ReferColumnIds: []string{"p2"}}
}

func fkNames(fks []ddl.Foreignkey) []string {
	names := []string{}
	for _, fk := range fks {
		names = append(names, fk.Name)
	}
	return names
}

// #1563: dropping one column of a composite foreign key drops the whole key.
func TestRemoveColumn_CompositeForeignKeyChildColumn(t *testing.T) {
	conv := dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk(), noteFk()}, nil)
	RemoveColumn("t2", "c3", conv)

	assert.Equal(t, []string{"child_note_fk"}, fkNames(conv.SpSchema["t2"].ForeignKeys))
	assert.NotContains(t, conv.UsedNames, "child_fk")
	assert.Contains(t, conv.UsedNames, "child_note_fk")
	assert.NotContains(t, conv.SpSchema["t2"].ColDefs, "c3")
	assert.Contains(t, conv.SpSchema["t2"].ColDefs, "c2")
}

// A single-column foreign key is dropped with its column, as before. The
// other foreign key is kept even though it comes first.
func TestRemoveColumn_SingleColumnForeignKey(t *testing.T) {
	conv := dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{noteFk(), regionFk()}, nil)
	RemoveColumn("t2", "c2", conv)

	assert.Equal(t, []string{"child_note_fk"}, fkNames(conv.SpSchema["t2"].ForeignKeys))
	assert.NotContains(t, conv.UsedNames, "child_region_fk")
}

// Dropping a referenced parent column drops the foreign keys that reference it
// and keeps the child columns (unchanged behaviour).
func TestRemoveColumn_ReferencedParentColumn(t *testing.T) {
	conv := dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk(), regionFk()}, nil)
	RemoveColumn("t1", "p2", conv)

	assert.Equal(t, []string{"child_region_fk"}, fkNames(conv.SpSchema["t2"].ForeignKeys))
	assert.NotContains(t, conv.UsedNames, "child_fk")
	assert.Len(t, conv.SpSchema["t2"].ColIds, 6)
	assert.NotContains(t, conv.SpSchema["t1"].ColDefs, "p2")
}

// #1564: a check constraint that names the dropped column is removed, its name
// freed, and it is reported. Check constraints that name another column, or
// the dropped column only inside a string literal, are kept.
func TestRemoveColumn_CheckConstraints(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			conv := dropTestConv(dialect, nil, []string{"(lo <= hi)", "(lo > 0)", "(note <> 'hi')", "(HI < 100)"})
			RemoveColumn("t2", "c5", conv)

			var kept []string
			for _, cc := range conv.SpSchema["t2"].CheckConstraints {
				kept = append(kept, cc.Name)
			}
			assert.Equal(t, []string{"items_ck2", "items_ck3"}, kept)
			assert.NotContains(t, conv.UsedNames, "items_ck1")
			assert.NotContains(t, conv.UsedNames, "items_ck4")
			assert.Contains(t, conv.UsedNames, "items_ck2")
			assert.Equal(t, []internal.InvalidCheckExp{
				{IssueType: internal.ColumnNotFound, Expression: "(lo <= hi)"},
				{IssueType: internal.ColumnNotFound, Expression: "(HI < 100)"},
			}, conv.InvalidCheckExp["t2"])
			assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ColumnNotFound)

			var descriptions []string
			for _, tr := range reports.AnalyzeTables(conv, nil) {
				for _, body := range tr.Body {
					for _, issue := range body.IssueBody {
						descriptions = append(descriptions, issue.Description)
					}
				}
			}
			assert.Contains(t, descriptions, "Table 'child': The check constraint (lo <= hi) references a column that was not found. Please verify that all referenced columns exist. As a result, the check constraint has not been applied and has been dropped")
		})
	}
}

// A check constraint that does not name the dropped column is kept and not
// reported.
func TestRemoveColumn_CheckConstraintsUnrelatedColumn(t *testing.T) {
	conv := dropTestConv(constants.DIALECT_GOOGLESQL, nil, []string{"(lo <= hi)"})
	RemoveColumn("t2", "c6", conv)

	assert.Len(t, conv.SpSchema["t2"].CheckConstraints, 1)
	assert.Empty(t, conv.InvalidCheckExp["t2"])
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ColumnNotFound)
}

func dropColumnRequest(t *testing.T, handler http.HandlerFunc, path string) *httptest.ResponseRecorder {
	req, err := http.NewRequest("POST", path+"?table=t2", strings.NewReader(`{"UpdateCols": {"c3": {"Removed": true}}}`))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	rr := httptest.NewRecorder()
	handler.ServeHTTP(rr, req)
	return rr
}

// The review (dry run) path shows the table without the dropped check
// constraint and leaves the session unchanged.
func TestReviewTableSchema_DropColumnWithForeignKeyAndCheck(t *testing.T) {
	sessionState := session.GetSessionState()
	sessionState.Conv = dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk()}, []string{"(item_id > 0)", "(lo <= hi)"})
	sessionState.Driver = constants.SQLSERVER

	rr := dropColumnRequest(t, ReviewTableSchema, "/typemap/reviewTableSchema")
	assert.Equal(t, http.StatusOK, rr.Code)
	res := ReviewTableSchemaResponse{}
	assert.NoError(t, json.Unmarshal(rr.Body.Bytes(), &res))
	assert.NotContains(t, res.DDL, "items_ck1")
	assert.Contains(t, res.DDL, "items_ck2")

	assert.Len(t, sessionState.Conv.SpSchema["t2"].ForeignKeys, 1)
	assert.Len(t, sessionState.Conv.SpSchema["t2"].CheckConstraints, 2)
	assert.Empty(t, sessionState.Conv.InvalidCheckExp["t2"])
}

// The update path drops the foreign key and the check constraint from the
// session and records the check constraint for the report.
func TestUpdateTableSchema_DropColumnWithForeignKeyAndCheck(t *testing.T) {
	sessionState := session.GetSessionState()
	sessionState.Conv = dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk()}, []string{"(item_id > 0)", "(lo <= hi)"})
	sessionState.Driver = constants.SQLSERVER

	rr := dropColumnRequest(t, UpdateTableSchema, "/typemap/table")
	assert.Equal(t, http.StatusOK, rr.Code)

	sp := sessionState.Conv.SpSchema["t2"]
	assert.Empty(t, sp.ForeignKeys)
	if assert.Len(t, sp.CheckConstraints, 1) {
		assert.Equal(t, "items_ck2", sp.CheckConstraints[0].Name)
	}
	assert.NotContains(t, sessionState.Conv.UsedNames, "child_fk")
	assert.NotContains(t, sessionState.Conv.UsedNames, "items_ck1")
	assert.Equal(t, []internal.InvalidCheckExp{{IssueType: internal.ColumnNotFound, Expression: "(item_id > 0)"}}, sessionState.Conv.InvalidCheckExp["t2"])
}

// tableIssueDescriptions returns the descriptions of all issues in the report.
func tableIssueDescriptions(conv *internal.Conv) []string {
	var descriptions []string
	for _, tr := range reports.AnalyzeTables(conv, nil) {
		for _, body := range tr.Body {
			for _, issue := range body.IssueBody {
				descriptions = append(descriptions, issue.Description)
			}
		}
	}
	return descriptions
}

// withIndexes adds the indexes to the child table and recomputes the used names.
func withIndexes(conv *internal.Conv, indexes ...ddl.CreateIndex) *internal.Conv {
	sp := conv.SpSchema["t2"]
	sp.Indexes = indexes
	conv.SpSchema["t2"] = sp
	conv.UsedNames = internal.ComputeUsedNames(conv)
	return conv
}

func uniqueLoHiIndex() ddl.CreateIndex {
	return ddl.CreateIndex{Id: "i1", Name: "child_lo_hi_uq", TableId: "t2", Unique: true, Keys: []ddl.IndexKey{{ColId: "c4", Order: 1}, {ColId: "c5", Order: 2}}}
}

func noteStoringIndex() ddl.CreateIndex {
	return ddl.CreateIndex{Id: "i2", Name: "child_note_idx", TableId: "t2", Keys: []ddl.IndexKey{{ColId: "c6", Order: 1}}, StoredColumnIds: []string{"c5", "c4"}}
}

// Dropping a key column of an index drops the whole index, frees its name and
// reports it. An index that only stores the column keeps its keys.
func TestRemoveColumn_SecondaryIndexKeyColumn(t *testing.T) {
	conv := withIndexes(dropTestConv(constants.DIALECT_GOOGLESQL, nil, nil), uniqueLoHiIndex(), noteStoringIndex())
	RemoveColumn("t2", "c5", conv)

	indexes := conv.SpSchema["t2"].Indexes
	if assert.Len(t, indexes, 1) {
		assert.Equal(t, "child_note_idx", indexes[0].Name)
		assert.Equal(t, []string{"c4"}, indexes[0].StoredColumnIds)
	}
	assert.NotContains(t, conv.UsedNames, "child_lo_hi_uq")
	assert.Contains(t, conv.UsedNames, "child_note_idx")
	assert.Equal(t, []internal.DroppedDependent{{Kind: internal.DroppedIndex, Name: "child_lo_hi_uq", ColumnName: "hi"}}, conv.DroppedDependents["t2"])
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)
	descriptions := tableIssueDescriptions(conv)
	assert.Contains(t, descriptions, "Table 'child': Index 'child_lo_hi_uq' was dropped because its column 'hi' was deleted")
	for _, d := range descriptions {
		assert.NotContains(t, d, "child_note_idx")
	}
}

// Dropping a column that an index only stores removes it from the stored
// columns, keeps the index, and reports nothing. Dropping the only key column
// drops the index instead of leaving an index without keys.
func TestRemoveColumn_SecondaryIndexStoredColumn(t *testing.T) {
	conv := withIndexes(dropTestConv(constants.DIALECT_GOOGLESQL, nil, nil), noteStoringIndex())
	RemoveColumn("t2", "c4", conv)

	indexes := conv.SpSchema["t2"].Indexes
	if assert.Len(t, indexes, 1) {
		assert.Equal(t, []ddl.IndexKey{{ColId: "c6", Order: 1}}, indexes[0].Keys)
		assert.Equal(t, []string{"c5"}, indexes[0].StoredColumnIds)
	}
	assert.Empty(t, conv.DroppedDependents)
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)

	// The last stored column leaves no STORING clause.
	RemoveColumn("t2", "c5", conv)
	if assert.Len(t, conv.SpSchema["t2"].Indexes, 1) {
		assert.Nil(t, conv.SpSchema["t2"].Indexes[0].StoredColumnIds)
	}
	assert.NotContains(t, GetSpannerTableDDL(conv.SpSchema["t2"], conv.SpDialect, constants.SQLSERVER), "STORING")

	RemoveColumn("t2", "c6", conv)
	assert.Empty(t, conv.SpSchema["t2"].Indexes)
	assert.NotContains(t, conv.UsedNames, "child_note_idx")
	assert.Equal(t, []internal.DroppedDependent{{Kind: internal.DroppedIndex, Name: "child_note_idx", ColumnName: "note"}}, conv.DroppedDependents["t2"])
}

// A foreign key dropped because one of its columns, or a column it references,
// was deleted is reported on the table that has the foreign key.
func TestRemoveColumn_ForeignKeyDropReported(t *testing.T) {
	t.Run("child column", func(t *testing.T) {
		conv := dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk(), noteFk()}, nil)
		RemoveColumn("t2", "c3", conv)

		assert.Equal(t, []internal.DroppedDependent{{Kind: internal.DroppedForeignKey, Name: "CHILD_FK", ColumnName: "item_id"}}, conv.DroppedDependents["t2"])
		assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)
		assert.Contains(t, tableIssueDescriptions(conv), "Table 'child': Foreign key 'CHILD_FK' was dropped because its column 'item_id' was deleted")
	})
	t.Run("referenced parent column", func(t *testing.T) {
		conv := dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk(), regionFk()}, nil)
		RemoveColumn("t1", "p2", conv)

		assert.Equal(t, []internal.DroppedDependent{{Kind: internal.DroppedForeignKey, Name: "CHILD_FK", ColumnName: "item_id", ReferTableName: "parent"}}, conv.DroppedDependents["t2"])
		assert.Empty(t, conv.DroppedDependents["t1"])
		assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)
		assert.NotContains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.DependentObjectDropped)
		assert.Contains(t, tableIssueDescriptions(conv), "Table 'child': Foreign key 'CHILD_FK' was dropped because its referenced column 'item_id' of table 'parent' was deleted")
	})
}

// A function whose name is the dropped column's name is not a reference to
// the column, so the check constraint is kept; the column used as a function
// argument is still found.
func TestRemoveColumn_CheckConstraintFunctionName(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			names := map[string]string{"c1": "code", "c2": "length"}
			conv := renameTestConvDialect(dialect, names, names, []string{"(LENGTH(code) > 0)", "(LENGTH (code) < 10)", "(LENGTH(length) > 0)"})
			RemoveColumn("t1", "c2", conv)

			var kept []string
			for _, cc := range conv.SpSchema["t1"].CheckConstraints {
				kept = append(kept, cc.Expr)
			}
			assert.Equal(t, []string{"(LENGTH(code) > 0)", "(LENGTH (code) < 10)"}, kept)
			assert.Equal(t, []internal.InvalidCheckExp{{IssueType: internal.ColumnNotFound, Expression: "(LENGTH(length) > 0)"}}, conv.InvalidCheckExp["t1"])
		})
	}
}

// The review (dry run) path shows the table without the dropped index and
// foreign key, and leaves the session unchanged.
func TestReviewTableSchema_DropColumnWithIndex(t *testing.T) {
	sessionState := session.GetSessionState()
	idx := ddl.CreateIndex{Id: "i3", Name: "child_item_idx", TableId: "t2", Keys: []ddl.IndexKey{{ColId: "c3", Order: 1}}}
	sessionState.Conv = withIndexes(dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk()}, nil), idx)
	sessionState.Driver = constants.SQLSERVER

	rr := dropColumnRequest(t, ReviewTableSchema, "/typemap/reviewTableSchema")
	assert.Equal(t, http.StatusOK, rr.Code)
	res := ReviewTableSchemaResponse{}
	assert.NoError(t, json.Unmarshal(rr.Body.Bytes(), &res))
	assert.NotContains(t, res.DDL, "child_item_idx")
	assert.NotContains(t, res.DDL, "CHILD_FK")

	assert.Len(t, sessionState.Conv.SpSchema["t2"].Indexes, 1)
	assert.Len(t, sessionState.Conv.SpSchema["t2"].ForeignKeys, 1)
	assert.Empty(t, sessionState.Conv.DroppedDependents)
	assert.NotContains(t, sessionState.Conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)
	assert.Contains(t, sessionState.Conv.UsedNames, "child_item_idx")
}

// The update path drops the index and the foreign key from the session and
// records both for the report.
func TestUpdateTableSchema_DropColumnWithIndex(t *testing.T) {
	sessionState := session.GetSessionState()
	idx := ddl.CreateIndex{Id: "i3", Name: "child_item_idx", TableId: "t2", Keys: []ddl.IndexKey{{ColId: "c3", Order: 1}}}
	sessionState.Conv = withIndexes(dropTestConv(constants.DIALECT_GOOGLESQL, []ddl.Foreignkey{compositeFk()}, nil), idx)
	sessionState.Driver = constants.SQLSERVER

	rr := dropColumnRequest(t, UpdateTableSchema, "/typemap/table")
	assert.Equal(t, http.StatusOK, rr.Code)

	assert.Empty(t, sessionState.Conv.SpSchema["t2"].Indexes)
	assert.NotContains(t, sessionState.Conv.UsedNames, "child_item_idx")
	assert.ElementsMatch(t, []internal.DroppedDependent{
		{Kind: internal.DroppedIndex, Name: "child_item_idx", ColumnName: "item_id"},
		{Kind: internal.DroppedForeignKey, Name: "CHILD_FK", ColumnName: "item_id"},
	}, sessionState.Conv.DroppedDependents["t2"])
	assert.Contains(t, sessionState.Conv.SchemaIssues["t2"].TableLevelIssues, internal.DependentObjectDropped)
}
