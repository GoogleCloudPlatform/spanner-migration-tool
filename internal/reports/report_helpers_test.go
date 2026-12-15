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

package reports

import (
	"fmt"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

type testCol struct {
	name    string
	srcType schema.Type
	spType  ddl.Type
	issue   internal.SchemaIssue
}

// batchedIssueDescriptions builds a table with the given columns and returns
// the report descriptions for that table.
func batchedIssueDescriptions(cols []testCol) []string {
	tableId := "t1"
	conv := internal.MakeConv()
	srcTable := schema.Table{Name: "events", Id: tableId, ColDefs: map[string]schema.Column{}}
	spTable := ddl.CreateTable{Name: "events", Id: tableId, ColDefs: map[string]ddl.ColumnDef{}}
	issues := map[string][]internal.SchemaIssue{}
	for idx, c := range cols {
		colId := fmt.Sprintf("c%d", idx)
		srcTable.ColIds = append(srcTable.ColIds, colId)
		srcTable.ColDefs[colId] = schema.Column{Name: c.name, Id: colId, Type: c.srcType}
		spTable.ColIds = append(spTable.ColIds, colId)
		spTable.ColDefs[colId] = ddl.ColumnDef{Name: c.name, Id: colId, T: c.spType}
		issues[colId] = []internal.SchemaIssue{c.issue}
	}
	conv.SrcSchema[tableId] = srcTable
	conv.SpSchema[tableId] = spTable
	var descriptions []string
	for _, body := range buildTableReportBody(conv, tableId, issues, spTable, srcTable, nil, nil, nil) {
		for _, issue := range body.IssueBody {
			descriptions = append(descriptions, issue.Description)
		}
	}
	return descriptions
}

func TestBatchedIssuesListAllColumns(t *testing.T) {
	timeType := schema.Type{Name: "time"}
	yearType := schema.Type{Name: "year"}
	intType := schema.Type{Name: "int"}
	smallintType := schema.Type{Name: "smallint"}
	datetime2 := schema.Type{Name: "datetime2"}
	smalldatetime := schema.Type{Name: "smalldatetime"}
	strMax := ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
	int64Type := ddl.Type{Name: ddl.Int64}
	tsType := ddl.Type{Name: ddl.Timestamp}
	tests := []struct {
		name     string
		cols     []testCol
		expected []string
	}{
		{
			name:     "Time same types",
			cols:     []testCol{{"t3", timeType, strMax, internal.Time}, {"t7", timeType, strMax, internal.Time}},
			expected: []string{"Table 'events': Columns 't3', 't7' of type time are mapped to string(max). Spanner does not support time/year types"},
		},
		{
			name:     "Time mixed types",
			cols:     []testCol{{"t3", timeType, strMax, internal.Time}, {"y1", yearType, strMax, internal.Time}},
			expected: []string{"Table 'events': Columns 't3' (time mapped to string(max)), 'y1' (year mapped to string(max)). Spanner does not support time/year types"},
		},
		{
			name:     "Time single column",
			cols:     []testCol{{"t3", timeType, strMax, internal.Time}},
			expected: []string{"Table 'events': Column 't3' of type time is mapped to string(max). Spanner does not support time/year types"},
		},
		{
			name:     "Widened same types",
			cols:     []testCol{{"a", intType, int64Type, internal.Widened}, {"b", intType, int64Type, internal.Widened}},
			expected: []string{"Table 'events': Some columns will consume more storage in Spanner: columns 'a', 'b' of type int are mapped to int64"},
		},
		{
			name:     "Widened mixed types",
			cols:     []testCol{{"a", intType, int64Type, internal.Widened}, {"b", smallintType, int64Type, internal.Widened}},
			expected: []string{"Table 'events': Some columns will consume more storage in Spanner: columns 'a' (int mapped to int64), 'b' (smallint mapped to int64)"},
		},
		{
			name:     "Widened source types containing TO (#1562)",
			cols:     []testCol{{"DS", schema.Type{Name: "INTERVAL DAY(3) TO SECOND(2)"}, strMax, internal.Widened}, {"YM", schema.Type{Name: "INTERVAL YEAR(4) TO MONTH"}, strMax, internal.Widened}},
			expected: []string{"Table 'events': Some columns will consume more storage in Spanner: columns 'DS' (INTERVAL DAY(3) TO SECOND(2) mapped to string(max)), 'YM' (INTERVAL YEAR(4) TO MONTH mapped to string(max))"},
		},
		{
			name:     "Datetime same types",
			cols:     []testCol{{"d1", datetime2, tsType, internal.Datetime}, {"d2", datetime2, tsType, internal.Datetime}},
			expected: []string{"Some columns have a source DB type without a time zone in table 'events': columns 'd1', 'd2' of type datetime2 are mapped to timestamp. " + IssueDB[internal.Datetime].Brief},
		},
		{
			name:     "Datetime mixed types",
			cols:     []testCol{{"d1", datetime2, tsType, internal.Datetime}, {"d2", smalldatetime, tsType, internal.Datetime}},
			expected: []string{"Some columns have a source DB type without a time zone in table 'events': columns 'd1' (datetime2 mapped to timestamp), 'd2' (smalldatetime mapped to timestamp). " + IssueDB[internal.Datetime].Brief},
		},
		{
			name:     "TimestampOffsetDropped mixed types (#1489)",
			cols:     []testCol{{"a", schema.Type{Name: "datetimeoffset"}, tsType, internal.TimestampOffsetDropped}, {"b", schema.Type{Name: "TIMESTAMP(6) WITH TIME ZONE"}, tsType, internal.TimestampOffsetDropped}},
			expected: []string{"Some columns have a source DB type with a time zone offset in table 'events': columns 'a' (datetimeoffset mapped to timestamp), 'b' (TIMESTAMP(6) WITH TIME ZONE mapped to timestamp). " + IssueDB[internal.TimestampOffsetDropped].Brief},
		},
		{
			name:     "Timestamp",
			cols:     []testCol{{"a", schema.Type{Name: "timestamp"}, tsType, internal.Timestamp}, {"b", schema.Type{Name: "timestamp"}, tsType, internal.Timestamp}},
			expected: []string{"Some columns have source DB type 'timestamp without timezone' which is mapped to Spanner type timestamp in table 'events': columns 'a', 'b'. " + IssueDB[internal.Timestamp].Brief},
		},
		{
			name:     "DefaultValue",
			cols:     []testCol{{"a", intType, int64Type, internal.DefaultValue}, {"b", intType, int64Type, internal.DefaultValue}},
			expected: []string{IssueDB[internal.DefaultValue].Brief + " for table 'events': columns 'a', 'b'"},
		},
		{
			name:     "DefaultValueError",
			cols:     []testCol{{"a", intType, int64Type, internal.DefaultValueError}, {"b", intType, int64Type, internal.DefaultValueError}},
			expected: []string{IssueDB[internal.DefaultValueError].Brief + " for table 'events': columns 'a', 'b'"},
		},
		{
			name: "GeneratedColumnValueError stays per column",
			cols: []testCol{{"a", intType, int64Type, internal.GeneratedColumnValueError}, {"b", intType, int64Type, internal.GeneratedColumnValueError}},
			expected: []string{
				IssueDB[internal.GeneratedColumnValueError].Brief + " for table 'events' e.g. column 'a'",
				IssueDB[internal.GeneratedColumnValueError].Brief + " for table 'events' e.g. column 'b'",
			},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, batchedIssueDescriptions(tc.cols))
		})
	}
}

func TestBatchedIssuesCapColumnList(t *testing.T) {
	var cols []testCol
	for idx := 0; idx < 12; idx++ {
		cols = append(cols, testCol{fmt.Sprintf("c%02d", idx), schema.Type{Name: "int"}, ddl.Type{Name: ddl.Int64}, internal.Widened})
	}
	expected := []string{"Table 'events': Some columns will consume more storage in Spanner: columns 'c00', 'c01', 'c02', 'c03', 'c04', 'c05', 'c06', 'c07', 'c08', 'c09' and 2 more of type int are mapped to int64"}
	assert.Equal(t, expected, batchedIssueDescriptions(cols))
}

func TestHasSchemaIssue(t *testing.T) {
	issues := []internal.SchemaIssue{internal.NumericIndexNotSupported, internal.ForeignKeyTypeMismatch}
	assert.True(t, hasSchemaIssue(issues, internal.NumericIndexNotSupported))
	assert.True(t, hasSchemaIssue(issues, internal.ForeignKeyTypeMismatch))
	assert.False(t, hasSchemaIssue(issues, internal.ForeignKeyColumnTypeAligned))
	assert.False(t, hasSchemaIssue(nil, internal.NumericIndexNotSupported))
}

func TestSkippedPGNumericIndexIssues(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL

	tableId := "t1"
	conv.SrcSchema[tableId] = schema.Table{
		Name: "orders",
		Id:   tableId,
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "id"},
			"c2": {Id: "c2", Name: "amount"},
			"c3": {Id: "c3", Name: "tax"},
			"c4": {Id: "c4", Name: "code"},
			"c5": {Id: "c5", Name: "pk_num"},
		},
		Indexes: []schema.Index{
			// Skipped non-unique index on single NUMERIC column -> reported.
			{Id: "i1", Name: "ix_amount", Unique: false, Keys: []schema.Key{{ColId: "c2"}}},
			// Skipped UNIQUE index on composite (NUMERIC, INT64, NUMERIC) -> reported with NUMERIC columns only.
			{Id: "i2", Name: "uq_amount_tax", Unique: true, Keys: []schema.Key{{ColId: "c2"}, {ColId: "c1"}, {ColId: "c3"}}},
			// Still present in SpSchema -> ignored.
			{Id: "i3", Name: "ix_kept", Unique: false, Keys: []schema.Key{{ColId: "c2"}}},
			// Disabled in source -> ignored (reported separately via DisabledObjectSkipped).
			{Id: "i4", Name: "ix_disabled", Unique: false, Keys: []schema.Key{{ColId: "c2"}}},
			// Promoted UNIQUE index used as PK -> ignored.
			{Id: "i5", Name: "uq_promoted_pk", Unique: true, Keys: []schema.Key{{ColId: "c5"}}},
			// Skipped index with no NUMERIC columns -> ignored.
			{Id: "i6", Name: "ix_code", Unique: false, Keys: []schema.Key{{ColId: "c4"}}},
			// Missing key column in SpSchema -> ignored.
			{Id: "i7", Name: "ix_missing_col", Unique: false, Keys: []schema.Key{{ColId: "c_missing"}}},
		},
		DisabledIndexes: []string{"ix_disabled"},
	}
	conv.SpSchema[tableId] = ddl.CreateTable{
		Name: "orders",
		Id:   tableId,
		ColDefs: map[string]ddl.ColumnDef{
			"c1": {Id: "c1", Name: "id", T: ddl.Type{Name: ddl.Int64}},
			"c2": {Id: "c2", Name: "amount", T: ddl.Type{Name: ddl.Numeric}},
			"c3": {Id: "c3", Name: "tax", T: ddl.Type{Name: ddl.Numeric}},
			"c4": {Id: "c4", Name: "code", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
			"c5": {Id: "c5", Name: "pk_num", T: ddl.Type{Name: ddl.Numeric}},
		},
		Indexes: []ddl.CreateIndex{
			{Id: "i3", Name: "ix_kept", TableId: tableId, Keys: []ddl.IndexKey{{ColId: "c2"}}},
		},
	}
	conv.UniquePKey[tableId] = []string{"c5"}

	got := skippedPGNumericIndexIssues(conv, tableId)
	expected := []Issue{
		{
			Category:    IssueDB[internal.NumericIndexNotSupported].Category,
			Description: "Table 'orders': Index 'ix_amount' on column(s) 'amount' was skipped because " + IssueDB[internal.NumericIndexNotSupported].Brief,
		},
		{
			Category:    IssueDB[internal.NumericIndexNotSupported].Category,
			Description: "Table 'orders': UNIQUE index 'uq_amount_tax' on column(s) 'amount, tax' was skipped because " + IssueDB[internal.NumericIndexNotSupported].Brief,
		},
	}
	assert.Equal(t, expected, got)
}

func TestSkippedIncompatibleFKIssues(t *testing.T) {
	buildConv := func(dialect string) *internal.Conv {
		conv := internal.MakeConv()
		conv.SpDialect = dialect

		conv.SpSchema["parent"] = ddl.CreateTable{
			Name: "parents",
			Id:   "parent",
			ColDefs: map[string]ddl.ColumnDef{
				"p_num": {Id: "p_num", Name: "id_num", T: ddl.Type{Name: ddl.Numeric}},
				"p_int": {Id: "p_int", Name: "id_int", T: ddl.Type{Name: ddl.Int64}},
				"p_str": {Id: "p_str", Name: "code", T: ddl.Type{Name: ddl.String, Len: 50}},
			},
		}
		conv.SrcSchema["child"] = schema.Table{
			Name: "children",
			Id:   "child",
			ForeignKeys: []schema.ForeignKey{
				// Type mismatch: INT64/INT8 vs NUMERIC -> reported.
				{Id: "fk1", Name: "fk_type_mismatch", ColIds: []string{"c_int"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
				// Array-ness mismatch: ARRAY<INT64> vs INT64 -> reported.
				{Id: "fk2", Name: "fk_array_mismatch", ColIds: []string{"c_int_arr"}, ReferTableId: "parent", ReferColumnIds: []string{"p_int"}},
				// NUMERIC -> NUMERIC: compatible in GoogleSQL, unsupported in PG -> reported only in PG.
				{Id: "fk3", Name: "fk_pg_numeric", ColIds: []string{"c_num"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
				// Composite FK with two incompatible columns -> both reasons joined with "; ".
				{Id: "fk4", Name: "fk_composite", ColIds: []string{"c_int", "c_num"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num", "p_int"}},
				// Still present in SpSchema -> ignored.
				{Id: "fk5", Name: "fk_kept", ColIds: []string{"c_int"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
				// Disabled in source -> ignored.
				{Id: "fk6", Name: "fk_disabled", ColIds: []string{"c_int"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
				// Missing parent table -> ignored.
				{Id: "fk7", Name: "fk_missing_parent", ColIds: []string{"c_int"}, ReferTableId: "missing", ReferColumnIds: []string{"p_int"}},
				// Mismatched column list length -> ignored.
				{Id: "fk8", Name: "fk_bad_arity", ColIds: []string{"c_int", "c_num"}, ReferTableId: "parent", ReferColumnIds: []string{"p_int"}},
				// Missing child column -> ignored.
				{Id: "fk9", Name: "fk_missing_col", ColIds: []string{"c_missing"}, ReferTableId: "parent", ReferColumnIds: []string{"p_int"}},
				// Compatible same-type different-length FK (STRING(10) -> STRING(50)) -> ignored.
				{Id: "fk10", Name: "fk_diff_len", ColIds: []string{"c_str"}, ReferTableId: "parent", ReferColumnIds: []string{"p_str"}},
			},
			DisabledForeignKeys: []string{"fk_disabled"},
		}
		conv.SpSchema["child"] = ddl.CreateTable{
			Name: "children",
			Id:   "child",
			ColDefs: map[string]ddl.ColumnDef{
				"c_int":     {Id: "c_int", Name: "p_id", T: ddl.Type{Name: ddl.Int64}},
				"c_int_arr": {Id: "c_int_arr", Name: "p_ids", T: ddl.Type{Name: ddl.Int64, IsArray: true}},
				"c_num":     {Id: "c_num", Name: "p_num", T: ddl.Type{Name: ddl.Numeric}},
				"c_str":     {Id: "c_str", Name: "p_code", T: ddl.Type{Name: ddl.String, Len: 10}},
			},
			ForeignKeys: []ddl.Foreignkey{
				{Id: "fk5", Name: "fk_kept", ColIds: []string{"c_int"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
			},
		}
		return conv
	}

	t.Run("GoogleSQL", func(t *testing.T) {
		got := skippedIncompatibleFKIssues(buildConv(constants.DIALECT_GOOGLESQL), "child")
		expected := []Issue{
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_type_mismatch' was skipped because column 'p_id' (INT64) does not match referenced column 'parents.id_num' (NUMERIC)",
			},
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_array_mismatch' was skipped because column 'p_ids' (ARRAY<INT64>) does not match referenced column 'parents.id_int' (INT64)",
			},
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_composite' was skipped because column 'p_id' (INT64) does not match referenced column 'parents.id_num' (NUMERIC); column 'p_num' (NUMERIC) does not match referenced column 'parents.id_int' (INT64)",
			},
		}
		assert.Equal(t, expected, got)
	})

	t.Run("PostgreSQL", func(t *testing.T) {
		got := skippedIncompatibleFKIssues(buildConv(constants.DIALECT_POSTGRESQL), "child")
		expected := []Issue{
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_type_mismatch' was skipped because column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC)",
			},
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_array_mismatch' was skipped because column 'p_ids' (VARCHAR(2621440)) does not match referenced column 'parents.id_int' (INT8)",
			},
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_pg_numeric' was skipped because Spanner PostgreSQL does not support foreign keys on NUMERIC column 'p_num' referencing 'parents.id_num'",
			},
			{
				Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
				Description: "Table 'children': Foreign Key 'fk_composite' was skipped because column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC); column 'p_num' (NUMERIC) does not match referenced column 'parents.id_int' (INT8)",
			},
		}
		assert.Equal(t, expected, got)
	})
}

func TestBuildTableReportBody_SkippedNumericIndexAndIncompatibleFK(t *testing.T) {
	run := func(dialect string, tableLevelIssues []internal.SchemaIssue) []Issue {
		conv := internal.MakeConv()
		conv.SpDialect = dialect

		conv.SpSchema["parent"] = ddl.CreateTable{
			Name: "parents",
			Id:   "parent",
			ColDefs: map[string]ddl.ColumnDef{
				"p1": {Id: "p1", Name: "id", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
			},
		}
		srcChild := schema.Table{
			Name:   "children",
			Id:     "child",
			ColIds: []string{"c1", "c2", "c3"},
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "id", Type: schema.Type{Name: "int"}},
				"c2": {Id: "c2", Name: "amount", Type: schema.Type{Name: "numeric"}},
				"c3": {Id: "c3", Name: "parent_id", Type: schema.Type{Name: "int"}},
			},
			Indexes: []schema.Index{
				{Id: "i1", Name: "ix_amount", Keys: []schema.Key{{ColId: "c2"}}},
			},
			ForeignKeys: []schema.ForeignKey{
				{Id: "fk1", Name: "fk_parent", ColIds: []string{"c3"}, ReferTableId: "parent", ReferColumnIds: []string{"p1"}},
			},
		}
		spChild := ddl.CreateTable{
			Name:   "children",
			Id:     "child",
			ColIds: []string{"c1", "c2", "c3"},
			ColDefs: map[string]ddl.ColumnDef{
				"c1": {Id: "c1", Name: "id", T: ddl.Type{Name: ddl.Int64}},
				"c2": {Id: "c2", Name: "amount", T: ddl.Type{Name: ddl.Numeric}},
				"c3": {Id: "c3", Name: "parent_id", T: ddl.Type{Name: ddl.Int64}},
			},
		}
		conv.SrcSchema["child"] = srcChild
		conv.SpSchema["child"] = spChild

		var issues []Issue
		for _, body := range buildTableReportBody(conv, "child", map[string][]internal.SchemaIssue{}, spChild, srcChild, nil, nil, tableLevelIssues) {
			issues = append(issues, body.IssueBody...)
		}
		return issues
	}

	t.Run("PostgreSQL emits both skipped index and skipped FK warnings", func(t *testing.T) {
		got := run(constants.DIALECT_POSTGRESQL, []internal.SchemaIssue{internal.NumericIndexNotSupported, internal.ForeignKeyTypeMismatch})
		assert.Len(t, got, 2)
		assert.Equal(t, IssueDB[internal.NumericIndexNotSupported].Category, got[0].Category)
		assert.Contains(t, got[0].Description, "Index 'ix_amount' on column(s) 'amount'")
		assert.Equal(t, IssueDB[internal.ForeignKeyTypeMismatch].Category, got[1].Category)
		assert.Contains(t, got[1].Description, "Foreign Key 'fk_parent'")
		assert.Contains(t, got[1].Description, "(INT8)")
	})

	t.Run("GoogleSQL emits skipped FK warning but not PG numeric index warning", func(t *testing.T) {
		got := run(constants.DIALECT_GOOGLESQL, []internal.SchemaIssue{internal.NumericIndexNotSupported, internal.ForeignKeyTypeMismatch})
		assert.Len(t, got, 1)
		assert.Equal(t, IssueDB[internal.ForeignKeyTypeMismatch].Category, got[0].Category)
		assert.Contains(t, got[0].Description, "Foreign Key 'fk_parent'")
		assert.Contains(t, got[0].Description, "(INT64)")
	})

	t.Run("Absent table-level issues emit neither warning", func(t *testing.T) {
		got := run(constants.DIALECT_POSTGRESQL, nil)
		assert.Empty(t, got)
	})
}
