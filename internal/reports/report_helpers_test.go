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
		Indexes: []schema.Index{
			{Id: "i1", Name: "ix_amount", Unique: false, Keys: []schema.Key{{ColId: "c2"}}},
			{Id: "i2", Name: "uq_amount_tax", Unique: true, Keys: []schema.Key{{ColId: "c2"}, {ColId: "c3"}}},
			// User deleted this index in the Web UI (absent from SpSchema AND not in SkippedNumericIndexes) -> must NOT be misreported.
			{Id: "i_user_deleted", Name: "ix_user_deleted", Unique: false, Keys: []schema.Key{{ColId: "c2"}}},
		},
	}
	conv.SpSchema[tableId] = ddl.CreateTable{
		Name: "orders",
		Id:   tableId,
		ColDefs: map[string]ddl.ColumnDef{
			"c1": {Id: "c1", Name: "id", T: ddl.Type{Name: ddl.Int64}},
			"c2": {Id: "c2", Name: "amount_renamed", T: ddl.Type{Name: ddl.Numeric}},
			"c3": {Id: "c3", Name: "tax", T: ddl.Type{Name: ddl.Numeric}},
		},
	}
	conv.SkippedNumericIndexes = map[string][]internal.SkippedNumericIndex{
		tableId: {
			// Resolves current Spanner column name via ColumnIds (survives UI rename).
			{Id: "i1", Name: "ix_amount", Unique: false, ColumnIds: []string{"c2"}, Columns: []string{"amount"}},
			// Composite UNIQUE index with multiple NUMERIC columns.
			{Id: "i2", Name: "uq_amount_tax", Unique: true, ColumnIds: []string{"c2", "c3"}, Columns: []string{"amount", "tax"}},
			// Fallback to Columns snapshot when ColumnIds are missing from SpSchema.
			{Id: "i3", Name: "ix_fallback", Unique: false, ColumnIds: []string{"c_missing"}, Columns: []string{"legacy_amt"}},
			// Empty columns entry -> ignored.
			{Id: "i4", Name: "ix_empty", Unique: false},
		},
	}

	got := skippedPGNumericIndexIssues(conv, tableId)
	expected := []Issue{
		{
			Category:    IssueDB[internal.NumericIndexNotSupported].Category,
			Description: "Table 'orders': Index 'ix_amount' on column(s) 'amount_renamed' was skipped because " + IssueDB[internal.NumericIndexNotSupported].Brief,
		},
		{
			Category:    IssueDB[internal.NumericIndexNotSupported].Category,
			Description: "Table 'orders': UNIQUE index 'uq_amount_tax' on column(s) 'amount_renamed, tax' was skipped because " + IssueDB[internal.NumericIndexNotSupported].Brief,
		},
		{
			Category:    IssueDB[internal.NumericIndexNotSupported].Category,
			Description: "Table 'orders': Index 'ix_fallback' on column(s) 'legacy_amt' was skipped because " + IssueDB[internal.NumericIndexNotSupported].Brief,
		},
	}
	assert.Equal(t, expected, got)
}

func TestSkippedIncompatibleFKIssues(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SrcSchema["child"] = schema.Table{
		Name: "children",
		Id:   "child",
		ForeignKeys: []schema.ForeignKey{
			// User-deleted FK absent from SpSchema and SkippedForeignKeys -> must NOT be misreported.
			{Id: "fk_user_deleted", Name: "fk_user_deleted", ColIds: []string{"c_int"}, ReferTableId: "parent", ReferColumnIds: []string{"p_num"}},
		},
	}
	conv.SpSchema["child"] = ddl.CreateTable{
		Name: "children",
		Id:   "child",
	}
	conv.SkippedForeignKeys = map[string][]internal.SkippedForeignKey{
		"child": {
			{
				Id:      "fk1",
				Name:    "fk_type_mismatch",
				Reasons: []string{"column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC)"},
			},
			{
				Id:   "fk2",
				Name: "fk_composite",
				Reasons: []string{
					"column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC)",
					"Spanner PostgreSQL does not support foreign keys on NUMERIC column 'p_num' referencing 'parents.id_num'",
				},
			},
			// Empty reasons entry -> ignored.
			{Id: "fk3", Name: "fk_empty"},
		},
	}

	got := skippedIncompatibleFKIssues(conv, "child")
	expected := []Issue{
		{
			Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
			Description: "Table 'children': Foreign Key 'fk_type_mismatch' was skipped because column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC)",
		},
		{
			Category:    IssueDB[internal.ForeignKeyTypeMismatch].Category,
			Description: "Table 'children': Foreign Key 'fk_composite' was skipped because column 'p_id' (INT8) does not match referenced column 'parents.id_num' (NUMERIC); Spanner PostgreSQL does not support foreign keys on NUMERIC column 'p_num' referencing 'parents.id_num'",
		},
	}
	assert.Equal(t, expected, got)
}

func TestBuildTableReportBody_SkippedNumericIndexAndIncompatibleFK(t *testing.T) {
	run := func(dialect string, tableLevelIssues []internal.SchemaIssue) []Issue {
		conv := internal.MakeConv()
		conv.SpDialect = dialect

		srcChild := schema.Table{
			Name:   "children",
			Id:     "child",
			ColIds: []string{"c1", "c2", "c3"},
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "id", Type: schema.Type{Name: "int"}},
				"c2": {Id: "c2", Name: "amount", Type: schema.Type{Name: "numeric"}},
				"c3": {Id: "c3", Name: "parent_id", Type: schema.Type{Name: "int"}},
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
		conv.SkippedNumericIndexes = map[string][]internal.SkippedNumericIndex{
			"child": {{Id: "i1", Name: "ix_amount", ColumnIds: []string{"c2"}, Columns: []string{"amount"}}},
		}
		conv.SkippedForeignKeys = map[string][]internal.SkippedForeignKey{
			"child": {{Id: "fk1", Name: "fk_parent", Reasons: []string{"column 'parent_id' does not match referenced column 'parents.id'"}}},
		}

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
	})

	t.Run("GoogleSQL emits skipped FK warning but not PG numeric index warning", func(t *testing.T) {
		got := run(constants.DIALECT_GOOGLESQL, []internal.SchemaIssue{internal.NumericIndexNotSupported, internal.ForeignKeyTypeMismatch})
		assert.Len(t, got, 1)
		assert.Equal(t, IssueDB[internal.ForeignKeyTypeMismatch].Category, got[0].Category)
		assert.Contains(t, got[0].Description, "Foreign Key 'fk_parent'")
	})

	t.Run("Absent table-level issues emit neither warning", func(t *testing.T) {
		got := run(constants.DIALECT_POSTGRESQL, nil)
		assert.Empty(t, got)
	})
}

func TestIdentityOptionsNotMigratedDescription(t *testing.T) {
	tableId, colId := "t1", "c1"
	conv := internal.MakeConv()
	conv.SrcSchema[tableId] = schema.Table{Name: "orders", Id: tableId, ColIds: []string{colId}, ColDefs: map[string]schema.Column{
		colId: {Name: "seq", Id: colId, Type: schema.Type{Name: "bigint"}, IdentitySeed: "1000", IdentityIncrement: "10"},
	}}
	conv.SpSchema[tableId] = ddl.CreateTable{Name: "orders", Id: tableId, ColIds: []string{colId}, ColDefs: map[string]ddl.ColumnDef{
		colId: {Name: "seq", Id: colId, T: ddl.Type{Name: ddl.Int64}},
	}}
	issues := map[string][]internal.SchemaIssue{colId: {internal.IdentityOptionsNotMigrated}}
	var descriptions []string
	for _, body := range buildTableReportBody(conv, tableId, issues, conv.SpSchema[tableId], conv.SrcSchema[tableId], nil, nil, nil) {
		for _, issue := range body.IssueBody {
			descriptions = append(descriptions, issue.Description)
		}
	}
	assert.Equal(t, []string{"Table 'orders': Column 'seq' is an identity column with start value 1000 and increment 10 in the source. " + IssueDB[internal.IdentityOptionsNotMigrated].Brief}, descriptions)
}

func TestIdentityColumnKind(t *testing.T) {
	assert.Equal(t, "an AUTO_INCREMENT column", identityColumnKind(constants.MYSQL))
	assert.Equal(t, "an identity column", identityColumnKind(constants.SQLSERVER))
	assert.Equal(t, "an identity column", identityColumnKind(constants.POSTGRES))
	assert.Equal(t, "an identity column", identityColumnKind(constants.ORACLE))
}

func TestIdentityOptionsText(t *testing.T) {
	tests := []struct {
		name string
		col  schema.Column
		want string
	}{
		{"start value and increment", schema.Column{IdentitySeed: "1000", IdentityIncrement: "10"}, "start value 1000 and increment 10"},
		{"start value only defaults the increment to 1", schema.Column{IdentitySeed: "1000"}, "start value 1000 and increment 1"},
		{"an unreported start value is left out", schema.Column{IdentityIncrement: "-1"}, "increment -1"},
		{"next value for sources without a start value", schema.Column{IdentityNextValue: "1000", IdentityIncrement: "1"}, "next value 1000 and increment 1"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, identityOptionsText(tc.col))
		})
	}
}

func TestCollationIssueBatched(t *testing.T) {
	tableId := "t1"
	conv := internal.MakeConv()
	nvarchar := schema.Type{Name: "nvarchar", Mods: []int64{50}}
	str50 := ddl.Type{Name: ddl.String, Len: 50}
	srcTable := schema.Table{Name: "events", Id: tableId, ColIds: []string{"c0", "c1", "c2"}, ColDefs: map[string]schema.Column{
		"c0": {Name: "code", Id: "c0", Type: nvarchar, Collation: "Latin1_General_CS_AS"},
		"c1": {Name: "plain", Id: "c1", Type: nvarchar},
		"c2": {Name: "name", Id: "c2", Type: nvarchar, Collation: "French_CI_AS"},
	}}
	spTable := ddl.CreateTable{Name: "events", Id: tableId, ColIds: []string{"c0", "c1", "c2"}, ColDefs: map[string]ddl.ColumnDef{
		"c0": {Name: "code", Id: "c0", T: str50},
		"c1": {Name: "plain", Id: "c1", T: str50},
		"c2": {Name: "name", Id: "c2", T: str50},
	}}
	issues := map[string][]internal.SchemaIssue{
		"c0": {internal.CollationNotMigrated},
		"c2": {internal.CollationNotMigrated},
	}
	conv.SrcSchema[tableId] = srcTable
	conv.SpSchema[tableId] = spTable
	conv.SchemaIssues[tableId] = internal.TableIssues{ColumnLevelIssues: issues}

	var descriptions []string
	for _, body := range buildTableReportBody(conv, tableId, issues, spTable, srcTable, nil, nil, nil) {
		for _, issue := range body.IssueBody {
			descriptions = append(descriptions, issue.Description)
		}
	}
	expected := []string{"Table 'events': The source collation of columns 'code' (Latin1_General_CS_AS), 'name' (French_CI_AS) is not migrated. " + IssueDB[internal.CollationNotMigrated].Brief}
	assert.Equal(t, expected, descriptions)

	// Batched: counted as one warning for the table.
	_, _, warnings := AnalyzeCols(conv, tableId)
	assert.Equal(t, int64(1), warnings)
}

func TestSequenceHotspotAndRowDeletionPolicyReport(t *testing.T) {
	tableId := "t1"
	conv := internal.MakeConv()
	srcTable := schema.Table{
		Name:   "EVENTS",
		Id:     tableId,
		ColIds: []string{"c0", "c1", "c2"},
		ColDefs: map[string]schema.Column{
			"c0": {Name: "ID", Id: "c0", Type: schema.Type{Name: "NUMBER", Mods: []int64{10}}, SequenceTrigger: "TRG_EVENTS_BI"},
			"c1": {Name: "ALT_ID", Id: "c1", Type: schema.Type{Name: "NUMBER"}, UnmigratedSequence: "ALT_SEQ"},
			"c2": {Name: "EVENT_TS", Id: "c2", Type: schema.Type{Name: "TIMESTAMP(6)"}, IsRangePartitionKey: true},
		},
	}
	spTable := ddl.CreateTable{
		Name:   "EVENTS",
		Id:     tableId,
		ColIds: []string{"c0", "c1", "c2"},
		ColDefs: map[string]ddl.ColumnDef{
			"c0": {Name: "ID", Id: "c0", T: ddl.Type{Name: ddl.Int64}},
			"c1": {Name: "ALT_ID", Id: "c1", T: ddl.Type{Name: ddl.Numeric}},
			"c2": {Name: "EVENT_TS", Id: "c2", T: ddl.Type{Name: ddl.Timestamp}},
		},
	}
	issues := map[string][]internal.SchemaIssue{
		"c0": {internal.SequenceHotspot},
		"c1": {internal.SequenceHotspot},
		"c2": {internal.RowDeletionPolicySuggestion},
	}
	conv.SrcSchema[tableId] = srcTable
	conv.SpSchema[tableId] = spTable
	conv.SchemaIssues[tableId] = internal.TableIssues{ColumnLevelIssues: issues}

	byHeading := map[string][]string{}
	for _, body := range buildTableReportBody(conv, tableId, issues, spTable, srcTable, nil, nil, nil) {
		for _, issue := range body.IssueBody {
			byHeading[body.Heading] = append(byHeading[body.Heading], issue.Description)
		}
	}

	assert.Len(t, byHeading["Warnings"], 2)
	assert.Contains(t, byHeading["Warnings"][0], "ALT_SEQ")
	assert.Contains(t, byHeading["Warnings"][1], "TRG_EVENTS_BI")

	assert.Equal(t, []string{
		"Table 'EVENTS': Column 'EVENT_TS' is a RANGE partition key in the source database. " + IssueDB[internal.RowDeletionPolicySuggestion].Brief,
	}, byHeading["Suggestion"])

	// Suggestions must not count as warnings or degrade schema rating.
	onlyTTL := map[string][]internal.SchemaIssue{"c2": {internal.RowDeletionPolicySuggestion}}
	conv.SchemaIssues[tableId] = internal.TableIssues{ColumnLevelIssues: onlyTTL}
	_, cols, warnings := AnalyzeCols(conv, tableId)
	assert.Equal(t, int64(3), cols)
	assert.Equal(t, int64(0), warnings)
	rating, _ := RateSchema(cols, warnings, 0, false, false)
	assert.Equal(t, "EXCELLENT", rating)
}
