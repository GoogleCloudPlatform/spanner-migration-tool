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
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

// temporalInfoSchema is a source with temporal tables and masked columns.
type temporalInfoSchema struct {
	InfoSchema
	temporal map[string]schema.TemporalTable
	masked   map[string]map[string]string
}

func (s temporalInfoSchema) GetTemporalTables() (map[string]schema.TemporalTable, error) {
	return s.temporal, nil
}

func (s temporalInfoSchema) GetMaskedColumns() (map[string]map[string]string, error) {
	return s.masked, nil
}

// reportIssues converts the source schema and returns the report issues of
// each table, by Spanner table name, and the table reports.
func reportIssues(t *testing.T, conv *internal.Conv) (map[string][]string, map[string]reports.TableReport) {
	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(ddl.Type{Name: ddl.String, Len: 50}, []internal.SchemaIssue(nil))
	ss := SchemaToSpannerImpl{}
	for _, srcTable := range conv.SrcSchema {
		assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))
	}
	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.SQLSERVER, "testdb", conv, nil, true, true)
	issues := map[string][]string{}
	tables := map[string]reports.TableReport{}
	for _, tr := range rep.TableReports {
		tables[tr.SpTableName] = tr
		for _, i := range tr.Issues {
			for _, l := range i.IssueList {
				issues[tr.SpTableName] = append(issues[tr.SpTableName], l.Description)
			}
		}
	}
	return issues, tables
}

// TestTemporalTableAndMaskingReported checks that the period and system
// versioning of a temporal table, the link of its history table, and the
// masking of a column are reported, and that the tables are not rated as
// mapped cleanly.
func TestTemporalTableAndMaskingReported(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	col := func(id, name string) schema.Column {
		return schema.Column{Id: id, Name: name, NotNull: true, Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}}
	}
	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "contracts", Schema: "dbo", ColIds: []string{"c1", "c2", "c5", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs:     map[string]schema.Column{"c1": col("c1", "id"), "c2": col("c2", "valid_from"), "c5": col("c5", "valid_to"), "c3": col("c3", "secret")},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "contracts_history", Schema: "dbo", ColIds: []string{"c4"},
		PrimaryKeys: []schema.Key{{ColId: "c4", Order: 1}},
		ColDefs:     map[string]schema.Column{"c4": col("c4", "id")},
	}
	src := temporalInfoSchema{
		temporal: map[string]schema.TemporalTable{
			"dbo.contracts":         {Periods: []schema.TemporalPeriod{{Name: "SYSTEM_TIME", StartColumn: "valid_from", EndColumn: "valid_to"}}, HistoryTable: "dbo.contracts_history"},
			"dbo.contracts_history": {HistoryOf: "dbo.contracts"},
		},
		masked: map[string]map[string]string{"dbo.contracts": {"secret": "default()"}},
	}
	annotateTemporalTables(conv, src)
	annotateMaskedColumns(conv, src)
	assert.Equal(t, "default()", conv.SrcSchema["t1"].ColDefs["c3"].MaskingFunction)

	issues, tables := reportIssues(t, conv)
	brief := "Spanner has no temporal tables"
	assert.ElementsMatch(t, []string{
		"Table 'contracts': The temporal period 'SYSTEM_TIME' ('valid_from', 'valid_to') and system versioning with history table 'dbo.contracts_history' are not migrated: the period columns are plain columns that Spanner does not maintain, and old rows are not copied to the history table. " + brief,
		"Table 'contracts': The dynamic data masking of column 'secret' (default()) is not migrated. Spanner has no column masking, so users who saw only masked values in the source can read the stored values. Protect masked columns another way, e.g. with fine-grained access control",
	}, issues["contracts"])
	assert.Equal(t, []string{
		"Table 'contracts_history': This is the history table of system-versioned table 'dbo.contracts'. It is migrated as a plain table with no link to that table, and Spanner does not add old rows to it. " + brief,
	}, issues["contracts_history"])
	for _, name := range []string{"contracts", "contracts_history"} {
		assert.NotEqual(t, "EXCELLENT", tables[name].SchemaReport.Rating, name)
	}
}

// TestOraclePeriodReported checks that each Oracle period of a table is
// reported, including one kept in hidden columns, and that the check
// constraints Oracle created for them are dropped, not reported as
// constraints on a missing column.
func TestOraclePeriodReported(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "CONTRACTS", Schema: "REPRO", ColIds: []string{"c1", "c2", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"c2": {Id: "c2", Name: "VALID_FROM", Type: schema.Type{Name: "TIMESTAMP"}},
			"c3": {Id: "c3", Name: "VALID_TO", Type: schema.Type{Name: "TIMESTAMP"}},
		},
		CheckConstraints: []schema.CheckConstraint{
			{Id: "ck1", Name: "VALID_TIMEF425B0", Expr: "((VALID_FROM < VALID_TO) and (VALID_TIME > 0))"},
			{Id: "ck2", Name: "ID_POSITIVE", Expr: "(ID > 0)"},
			{Id: "ck3", Name: "BOOKED_TIME3A1C2D", Expr: "((BOOKED_TIME_START < BOOKED_TIME_END) and (BOOKED_TIME > 0))"},
		},
	}
	annotateTemporalTables(conv, temporalInfoSchema{temporal: map[string]schema.TemporalTable{
		"REPRO.CONTRACTS": {Periods: []schema.TemporalPeriod{
			{Name: "VALID_TIME", StartColumn: "VALID_FROM", EndColumn: "VALID_TO", CheckConstraint: "VALID_TIMEF425B0"},
			{Name: "BOOKED_TIME", StartColumn: "BOOKED_TIME_START", EndColumn: "BOOKED_TIME_END", CheckConstraint: "BOOKED_TIME3A1C2D"},
		}},
	}})
	assert.Equal(t, []schema.CheckConstraint{{Id: "ck2", Name: "ID_POSITIVE", Expr: "(ID > 0)"}}, conv.SrcSchema["t1"].CheckConstraints)

	issues, _ := reportIssues(t, conv)
	assert.Equal(t, []string{
		"Table 'CONTRACTS': The temporal period 'VALID_TIME' ('VALID_FROM', 'VALID_TO') is not migrated: the period columns are plain columns that Spanner does not maintain, and queries by period are not supported. " +
			"The temporal period 'BOOKED_TIME' ('BOOKED_TIME_START', 'BOOKED_TIME_END') is not migrated: its start and end columns are hidden columns of the source table, so they and their values are not migrated, and queries by period are not supported. Spanner has no temporal tables",
	}, issues["CONTRACTS"])
}

// TestHiddenSystemVersionedPeriodReported checks that a system-versioned
// table whose period columns are HIDDEN (and so not read) is reported with
// both the hidden columns and the history table link, and that the temporal
// warning does not push the warning count above the column count.
func TestHiddenSystemVersionedPeriodReported(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "contracts", Schema: "dbo", ColIds: []string{"c1"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "id", NotNull: true, Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}, Collation: "Latin1_General_CS_AS"},
		},
	}
	annotateTemporalTables(conv, temporalInfoSchema{temporal: map[string]schema.TemporalTable{
		"dbo.contracts": {Periods: []schema.TemporalPeriod{{Name: "SYSTEM_TIME", StartColumn: "valid_from", EndColumn: "valid_to"}}, HistoryTable: "dbo.contracts_history"},
	}})

	issues, _ := reportIssues(t, conv)
	assert.Contains(t, issues["contracts"],
		"Table 'contracts': The temporal period 'SYSTEM_TIME' ('valid_from', 'valid_to') and system versioning with history table 'dbo.contracts_history' are not migrated: its start and end columns are hidden columns of the source table, so they and their values are not migrated, and old rows are not copied to the history table. Spanner has no temporal tables")

	// One column with a collation warning: the temporal warning must not
	// make the warning count exceed the column count (negative percentage).
	_, cols, warnings := reports.AnalyzeCols(conv, "t1")
	assert.Equal(t, int64(1), cols)
	assert.Equal(t, int64(1), warnings)
}
