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
)

// stubNumericToDdl maps NUMBER18 -> INT64, NUMBER19/NUMERIC -> NUMERIC (with
// PG PK conversion via ToPGDialectType), VARCHAR -> STRING(10), DATE -> DATE.
type stubNumericToDdl struct{}

func (stubNumericToDdl) ToSpannerType(conv *internal.Conv, spType string, srcType schema.Type, isPk bool) (ddl.Type, []internal.SchemaIssue) {
	var ty ddl.Type
	var issues []internal.SchemaIssue
	switch srcType.Name {
	case "NUMBER18", "BIGINT", "INT":
		ty = ddl.Type{Name: ddl.Int64}
	case "NUMBER19", "NUMERIC":
		ty = ddl.Type{Name: ddl.Numeric}
		if conv.SpDialect != constants.DIALECT_POSTGRESQL {
			issues = append(issues, internal.Numeric)
		}
	case "VARCHAR10":
		ty = ddl.Type{Name: ddl.String, Len: 10}
	case "VARCHAR50":
		ty = ddl.Type{Name: ddl.String, Len: 50}
	case "RAW16":
		ty = ddl.Type{Name: ddl.Bytes, Len: 16}
	case "RAW32":
		ty = ddl.Type{Name: ddl.Bytes, Len: 32}
	case "DATE":
		ty = ddl.Type{Name: ddl.Date}
	case "INT_ARR":
		ty = ddl.Type{Name: ddl.Int64, IsArray: true}
	default:
		ty = ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
	}
	if conv.SpDialect == constants.DIALECT_POSTGRESQL {
		pgTy, pgIssues := ToPGDialectType(ty, isPk)
		return pgTy, append(issues, pgIssues...)
	}
	return ty, issues
}

func (stubNumericToDdl) GetColumnAutoGen(conv *internal.Conv, autoGenCol ddl.AutoGenCol, colId string, tableId string) (*ddl.AutoGenCol, error) {
	return &autoGenCol, nil
}

func warningsByTable(rep reports.StructuredReport) map[string][]reports.Issue {
	out := map[string][]reports.Issue{}
	for _, tr := range rep.TableReports {
		for _, g := range tr.Issues {
			if g.IssueType == "Warning" || g.IssueType == "Warnings" {
				out[tr.SrcTableName] = append(out[tr.SrcTableName], g.IssueList...)
			}
		}
	}
	return out
}

// #1446, #1466: In PostgreSQL dialect, UNIQUE indexes on NUMERIC columns
// convert the column to VARCHAR with NumericPKNotSupported so the UNIQUE
// constraint migrates (and can be promoted to PK when the table lacks one).
func TestPGDialect_UniqueNumericColumnConvertedToVarcharAndKept(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "ITEMS",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "CODE", NotNull: true, Type: schema.Type{Name: "NUMERIC"}},
		},
		Indexes: []schema.Index{
			{Id: "i1", Name: "ITEMS_CODE_UK", Unique: true, Keys: []schema.Key{{ColId: "c2", Order: 1}}},
		},
	}
	// PK-less table with UNIQUE on NUMERIC: should convert to VARCHAR and promote cleanly.
	conv.SrcSchema["t2"] = schema.Table{
		Id:     "t2",
		Name:   "NO_PK_NUM",
		ColIds: []string{"c3", "c4"},
		ColDefs: map[string]schema.Column{
			"c3": {Id: "c3", Name: "CODE", NotNull: true, Type: schema.Type{Name: "NUMERIC"}},
			"c4": {Id: "c4", Name: "NAME", Type: schema.Type{Name: "VARCHAR10"}},
		},
		Indexes: []schema.Index{
			{Id: "i2", Name: "NO_PK_CODE_UK", Unique: true, Keys: []schema.Key{{ColId: "c3", Order: 1}}},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	// t1: CODE -> STRING(MAX) with NumericPKNotSupported, UNIQUE index preserved.
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, conv.SpSchema["t1"].ColDefs["c2"].T)
	assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c2"], internal.NumericPKNotSupported)
	if assert.Equal(t, 1, len(conv.SpSchema["t1"].Indexes)) {
		assert.Equal(t, "ITEMS_CODE_UK", conv.SpSchema["t1"].Indexes[0].Name)
		assert.True(t, conv.SpSchema["t1"].Indexes[0].Unique)
	}
	assert.NotContains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.NumericIndexNotSupported)

	// t2: CODE -> STRING(MAX) and promoted to PK.
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, conv.SpSchema["t2"].ColDefs["c3"].T)
	assert.Equal(t, []ddl.IndexKey{{ColId: "c3", Order: 1}}, conv.SpSchema["t2"].PrimaryKeys)
}

// #1486: In PostgreSQL dialect, a non-unique secondary index on a plain NUMERIC
// column keeps the column as NUMERIC, skips the index, and emits a table-level warning.
func TestPGDialect_NonUniqueNumericIndexSkippedWithWarning(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "ORDERS",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "AMOUNT", Type: schema.Type{Name: "NUMERIC"}},
		},
		Indexes: []schema.Index{
			{Id: "i1", Name: "IX_ORDERS_AMOUNT", Unique: false, Keys: []schema.Key{{ColId: "c2", Order: 1}}},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t1"].ColDefs["c2"].T)
	assert.Empty(t, conv.SpSchema["t1"].Indexes)
	assert.Contains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.NumericIndexNotSupported)

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	warns := warningsByTable(rep)["ORDERS"]
	if assert.Equal(t, 1, len(warns)) {
		assert.Equal(t, "NUMERIC_INDEX_NOT_SUPPORTED", warns[0].Category)
		assert.Contains(t, warns[0].Description, "IX_ORDERS_AMOUNT")
		assert.Contains(t, warns[0].Description, "AMOUNT")
	}
}

// #1430, #1466, #1478 (PG dialect): Child FK columns (both NUMERIC and INT64)
// referencing a PG NUMERIC->VARCHAR parent PK align to VARCHAR, keep their FKs,
// and keep any non-unique indexes on those aligned FK columns.
func TestPGDialect_ForeignKeyNumericAndIntAlignedToVarcharAndIndexKept(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "PARENT",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}},
		},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id:          "t2",
		Name:        "CHILD",
		ColIds:      []string{"c1", "c2", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "PARENT_NUM_ID", Type: schema.Type{Name: "NUMBER19"}},
			"c3": {Id: "c3", Name: "PARENT_INT_ID", Type: schema.Type{Name: "BIGINT"}},
		},
		Indexes: []schema.Index{
			{Id: "i1", Name: "IX_CHILD_NUM", Unique: false, Keys: []schema.Key{{ColId: "c2", Order: 1}}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_CHILD_NUM", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
			{Id: "fk2", Name: "FK_CHILD_INT", ColIds: []string{"c3"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	wantVarchar := ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
	assert.Equal(t, wantVarchar, conv.SpSchema["t1"].ColDefs["p1"].T)
	assert.Equal(t, wantVarchar, conv.SpSchema["t2"].ColDefs["c2"].T)
	assert.Equal(t, wantVarchar, conv.SpSchema["t2"].ColDefs["c3"].T)
	assert.Equal(t, 2, len(conv.SpSchema["t2"].ForeignKeys))
	// Non-unique index on aligned FK column c2 must be restored and kept.
	if assert.Equal(t, 1, len(conv.SpSchema["t2"].Indexes)) {
		assert.Equal(t, "IX_CHILD_NUM", conv.SpSchema["t2"].Indexes[0].Name)
	}
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)
	assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c2"], internal.ForeignKeyColumnTypeAligned)
	assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c3"], internal.ForeignKeyColumnTypeAligned)
}

// #1464, #1478 (GoogleSQL): INT64 <-> NUMERIC FK mismatches align child to parent,
// propagate across multi-hop FK chains, and terminate cleanly on FK cycles.
func TestGoogleSQL_ForeignKeyNumericAlignmentChainsAndCycles(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	// Chain: C(INT64) -> B(INT64 PK) -> A(NUMERIC PK)
	conv.SrcSchema["tA"] = schema.Table{
		Id:          "tA",
		Name:        "A_ROOT",
		ColIds:      []string{"a1"},
		PrimaryKeys: []schema.Key{{ColId: "a1", Order: 1}},
		ColDefs:     map[string]schema.Column{"a1": {Id: "a1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	conv.SrcSchema["tB"] = schema.Table{
		Id:          "tB",
		Name:        "B_MID",
		ColIds:      []string{"b1"},
		PrimaryKeys: []schema.Key{{ColId: "b1", Order: 1}},
		ColDefs:     map[string]schema.Column{"b1": {Id: "b1", Name: "A_ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fkBA", Name: "FK_B_A", ColIds: []string{"b1"}, ReferTableId: "tA", ReferColumnIds: []string{"a1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	conv.SrcSchema["tC"] = schema.Table{
		Id:          "tC",
		Name:        "C_LEAF",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "B_ID", Type: schema.Type{Name: "NUMBER18"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fkCB", Name: "FK_C_B", ColIds: []string{"c2"}, ReferTableId: "tB", ReferColumnIds: []string{"b1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	// Reverse direction: child NUMERIC -> parent INT64 (stale Numeric warning removed).
	conv.SrcSchema["tP"] = schema.Table{
		Id:          "tP",
		Name:        "P_INT",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs:     map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
	}
	conv.SrcSchema["tQ"] = schema.Table{
		Id:          "tQ",
		Name:        "Q_NUM",
		ColIds:      []string{"q1", "q2"},
		PrimaryKeys: []schema.Key{{ColId: "q1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"q1": {Id: "q1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"q2": {Id: "q2", Name: "P_ID", Type: schema.Type{Name: "NUMBER19"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fkQP", Name: "FK_Q_P", ColIds: []string{"q2"}, ReferTableId: "tP", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	// Mutual cycle: X(INT64) <-> Y(NUMERIC) must terminate cleanly without hanging.
	conv.SrcSchema["tX"] = schema.Table{
		Id:          "tX",
		Name:        "X_CYC",
		ColIds:      []string{"x1"},
		PrimaryKeys: []schema.Key{{ColId: "x1", Order: 1}},
		ColDefs:     map[string]schema.Column{"x1": {Id: "x1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fkXY", Name: "FK_X_Y", ColIds: []string{"x1"}, ReferTableId: "tY", ReferColumnIds: []string{"y1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	conv.SrcSchema["tY"] = schema.Table{
		Id:          "tY",
		Name:        "Y_CYC",
		ColIds:      []string{"y1"},
		PrimaryKeys: []schema.Key{{ColId: "y1", Order: 1}},
		ColDefs:     map[string]schema.Column{"y1": {Id: "y1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fkYX", Name: "FK_Y_X", ColIds: []string{"y1"}, ReferTableId: "tX", ReferColumnIds: []string{"x1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["tB"].ColDefs["b1"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["tC"].ColDefs["c2"].T)
	assert.Equal(t, 1, len(conv.SpSchema["tB"].ForeignKeys))
	assert.Equal(t, 1, len(conv.SpSchema["tC"].ForeignKeys))

	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tQ"].ColDefs["q2"].T)
	assert.NotContains(t, conv.SchemaIssues["tQ"].ColumnLevelIssues["q2"], internal.Numeric)
	assert.Contains(t, conv.SchemaIssues["tQ"].ColumnLevelIssues["q2"], internal.ForeignKeyColumnTypeAligned)
	assert.Equal(t, 1, len(conv.SpSchema["tQ"].ForeignKeys))

	// Mutual cycle converged to a matching type and kept both FKs.
	assert.Equal(t, conv.SpSchema["tX"].ColDefs["x1"].T, conv.SpSchema["tY"].ColDefs["y1"].T)
	assert.Equal(t, 1, len(conv.SpSchema["tX"].ForeignKeys))
	assert.Equal(t, 1, len(conv.SpSchema["tY"].ForeignKeys))
}

// Guardrails: IDENTITY child columns and composite FKs with an unalignable
// column must not be mutated; incompatible FKs are skipped with a clear warning.
func TestForeignKeyAlignmentGuardrailsAndFallbackWarning(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "PARENT",
		ColIds:      []string{"p1", "p2"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}, {ColId: "p2", Order: 2}},
		ColDefs: map[string]schema.Column{
			"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}},
			"p2": {Id: "p2", Name: "DT", NotNull: true, Type: schema.Type{Name: "DATE"}},
		},
	}
	// Child 1: IDENTITY INT64 column referencing NUMERIC parent -> must NOT change type; FK skipped with warning.
	conv.SrcSchema["t2"] = schema.Table{
		Id:          "t2",
		Name:        "CHILD_IDENT",
		ColIds:      []string{"c1"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {
				Id: "c1", Name: "ID", NotNull: true,
				Type:    schema.Type{Name: "NUMBER18"},
				AutoGen: ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY},
			},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_IDENT", ColIds: []string{"c1"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	// Child 2: Composite FK (alignable INT64->NUMERIC, unalignable VARCHAR10->DATE):
	// neither column may be mutated, and the FK is skipped with warning.
	conv.SrcSchema["t3"] = schema.Table{
		Id:          "t3",
		Name:        "CHILD_COMP",
		ColIds:      []string{"d1", "d2", "d3"},
		PrimaryKeys: []schema.Key{{ColId: "d1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"d1": {Id: "d1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"d2": {Id: "d2", Name: "PID", Type: schema.Type{Name: "NUMBER18"}},
			"d3": {Id: "d3", Name: "BAD_DT", Type: schema.Type{Name: "VARCHAR10"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk2", Name: "FK_COMP_BAD", ColIds: []string{"d2", "d3"}, ReferTableId: "t1", ReferColumnIds: []string{"p1", "p2"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	// CHILD_IDENT kept INT64 + IDENTITY, FK_IDENT skipped with ForeignKeyTypeMismatch.
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t2"].ColDefs["c1"].T)
	assert.Equal(t, constants.IDENTITY, conv.SpSchema["t2"].ColDefs["c1"].AutoGen.GenerationType)
	assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)

	// CHILD_COMP kept PID as INT64 (all-or-nothing) and skipped FK_COMP_BAD.
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t3"].ColDefs["d2"].T)
	assert.Empty(t, conv.SpSchema["t3"].ForeignKeys)
	assert.Contains(t, conv.SchemaIssues["t3"].TableLevelIssues, internal.ForeignKeyTypeMismatch)

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	w := warningsByTable(rep)
	if assert.Equal(t, 1, len(w["CHILD_IDENT"])) {
		assert.Equal(t, "FOREIGN_KEY_TYPE_MISMATCH", w["CHILD_IDENT"][0].Category)
		assert.Contains(t, w["CHILD_IDENT"][0].Description, "FK_IDENT")
	}
	if assert.Equal(t, 1, len(w["CHILD_COMP"])) {
		assert.Equal(t, "FOREIGN_KEY_TYPE_MISMATCH", w["CHILD_COMP"][0].Category)
		assert.Contains(t, w["CHILD_COMP"][0].Description, "FK_COMP_BAD")
	}
}

// Review P1 #1: Spanner FKs compare base type and array-ness, not declared max
// length. Same-type/different-length FKs (STRING(10)->STRING(50), PG BYTEA
// RAW(16)->RAW(32)) must be kept, including inside composite FKs.
func TestForeignKeySameBaseTypeDifferentLengthKept(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SpDialect = dialect
			conv.SetSchemaMode()

			conv.SrcSchema["t1"] = schema.Table{
				Id:          "t1",
				Name:        "PARENT",
				ColIds:      []string{"p1", "p2", "p3"},
				PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}, {ColId: "p2", Order: 2}, {ColId: "p3", Order: 3}},
				ColDefs: map[string]schema.Column{
					"p1": {Id: "p1", Name: "NUM_ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}},
					"p2": {Id: "p2", Name: "CODE", NotNull: true, Type: schema.Type{Name: "VARCHAR50"}},
					"p3": {Id: "p3", Name: "BIN_ID", NotNull: true, Type: schema.Type{Name: "RAW16"}},
				},
			}
			conv.SrcSchema["t2"] = schema.Table{
				Id:          "t2",
				Name:        "CHILD",
				ColIds:      []string{"c1", "c2", "c3", "c4"},
				PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
				ColDefs: map[string]schema.Column{
					"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
					"c2": {Id: "c2", Name: "P_NUM", Type: schema.Type{Name: "NUMBER18"}},
					"c3": {Id: "c3", Name: "P_CODE", Type: schema.Type{Name: "VARCHAR10"}},
					"c4": {Id: "c4", Name: "P_BIN", Type: schema.Type{Name: "RAW32"}},
				},
				ForeignKeys: []schema.ForeignKey{
					{
						Id: "fk_comp", Name: "FK_COMP",
						ColIds: []string{"c2", "c3", "c4"}, ReferTableId: "t1", ReferColumnIds: []string{"p1", "p2", "p3"},
						OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION,
					},
				},
			}

			ss := &SchemaToSpannerImpl{}
			assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

			assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))
			assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
			assert.Equal(t, conv.SpSchema["t1"].ColDefs["p1"].T, conv.SpSchema["t2"].ColDefs["c2"].T)
			assert.Equal(t, ddl.Type{Name: ddl.String, Len: 10}, conv.SpSchema["t2"].ColDefs["c3"].T)
			assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: 32}, conv.SpSchema["t2"].ColDefs["c4"].T)
		})
	}
}

// Review P1 #2 & P2 #6: SrcSchema GeneratedColumn must not be mutated during
// SchemaToSpannerDDL, and dropping an incompatible FK cleans up its orphaned
// ForeignKeyOnDelete / ForeignKeyDeferrableNotSupported table-level issues.
func TestForeignKeyGeneratedColumnGuardrailAndOrphanedIssueCleanup(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "PARENT",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs:     map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id:          "t2",
		Name:        "CHILD_GEN",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {
				Id: "c2", Name: "GEN_PID", Type: schema.Type{Name: "NUMBER18"},
				GeneratedColumn: ddl.GeneratedColumn{IsPresent: true, Value: ddl.Expression{Statement: "ID + 1"}, Type: ddl.GeneratedColStored},
			},
		},
		ForeignKeys: []schema.ForeignKey{
			{
				Id: "fk_gen", Name: "FK_GEN",
				ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"},
				OnDelete: "SET NULL", OnUpdate: constants.FK_NO_ACTION, IsDeferrable: true,
			},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t2"].ColDefs["c2"].T)
	assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	tIssues := conv.SchemaIssues["t2"].TableLevelIssues
	assert.Contains(t, tIssues, internal.ForeignKeyTypeMismatch)
	assert.NotContains(t, tIssues, internal.ForeignKeyOnDelete)
	assert.NotContains(t, tIssues, internal.ForeignKeyDeferrableNotSupported)
}

// Review P1 #3: In PostgreSQL dialect, a child PK/UNIQUE NUMERIC column (initially
// converted to STRING(MAX) with NumericPKNotSupported) referencing an INT64 parent
// aligns to INT64, clears NumericPKNotSupported, and keeps the FK.
func TestPGDialect_ChildNumericPKAlignsToInt64Parent(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id:          "t1",
		Name:        "PARENT",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs:     map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id:          "t2",
		Name:        "CHILD_SUBTYPE",
		ColIds:      []string{"c1"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs:     map[string]schema.Column{"c1": {Id: "c1", Name: "PARENT_ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_SUB", ColIds: []string{"c1"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t2"].ColDefs["c1"].T)
	assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))
	assert.NotContains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c1"], internal.NumericPKNotSupported)
	assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c1"], internal.ForeignKeyColumnTypeAligned)
}

// Review P1 #4 & P2 #5: Single-table restore via SrcTableToSpannerDDL restores
// only indexes on aligned columns (never user-deleted unrelated indexes or
// deleted-column indexes), clears stale NumericIndexNotSupported, and does not
// touch unrelated user-edited tables.
func TestSrcTableRestore_ScopedReconciliationAndNoIndexResurrection(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	parentSrc := schema.Table{
		Id:          "t1",
		Name:        "PARENT",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs:     map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	childSrc := schema.Table{
		Id:          "t2",
		Name:        "CHILD",
		ColIds:      []string{"c1", "c2", "c3", "c4"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "PID", Type: schema.Type{Name: "NUMBER19"}},
			"c3": {Id: "c3", Name: "NAME", Type: schema.Type{Name: "VARCHAR50"}},
			"c4": {Id: "c4", Name: "TEMP_COL", Type: schema.Type{Name: "VARCHAR10"}},
		},
		Indexes: []schema.Index{
			{Id: "i_pid", Name: "IX_CHILD_PID", Keys: []schema.Key{{ColId: "c2", Order: 1}}},
			{Id: "i_name", Name: "IX_CHILD_NAME", Keys: []schema.Key{{ColId: "c3", Order: 1}}},
			{Id: "i_tmp", Name: "IX_CHILD_TMP", Keys: []schema.Key{{ColId: "c4", Order: 1}}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_CHILD_PARENT", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	// Unrelated tables with a mismatched FK and a NUMERIC index that the user
	// may have edited manually; restoring t1 must leave t3 completely untouched.
	otherParentSrc := schema.Table{
		Id:          "t4",
		Name:        "UNRELATED_PARENT",
		ColIds:      []string{"op1"},
		PrimaryKeys: []schema.Key{{ColId: "op1", Order: 1}},
		ColDefs:     map[string]schema.Column{"op1": {Id: "op1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	otherSrc := schema.Table{
		Id:          "t3",
		Name:        "UNRELATED",
		ColIds:      []string{"o1", "o2", "o3"},
		PrimaryKeys: []schema.Key{{ColId: "o1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"o1": {Id: "o1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"o2": {Id: "o2", Name: "AMT", Type: schema.Type{Name: "NUMBER19"}},
			"o3": {Id: "o3", Name: "OP_ID", Type: schema.Type{Name: "INT"}},
		},
		Indexes: []schema.Index{
			{Id: "i_unrel", Name: "IX_UNRELATED_AMT", Keys: []schema.Key{{ColId: "o2", Order: 1}}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk_unrel", Name: "FK_UNRELATED_OP", ColIds: []string{"o3"}, ReferTableId: "t4", ReferColumnIds: []string{"op1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	conv.SrcSchema["t1"] = parentSrc
	conv.SrcSchema["t2"] = childSrc
	conv.SrcSchema["t3"] = otherSrc
	conv.SrcSchema["t4"] = otherParentSrc

	// Convert CHILD, UNRELATED_PARENT, and UNRELATED first (simulating PARENT was dropped).
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, childSrc, nil))
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, otherParentSrc, nil))
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, otherSrc, nil))
	// CHILD.PID is still NUMERIC, so IX_CHILD_PID is skipped with NumericIndexNotSupported.
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)

	// Simulate user deleting IX_CHILD_NAME, deleting TEMP_COL + IX_CHILD_TMP in UI,
	// and manually editing UNRELATED's OP_ID back to INT64 + adding a custom index.
	spChild := conv.SpSchema["t2"]
	spChild.Indexes = nil
	spChild.ColIds = []string{"c1", "c2", "c3"}
	delete(spChild.ColDefs, "c4")
	conv.SpSchema["t2"] = spChild

	spUnrel := conv.SpSchema["t3"]
	unrelCol := spUnrel.ColDefs["o3"]
	unrelCol.T = ddl.Type{Name: ddl.Int64}
	spUnrel.ColDefs["o3"] = unrelCol
	spUnrel.Indexes = append(spUnrel.Indexes, ddl.CreateIndex{Id: "i_manual", Name: "IX_MANUAL", TableId: "t3", Keys: []ddl.IndexKey{{ColId: "o3", Order: 1}}})
	conv.SpSchema["t3"] = spUnrel
	unrelBeforeO3Type := conv.SpSchema["t3"].ColDefs["o3"].T
	unrelBeforeIndexes := append([]ddl.CreateIndex(nil), conv.SpSchema["t3"].Indexes...)
	unrelBeforeFKs := append([]ddl.Foreignkey(nil), conv.SpSchema["t3"].ForeignKeys...)
	unrelBeforeIssues := append([]internal.SchemaIssue(nil), conv.SchemaIssues["t3"].TableLevelIssues...)

	// Now restore PARENT: CHILD.PID aligns to VARCHAR, IX_CHILD_PID is restored,
	// stale NumericIndexNotSupported is cleared, IX_CHILD_NAME & IX_CHILD_TMP stay deleted,
	// and UNRELATED (t3) is completely untouched.
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, parentSrc, nil))

	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, conv.SpSchema["t2"].ColDefs["c2"].T)
	if assert.Equal(t, 1, len(conv.SpSchema["t2"].Indexes)) {
		assert.Equal(t, "IX_CHILD_PID", conv.SpSchema["t2"].Indexes[0].Name)
		assert.Equal(t, []ddl.IndexKey{{ColId: "c2", Order: 1}}, conv.SpSchema["t2"].Indexes[0].Keys)
	}
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)
	assert.Empty(t, conv.SkippedNumericIndexes["t2"])
	assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))

	// Verify UNRELATED (t3) was not mutated or re-reconciled by restoring t1.
	assert.Equal(t, unrelBeforeO3Type, conv.SpSchema["t3"].ColDefs["o3"].T)
	assert.Equal(t, unrelBeforeIndexes, conv.SpSchema["t3"].Indexes)
	assert.Equal(t, unrelBeforeFKs, conv.SpSchema["t3"].ForeignKeys)
	assert.Equal(t, unrelBeforeIssues, conv.SchemaIssues["t3"].TableLevelIssues)
}

// Review P3 #7: A 3-table mixed-type FK cycle (A INT64 -> B NUMERIC -> C INT64 -> A)
// converges monotonically to NUMERIC and preserves all 3 FKs.
func TestGoogleSQL_ThreeTableMixedTypeCycleConverges(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "A_CYC", ColIds: []string{"a1"}, PrimaryKeys: []schema.Key{{ColId: "a1", Order: 1}},
		ColDefs:     map[string]schema.Column{"a1": {Id: "a1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk1", Name: "FK_AB", ColIds: []string{"a1"}, ReferTableId: "t2", ReferColumnIds: []string{"b1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "B_CYC", ColIds: []string{"b1"}, PrimaryKeys: []schema.Key{{ColId: "b1", Order: 1}},
		ColDefs:     map[string]schema.Column{"b1": {Id: "b1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk2", Name: "FK_BC", ColIds: []string{"b1"}, ReferTableId: "t3", ReferColumnIds: []string{"c1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	conv.SrcSchema["t3"] = schema.Table{
		Id: "t3", Name: "C_CYC", ColIds: []string{"c1"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs:     map[string]schema.Column{"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk3", Name: "FK_CA", ColIds: []string{"c1"}, ReferTableId: "t1", ReferColumnIds: []string{"a1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t1"].ColDefs["a1"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t2"].ColDefs["b1"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t3"].ColDefs["c1"].T)
	assert.Equal(t, 1, len(conv.SpSchema["t1"].ForeignKeys))
	assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))
	assert.Equal(t, 1, len(conv.SpSchema["t3"].ForeignKeys))
}

// Review round 2 P1: Grandchild(INT64) -> Child(NUMERIC PK) -> Parent(INT64 PK)
// converges to INT64 on all 3 tables in both GoogleSQL and PostgreSQL dialects,
// keeps both FKs, and emits no spurious ForeignKeyColumnTypeAligned on Grandchild.
func TestForeignKeyNarrowingChain_IntToNumericToInt(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SpDialect = dialect
			conv.SetSchemaMode()

			conv.SrcSchema["tA"] = schema.Table{
				Id: "tA", Name: "A_PARENT", ColIds: []string{"a1"}, PrimaryKeys: []schema.Key{{ColId: "a1", Order: 1}},
				ColDefs: map[string]schema.Column{"a1": {Id: "a1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
			}
			conv.SrcSchema["tB"] = schema.Table{
				Id: "tB", Name: "B_CHILD", ColIds: []string{"b1"}, PrimaryKeys: []schema.Key{{ColId: "b1", Order: 1}},
				ColDefs:     map[string]schema.Column{"b1": {Id: "b1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
				ForeignKeys: []schema.ForeignKey{{Id: "fkBA", Name: "FK_B_A", ColIds: []string{"b1"}, ReferTableId: "tA", ReferColumnIds: []string{"a1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
			}
			conv.SrcSchema["tC"] = schema.Table{
				Id: "tC", Name: "C_GRANDCHILD", ColIds: []string{"c1", "c2"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
				ColDefs: map[string]schema.Column{
					"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
					"c2": {Id: "c2", Name: "B_ID", Type: schema.Type{Name: "NUMBER18"}},
				},
				ForeignKeys: []schema.ForeignKey{{Id: "fkCB", Name: "FK_C_B", ColIds: []string{"c2"}, ReferTableId: "tB", ReferColumnIds: []string{"b1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
			}

			ss := &SchemaToSpannerImpl{}
			assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

			assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tA"].ColDefs["a1"].T)
			assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tB"].ColDefs["b1"].T)
			assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tC"].ColDefs["c2"].T)
			assert.Equal(t, 1, len(conv.SpSchema["tB"].ForeignKeys))
			assert.Equal(t, 1, len(conv.SpSchema["tC"].ForeignKeys))
			assert.Contains(t, conv.SchemaIssues["tB"].ColumnLevelIssues["b1"], internal.ForeignKeyColumnTypeAligned)
			assert.NotContains(t, conv.SchemaIssues["tB"].ColumnLevelIssues["b1"], internal.NumericPKNotSupported)
			assert.NotContains(t, conv.SchemaIssues["tC"].ColumnLevelIssues["c2"], internal.ForeignKeyColumnTypeAligned)
		})
	}
}

// Phase 1 narrowing must not clobber a column widened for a satisfied Phase 0
// composite FK (leaving the composite FK half-mutated), and any mutations whose
// FK does not survive filtering must be rolled back.
func TestPhase1DoesNotClobberPhase0CompositeFKAndRollsBackUnusedMutations(t *testing.T) {
	t.Run("Phase 1 does not clobber Phase 0 composite FK", func(t *testing.T) {
		conv := internal.MakeConv()
		conv.SpDialect = constants.DIALECT_GOOGLESQL
		conv.SetSchemaMode()

		conv.SrcSchema["tP1"] = schema.Table{
			Id: "tP1", Name: "P1", ColIds: []string{"p1a", "p1b"},
			PrimaryKeys: []schema.Key{{ColId: "p1a", Order: 1}, {ColId: "p1b", Order: 2}},
			ColDefs: map[string]schema.Column{
				"p1a": {Id: "p1a", Name: "A", NotNull: true, Type: schema.Type{Name: "NUMBER19"}},
				"p1b": {Id: "p1b", Name: "B", NotNull: true, Type: schema.Type{Name: "NUMBER19"}},
			},
		}
		conv.SrcSchema["tP2"] = schema.Table{
			Id: "tP2", Name: "P2", ColIds: []string{"p2b"},
			PrimaryKeys: []schema.Key{{ColId: "p2b", Order: 1}},
			ColDefs: map[string]schema.Column{
				"p2b": {Id: "p2b", Name: "B", NotNull: true, Type: schema.Type{Name: "NUMBER18"}},
			},
		}
		conv.SrcSchema["tC"] = schema.Table{
			Id: "tC", Name: "CHILD", ColIds: []string{"c1", "ca", "cb"},
			PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
				"ca": {Id: "ca", Name: "A", Type: schema.Type{Name: "NUMBER18"}},
				"cb": {Id: "cb", Name: "B", Type: schema.Type{Name: "NUMBER18"}},
			},
			ForeignKeys: []schema.ForeignKey{
				{Id: "fk1", Name: "FK_COMPOSITE", ColIds: []string{"ca", "cb"}, ReferTableId: "tP1", ReferColumnIds: []string{"p1a", "p1b"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
				{Id: "fk2", Name: "FK_CONFLICT", ColIds: []string{"cb"}, ReferTableId: "tP2", ReferColumnIds: []string{"p2b"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
			},
		}

		ss := &SchemaToSpannerImpl{}
		assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

		// Phase 0 widens ca and cb to NUMERIC for fk1; Phase 1 must NOT narrow cb back
		// to INT64 (which would drop fk1 and leave ca half-mutated).
		assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["tC"].ColDefs["ca"].T)
		assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["tC"].ColDefs["cb"].T)
		if assert.Len(t, conv.SpSchema["tC"].ForeignKeys, 1) {
			assert.Equal(t, "FK_COMPOSITE", conv.SpSchema["tC"].ForeignKeys[0].Name)
		}
		if assert.Len(t, conv.SkippedForeignKeys["tC"], 1) {
			assert.Equal(t, "FK_CONFLICT", conv.SkippedForeignKeys["tC"][0].Name)
		}
		assert.Contains(t, conv.SchemaIssues["tC"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
	})

	t.Run("Rollback reverts mutations whose FK did not survive", func(t *testing.T) {
		conv := internal.MakeConv()
		conv.SpDialect = constants.DIALECT_GOOGLESQL
		conv.SpSchema["tP"] = ddl.CreateTable{
			Id: "tP", Name: "P", ColIds: []string{"pa", "pb"},
			ColDefs: map[string]ddl.ColumnDef{
				"pa": {Id: "pa", Name: "A", T: ddl.Type{Name: ddl.Numeric}},
				"pb": {Id: "pb", Name: "B", T: ddl.Type{Name: ddl.String, Len: 10}},
			},
		}
		conv.SpSchema["tC"] = ddl.CreateTable{
			Id: "tC", Name: "C", ColIds: []string{"ca", "cb"},
			ColDefs: map[string]ddl.ColumnDef{
				// Simulate ca mutated to NUMERIC while cb stayed INT64 (so composite FK fails).
				"ca": {Id: "ca", Name: "A", T: ddl.Type{Name: ddl.Numeric}},
				"cb": {Id: "cb", Name: "B", T: ddl.Type{Name: ddl.Int64}},
			},
		}
		origTypes := map[tableColKey]ddl.Type{
			{tableId: "tC", colId: "ca"}: {Name: ddl.Int64},
			{tableId: "tC", colId: "cb"}: {Name: ddl.Int64},
		}
		fkSources := map[string][]fkSpec{
			"tC": {{id: "fk1", colIds: []string{"ca", "cb"}, referTableId: "tP", referColumnIds: []string{"pa", "pb"}}},
		}
		rollbackUnusedFKMutations(conv, []string{"tC"}, fkSources, origTypes, false)
		assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tC"].ColDefs["ca"].T)
	})
}

// Self-referencing composite FK aliasing: FK (b, a) -> (c, b) on the same table
// must snapshot validated target types before mutating so later columns are not corrupted.
func TestSelfReferencingCompositeFKAliasing(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "SELF_REF", ColIds: []string{"id", "a", "b", "c"},
		PrimaryKeys: []schema.Key{{ColId: "id", Order: 1}},
		ColDefs: map[string]schema.Column{
			"id": {Id: "id", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"a":  {Id: "a", Name: "A", Type: schema.Type{Name: "NUMBER18"}},
			"b":  {Id: "b", Name: "B", Type: schema.Type{Name: "NUMBER18"}},
			"c":  {Id: "c", Name: "C", Type: schema.Type{Name: "NUMBER19"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk_self", Name: "FK_SELF_COMP", ColIds: []string{"b", "a"}, ReferTableId: "t1", ReferColumnIds: []string{"c", "b"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t1"].ColDefs["c"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t1"].ColDefs["b"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["t1"].ColDefs["a"].T)
	assert.Len(t, conv.SpSchema["t1"].ForeignKeys, 1)
	assert.Empty(t, conv.SkippedForeignKeys["t1"])
}

// Cross-category alignment (INT64/NUMERIC -> STRING(MAX)) clears stale DefaultValue
// and drops unverified CheckConstraints referencing the aligned column in offline mode
// and SrcTableToSpannerDDL restore, while preserving unrelated checks and string literals.
func TestCrossCategoryAlignmentClearsStaleDefaultAndCheck(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	parentSrc := schema.Table{
		Id: "t1", Name: "PARENT", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	childSrc := schema.Table{
		Id: "t2", Name: "CHILD", ColIds: []string{"c1", "c2", "c3"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "PID", Type: schema.Type{Name: "NUMBER18"}},
			"c3": {Id: "c3", Name: "TAG", Type: schema.Type{Name: "VARCHAR50"}},
		},
		CheckConstraints: []schema.CheckConstraint{
			{Id: "ck1", Name: "CK_PID_POS", Expr: "(PID > 0)"},
			{Id: "ck2", Name: "CK_TAG_LITERAL", Expr: "(TAG <> 'PID')"},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_CHILD_PARENT", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}
	conv.SrcSchema["t1"] = parentSrc
	conv.SrcSchema["t2"] = childSrc

	// Convert CHILD alone first, and attach a verified DefaultValue to CHILD.PID
	// to simulate an existing table before PARENT is restored in the UI.
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, childSrc, nil))
	spChild := conv.SpSchema["t2"]
	col := spChild.ColDefs["c2"]
	col.DefaultValue = ddl.DefaultValue{IsPresent: true, Value: ddl.Expression{Statement: "0"}}
	spChild.ColDefs["c2"] = col
	conv.SpSchema["t2"] = spChild

	// Restore PARENT -> CHILD.PID aligns INT64 -> STRING(MAX).
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, parentSrc, nil))

	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, conv.SpSchema["t2"].ColDefs["c2"].T)
	assert.False(t, conv.SpSchema["t2"].ColDefs["c2"].DefaultValue.IsPresent, "stale numeric DEFAULT must be cleared")
	assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["c2"], internal.DefaultValue)
	if assert.Len(t, conv.SpSchema["t2"].CheckConstraints, 1) {
		assert.Equal(t, "CK_TAG_LITERAL", conv.SpSchema["t2"].CheckConstraints[0].Name)
	}
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.TypeMismatch)
	if assert.Len(t, conv.InvalidCheckExp["t2"], 1) {
		assert.Equal(t, internal.TypeMismatch, conv.InvalidCheckExp["t2"][0].IssueType)
		assert.Equal(t, "(PID > 0)", conv.InvalidCheckExp["t2"][0].Expression)
	}

	// Narrowing a PG NUMERIC PK from STRING(MAX) -> INT64 keeps valid numeric CHECK constraints.
	narrowConv := internal.MakeConv()
	narrowConv.SpDialect = constants.DIALECT_POSTGRESQL
	narrowConv.SetSchemaMode()
	narrowConv.SrcSchema["p"] = schema.Table{
		Id: "p", Name: "P_INT", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
	}
	narrowConv.SrcSchema["c"] = schema.Table{
		Id: "c", Name: "C_NUM_PK", ColIds: []string{"c1"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs:          map[string]schema.Column{"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		CheckConstraints: []schema.CheckConstraint{{Id: "ck_pos", Name: "CK_ID_POS", Expr: "(ID > 0)"}},
		ForeignKeys:      []schema.ForeignKey{{Id: "fk_cp", Name: "FK_CP", ColIds: []string{"c1"}, ReferTableId: "p", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(narrowConv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, narrowConv.SpSchema["c"].ColDefs["c1"].T)
	assert.Len(t, narrowConv.SpSchema["c"].CheckConstraints, 1, "valid numeric CHECK must be preserved when narrowing STRING(MAX) -> INT64")
}

// Restoring a dropped parent table that widens a child column must re-filter
// existing Spanner FKs on transitively dependent tables (e.g. a grandchild with
// an unalignable IDENTITY column) so no invalid FK DDL remains in SpSchema.
func TestSrcTableRestore_FiltersNewlyIncompatibleExistingFKs(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	parentSrc := schema.Table{
		Id: "tP", Name: "PARENT", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	childSrc := schema.Table{
		Id: "tC", Name: "CHILD", ColIds: []string{"c1"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs:     map[string]schema.Column{"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk_cp", Name: "FK_CP", ColIds: []string{"c1"}, ReferTableId: "tP", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	grandchildSrc := schema.Table{
		Id: "tG", Name: "GRANDCHILD", ColIds: []string{"g1"}, PrimaryKeys: []schema.Key{{ColId: "g1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"g1": {Id: "g1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}, AutoGen: ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY}},
		},
		ForeignKeys: []schema.ForeignKey{{Id: "fk_gc", Name: "FK_GC", ColIds: []string{"g1"}, ReferTableId: "tC", ReferColumnIds: []string{"c1"}, OnDelete: constants.FK_SET_NULL, OnUpdate: constants.FK_NO_ACTION}},
	}
	conv.SrcSchema["tP"] = parentSrc
	conv.SrcSchema["tC"] = childSrc
	conv.SrcSchema["tG"] = grandchildSrc

	// Convert CHILD and GRANDCHILD while PARENT is dropped: FK_GC is valid (INT64 -> INT64).
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, childSrc, nil))
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, grandchildSrc, nil))
	assert.Len(t, conv.SpSchema["tG"].ForeignKeys, 1)
	assert.Contains(t, conv.SchemaIssues["tG"].TableLevelIssues, internal.ForeignKeyOnDelete)

	// Restore PARENT: CHILD.ID widens to NUMERIC; GRANDCHILD.ID is IDENTITY so it cannot widen.
	// Existing FK_GC on GRANDCHILD must be dropped, recorded in SkippedForeignKeys, and its
	// orphaned ForeignKeyOnDelete warning cleaned up.
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, parentSrc, nil))
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, conv.SpSchema["tC"].ColDefs["c1"].T)
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["tG"].ColDefs["g1"].T)
	assert.Empty(t, conv.SpSchema["tG"].ForeignKeys)
	assert.Contains(t, conv.SchemaIssues["tG"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
	assert.NotContains(t, conv.SchemaIssues["tG"].TableLevelIssues, internal.ForeignKeyOnDelete)
	if assert.Len(t, conv.SkippedForeignKeys["tG"], 1) {
		assert.Equal(t, "FK_GC", conv.SkippedForeignKeys["tG"][0].Name)
	}
	assert.False(t, conv.UsedNames["fk_gc"])
}

// Cloud Spanner forbids ARRAY columns in foreign keys even when both sides are ARRAY<INT64>.
func TestArrayForeignKeyRejected(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "PARENT", ColIds: []string{"p1", "p2"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"p2": {Id: "p2", Name: "TAGS", Type: schema.Type{Name: "INT_ARR"}},
		},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "CHILD", ColIds: []string{"c1", "c2"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "TAGS", Type: schema.Type{Name: "INT_ARR"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk_arr", Name: "FK_TAGS_ARR", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p2"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
	if assert.Len(t, conv.SkippedForeignKeys["t2"], 1) {
		assert.Equal(t, "FK_TAGS_ARR", conv.SkippedForeignKeys["t2"][0].Name)
		assert.Contains(t, conv.SkippedForeignKeys["t2"][0].Reasons[0], "ARRAY")
	}
}

// PG numeric provenance must not rely on ForeignKeyColumnTypeAligned: a column
// aligned to INT64 and later manually edited to VARCHAR in the Web UI must NOT
// trigger numeric-to-VARCHAR propagation on a restored child table.
func TestPGProvenanceNotFooledByUIEditAfterIntAlignment(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	rootSrc := schema.Table{
		Id: "t1", Name: "ROOT", ColIds: []string{"r1"}, PrimaryKeys: []schema.Key{{ColId: "r1", Order: 1}},
		ColDefs: map[string]schema.Column{"r1": {Id: "r1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER18"}}},
	}
	midSrc := schema.Table{
		Id: "t2", Name: "MID", ColIds: []string{"m1"}, PrimaryKeys: []schema.Key{{ColId: "m1", Order: 1}},
		ColDefs:     map[string]schema.Column{"m1": {Id: "m1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk_mr", Name: "FK_MID_ROOT", ColIds: []string{"m1"}, ReferTableId: "t1", ReferColumnIds: []string{"r1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	leafSrc := schema.Table{
		Id: "t3", Name: "LEAF", ColIds: []string{"l1", "l2"}, PrimaryKeys: []schema.Key{{ColId: "l1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"l1": {Id: "l1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"l2": {Id: "l2", Name: "MID_ID", Type: schema.Type{Name: "NUMBER18"}},
		},
		ForeignKeys: []schema.ForeignKey{{Id: "fk_lm", Name: "FK_LEAF_MID", ColIds: []string{"l2"}, ReferTableId: "t2", ReferColumnIds: []string{"m1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}
	conv.SrcSchema["t1"] = rootSrc
	conv.SrcSchema["t2"] = midSrc

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))
	// MID.ID aligned to INT64 (has ForeignKeyColumnTypeAligned, NumericPKNotSupported stripped).
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t2"].ColDefs["m1"].T)
	assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["m1"], internal.ForeignKeyColumnTypeAligned)
	assert.NotContains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["m1"], internal.NumericPKNotSupported)

	// Simulate user manually editing MID.ID to VARCHAR in Web UI (still has ForeignKeyColumnTypeAligned).
	spMid := conv.SpSchema["t2"]
	mCol := spMid.ColDefs["m1"]
	mCol.T = ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
	spMid.ColDefs["m1"] = mCol
	conv.SpSchema["t2"] = spMid

	// Now restore LEAF referencing MID.ID: LEAF.MID_ID (INT64) must NOT falsely align to VARCHAR.
	conv.SrcSchema["t3"] = leafSrc
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, leafSrc, nil))
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, conv.SpSchema["t3"].ColDefs["l2"].T)
	assert.Empty(t, conv.SpSchema["t3"].ForeignKeys)
	assert.Contains(t, conv.SchemaIssues["t3"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
}

// Deleting a kept index or FK from SpSchema in the Web UI must NOT cause
// report generation to misreport it as a skipped PG NUMERIC index or incompatible FK.
func TestUserDeletedIndexAndFKNotMisreportedInReport(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "PARENT", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "ID", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "CHILD", ColIds: []string{"c1", "c2"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "PID", Type: schema.Type{Name: "NUMBER19"}},
		},
		Indexes:     []schema.Index{{Id: "i1", Name: "IX_PID", Keys: []schema.Key{{ColId: "c2", Order: 1}}}},
		ForeignKeys: []schema.ForeignKey{{Id: "fk1", Name: "FK_PID", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))
	assert.Len(t, conv.SpSchema["t2"].Indexes, 1)
	assert.Len(t, conv.SpSchema["t2"].ForeignKeys, 1)

	// Simulate user deleting the index and FK in Web UI and editing PID back to NUMERIC.
	sp := conv.SpSchema["t2"]
	sp.Indexes = nil
	sp.ForeignKeys = nil
	c2 := sp.ColDefs["c2"]
	c2.T = ddl.Type{Name: ddl.Numeric}
	sp.ColDefs["c2"] = c2
	conv.SpSchema["t2"] = sp

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	for _, tr := range rep.TableReports {
		if tr.SrcTableName != "CHILD" {
			continue
		}
		for _, g := range tr.Issues {
			for _, iss := range g.IssueList {
				assert.NotEqual(t, "NUMERIC_INDEX_NOT_SUPPORTED", iss.Category)
				assert.NotEqual(t, "FOREIGN_KEY_TYPE_MISMATCH", iss.Category)
			}
		}
	}
}

// Per-table UsedNames registration order (table -> indexes -> FKs -> check
// constraints) must match single-pass conversion so collision suffixes stay stable,
// and dropping an unverified CHECK constraint during Pass 2 must not delete an
// already-registered sequence name from conv.UsedNames.
func TestSchemaToSpannerDDL_PreservesPerTableUsedNamesOrder(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SetSchemaMode()

	conv.SrcSequences["s1"] = ddl.Sequence{Id: "s1", Name: "chk_seq_collision"}
	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "a_parent", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "id", NotNull: true, Type: schema.Type{Name: "NUMBER19"}}},
		Indexes: []schema.Index{{Id: "i1", Name: "shared_idx", Keys: []schema.Key{{ColId: "p1", Order: 1}}}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "b_child", ColIds: []string{"c1", "c2"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "id", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "pid", Type: schema.Type{Name: "NUMBER19"}},
		},
		Indexes: []schema.Index{{Id: "i2", Name: "fk_child_parent", Keys: []schema.Key{{ColId: "c2", Order: 1}}}},
		ForeignKeys: []schema.ForeignKey{{
			Id: "fk1", Name: "fk_child_parent", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"p1"},
			OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION,
		}},
		CheckConstraints: []schema.CheckConstraint{
			{Id: "cc1", Name: "chk_seq_collision", Expr: "pid > 0"},
		},
	}
	conv.SrcSchema["t3"] = schema.Table{
		Id: "t3", Name: "c_other", ColIds: []string{"o1"}, PrimaryKeys: []schema.Key{{ColId: "o1", Order: 1}},
		ColDefs: map[string]schema.Column{"o1": {Id: "o1", Name: "id", NotNull: true, Type: schema.Type{Name: "INT"}}},
		Indexes: []schema.Index{{Id: "i3", Name: "shared_idx", Keys: []schema.Key{{ColId: "o1", Order: 1}}}},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	// UsedNames sequence before c_other's colliding shared_idx:
	// 1: chk_seq_collision (sequence)
	// 2: a_parent, 3: shared_idx (t1)
	// 4: b_child, 5: fk_child_parent (t2 idx), 6: fk_child_parent_5 (t2 fk)
	//    (t2's check constraint chk_seq_collision was dropped in Pass 2; sequence remains reserved)
	// 7: c_other -> shared_idx collides with len(UsedNames)==7 -> shared_idx_7
	assert.True(t, conv.UsedNames["chk_seq_collision"])
	assert.Empty(t, conv.SpSchema["t2"].CheckConstraints)
	assert.Equal(t, "fk_child_parent_5", conv.SpSchema["t2"].ForeignKeys[0].Name)
	assert.Equal(t, "shared_idx_7", conv.SpSchema["t3"].Indexes[0].Name)
}

// When an earlier-sorted table skips an incompatible FK referencing a
// later-sorted table whose Spanner name is modified by FixName, the skipped FK
// reason must be refreshed to use the parent's finalized Spanner table name.
func TestSchemaToSpannerDDL_SkippedFKRefreshesLaterNamedParentTable(t *testing.T) {
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	conv.SetSchemaMode()

	conv.SrcSchema["t1"] = schema.Table{
		Id: "t1", Name: "a_child", ColIds: []string{"c1", "c2"}, PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "id", NotNull: true, Type: schema.Type{Name: "INT"}},
			"c2": {Id: "c2", Name: "pid", Type: schema.Type{Name: "VARCHAR"}},
		},
		ForeignKeys: []schema.ForeignKey{{
			Id: "fk1", Name: "fk_bad", ColIds: []string{"c2"}, ReferTableId: "t2", ReferColumnIds: []string{"p1"},
			OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION,
		}},
	}
	conv.SrcSchema["t2"] = schema.Table{
		Id: "t2", Name: "z_parent-1", ColIds: []string{"p1"}, PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{"p1": {Id: "p1", Name: "id", NotNull: true, Type: schema.Type{Name: "INT"}}},
	}

	ss := &SchemaToSpannerImpl{}
	assert.NoError(t, ss.SchemaToSpannerDDL(conv, stubNumericToDdl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, "z_parent_1", conv.SpSchema["t2"].Name)
	assert.Empty(t, conv.SpSchema["t1"].ForeignKeys)
	assert.Len(t, conv.SkippedForeignKeys["t1"], 1)
	assert.Contains(t, conv.SkippedForeignKeys["t1"][0].Reasons[0], "z_parent_1.id")
}
