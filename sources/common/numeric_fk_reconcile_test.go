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
	// Unrelated table with a mismatched FK that the user may have edited manually.
	otherSrc := schema.Table{
		Id:          "t3",
		Name:        "UNRELATED",
		ColIds:      []string{"o1", "o2"},
		PrimaryKeys: []schema.Key{{ColId: "o1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"o1": {Id: "o1", Name: "ID", NotNull: true, Type: schema.Type{Name: "INT"}},
			"o2": {Id: "o2", Name: "AMT", Type: schema.Type{Name: "NUMBER19"}},
		},
	}
	conv.SrcSchema["t1"] = parentSrc
	conv.SrcSchema["t2"] = childSrc
	conv.SrcSchema["t3"] = otherSrc

	// Convert only CHILD and UNRELATED first (simulating PARENT was dropped).
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, childSrc, nil))
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, otherSrc, nil))
	// CHILD.PID is still NUMERIC, so IX_CHILD_PID is skipped with NumericIndexNotSupported.
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)

	// Simulate user deleting IX_CHILD_NAME, deleting TEMP_COL + IX_CHILD_TMP in UI,
	// and manually adding an index on UNRELATED.
	spChild := conv.SpSchema["t2"]
	spChild.Indexes = nil
	spChild.ColIds = []string{"c1", "c2", "c3"}
	delete(spChild.ColDefs, "c4")
	conv.SpSchema["t2"] = spChild

	// Now restore PARENT: CHILD.PID aligns to VARCHAR, IX_CHILD_PID is restored,
	// stale NumericIndexNotSupported is cleared, IX_CHILD_NAME & IX_CHILD_TMP stay deleted.
	assert.NoError(t, SrcTableToSpannerDDL(conv, stubNumericToDdl{}, parentSrc, nil))

	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, conv.SpSchema["t2"].ColDefs["c2"].T)
	if assert.Equal(t, 1, len(conv.SpSchema["t2"].Indexes)) {
		assert.Equal(t, "IX_CHILD_PID", conv.SpSchema["t2"].Indexes[0].Name)
		assert.Equal(t, []ddl.IndexKey{{ColId: "c2", Order: 1}}, conv.SpSchema["t2"].Indexes[0].Keys)
	}
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.NumericIndexNotSupported)
	assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))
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
