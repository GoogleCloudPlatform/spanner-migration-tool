// Copyright 2021 Google LLC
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

package sqlserver

import (
	"context"
	"database/sql/driver"
	"fmt"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/mocks"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func TestToSpannerTypeInternal(t *testing.T) {
	_, errCheck := toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "bigint", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in bigint of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "bigint", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "INT64", false)
	if errCheck != nil {
		t.Errorf("Error in bigint of sptype int64")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "tinyint", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in tinyint of sptype string")
	}
	// tinyint is 1 byte, so even an explicit INT64 is a widening (as for MySQL).
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "tinyint", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "INT64", false)
	if errCheck == nil {
		t.Errorf("Error in tinyint of sptype int64")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "real", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in real of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "real", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "FLOAT64", false)
	if errCheck == nil {
		t.Errorf("Error in real of sptype float64")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "float", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in float of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in numeric of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "bit", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in bit of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "uniqueidentifier", Mods: []int64{}, ArrayBounds: []int64{1, 2, 3}}, "BYTES", false)
	if errCheck == nil {
		t.Errorf("Error in uniqueidentifier of sptype bytes")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "uniqueidentifier", Mods: []int64{1}, ArrayBounds: []int64{1, 2, 3}}, "BYTES", false)
	if errCheck == nil {
		t.Errorf("Error in uniqueidentifier of sptype bytes")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "uniqueidentifier", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in uniqueidentifier of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varchar", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "BYTES", false)
	if errCheck != nil {
		t.Errorf("Error in varchar of sptype bytes")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varchar", Mods: []int64{}, ArrayBounds: []int64{1, 2, 3}}, "BYTES", false)
	if errCheck != nil {
		t.Errorf("Error in varchar of sptype bytes")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varchar", Mods: []int64{}, ArrayBounds: []int64{1, 2, 3}}, "", false)
	if errCheck != nil {
		t.Errorf("Error in varchar of default sptype")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "ntext", Mods: []int64{}, ArrayBounds: []int64{1, 2, 3}}, "BYTES", false)
	if errCheck == nil {
		t.Errorf("Error in ntext of sptype bytes: expected overflow warning")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "binary", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck != nil {
		t.Errorf("Error in binary of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "date", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck != nil {
		t.Errorf("Error in date of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "datetime", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in datetime of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "timestamp", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in timestamp of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "time", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "STRING", false)
	if errCheck == nil {
		t.Errorf("Error in time of sptype string")
	}
	_, errCheck = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "DEFAULT", Mods: []int64{1, 2, 3}, ArrayBounds: []int64{1, 2, 3}}, "", false)
	if errCheck == nil {
		t.Errorf("Error in default case")
	}

	// tinyint, smallint and int are widened to INT64 and report it; bigint is not widened.
	for _, it := range []string{"tinyint", "smallint", "int"} {
		for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
			spTy, issues := toSpannerTypeInternal(dialect, schema.Type{Name: it}, "", false)
			assert.Equal(t, ddl.Type{Name: ddl.Int64}, spTy, it)
			assert.Equal(t, []internal.SchemaIssue{internal.Widened}, issues, it)
		}
	}
	// An explicit FLOAT64 for these types is also reported as widened.
	floatTy, floatIssues := toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "int"}, ddl.Float64, false)
	assert.Equal(t, ddl.Type{Name: ddl.Float64}, floatTy)
	assert.Equal(t, []internal.SchemaIssue{internal.Widened}, floatIssues)
	bigintTy, bigintIssues := toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "bigint"}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, bigintTy)
	assert.Nil(t, bigintIssues)

	// rowversion and its synonym timestamp map to BYTES(8) with no issue.
	for _, rv := range []string{"rowversion", "timestamp"} {
		spTy, issues := toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: rv}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: int64(8)}, spTy, rv)
		assert.Nil(t, issues, rv)
	}

	// Tests for datetime types: datetime, datetime2, smalldatetime emit Datetime warning; datetimeoffset
	// reports that its stored offset is not kept (#1489), in both dialects.
	for _, dt := range []string{"datetime", "datetime2", "smalldatetime"} {
		spTy, issues := toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: dt}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Timestamp}, spTy, dt)
		assert.Equal(t, []internal.SchemaIssue{internal.Datetime}, issues, dt)
	}
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		spTy, issues := toSpannerTypeInternal(dialect, schema.Type{Name: "datetimeoffset", Mods: []int64{7}}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Timestamp}, spTy, dialect)
		assert.Equal(t, []internal.SchemaIssue{internal.TimestampOffsetDropped}, issues, dialect)
		// Mapped to STRING, the value keeps its offset as text.
		spTy, issues = toSpannerTypeInternal(dialect, schema.Type{Name: "datetimeoffset", Mods: []int64{7}}, ddl.String, false)
		assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, spTy, dialect)
		assert.Equal(t, []internal.SchemaIssue{internal.Widened}, issues, dialect)
	}
	var spTy ddl.Type
	var issues []internal.SchemaIssue

	// Tests for numeric/decimal overflow warning
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{38, 10}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.Numeric}, issues)

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "decimal", Mods: []int64{18, 17}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.Numeric}, issues)

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{38, 0}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.Numeric}, issues)

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{18, 4}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Nil(t, issues)

	// PostgreSQL-dialect NUMERIC is arbitrary precision: no overflow warning.
	for _, mods := range [][]int64{{38, 10}, {18, 17}, {38, 0}} {
		spTy, issues = toSpannerTypeInternal(constants.DIALECT_POSTGRESQL, schema.Type{Name: "numeric", Mods: mods}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy, mods)
		assert.Nil(t, issues, mods)
	}

	// Scale-0 numerics with at most 18 digits map to INT64. SQL Server infoschema
	// reports scale 0 as a single precision mod.
	for _, tc := range []struct {
		src  string
		mods []int64
	}{
		{"numeric", []int64{10}}, {"decimal", []int64{18}}, {"decimal", []int64{18, 0}}, {"numeric", []int64{1, 0}},
	} {
		spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: tc.src, Mods: tc.mods}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Int64}, spTy, tc)
		assert.Nil(t, issues, tc)
	}
	// 19 integer digits may not fit INT64: stays NUMERIC.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{19}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Nil(t, issues)
	// Explicit INT64 target on a non-fitting numeric carries a PossibleOverflow warning.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric", Mods: []int64{19}}, "INT64", false)
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues)
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "decimal", Mods: []int64{10}}, "INT64", false)
	assert.Equal(t, ddl.Type{Name: ddl.Int64}, spTy)
	assert.Nil(t, issues)
	// Explicit NUMERIC target on a fitting integer is honoured without warning.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "decimal", Mods: []int64{10}}, "NUMERIC", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Nil(t, issues)
	// Unknown precision (no mods) stays NUMERIC without warning.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "numeric"}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy)
	assert.Nil(t, issues)
	// money/smallmoney always have scale 4: NUMERIC, never INT64.
	for _, src := range []string{"money", "smallmoney"} {
		spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: src, Mods: []int64{19, 4}}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTy, src)
		assert.Nil(t, issues, src)
	}

	// Tests for large object types: the overflow warning applies to both the
	// default target and the alternative target.
	for _, lob := range []string{"ntext", "text", "xml"} {
		spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: lob}, "", false)
		assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, spTy, lob)
		assert.Equal(t, []internal.SchemaIssue{internal.StringOverflow}, issues, lob)
		spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: lob}, "BYTES", false)
		assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, spTy, lob)
		assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues, lob)
	}

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "image"}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues)

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "image", Mods: []int64{2147483647}}, "", false)
	assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues)

	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "image"}, "STRING", false)
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.StringMaxLength}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.StringOverflow}, issues)

	// (max) variants (-1) warn on the alternative target as well as the default.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varchar", Mods: []int64{-1}}, "BYTES", false)
	assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.PossibleOverflow}, issues)
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varbinary", Mods: []int64{-1}}, "STRING", false)
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.StringMaxLength}, spTy)
	assert.Equal(t, []internal.SchemaIssue{internal.StringOverflow}, issues)
	// Bounded lengths do not warn on the alternative target.
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varchar", Mods: []int64{50}}, "BYTES", false)
	assert.Equal(t, ddl.Type{Name: ddl.Bytes, Len: 50}, spTy)
	assert.Nil(t, issues)
	spTy, issues = toSpannerTypeInternal(constants.DIALECT_GOOGLESQL, schema.Type{Name: "varbinary", Mods: []int64{50}}, "STRING", false)
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.StringMaxLength}, spTy)
	assert.Nil(t, issues)
}

// NUMERIC is a valid key column in GoogleSQL; only the PostgreSQL dialect
// requires falling back to STRING, which is handled by common.ToPGDialectType.
func TestToSpannerType_NumericPK(t *testing.T) {
	for _, tc := range []struct {
		name       string
		dialect    string
		wantType   ddl.Type
		wantIssues []internal.SchemaIssue
	}{
		{"googlesql keeps NUMERIC pk", constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Numeric}, nil},
		{"postgresql downgrades NUMERIC pk to STRING", constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.NumericPKNotSupported}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SpDialect = tc.dialect
			for _, src := range []string{"numeric", "decimal", "money", "smallmoney"} {
				ty, issues := ToDdlImpl{}.ToSpannerType(conv, "", schema.Type{Name: src, Mods: []int64{10, 2}}, true)
				assert.Equal(t, tc.wantType, ty, src)
				assert.Equal(t, tc.wantIssues, issues, src)
			}
		})
	}
}

func TestGetColumnAutoGen(t *testing.T) {
	conv := internal.MakeConv()
	conv.DefaultIdentityOptions = ddl.IdentityOptions{SkipRangeMin: "1", SkipRangeMax: "1000"}
	wantIdentity := &ddl.AutoGenCol{
		Name:            constants.IDENTITY,
		GenerationType:  constants.IDENTITY,
		IdentityOptions: conv.DefaultIdentityOptions,
	}
	for _, tc := range []struct {
		name string
		in   ddl.AutoGenCol
		want *ddl.AutoGenCol
	}{
		{"identity maps to Spanner IDENTITY", ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY}, wantIdentity},
		{"auto increment maps to Spanner IDENTITY", ddl.AutoGenCol{Name: constants.AUTO_INCREMENT, GenerationType: constants.AUTO_INCREMENT}, wantIdentity},
		{"unknown generation type is ignored", ddl.AutoGenCol{Name: "x", GenerationType: "x"}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := ToDdlImpl{}.GetColumnAutoGen(conv, tc.in, "c1", "t1")
			assert.Nil(t, err)
			assert.Equal(t, tc.want, got)
		})
	}
}

// This is just a very basic smoke-test for toSpannerType.
func TestToSpannerType(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	name := "test"
	tableId := "t1"
	srcSchema := schema.Table{
		Name:   name,
		Id:     tableId,
		ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12", "c13", "c14", "c15", "c22"},
		ColDefs: map[string]schema.Column{
			"c1":  {Name: "a", Id: "c1", Type: schema.Type{Name: "int"}},
			"c2":  {Name: "b", Id: "c2", Type: schema.Type{Name: "float"}},
			"c3":  {Name: "c", Id: "c3", Type: schema.Type{Name: "tinyint", Mods: []int64{1}}},
			"c4":  {Name: "d", Id: "c4", Type: schema.Type{Name: "varchar", Mods: []int64{6}}},
			"c5":  {Name: "e", Id: "c5", Type: schema.Type{Name: "numeric"}},
			"c6":  {Name: "f", Id: "c6", Type: schema.Type{Name: "timestamp"}},
			"c7":  {Name: "g", Id: "c7", Type: schema.Type{Name: "binary", Mods: []int64{4000}}},
			"c8":  {Name: "h", Id: "c8", Type: schema.Type{Name: "date"}},
			"c9":  {Name: "i", Id: "c9", Type: schema.Type{Name: "money"}},
			"c10": {Name: "j", Id: "c10", Type: schema.Type{Name: "smalldatetime"}},
			"c11": {Name: "k", Id: "c11", Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}},
			"c12": {Name: "l", Id: "c12", Type: schema.Type{Name: "image"}},
			"c13": {Name: "m", Id: "c13", Type: schema.Type{Name: "geometry"}},
			"c14": {Name: "n", Id: "c14", Type: schema.Type{Name: "bit"}},
			"c15": {Name: "o", Id: "c15", Type: schema.Type{Name: "uniqueidentifier"}},
			"c22": {Name: "p", Id: "c22", Type: schema.Type{Name: "real"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c1"}},
		ForeignKeys: []schema.ForeignKey{{Name: "fk_test", ColIds: []string{"c4"}, ReferTableId: "t2", ReferColumnIds: []string{"c16"}, OnDelete: "", OnUpdate: ""},
			{Name: "fk_test2", ColIds: []string{"c1"}, ReferTableId: "t3", ReferColumnIds: []string{"c19"}, OnDelete: "", OnUpdate: ""}},
		Indexes: []schema.Index{{Name: "index1", Unique: true, Keys: []schema.Key{{ColId: "c1", Desc: false}, {ColId: "c4", Desc: true}}}},
	}
	conv.SrcSchema[tableId] = srcSchema
	conv.SrcSchema["t2"] = schema.Table{
		Name:   "ref_table",
		Id:     "t2",
		ColIds: []string{"c16", "c17", "c18"},
		ColDefs: map[string]schema.Column{
			"c16": {Name: "dref", Id: "c16", Type: schema.Type{Name: "varchar", Mods: []int64{6}}},
			"c17": {Name: "b", Id: "c17", Type: schema.Type{Name: "float"}},
			"c18": {Name: "c", Id: "c18", Type: schema.Type{Name: "bool"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c16"}},
	}
	conv.SrcSchema["t3"] = schema.Table{
		Name:   "ref_table2",
		Id:     "t3",
		ColIds: []string{"c19", "c20", "c21"},
		ColDefs: map[string]schema.Column{
			"c19": {Name: "aref", Id: "c19", Type: schema.Type{Name: "int"}},
			"c20": {Name: "b", Id: "c20", Type: schema.Type{Name: "float"}},
			"c21": {Name: "c", Id: "c21", Type: schema.Type{Name: "bool"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c19"}},
	}
	conv.UsedNames = map[string]bool{"ref_table": true, "ref_table2": true}
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	ctx := context.Background()
	mockAccessor.On("VerifyExpressions", ctx, mock.Anything).Return(internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1", "colId": "c1", "checkConstraintName": "check1"}, ExpressionId: "expr1"}},
		},
	})
	schemaToSpanner := common.SchemaToSpannerImpl{
		ExpressionVerificationAccessor: mockAccessor,
		DdlV:                           &expressions_api.MockDDLVerifier{},
	}
	assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))
	actual := conv.SpSchema[tableId]
	dropComments(&actual) // Don't test comment.
	expected := ddl.CreateTable{
		Name:   name,
		Id:     tableId,
		ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12", "c13", "c14", "c15", "c22"},
		ColDefs: map[string]ddl.ColumnDef{
			"c1":  {Name: "a", Id: "c1", T: ddl.Type{Name: ddl.Int64}},
			"c2":  {Name: "b", Id: "c2", T: ddl.Type{Name: ddl.Float64}},
			"c3":  {Name: "c", Id: "c3", T: ddl.Type{Name: ddl.Int64}},
			"c4":  {Name: "d", Id: "c4", T: ddl.Type{Name: ddl.String, Len: int64(6)}},
			"c5":  {Name: "e", Id: "c5", T: ddl.Type{Name: ddl.Numeric}},
			"c6":  {Name: "f", Id: "c6", T: ddl.Type{Name: ddl.Bytes, Len: int64(8)}},
			"c7":  {Name: "g", Id: "c7", T: ddl.Type{Name: ddl.Bytes, Len: int64(4000)}},
			"c8":  {Name: "h", Id: "c8", T: ddl.Type{Name: ddl.Date}},
			"c9":  {Name: "i", Id: "c9", T: ddl.Type{Name: ddl.Numeric}},
			"c10": {Name: "j", Id: "c10", T: ddl.Type{Name: ddl.Timestamp}},
			"c11": {Name: "k", Id: "c11", T: ddl.Type{Name: ddl.String, Len: int64(50)}},
			"c12": {Name: "l", Id: "c12", T: ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}},
			"c13": {Name: "m", Id: "c13", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
			"c14": {Name: "n", Id: "c14", T: ddl.Type{Name: ddl.Bool}},
			"c15": {Name: "o", Id: "c15", T: ddl.Type{Name: ddl.UUID}},
			"c22": {Name: "p", Id: "c22", T: ddl.Type{Name: ddl.Float32}},
		},

		PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}},
		ForeignKeys: []ddl.Foreignkey{{Name: "fk_test", ColIds: []string{"c4"}, ReferTableId: "t2", ReferColumnIds: []string{"c16"}, OnDelete: "", OnUpdate: ""},
			{Name: "fk_test2", ColIds: []string{"c1"}, ReferTableId: "t3", ReferColumnIds: []string{"c19"}, OnDelete: "", OnUpdate: ""}},
		Indexes: []ddl.CreateIndex{{Name: "index1", TableId: tableId, Unique: true, Keys: []ddl.IndexKey{{ColId: "c1", Desc: false}, {ColId: "c4", Desc: true}}}},
	}
	assert.Equal(t, expected, actual)

	expectedIssues := internal.TableIssues{
		TableLevelIssues: []internal.SchemaIssue{internal.ForeignKeyActionNotSupported},
		ColumnLevelIssues: map[string][]internal.SchemaIssue{
			"c1":  {internal.Widened},
			"c3":  {internal.Widened},
			"c10": {internal.Datetime},
			"c12": {internal.PossibleOverflow},
			"c13": {internal.NoGoodType},
		},
	}
	assert.Equal(t, expectedIssues, conv.SchemaIssues[tableId])
}

// An xml column maps to STRING(MAX) with only the size warning, so a NOT NULL
// source column stays NOT NULL.
func TestToSpannerType_XmlNotNullStaysNotNull(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	tableId := "t1"
	conv.SrcSchema[tableId] = schema.Table{
		Name:   "items",
		Id:     tableId,
		ColIds: []string{"c1", "c2"},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "id", Id: "c1", Type: schema.Type{Name: "bigint"}, NotNull: true},
			"c2": {Name: "doc", Id: "c2", Type: schema.Type{Name: "xml"}, NotNull: true},
		},
		PrimaryKeys: []schema.Key{{ColId: "c1"}},
	}
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	mockAccessor.On("VerifyExpressions", context.Background(), mock.Anything).Return(internal.VerifyExpressionsOutput{})
	schemaToSpanner := common.SchemaToSpannerImpl{
		ExpressionVerificationAccessor: mockAccessor,
		DdlV:                           &expressions_api.MockDDLVerifier{},
	}
	assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))
	doc := conv.SpSchema[tableId].ColDefs["c2"]
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, doc.T)
	assert.True(t, doc.NotNull)
	assert.True(t, conv.SpSchema[tableId].ColDefs["c1"].NotNull)
	assert.Equal(t, []internal.SchemaIssue{internal.StringOverflow}, conv.SchemaIssues[tableId].ColumnLevelIssues["c2"])
}

// This is just a very basic smoke-test for toSpannerPostgreSQLDialectType.
func TestToSpannerPostgreSQLDialectType(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	name := "test"
	tableId := "t1"
	srcSchema := schema.Table{
		Name:   name,
		Id:     tableId,
		ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12", "c13", "c14", "c15", "c22"},
		ColDefs: map[string]schema.Column{
			"c1":  {Name: "a", Id: "c1", Type: schema.Type{Name: "int"}},
			"c2":  {Name: "b", Id: "c2", Type: schema.Type{Name: "float"}},
			"c3":  {Name: "c", Id: "c3", Type: schema.Type{Name: "tinyint", Mods: []int64{1}}},
			"c4":  {Name: "d", Id: "c4", Type: schema.Type{Name: "varchar", Mods: []int64{6}}},
			"c5":  {Name: "e", Id: "c5", Type: schema.Type{Name: "numeric"}},
			"c6":  {Name: "f", Id: "c6", Type: schema.Type{Name: "timestamp"}},
			"c7":  {Name: "g", Id: "c7", Type: schema.Type{Name: "binary", Mods: []int64{4000}}},
			"c8":  {Name: "h", Id: "c8", Type: schema.Type{Name: "date"}},
			"c9":  {Name: "i", Id: "c9", Type: schema.Type{Name: "money"}},
			"c10": {Name: "j", Id: "c10", Type: schema.Type{Name: "smalldatetime"}},
			"c11": {Name: "k", Id: "c11", Type: schema.Type{Name: "nvarchar", Mods: []int64{50}}},
			"c12": {Name: "l", Id: "c12", Type: schema.Type{Name: "image"}},
			"c13": {Name: "m", Id: "c13", Type: schema.Type{Name: "geometry"}},
			"c14": {Name: "n", Id: "c14", Type: schema.Type{Name: "bit"}},
			"c15": {Name: "o", Id: "c15", Type: schema.Type{Name: "uniqueidentifier"}},
			"c22": {Name: "p", Id: "c22", Type: schema.Type{Name: "real"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c1"}},
		ForeignKeys: []schema.ForeignKey{{Name: "fk_test", ColIds: []string{"c4"}, ReferTableId: "t2", ReferColumnIds: []string{"c16"}, OnDelete: "", OnUpdate: ""},
			{Name: "fk_test2", ColIds: []string{"c1"}, ReferTableId: "t3", ReferColumnIds: []string{"c19"}, OnDelete: "", OnUpdate: ""}},
		Indexes: []schema.Index{{Name: "index1", Unique: true, Keys: []schema.Key{{ColId: "c1", Desc: false}, {ColId: "c4", Desc: true}}}},
	}
	conv.SrcSchema[tableId] = srcSchema
	conv.SrcSchema["t2"] = schema.Table{
		Name:   "ref_table",
		Id:     "t2",
		ColIds: []string{"c16", "c17", "c18"},
		ColDefs: map[string]schema.Column{
			"c16": {Name: "dref", Id: "c16", Type: schema.Type{Name: "varchar", Mods: []int64{6}}},
			"c17": {Name: "b", Id: "c17", Type: schema.Type{Name: "float"}},
			"c18": {Name: "c", Id: "c18", Type: schema.Type{Name: "bool"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c16"}},
	}
	conv.SrcSchema["t3"] = schema.Table{
		Name:   "ref_table2",
		Id:     "t3",
		ColIds: []string{"c19", "c20", "c21"},
		ColDefs: map[string]schema.Column{
			"c19": {Name: "aref", Id: "c19", Type: schema.Type{Name: "int"}},
			"c20": {Name: "b", Id: "c20", Type: schema.Type{Name: "float"}},
			"c21": {Name: "c", Id: "c21", Type: schema.Type{Name: "bool"}},
		},
		PrimaryKeys: []schema.Key{{ColId: "c19"}},
	}
	conv.UsedNames = map[string]bool{"ref_table": true, "ref_table2": true}
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	ctx := context.Background()
	mockAccessor.On("VerifyExpressions", ctx, mock.Anything).Return(internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1", "colId": "c1", "checkConstraintName": "check1"}, ExpressionId: "expr1"}},
		},
	})
	schemaToSpanner := common.SchemaToSpannerImpl{
		ExpressionVerificationAccessor: mockAccessor,
		DdlV:                           &expressions_api.MockDDLVerifier{},
	}
	assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))
	actual := conv.SpSchema[tableId]
	dropComments(&actual) // Don't test comment.
	expected := ddl.CreateTable{
		Name:   name,
		Id:     tableId,
		ColIds: []string{"c1", "c2", "c3", "c4", "c5", "c6", "c7", "c8", "c9", "c10", "c11", "c12", "c13", "c14", "c15", "c22"},
		ColDefs: map[string]ddl.ColumnDef{
			"c1":  {Name: "a", Id: "c1", T: ddl.Type{Name: ddl.Int64}},
			"c2":  {Name: "b", Id: "c2", T: ddl.Type{Name: ddl.Float64}},
			"c3":  {Name: "c", Id: "c3", T: ddl.Type{Name: ddl.Int64}},
			"c4":  {Name: "d", Id: "c4", T: ddl.Type{Name: ddl.String, Len: int64(6)}},
			"c5":  {Name: "e", Id: "c5", T: ddl.Type{Name: ddl.Numeric}},
			"c6":  {Name: "f", Id: "c6", T: ddl.Type{Name: ddl.Bytes, Len: int64(8)}},
			"c7":  {Name: "g", Id: "c7", T: ddl.Type{Name: ddl.Bytes, Len: int64(4000)}},
			"c8":  {Name: "h", Id: "c8", T: ddl.Type{Name: ddl.Date}},
			"c9":  {Name: "i", Id: "c9", T: ddl.Type{Name: ddl.Numeric}},
			"c10": {Name: "j", Id: "c10", T: ddl.Type{Name: ddl.Timestamp}},
			"c11": {Name: "k", Id: "c11", T: ddl.Type{Name: ddl.String, Len: int64(50)}},
			"c12": {Name: "l", Id: "c12", T: ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}},
			"c13": {Name: "m", Id: "c13", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
			"c14": {Name: "n", Id: "c14", T: ddl.Type{Name: ddl.Bool}},
			"c15": {Name: "o", Id: "c15", T: ddl.Type{Name: ddl.UUID}},
			"c22": {Name: "p", Id: "c22", T: ddl.Type{Name: ddl.Float32}},
		},

		PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}},
		ForeignKeys: []ddl.Foreignkey{{Name: "fk_test", ColIds: []string{"c4"}, ReferTableId: "t2", ReferColumnIds: []string{"c16"}, OnDelete: "", OnUpdate: ""},
			{Name: "fk_test2", ColIds: []string{"c1"}, ReferTableId: "t3", ReferColumnIds: []string{"c19"}, OnDelete: "", OnUpdate: ""}},
		Indexes: []ddl.CreateIndex{{Name: "index1", TableId: tableId, Unique: true, Keys: []ddl.IndexKey{{ColId: "c1", Desc: false}, {ColId: "c4", Desc: true}}}},
	}
	assert.Equal(t, expected, actual)

	expectedIssues := internal.TableIssues{
		TableLevelIssues: []internal.SchemaIssue{internal.ForeignKeyActionNotSupported},
		ColumnLevelIssues: map[string][]internal.SchemaIssue{
			"c1":  {internal.Widened},
			"c3":  {internal.Widened},
			"c6":  {internal.PGBytesLengthNotSupported},
			"c7":  {internal.PGBytesLengthNotSupported},
			"c10": {internal.Datetime},
			"c12": {internal.PossibleOverflow},
			"c13": {internal.NoGoodType},
		},
	}
	assert.Equal(t, expectedIssues, conv.SchemaIssues[tableId])
}

func dropComments(t *ddl.CreateTable) {
	t.Comment = ""
	for _, c := range t.ColIds {
		cd := t.ColDefs[c]
		cd.Comment = ""
		t.ColDefs[c] = cd
	}
}

// A column whose default draws from a source sequence uses a bit-reversed
// Spanner sequence in both dialects, and the report notes it.
func TestToSpannerDDL_SequenceDefault(t *testing.T) {
	for _, tc := range []struct {
		dialect string
		seqDDL  string
		colDDL  string
	}{
		{constants.DIALECT_GOOGLESQL, "CREATE SEQUENCE items_seq OPTIONS (sequence_kind='bit_reversed_positive')", "id INT64 NOT NULL  DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE items_seq))"},
		{constants.DIALECT_POSTGRESQL, "CREATE SEQUENCE items_seq BIT_REVERSED_POSITIVE", "id INT8 NOT NULL  DEFAULT NEXTVAL('items_seq')"},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SpDialect = tc.dialect
			conv.SrcSequences = map[string]ddl.Sequence{"s1": {Id: "s1", Name: "items_seq"}}
			conv.SrcSchema = map[string]schema.Table{
				"t1": {
					Name:   "items",
					Id:     "t1",
					ColIds: []string{"c1", "c2"},
					ColDefs: map[string]schema.Column{
						"c1": {Name: "id", Id: "c1", Type: schema.Type{Name: "int"}, NotNull: true, AutoGen: ddl.AutoGenCol{Name: "items_seq", GenerationType: constants.SEQUENCE}},
						"c2": {Name: "v", Id: "c2", Type: schema.Type{Name: "int"}},
					},
					PrimaryKeys: []schema.Key{{ColId: "c1"}},
				},
			}
			mockAccessor := new(mocks.MockExpressionVerificationAccessor)
			mockAccessor.On("VerifyExpressions", context.Background(), mock.Anything).Return(internal.VerifyExpressionsOutput{})
			schemaToSpanner := common.SchemaToSpannerImpl{
				ExpressionVerificationAccessor: mockAccessor,
				DdlV:                           &expressions_api.MockDDLVerifier{},
			}
			assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))

			assert.Equal(t, ddl.AutoGenCol{Name: "items_seq", GenerationType: constants.SEQUENCE}, conv.SpSchema["t1"].ColDefs["c1"].AutoGen)
			assert.Equal(t, map[string][]string{"t1": {"c1"}}, conv.SpSequences["s1"].ColumnsUsingSeq)
			assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.SequenceCreated)

			joined := strings.Join(ddl.GetDDL(ddl.Config{Tables: true, SpDialect: tc.dialect}, conv.SpSchema, conv.SpSequences, conv.DatabaseOptions), "\n")
			assert.Contains(t, joined, tc.seqDDL)
			assert.Contains(t, joined, tc.colDDL)
		})
	}
}

// A column whose sequence is not found keeps no default and is reported
// (AutoIncrement issue) instead of losing the default silently.
func TestToSpannerDDL_SequenceNotFound(t *testing.T) {
	conv := internal.MakeConv()
	conv.SrcSchema = map[string]schema.Table{
		"t1": {
			Name:   "items",
			Id:     "t1",
			ColIds: []string{"c1"},
			ColDefs: map[string]schema.Column{
				"c1": {Name: "id", Id: "c1", Type: schema.Type{Name: "int"}, NotNull: true, AutoGen: ddl.AutoGenCol{Name: "missing_seq", GenerationType: constants.SEQUENCE}},
			},
			PrimaryKeys: []schema.Key{{ColId: "c1"}},
		},
	}
	schemaToSpanner := common.SchemaToSpannerImpl{DdlV: &expressions_api.MockDDLVerifier{}}
	assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))

	assert.Equal(t, ddl.AutoGenCol{}, conv.SpSchema["t1"].ColDefs["c1"].AutoGen)
	assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.AutoIncrement)
	assert.NotContains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.SequenceCreated)
}

// Full conversion: sequences with the same name in two schemas become two
// Spanner sequences, and a sequence named like a table gets a "_seq" suffix
// while the table keeps its name.
func TestToSpannerDDL_SequenceNames(t *testing.T) {
	for _, tc := range []struct {
		dialect string
		want    []string
	}{
		{constants.DIALECT_GOOGLESQL, []string{
			"CREATE SEQUENCE order_seq OPTIONS (sequence_kind='bit_reversed_positive')",
			"CREATE SEQUENCE sales_order_seq OPTIONS (sequence_kind='bit_reversed_positive')",
			"CREATE SEQUENCE items_seq OPTIONS (sequence_kind='bit_reversed_positive')",
			"CREATE TABLE orders (\n\tid INT64 NOT NULL  DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq)),",
			"CREATE TABLE invoices (\n\tid INT64 NOT NULL  DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE sales_order_seq)),",
			"CREATE TABLE items (\n\tid INT64 NOT NULL  DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE items_seq)),",
			"CREATE TABLE amounts (\n\tid INT64 NOT NULL  DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE order_seq)),",
		}},
		{constants.DIALECT_POSTGRESQL, []string{
			"CREATE SEQUENCE order_seq BIT_REVERSED_POSITIVE",
			"CREATE SEQUENCE sales_order_seq BIT_REVERSED_POSITIVE",
			"CREATE SEQUENCE items_seq BIT_REVERSED_POSITIVE",
			"CREATE TABLE orders (\n\tid INT8 NOT NULL  DEFAULT NEXTVAL('order_seq'),",
			"CREATE TABLE invoices (\n\tid INT8 NOT NULL  DEFAULT NEXTVAL('sales_order_seq'),",
			"CREATE TABLE items (\n\tid INT8 NOT NULL  DEFAULT NEXTVAL('items_seq'),",
			"CREATE TABLE amounts (\n\tid INT8 NOT NULL  DEFAULT NEXTVAL('order_seq'),",
		}},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			intCol := []driver.Value{"id", "int", "NO", "(NEXT VALUE FOR order_seq)", nil, 10, 0, 0, nil}
			ms := columnMocks("dbo", "orders", [][]driver.Value{intCol, {"v", "int", "YES", nil, nil, 10, 0, 0, nil}})
			ms = append(ms, sequenceMocks(
				[][]driver.Value{{"sales", "order_seq"}, {"dbo", "order_seq"}, {"dbo", "items"}},
				[][]driver.Value{{"orders"}, {"invoices"}, {"items"}, {"amounts"}})...)
			ms = append(ms, columnMocks("sales", "invoices", [][]driver.Value{intCol, {"v", "int", "YES", nil, nil, 10, 0, 0, nil}})...)
			ms = append(ms, columnMocks("dbo", "items", [][]driver.Value{{"id", "int", "NO", "(NEXT VALUE FOR [dbo].[items])", nil, 10, 0, 0, nil}, {"v", "int", "YES", nil, nil, 10, 0, 0, nil}})...)
			ms = append(ms, columnMocks("dbo", "amounts", [][]driver.Value{{"id", "decimal", "NO", "(NEXT VALUE FOR [dbo].[order_seq])", nil, 18, 0, 0, nil}, {"v", "int", "YES", nil, nil, 10, 0, 0, nil}})...)
			isi := InfoSchemaImpl{"testdb", mkMockDB(t, ms)}

			conv := internal.MakeConv()
			conv.SpDialect = tc.dialect
			for i, tbl := range []common.SchemaAndName{{Schema: "dbo", Name: "orders"}, {Schema: "sales", Name: "invoices"}, {Schema: "dbo", Name: "items"}, {Schema: "dbo", Name: "amounts"}} {
				colDefs, colIds, err := isi.GetColumns(conv, tbl, nil, nil)
				assert.NoError(t, err)
				id := fmt.Sprintf("t%d", i)
				conv.SrcSchema[id] = schema.Table{Name: isi.GetTableName(tbl.Schema, tbl.Name), Schema: tbl.Schema, Id: id, ColIds: colIds, ColDefs: colDefs, PrimaryKeys: []schema.Key{{ColId: colIds[0]}}}
			}
			schemaToSpanner := common.SchemaToSpannerImpl{DdlV: &expressions_api.MockDDLVerifier{}}
			assert.Nil(t, schemaToSpanner.SchemaToSpannerDDL(conv, ToDdlImpl{}, internal.AdditionalSchemaAttributes{}))

			assert.Equal(t, 3, len(conv.SpSequences))
			for _, name := range []string{"order_seq", "sales_order_seq", "items_seq"} {
				assert.True(t, conv.UsedNames[name], name)
			}
			joined := strings.Join(ddl.GetDDL(ddl.Config{Tables: true, SpDialect: tc.dialect}, conv.SpSchema, conv.SpSequences, conv.DatabaseOptions), "\n")
			for _, want := range tc.want {
				assert.Contains(t, joined, want)
			}
		})
	}
}
