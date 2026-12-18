// Copyright 2020 Google LLC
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
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/mocks"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
)

func Test_quoteIfNeeded(t *testing.T) {

	type arg struct {
		s string
	}

	tests := []struct {
		name              string
		args              arg
		expectedTableName string
	}{
		{
			name: "quoteIfNeeded",
			args: arg{
				s: "table Name",
			},
			expectedTableName: "\"table Name\"",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := quoteIfNeeded(tt.args.s)
			if !reflect.DeepEqual(result, tt.expectedTableName) {
				t.Errorf("quoteIfNeeded() returned incorrect output, got %v and want %v", result, tt.expectedTableName)
			}
		})
	}
}

func Test_cvtPrimaryKeys(t *testing.T) {
	srcKeys := []schema.Key{
		{
			ColId: "c1",
			Desc:  true,
			Order: 1,
		},
	}
	resultIndexKey := []ddl.IndexKey{{
		ColId: "c1",
		Desc:  true,
		Order: 1,
	},
	}

	type arg struct {
		srcKeys []schema.Key
	}

	tests := []struct {
		name             string
		args             arg
		expectedIndexKey []ddl.IndexKey
	}{
		{
			name: "Creating PrimaryKeys for the tables",
			args: arg{
				srcKeys: srcKeys,
			},
			expectedIndexKey: resultIndexKey,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := cvtPrimaryKeys(tt.args.srcKeys)
			if !reflect.DeepEqual(result, tt.expectedIndexKey) {
				t.Errorf("cvtPrimaryKeys() output doesn't match, got %v and want %v", result, tt.expectedIndexKey)
			}
		})
	}
}

func Test_cvtForeignKeys(t *testing.T) {
	conv := internal.Conv{
		SrcSchema: map[string]schema.Table{
			"t1": {
				Name:   "table1",
				Id:     "t1",
				ColIds: []string{"c1", "c2"},
				ColDefs: map[string]schema.Column{
					"c1": {Name: "a", Id: "c1", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
					"c2": {Name: "b", Id: "c2", Type: schema.Type{Name: ddl.Numeric, Mods: []int64{6, 4}}},
				},
				ForeignKeys: []schema.ForeignKey{{Name: "fk1", Id: "f1", ColumnNames: []string{"a"}, ColIds: []string{"c1"}, ReferTableId: "t2", ReferColumnIds: []string{"c3"}, ReferTableName: "table2", ReferColumnNames: []string{"c"}, OnDelete: constants.FK_RESTRICT, OnUpdate: constants.FK_CASCADE}},
			},
			"t2": {
				Name:   "table2",
				Id:     "t2",
				ColIds: []string{"c3"},
				ColDefs: map[string]schema.Column{
					"c3": {Name: "c", Id: "c3", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
				},
			},
		},
		UsedNames:    map[string]bool{},
		SchemaIssues: map[string]internal.TableIssues{},
	}
	spTableName := "table1"
	srcTableId := "t1"
	srcKeys := []schema.ForeignKey{
		{
			Name:             "fk1",
			ColIds:           []string{"c1"},
			ColumnNames:      []string{"a"},
			ReferTableId:     "t2",
			ReferTableName:   "table2",
			ReferColumnIds:   []string{"c3"},
			ReferColumnNames: []string{"c"},
			Id:               "f1",
			OnDelete:         constants.FK_RESTRICT,
			OnUpdate:         constants.FK_CASCADE,
		},
	}

	resultForeignKey := []ddl.Foreignkey{{
		Name:           "fk1",
		ColIds:         []string{"c1"},
		ReferTableId:   "t2",
		ReferColumnIds: []string{"c3"},
		Id:             "f1",
		OnDelete:       constants.FK_NO_ACTION,
		OnUpdate:       constants.FK_NO_ACTION,
	},
	}

	type arg struct {
		conv        *internal.Conv
		spTableName string
		srcTableTd  string
		srcKey      []schema.ForeignKey
		isRestore   bool
	}

	tc := []struct {
		name               string
		args               arg
		expectedForeignKey []ddl.Foreignkey
		Error              error
	}{
		{
			name: "creating foreign key in spanner schema",
			args: arg{
				conv:        &conv,
				spTableName: spTableName,
				srcTableTd:  srcTableId,
				srcKey:      srcKeys,
				isRestore:   false,
			},
			expectedForeignKey: resultForeignKey,
			Error:              nil,
		},
	}
	for _, tt := range tc {
		t.Run(tt.name, func(t *testing.T) {
			result := cvtForeignKeys(tt.args.conv, tt.args.spTableName, tt.args.srcTableTd, tt.args.srcKey, tt.args.isRestore)
			if !reflect.DeepEqual(result, tt.expectedForeignKey) {
				t.Errorf("cvtForeignKeys() output mismatch, got %v and want %v,%v", result, tt.expectedForeignKey, tt.Error)
			}
		})
	}
}

func Test_cvtIndexes(t *testing.T) {
	tableId := "t1"
	spColIds := []string{"c1", "c2", "c3"}

	spIndexes := []ddl.CreateIndex{
		{
			Name:    "indexName",
			TableId: "t1",
			Unique:  true,
			Keys: []ddl.IndexKey{
				{ColId: "c1", Desc: true, Order: 1},
				{ColId: "c2", Desc: true, Order: 2},
				{ColId: "c3", Desc: true, Order: 3},
			},
			Id:              "t1",
			StoredColumnIds: []string{"c1", "c2", "c3"},
		},
	}

	srcIndexes := []schema.Index{
		{
			Name:   "indexName",
			Unique: true,
			Keys: []schema.Key{
				{ColId: "c1", Desc: true, Order: 1},
				{ColId: "c2", Desc: true, Order: 2},
				{ColId: "c3", Desc: true, Order: 3},
			},
			Id:              "t1",
			StoredColumnIds: []string{"c1", "c2", "c3"},
		},
	}

	conv := internal.Conv{
		SrcSchema: map[string]schema.Table{
			"t1": {
				Name:   "table1",
				Id:     "t1",
				ColIds: []string{"c1", "c2", "c3"},
				ColDefs: map[string]schema.Column{
					"c1": {Name: "a", Id: "c1", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
					"c2": {Name: "b", Id: "c2", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
					"c3": {Name: "c", Id: "cc3", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
				},
				Indexes: srcIndexes,
			},
		},
		UsedNames: map[string]bool{},
		SpSchema: ddl.Schema{
			"t1": ddl.CreateTable{
				Name:   "table1",
				ColIds: []string{"c1", "c2", "c3"},
				ColDefs: map[string]ddl.ColumnDef{
					"c1": {Name: "a", Id: "c1", T: ddl.Type{Name: ddl.String, Len: 255}},
					"c2": {Name: "b", Id: "c2", T: ddl.Type{Name: ddl.String, Len: 255}},
					"c3": {Name: "c", Id: "c3", T: ddl.Type{Name: ddl.String, Len: 255}},
				},
				Id: "t1",
			},
		},
	}

	type arg struct {
		conv       *internal.Conv
		tableId    string
		srcIndexes []schema.Index
		spColIds   []string
	}

	tests := []struct {
		name              string
		args              arg
		ExpectedSpIndexes []ddl.CreateIndex
	}{
		{
			name: "Adding Index to the table",
			args: arg{
				conv:       &conv,
				tableId:    tableId,
				srcIndexes: srcIndexes,
				spColIds:   spColIds,
			},
			ExpectedSpIndexes: spIndexes,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := cvtIndexes(tt.args.conv, tt.args.tableId, tt.args.srcIndexes, tt.args.spColIds, tt.args.conv.SpSchema[tt.args.tableId].ColDefs)
			if !reflect.DeepEqual(got, tt.ExpectedSpIndexes) {
				t.Errorf("cvtIndexes() = %v and wants %v", got, tt.ExpectedSpIndexes)
			}
		})
	}
}

func Test_cvtForeignKeysForAReferenceTable(t *testing.T) {
	conv := internal.Conv{
		SrcSchema: map[string]schema.Table{
			"t1": {
				Name:   "table1",
				Id:     "t1",
				ColIds: []string{"c1", "c2"},
				ColDefs: map[string]schema.Column{
					"c1": {Name: "a", Id: "c1", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
					"c2": {Name: "b", Id: "c2", Type: schema.Type{Name: ddl.Numeric, Mods: []int64{6, 4}}},
				},
				ForeignKeys: []schema.ForeignKey{{Name: "fk1", Id: "f1", ColumnNames: []string{"a"}, ColIds: []string{"c1"}, ReferTableId: "t2", ReferColumnIds: []string{"c3"}, ReferTableName: "table2", ReferColumnNames: []string{"c"}, OnDelete: constants.FK_RESTRICT, OnUpdate: constants.FK_CASCADE}},
			},
			"t2": {
				Name:   "table2",
				Id:     "t2",
				ColIds: []string{"c3"},
				ColDefs: map[string]schema.Column{
					"c3": {Name: "c", Id: "c3", Type: schema.Type{Name: ddl.String, Mods: []int64{255}}},
				},
				ForeignKeys: []schema.ForeignKey{},
			},
		},
		UsedNames: map[string]bool{},
		SpSchema: ddl.Schema{
			"t2": ddl.CreateTable{
				Name:   "table2",
				ColIds: []string{"c3"},
				ColDefs: map[string]ddl.ColumnDef{
					"c3": {Name: "c", Id: "c3", T: ddl.Type{Name: ddl.String, Len: 255}},
				},
				Id:          "t2",
				ForeignKeys: []ddl.Foreignkey{},
			},
		},
	}
	tableId := "t2"
	referTableId := "t2"
	srcKey := []schema.ForeignKey{
		{
			Name:             "fk1",
			ColIds:           []string{"c1"},
			ColumnNames:      []string{"a"},
			ReferTableId:     "t2",
			ReferTableName:   "table2",
			ReferColumnIds:   []string{"c3"},
			ReferColumnNames: []string{"c"},
			Id:               "f1",
			OnDelete:         constants.FK_RESTRICT,
			OnUpdate:         constants.FK_CASCADE,
		},
		{
			Name:             "fk2",
			ColIds:           []string{"c1"},
			ColumnNames:      []string{"a"},
			ReferTableId:     "t2",
			ReferTableName:   "table2",
			ReferColumnIds:   []string{"c3"},
			ReferColumnNames: []string{"c"},
			Id:               "f2",
			OnDelete:         constants.FK_RESTRICT,
			OnUpdate:         constants.FK_CASCADE,
		},
	}
	resultForeignKey := []ddl.Foreignkey{
		{
			Name:           "fk1",
			ColIds:         []string{"c1"},
			ReferTableId:   "t2",
			ReferColumnIds: []string{"c3"},
			Id:             "f1",
			OnDelete:       constants.FK_NO_ACTION,
			OnUpdate:       constants.FK_NO_ACTION,
		},
		{
			Name:           "fk2",
			ColIds:         []string{"c1"},
			ReferTableId:   "t2",
			ReferColumnIds: []string{"c3"},
			Id:             "f2",
			OnDelete:       constants.FK_NO_ACTION,
			OnUpdate:       constants.FK_NO_ACTION,
		},
	}
	spKey := []ddl.Foreignkey{{
		Name:           "fk1",
		ColIds:         []string{"c1"},
		ReferTableId:   "t2",
		ReferColumnIds: []string{"c3"},
		Id:             "f1",
		OnDelete:       constants.FK_NO_ACTION,
		OnUpdate:       constants.FK_NO_ACTION,
	},
	}

	tc := []struct {
		conv               *internal.Conv
		TableId            string
		ReferTableId       string
		srcKeys            []schema.ForeignKey
		spKeys             []ddl.Foreignkey
		expectedForeignKey []ddl.Foreignkey
	}{
		{
			conv:               &conv,
			srcKeys:            srcKey,
			TableId:            tableId,
			ReferTableId:       referTableId,
			spKeys:             spKey,
			expectedForeignKey: resultForeignKey,
		},
	}

	for _, tt := range tc {
		t.Run("testCase for referTable", func(t *testing.T) {
			result := cvtForeignKeysForAReferenceTable(tt.conv, tt.TableId, tt.ReferTableId, tt.srcKeys, tt.spKeys)
			if !reflect.DeepEqual(result, tt.expectedForeignKey) {
				t.Errorf("cvtForeignKeysForAReferenceTable() = %v and wants %v ", result, tt.expectedForeignKey)
			}
		})
	}
}

func Test_SchemaToSpannerSequenceHelper(t *testing.T) {
	expectedConv := internal.MakeConv()
	expectedConv.SpSequences["s1"] = ddl.Sequence{
		Name:             "Sequence1",
		Id:               "s1",
		SequenceKind:     "BIT REVERSED POSITIVE",
		SkipRangeMin:     "1",
		SkipRangeMax:     "2",
		StartWithCounter: "3",
	}
	expectedConv.UsedNames["sequence1"] = true
	tc := []struct {
		expectedConv *internal.Conv
		srcSequence  ddl.Sequence
	}{
		{
			expectedConv: expectedConv,
			srcSequence: ddl.Sequence{
				Name:             "Sequence1",
				Id:               "s1",
				SequenceKind:     constants.AUTO_INCREMENT,
				SkipRangeMin:     "1",
				SkipRangeMax:     "2",
				StartWithCounter: "3",
			},
		},
	}

	for _, tt := range tc {
		conv := internal.MakeConv()
		ss := SchemaToSpannerImpl{
			DdlV: &expressions_api.MockDDLVerifier{},
		}
		ss.SchemaToSpannerSequenceHelper(conv, tt.srcSequence)
		assert.Equal(t, expectedConv, conv)
	}
}

func Test_cvtCheckContraint(t *testing.T) {

	conv := internal.MakeConv()
	srcSchema := []schema.CheckConstraint{
		{
			Id:     "cc1",
			Name:   "check_1",
			Expr:   "age > 0",
			ExprId: "expr1",
		},
		{
			Id:     "cc2",
			Name:   "check_2",
			Expr:   "age < 99",
			ExprId: "expr2",
		},
		{
			Id:     "cc3",
			Name:   "@invalid_name", // incompatabile name
			Expr:   "age != 0",
			ExprId: "expr3",
		},
	}
	spSchema := []ddl.CheckConstraint{
		{
			Id:     "cc1",
			Name:   "check_1",
			Expr:   "age > 0",
			ExprId: "expr1",
		},
		{
			Id:     "cc2",
			Name:   "check_2",
			Expr:   "age < 99",
			ExprId: "expr2",
		},
		{
			Id:     "cc3",
			Name:   "Ainvalid_name",
			Expr:   "age != 0",
			ExprId: "expr3",
		},
	}
	result := cvtCheckConstraint(conv, srcSchema)
	assert.Equal(t, spSchema, result)
}

func TestSpannerSchemaApplyExpressions(t *testing.T) {
	makeConv := func() *internal.Conv {
		conv := internal.MakeConv()
		conv.SchemaIssues = make(map[string]internal.TableIssues)
		conv.SchemaIssues["table1"] = internal.TableIssues{
			ColumnLevelIssues: make(map[string][]internal.SchemaIssue),
		}
		conv.SpSchema = ddl.Schema{
			"table1": {
				ColDefs: map[string]ddl.ColumnDef{
					"col1": {},
				},
			},
		}
		return conv
	}

	makeResultConv := func(SpSchema ddl.Schema, SchemaIssues map[string]internal.TableIssues) *internal.Conv {
		conv := internal.MakeConv()
		conv.SpSchema = SpSchema
		conv.SchemaIssues = SchemaIssues
		return conv
	}

	testCases := []struct {
		name         string
		conv         *internal.Conv
		expressions  internal.VerifyExpressionsOutput
		expectedConv *internal.Conv
	}{
		{
			name: "successful default value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: true,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "DEFAULT",
							ExpressionId: "expr1",
							Expression:   "SELECT 1",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {
								DefaultValue: ddl.DefaultValue{
									IsPresent: true,
									Value: ddl.Expression{
										ExpressionId: "expr1",
										Statement:    "SELECT 1",
									},
								},
							},
						},
					},
				}, map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: make(map[string][]internal.SchemaIssue),
					},
				}),
		},
		{
			name: "failed default value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: false,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "DEFAULT",
							ExpressionId: "expr1",
							Expression:   "SELECT 1",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {},
						},
					},
				},
				map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: map[string][]internal.SchemaIssue{
							"col1": {internal.DefaultValue},
						},
					},
				}),
		},
		{
			name: "successful stored generated value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: true,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "STORED",
							ExpressionId: "expr2",
							Expression:   "col2 + 1",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {
								GeneratedColumn: ddl.GeneratedColumn{
									IsPresent: true,
									Value: ddl.Expression{
										ExpressionId: "expr2",
										Statement:    "(col2 + 1)",
									},
									Type: ddl.GeneratedColStored,
								},
							},
						},
					},
				}, map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: make(map[string][]internal.SchemaIssue),
					},
				}),
		},
		{
			name: "failed stored generated value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: false,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "STORED",
							ExpressionId: "expr2",
							Expression:   "col2 + 1",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {},
						},
					},
				},
				map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: map[string][]internal.SchemaIssue{
							"col1": {internal.GeneratedColumnValueError},
						},
					},
				}),
		},
		{
			name: "successful virtual generated value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: true,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "VIRTUAL",
							ExpressionId: "expr3",
							Expression:   "col2 + 2",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {
								GeneratedColumn: ddl.GeneratedColumn{
									IsPresent: true,
									Value: ddl.Expression{
										ExpressionId: "expr3",
										Statement:    "(col2 + 2)",
									},
									Type: ddl.GeneratedColVirtual,
								},
							},
						},
					},
				}, map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: make(map[string][]internal.SchemaIssue),
					},
				}),
		},
		{
			name: "failed virtual generated value application",
			conv: makeConv(),
			expressions: internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
					{
						Result: false,
						ExpressionDetail: internal.ExpressionDetail{
							Type:         "VIRTUAL",
							ExpressionId: "expr3",
							Expression:   "col2 + 2",
							Metadata:     map[string]string{"TableId": "table1", "ColId": "col1"},
						},
					},
				},
			},
			expectedConv: makeResultConv(
				ddl.Schema{
					"table1": {
						ColDefs: map[string]ddl.ColumnDef{
							"col1": {},
						},
					},
				},
				map[string]internal.TableIssues{
					"table1": {
						ColumnLevelIssues: map[string][]internal.SchemaIssue{
							"col1": {internal.GeneratedColumnValueError},
						},
					},
				}),
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			spannerSchemaApplyExpressions(tc.conv, tc.expressions)
			assert.Equal(t, tc.expectedConv, tc.conv)
		})
	}
}

func TestVerifyCheckConstraintExpressions(t *testing.T) {
	tests := []struct {
		name                    string
		expressions             []ddl.CheckConstraint
		expectedResults         []internal.ExpressionVerificationOutput
		expectedCheckConstraint []ddl.CheckConstraint
		expectedResponse        bool
	}{
		{
			name: "AllValidExpressions",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: false,
		},
		{
			name: "InvalidSyntaxError",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
				{Expr: "(col1 > 18", ExprId: "expr2", Name: "check2"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
				{Result: false, Err: errors.New("Syntax error ..."), ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 18", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr2"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: true,
		},
		{
			name: "NameError",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
				{Expr: "(col1 > 18)", ExprId: "expr2", Name: "check2"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
				{Result: false, Err: errors.New("Unrecognized name ..."), ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 18)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr2"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: true,
		},
		{
			name: "TypeError",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
				{Expr: "(col1 > 18)", ExprId: "expr2", Name: "check2"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
				{Result: false, Err: errors.New("No matching signature for operator"), ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 18)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr2"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: true,
		},
		{
			name: "FunctionError",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
				{Expr: "(col1 > 18)", ExprId: "expr2", Name: "check2"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
				{Result: false, Err: errors.New("Function not found"), ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 18)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr2"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: true,
		},
		{
			name: "GenericError",
			expressions: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
				{Expr: "(col1 > 18)", ExprId: "expr2", Name: "check2"},
			},
			expectedResults: []internal.ExpressionVerificationOutput{
				{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr1"}},
				{Result: false, Err: errors.New("Unhandle error"), ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 18)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1"}, ExpressionId: "expr2"}},
			},
			expectedCheckConstraint: []ddl.CheckConstraint{
				{Expr: "(col1 > 0)", ExprId: "expr1", Name: "check1"},
			},
			expectedResponse: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			mockAccessor := new(mocks.MockExpressionVerificationAccessor)
			handler := &SchemaToSpannerImpl{ExpressionVerificationAccessor: mockAccessor}

			conv := internal.MakeConv()

			ctx := context.Background()

			conv.SpSchema = map[string]ddl.CreateTable{
				"t1": {
					Name:        "table1",
					Id:          "t1",
					PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}},
					ColIds:      []string{"c1"},
					ColDefs: map[string]ddl.ColumnDef{
						"c1": {Name: "col1", Id: "c1", T: ddl.Type{Name: ddl.Int64}},
					},
					CheckConstraints: tc.expressions,
				},
			}

			mockAccessor.On("VerifyExpressions", ctx, mock.Anything).Return(internal.VerifyExpressionsOutput{
				ExpressionVerificationOutputList: tc.expectedResults,
			})
			mockAccessor.On("RefreshSpannerClient", ctx, mock.Anything, mock.Anything).Return(nil)
			handler.VerifyExpressions(conv)
			assert.Equal(t, conv.SpSchema["t1"].CheckConstraints, tc.expectedCheckConstraint)

		})
	}
}

func TestSchemaToSpannerDDLHelper_CassandraOpts(t *testing.T) {
	conv := internal.MakeConv()
	conv.Source = constants.CASSANDRA

	srcTable := schema.Table{
		Name:   "users",
		Id:     "t1",
		ColIds: []string{"c1"},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "user_id", Id: "c1", Type: schema.Type{Name: "uuid"}},
		},
	}

	mockToddl := new(MockOptionProvider)

	expectedSpannerType := ddl.Type{Name: ddl.String, Len: 36}
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(expectedSpannerType, []internal.SchemaIssue(nil))

	expectedAnnotation := "uuid"
	mockToddl.On("GetTypeOption", "uuid", expectedSpannerType).Return(expectedAnnotation)

	ss := SchemaToSpannerImpl{} 
	err := ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false)

	assert.Nil(t, err)
	assert.Contains(t, conv.SpSchema, "t1", "Spanner schema for table t1 should be created")
	spTable := conv.SpSchema["t1"]
	assert.Contains(t, spTable.ColDefs, "c1", "Spanner column for c1 should be created")
	spCol := spTable.ColDefs["c1"]
	assert.NotNil(t, spCol.Opts)
	assert.Contains(t, spCol.Opts, "cassandra_type")
	assert.Equal(t, expectedAnnotation, spCol.Opts["cassandra_type"])
	mockToddl.AssertCalled(t, "ToSpannerType", mock.Anything, "", mock.AnythingOfType("schema.Type"), mock.AnythingOfType("bool"))
	mockToddl.AssertCalled(t, "GetTypeOption", "uuid", expectedSpannerType)
}

// Child partitions must be left out of the Spanner schema by default, since the
// parent table already yields all of their rows.
func TestSchemaToSpannerDDLHelper_PartitionedTables(t *testing.T) {
	makeSrcTable := func(partitionParent string) schema.Table {
		return schema.Table{
			Name:   "orders_2024",
			Id:     "t1",
			ColIds: []string{"c1"},
			ColDefs: map[string]schema.Column{
				"c1": {Name: "order_id", Id: "c1", Type: schema.Type{Name: "bigint"}},
			},
			PartitionParent: partitionParent,
		}
	}

	testCases := []struct {
		name            string
		partitionParent string
		isRestore       bool
		wantConverted   bool
		wantIssue       bool
	}{
		{
			name:            "child partition is skipped and flagged by default",
			partitionParent: "orders",
			isRestore:       false,
			wantConverted:   false,
			wantIssue:       true,
		},
		{
			name:            "child partition is converted when explicitly restored",
			partitionParent: "orders",
			isRestore:       true,
			wantConverted:   true,
			wantIssue:       false,
		},
		{
			name:            "regular table is unaffected",
			partitionParent: "",
			isRestore:       false,
			wantConverted:   true,
			wantIssue:       false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			srcTable := makeSrcTable(tc.partitionParent)
			conv.SrcSchema[srcTable.Id] = srcTable

			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, mock.Anything, mock.Anything, mock.Anything).
				Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil)).Maybe()

			ss := SchemaToSpannerImpl{}
			err := ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, tc.isRestore)
			assert.Nil(t, err)

			_, converted := conv.SpSchema[srcTable.Id]
			assert.Equal(t, tc.wantConverted, converted)

			hasIssue := IsSchemaIssuePresent(
				conv.SchemaIssues[srcTable.Id].TableLevelIssues, internal.PartitionedTable)
			assert.Equal(t, tc.wantIssue, hasIssue)

			// A skipped partition stays in SrcSchema so the UI can grey it out and
			// offer Restore.
			assert.Contains(t, conv.SrcSchema, srcTable.Id)
		})
	}
}

func TestBuildSchemaTable_PropagatesPartitionParent(t *testing.T) {
	for _, parent := range []string{"orders", ""} {
		table := BuildSchemaTable(
			SchemaAndName{Schema: "public", Name: "orders_2024"},
			"orders_2024",
			map[string]schema.Column{"c1": {Name: "order_id", Id: "c1"}},
			[]string{"c1"},
			nil, nil, nil, nil,
			parent,
		)
		assert.Equal(t, parent, table.PartitionParent)
	}
}

func TestCreatePrimaryKeyExpressionVerifyInput(t *testing.T) {
	expressions := internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{
				Result: true,
				ExpressionDetail: internal.ExpressionDetail{
					Metadata: map[string]string{"TableId": "t1", "IsPrimaryKey": "true"},
				},
			},
			{
				Result: true,
				ExpressionDetail: internal.ExpressionDetail{
					Metadata: map[string]string{"TableId": "t2", "IsPrimaryKey": "false"},
				},
			},
			{
				Result: false,
				ExpressionDetail: internal.ExpressionDetail{
					Metadata: map[string]string{"TableId": "t3", "IsPrimaryKey": "true"},
				},
			},
			{
				Result: true,
				ExpressionDetail: internal.ExpressionDetail{
					Metadata: map[string]string{"TableId": "t1", "IsPrimaryKey": "true"},
				},
			},
		},
	}
	res := createPrimaryKeyExpressionVerifyInput(expressions)
	assert.Equal(t, 1, len(res))
	assert.Equal(t, "t1", res[0].Metadata["TableId"])
}

func TestRemoveGeneratedColumnExpressionFromPrimaryKey(t *testing.T) {
	conv := internal.MakeConv()
	conv.SchemaIssues = make(map[string]internal.TableIssues)
	conv.SchemaIssues["t1"] = internal.TableIssues{ColumnLevelIssues: make(map[string][]internal.SchemaIssue)}
	conv.SpSchema = ddl.Schema{
		"t1": ddl.CreateTable{
			PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}},
			ColDefs: map[string]ddl.ColumnDef{
				"c1": {
					GeneratedColumn: ddl.GeneratedColumn{
						IsPresent: true,
					},
				},
			},
		},
	}
	removeGeneratedColumnExpressionFromPrimaryKey(conv, "t1")
	assert.False(t, conv.SpSchema["t1"].ColDefs["c1"].GeneratedColumn.IsPresent)
	assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"], internal.GeneratedColumnValueError)
}

func TestApplyExpressionGeneratedColumnPKErrors(t *testing.T) {
	conv := internal.MakeConv()
	conv.SchemaIssues = make(map[string]internal.TableIssues)
	conv.SchemaIssues["t1"] = internal.TableIssues{ColumnLevelIssues: make(map[string][]internal.SchemaIssue)}
	conv.SpSchema = ddl.Schema{
		"t1": ddl.CreateTable{
			PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}},
			ColDefs: map[string]ddl.ColumnDef{
				"c1": {
					GeneratedColumn: ddl.GeneratedColumn{
						IsPresent: true,
					},
				},
			},
		},
	}
	expressions := internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{
				Result: false,
				ExpressionDetail: internal.ExpressionDetail{
					Metadata: map[string]string{"TableId": "t1", "IsPrimaryKey": "true"},
				},
			},
		},
	}
	applyExpressionGeneratedColumnPKErrors(conv, expressions)
	assert.False(t, conv.SpSchema["t1"].ColDefs["c1"].GeneratedColumn.IsPresent)
}

// Spanner identity columns must be INT64. An identity column that the source maps to
// another type keeps its type and loses the identity: if it is not part of the primary
// key, it gets a warning; if it is, a new INT64 identity column replaces it in the
// primary key and a unique index keeps the source primary key columns unique.
func TestHasNonDefaultIdentityOptions(t *testing.T) {
	tests := []struct {
		name string
		col  schema.Column
		want bool
	}{
		{"nothing reported", schema.Column{}, false},
		{"start value and increment 1", schema.Column{IdentitySeed: "1", IdentityIncrement: "1"}, false},
		{"start value other than 1", schema.Column{IdentitySeed: "1000", IdentityIncrement: "1"}, true},
		{"increment other than 1", schema.Column{IdentitySeed: "1", IdentityIncrement: "2"}, true},
		{"next value 1", schema.Column{IdentityNextValue: "1", IdentityIncrement: "1"}, false},
		{"next value other than 1", schema.Column{IdentityNextValue: "1000", IdentityIncrement: "1"}, true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.want, hasNonDefaultIdentityOptions(tc.col))
		})
	}
}

func TestSchemaToSpannerDDLHelper_IdentityColumnType(t *testing.T) {
	identity := &ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY}
	srcAutoGen := ddl.AutoGenCol{Name: constants.AUTO_INCREMENT, GenerationType: constants.AUTO_INCREMENT}
	tests := []struct {
		name           string
		primaryKeys    []schema.Key
		mappedType     ddl.Type
		mappedIssues   []internal.SchemaIssue
		autoGen        *ddl.AutoGenCol
		expectedAuto   ddl.AutoGenCol
		expectedIssues []internal.SchemaIssue
		expectNewPk    bool
		seed, incr     string
	}{
		{
			name:           "INT64 identity with a seed and increment other than 1 gets a warning",
			mappedType:     ddl.Type{Name: ddl.Int64},
			autoGen:        identity,
			expectedAuto:   *identity,
			seed:           "1000",
			incr:           "10",
			expectedIssues: []internal.SchemaIssue{internal.IdentitySkipRange, internal.IdentityOptionsNotMigrated},
		},
		{
			name:           "INT64 identity with seed 1 and increment 1 gets no warning",
			mappedType:     ddl.Type{Name: ddl.Int64},
			autoGen:        identity,
			expectedAuto:   *identity,
			seed:           "1",
			incr:           "1",
			expectedIssues: []internal.SchemaIssue{internal.IdentitySkipRange},
		},
		{
			name:           "INT64 identity with only a non-default increment gets a warning",
			mappedType:     ddl.Type{Name: ddl.Int64},
			autoGen:        identity,
			expectedAuto:   *identity,
			seed:           "1",
			incr:           "-1",
			expectedIssues: []internal.SchemaIssue{internal.IdentitySkipRange, internal.IdentityOptionsNotMigrated},
		},
		{
			name:           "NUMERIC identity with a seed only reports that the identity is lost",
			primaryKeys:    []schema.Key{{ColId: "c2"}},
			mappedType:     ddl.Type{Name: ddl.Numeric},
			autoGen:        identity,
			expectedAuto:   ddl.AutoGenCol{},
			seed:           "1000",
			incr:           "10",
			expectedIssues: []internal.SchemaIssue{internal.IdentityTypeNotSupported},
		},
		{
			name:           "INT64 identity primary key is unchanged",
			primaryKeys:    []schema.Key{{ColId: "c1"}},
			mappedType:     ddl.Type{Name: ddl.Int64},
			autoGen:        identity,
			expectedAuto:   *identity,
			expectedIssues: []internal.SchemaIssue{internal.IdentitySkipRange},
		},
		{
			name:           "INT64 identity non key column is unchanged",
			mappedType:     ddl.Type{Name: ddl.Int64},
			autoGen:        identity,
			expectedAuto:   *identity,
			expectedIssues: []internal.SchemaIssue{internal.IdentitySkipRange},
		},
		{
			name:           "NUMERIC identity non key column loses the identity with a warning",
			primaryKeys:    []schema.Key{{ColId: "c2"}},
			mappedType:     ddl.Type{Name: ddl.Numeric},
			mappedIssues:   []internal.SchemaIssue{internal.Numeric},
			autoGen:        identity,
			expectedAuto:   ddl.AutoGenCol{},
			expectedIssues: []internal.SchemaIssue{internal.Numeric, internal.IdentityTypeNotSupported},
		},
		{
			name:           "NUMERIC identity primary key is replaced by a new INT64 identity column",
			primaryKeys:    []schema.Key{{ColId: "c1"}},
			mappedType:     ddl.Type{Name: ddl.Numeric},
			mappedIssues:   []internal.SchemaIssue{internal.Numeric},
			autoGen:        identity,
			expectedAuto:   ddl.AutoGenCol{},
			expectedIssues: []internal.SchemaIssue{internal.Numeric, internal.IdentityPrimaryKeyAdded},
			expectNewPk:    true,
		},
		{
			name:           "NUMERIC identity in a composite primary key is replaced in place",
			primaryKeys:    []schema.Key{{ColId: "c2", Order: 1}, {ColId: "c1", Desc: true, Order: 2}},
			mappedType:     ddl.Type{Name: ddl.Numeric},
			autoGen:        identity,
			expectedAuto:   ddl.AutoGenCol{},
			expectedIssues: []internal.SchemaIssue{internal.IdentityPrimaryKeyAdded},
			expectNewPk:    true,
		},
		{
			name:           "no auto generation returned does not panic",
			primaryKeys:    []schema.Key{{ColId: "c1"}},
			mappedType:     ddl.Type{Name: ddl.Numeric},
			autoGen:        nil,
			expectedAuto:   ddl.AutoGenCol{},
			expectedIssues: nil,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			srcTable := schema.Table{
				Name:        "T",
				Id:          "t1",
				ColIds:      []string{"c1", "c2"},
				PrimaryKeys: tc.primaryKeys,
				ColDefs: map[string]schema.Column{
					"c1": {Name: "ID", Id: "c1", NotNull: true, Type: schema.Type{Name: "NUMBER"}, AutoGen: srcAutoGen, IdentitySeed: tc.seed, IdentityIncrement: tc.incr},
					"c2": {Name: "synth_id", Id: "c2", NotNull: true, Type: schema.Type{Name: "VARCHAR2"}},
				},
			}
			conv.SrcSchema[srcTable.Id] = srcTable
			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, mock.Anything).Return(tc.mappedType, tc.mappedIssues)
			mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "VARCHAR2"}, mock.Anything).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))
			if tc.autoGen == nil {
				mockToddl.On("GetColumnAutoGen", mock.Anything, srcAutoGen, "c1", "t1").Return(nil, nil)
			} else {
				mockToddl.On("GetColumnAutoGen", mock.Anything, srcAutoGen, "c1", "t1").Return(tc.autoGen, nil)
			}

			ss := SchemaToSpannerImpl{}
			err := ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false)
			assert.Nil(t, err)

			spTable := conv.SpSchema["t1"]
			col := spTable.ColDefs["c1"]
			// The source column always keeps its type and NOT NULL.
			assert.Equal(t, tc.mappedType, col.T)
			assert.True(t, col.NotNull)
			assert.Equal(t, tc.expectedAuto, col.AutoGen)
			assert.Equal(t, tc.expectedIssues, conv.SchemaIssues["t1"].ColumnLevelIssues["c1"])
			mockToddl.AssertNotCalled(t, "ToSpannerType", mock.Anything, ddl.Int64, mock.Anything, mock.Anything)

			if !tc.expectNewPk {
				assert.Equal(t, []string{"c1", "c2"}, spTable.ColIds)
				assert.Empty(t, spTable.Indexes)
				return
			}
			// A new INT64 identity column replaces the source column in the primary key.
			assert.Equal(t, 3, len(spTable.ColIds))
			newColId := spTable.ColIds[1]
			newCol := spTable.ColDefs[newColId]
			assert.Equal(t, "synth_id0", newCol.Name) // "synth_id" is already a column name.
			assert.Equal(t, ddl.Type{Name: ddl.Int64}, newCol.T)
			assert.True(t, newCol.NotNull)
			assert.Equal(t, constants.IDENTITY, newCol.AutoGen.GenerationType)
			assert.Equal(t, []internal.SchemaIssue{internal.IdentitySkipRange}, conv.SchemaIssues["t1"].ColumnLevelIssues[newColId])

			var expectedPk, expectedUniqueKeys []ddl.IndexKey
			for _, k := range tc.primaryKeys {
				expectedUniqueKeys = append(expectedUniqueKeys, ddl.IndexKey{ColId: k.ColId, Desc: k.Desc, Order: k.Order})
				colId := k.ColId
				if colId == "c1" {
					colId = newColId
				}
				expectedPk = append(expectedPk, ddl.IndexKey{ColId: colId, Desc: k.Desc, Order: k.Order})
			}
			assert.Equal(t, expectedPk, spTable.PrimaryKeys)
			// A unique index keeps the source primary key columns unique.
			assert.Equal(t, 1, len(spTable.Indexes))
			assert.True(t, spTable.Indexes[0].Unique)
			assert.Equal(t, "T_original_pk", spTable.Indexes[0].Name)
			assert.Equal(t, "t1", spTable.Indexes[0].TableId)
			assert.Equal(t, expectedUniqueKeys, spTable.Indexes[0].Keys)
		})
	}
}

func TestUniqueColumnName(t *testing.T) {
	colDefs := map[string]ddl.ColumnDef{"c1": {Name: "ID"}}
	assert.Equal(t, "synth_id", internal.UniqueColumnName(colDefs, "synth_id"))
	colDefs["c2"] = ddl.ColumnDef{Name: "SYNTH_ID"}
	colDefs["c3"] = ddl.ColumnDef{Name: "synth_id0"}
	assert.Equal(t, "synth_id1", internal.UniqueColumnName(colDefs, "synth_id"))
}

func TestSchemaToSpannerDDLHelper_CaseInsensitiveColumnCollisionIssue(t *testing.T) {
	conv := internal.MakeConv()
	srcTable := schema.Table{
		Name:        "ITEMS",
		Id:          "t1",
		ColIds:      []string{"c1", "c2", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "ID", Id: "c1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"c2": {Name: "Code", Id: "c2", Type: schema.Type{Name: "VARCHAR2"}},
			"c3": {Name: "CODE", Id: "c3", Type: schema.Type{Name: "VARCHAR2"}},
		},
	}
	conv.SrcSchema[srcTable.Id] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, true).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "VARCHAR2"}, false).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	err := ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false)
	assert.Nil(t, err)

	assert.Equal(t, "Code", conv.SpSchema["t1"].ColDefs["c2"].Name)
	assert.Equal(t, "CODE_2", conv.SpSchema["t1"].ColDefs["c3"].Name)
	assert.Empty(t, conv.SchemaIssues["t1"].ColumnLevelIssues["c2"])
	assert.Equal(t, []internal.SchemaIssue{internal.NameCollision}, conv.SchemaIssues["t1"].ColumnLevelIssues["c3"])

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	if assert.Equal(t, 1, len(rep.TableReports)) && assert.Equal(t, 1, len(rep.TableReports[0].Issues)) {
		assert.Equal(t, "Warning", rep.TableReports[0].Issues[0].IssueType)
		assert.Equal(t, []reports.Issue{
			{
				Category:    "NAME_COLLISION",
				Description: "Column 'CODE' is mapped to 'CODE_2' for table 'ITEMS' due to a case-insensitive name collision with column 'Code'. Names must be unique case-insensitively in Spanner",
			},
		}, rep.TableReports[0].Issues[0].IssueList)
	}
}

func TestNameCollisionReportedForObjectsAndNotManualRenames(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	t1 := schema.Table{
		Name:        "Items",
		Id:          "t1",
		ColIds:      []string{"c1", "c2", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "id", Id: "c1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"c2": {Name: "a$b", Id: "c2", Type: schema.Type{Name: "VARCHAR2"}},
			"c3": {Name: "a#b", Id: "c3", Type: schema.Type{Name: "VARCHAR2"}},
		},
		Indexes:          []schema.Index{{Id: "i1", Name: "idx_shared", Keys: []schema.Key{{ColId: "c2", Order: 1}}}},
		ForeignKeys:      []schema.ForeignKey{{Id: "f1", Name: "fk_shared", ColIds: []string{"c2"}, ReferTableId: "t1", ReferColumnIds: []string{"c1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
		CheckConstraints: []schema.CheckConstraint{{Id: "k1", ExprId: "e1", Name: "ck_shared", Expr: "(a_b <> '')"}},
	}
	t2 := schema.Table{
		Name:        "ITEMS",
		Id:          "t2",
		ColIds:      []string{"d1", "d2"},
		PrimaryKeys: []schema.Key{{ColId: "d1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"d1": {Name: "id", Id: "d1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"d2": {Name: "val", Id: "d2", Type: schema.Type{Name: "VARCHAR2"}},
		},
		Indexes:          []schema.Index{{Id: "i2", Name: "IDX_SHARED", Keys: []schema.Key{{ColId: "d2", Order: 1}}}},
		ForeignKeys:      []schema.ForeignKey{{Id: "f2", Name: "fk_shared", ColIds: []string{"d2"}, ReferTableId: "t1", ReferColumnIds: []string{"c1"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
		CheckConstraints: []schema.CheckConstraint{{Id: "k2", ExprId: "e2", Name: "CK_SHARED", Expr: "(val <> '')"}},
	}
	conv.SrcSchema[t1.Id] = t1
	conv.SrcSchema[t2.Id] = t2

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, true).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "VARCHAR2"}, false).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, t1, false))
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, t2, false))

	// Illegal column names (even when colliding after FixName) still report ILLEGAL_NAME.
	assert.Equal(t, []internal.SchemaIssue{internal.IllegalName}, conv.SchemaIssues["t1"].ColumnLevelIssues["c2"])
	assert.Equal(t, []internal.SchemaIssue{internal.IllegalName}, conv.SchemaIssues["t1"].ColumnLevelIssues["c3"])

	// Simulate manual rename of t1's check constraint to a custom name with numeric suffix
	// that has no colliding object: must not be reported as NAME_COLLISION.
	sp1 := conv.SpSchema["t1"]
	sp1.CheckConstraints = append(sp1.CheckConstraints, ddl.CheckConstraint{Id: "k3", ExprId: "e3", Name: "ck_manual_1", Expr: "(id > 0)"})
	conv.SpSchema["t1"] = sp1
	src1 := conv.SrcSchema["t1"]
	src1.CheckConstraints = append(src1.CheckConstraints, schema.CheckConstraint{Id: "k3", ExprId: "e3", Name: "ck_manual", Expr: "(id > 0)"})
	conv.SrcSchema["t1"] = src1

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	byTable := map[string]reports.TableReport{}
	for _, tr := range rep.TableReports {
		byTable[tr.SrcTableName] = tr
	}

	// Table t2 collided with t1 on table name, FK name, index name, and check constraint name.
	var t2Issues []reports.Issue
	for _, g := range byTable["ITEMS"].Issues {
		if g.IssueType == "Warning" || g.IssueType == "Warnings" {
			t2Issues = append(t2Issues, g.IssueList...)
		}
	}
	assert.Equal(t, 4, len(t2Issues))
	var descs []string
	for _, iss := range t2Issues {
		assert.Equal(t, "NAME_COLLISION", iss.Category)
		descs = append(descs, iss.Description)
	}
	assert.Contains(t, descs[0], "Foreign Key 'fk_shared' is mapped to 'fk_shared_")
	assert.Contains(t, descs[0], "due to a name collision with foreign key 'fk_shared'")
	assert.Contains(t, descs[1], "Index 'IDX_SHARED' is mapped to 'IDX_SHARED_")
	assert.Contains(t, descs[1], "due to a case-insensitive name collision with index 'idx_shared'")
	assert.Contains(t, descs[2], "Check Constraint 'CK_SHARED' is mapped to 'CK_SHARED_")
	assert.Contains(t, descs[2], "due to a case-insensitive name collision with check constraint 'ck_shared'")
	assert.Contains(t, descs[3], "Table 'ITEMS' is mapped to 'ITEMS_")
	assert.Contains(t, descs[3], "due to a case-insensitive name collision with table 'Items'")

	// Table t1 only has ILLEGAL_NAME for a$b / a#b — not NAME_COLLISION for ck_manual_1.
	for _, g := range byTable["Items"].Issues {
		for _, iss := range g.IssueList {
			assert.NotEqual(t, "NAME_COLLISION", iss.Category)
		}
	}
}

func TestNameCollision_ExactCaseColumnAndPromotedUniqueIndexEdgeCases(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	// t1: illegal column "a$b" maps to "a_b", colliding with legal column "a_b" (exact-case collision).
	// Also has no PK and two unique indexes: "uk$1" (promoted to PK, fixed name "uk_1") and "uk_keep" (kept).
	t1 := schema.Table{
		Name:   "t1",
		Id:     "t1",
		ColIds: []string{"c1", "c2", "c3"},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "a$b", Id: "c1", NotNull: true, Type: schema.Type{Name: "VARCHAR2"}},
			"c2": {Name: "a_b", Id: "c2", NotNull: true, Type: schema.Type{Name: "VARCHAR2"}},
			"c3": {Name: "k", Id: "c3", NotNull: true, Type: schema.Type{Name: "VARCHAR2"}},
		},
		Indexes: []schema.Index{
			{Id: "i1", Name: "uk$1", Unique: true, Keys: []schema.Key{{ColId: "c1", Order: 1}}},
			{Id: "i2", Name: "uk_keep", Unique: true, Keys: []schema.Key{{ColId: "c3", Order: 1}}},
		},
	}
	// t2: legal index "uk_1" collides with t1's promoted index "uk$1" -> "uk_1".
	t2 := schema.Table{
		Name:        "t2",
		Id:          "t2",
		ColIds:      []string{"d1", "d2"},
		PrimaryKeys: []schema.Key{{ColId: "d1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"d1": {Name: "id", Id: "d1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"d2": {Name: "val", Id: "d2", Type: schema.Type{Name: "VARCHAR2"}},
		},
		Indexes: []schema.Index{
			{Id: "i3", Name: "uk_1", Keys: []schema.Key{{ColId: "d2", Order: 1}}},
		},
	}
	conv.SrcSchema[t1.Id] = t1
	conv.SrcSchema[t2.Id] = t2

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, true).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "VARCHAR2"}, false).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, t1, false))
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, t2, false))
	conv.AddPrimaryKeys()

	// Manually rename t1's kept index "uk_keep" -> "uk_keep_1": must NOT self-collide via SrcSchema.
	sp1 := conv.SpSchema["t1"]
	assert.Equal(t, 1, len(sp1.Indexes))
	sp1.Indexes[0].Name = "uk_keep_1"
	conv.SpSchema["t1"] = sp1

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	byTable := map[string]reports.TableReport{}
	for _, tr := range rep.TableReports {
		byTable[tr.SrcTableName] = tr
	}

	// t1's column "a_b" collided with exact-case "a_b", and "uk_keep_1" must NOT be flagged as NAME_COLLISION.
	var t1Collisions []string
	for _, g := range byTable["t1"].Issues {
		for _, iss := range g.IssueList {
			if iss.Category == "NAME_COLLISION" {
				t1Collisions = append(t1Collisions, iss.Description)
			}
		}
	}
	if assert.Equal(t, 1, len(t1Collisions)) {
		assert.Contains(t, t1Collisions[0], "due to a name collision with column 'a_b'")
		assert.NotContains(t, t1Collisions[0], "case-insensitive name collision")
	}

	// t2's index "uk_1" collided with t1's promoted index whose fixed name was "uk_1".
	var t2Collisions []string
	for _, g := range byTable["t2"].Issues {
		for _, iss := range g.IssueList {
			if iss.Category == "NAME_COLLISION" {
				t2Collisions = append(t2Collisions, iss.Description)
			}
		}
	}
	if assert.Equal(t, 1, len(t2Collisions)) {
		assert.Contains(t, t2Collisions[0], "Index 'uk_1' is mapped to 'uk_1_")
		assert.Contains(t, t2Collisions[0], "due to a name collision with index 'uk_1'")
	}
}

func TestCheckConstraintRenameReportedInNameChangesAndTableIssues(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	srcTable := schema.Table{
		Name:        "ITEMS",
		Id:          "t1",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "ID", Id: "c1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"c2": {Name: "QTY", Id: "c2", Type: schema.Type{Name: "NUMBER"}},
		},
		CheckConstraints: []schema.CheckConstraint{
			{
				Id:     "ck1",
				Name:   "CK_QTY_ENABLED",
				Expr:   "(QTY > 0)",
				ExprId: "e1",
			},
			{
				Id:     "ck_non_ascii",
				Name:   "проверка_ck",
				Expr:   "(QTY < 50)",
				ExprId: "e2",
			},
			{
				Id:     "ck_user_renamed",
				Name:   "CK_QTY_LEGAL",
				Expr:   "(QTY <> 10)",
				ExprId: "e3",
			},
			{
				Id:     "ck_unnamed",
				Name:   "",
				Expr:   "(QTY < 1000)",
				ExprId: "e4",
			},
			{
				Id:     "ck_cleared",
				Name:   "CK_TO_CLEAR",
				Expr:   "(QTY >= 1)",
				ExprId: "e5",
			},
		},
	}
	conv.SrcSchema["t1"] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, mock.Anything).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))

	spCks := conv.SpSchema["t1"].CheckConstraints
	assert.Equal(t, 5, len(spCks))
	assert.Equal(t, "CK_QTY_ENABLED", spCks[0].Name)
	assert.Equal(t, "A________ck", spCks[1].Name)

	// Simulate WebV2 saveCc() overwriting CheckConstraint.Id with row index,
	// user renaming a legal constraint, and user clearing a constraint name.
	spTbl := conv.SpSchema["t1"]
	spTbl.CheckConstraints[1].Id = "2"
	spTbl.CheckConstraints[2].Name = "CK_QTY_RENAMED"
	spTbl.CheckConstraints[4].Name = ""
	conv.SpSchema["t1"] = spTbl

	used := internal.ComputeUsedNames(conv)
	assert.True(t, used["ck_qty_enabled"])
	assert.True(t, used["a________ck"])
	assert.True(t, used["ck_qty_renamed"])
	assert.False(t, used[""])

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	assert.ElementsMatch(t, []reports.NameChange{
		{
			NameChangeType: "CheckConstraint",
			SourceTable:    "ITEMS",
			OldName:        "проверка_ck",
			NewName:        "A________ck",
		},
		{
			NameChangeType: "CheckConstraint",
			SourceTable:    "ITEMS",
			OldName:        "CK_QTY_LEGAL",
			NewName:        "CK_QTY_RENAMED",
		},
	}, rep.NameChanges)
	if assert.Equal(t, 1, len(rep.TableReports)) && assert.Equal(t, 1, len(rep.TableReports[0].Issues)) {
		assert.Equal(t, []reports.Issue{
			{
				Category:    "ILLEGAL_NAME",
				Description: "Names must adhere to the spanner regular expression {a-z|A-Z}[{a-z|A-Z|0-9|_}+], Check Constraint 'проверка_ck' is mapped to 'A________ck' for table 'ITEMS'",
			},
		}, rep.TableReports[0].Issues[0].IssueList)
	}
}

// TestCollationNotMigratedReport checks that a column whose source collation
// is not migrated (Spanner has no column collation) is reported as one
// warning per table naming each column and its collation, instead of the
// table being rated as mapped cleanly.
func TestCollationNotMigratedReport(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	srcTable := schema.Table{
		Name:        "ITEMS",
		Id:          "t1",
		ColIds:      []string{"c1", "c2", "c3"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "ID", Id: "c1", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			"c2": {Name: "CODE", Id: "c2", Type: schema.Type{Name: "CHAR", Mods: []int64{10}}, Collation: "BINARY_CI"},
			"c3": {Name: "TITLE", Id: "c3", Type: schema.Type{Name: "VARCHAR2", Mods: []int64{30}}, Collation: "BINARY_CI"},
		},
	}
	conv.SrcSchema["t1"] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(ddl.Type{Name: ddl.String, Len: 30}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))
	assert.Equal(t, []internal.SchemaIssue(nil), conv.SchemaIssues["t1"].ColumnLevelIssues["c1"])
	assert.Equal(t, []internal.SchemaIssue{internal.CollationNotMigrated}, conv.SchemaIssues["t1"].ColumnLevelIssues["c2"])
	assert.Equal(t, []internal.SchemaIssue{internal.CollationNotMigrated}, conv.SchemaIssues["t1"].ColumnLevelIssues["c3"])

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	if assert.Equal(t, 1, len(rep.TableReports)) {
		tr := rep.TableReports[0]
		assert.Equal(t, int64(1), tr.SchemaReport.Warnings)
		assert.NotEqual(t, "EXCELLENT", tr.SchemaReport.Rating)
		if assert.Equal(t, 1, len(tr.Issues)) {
			brief := "Spanner has no column collation and compares and sorts strings by their bytes, so comparisons, sorting and case or accent matching can differ from the source"
			assert.Equal(t, []reports.Issue{
				{
					Category:    "COLLATION_NOT_MIGRATED",
					Description: "Table 'ITEMS': The source collation of columns 'CODE' (BINARY_CI), 'TITLE' (BINARY_CI) is not migrated. " + brief,
				},
			}, tr.Issues[0].IssueList)
		}
	}
}

func TestUniquePKeyReportUsesColumnNameInsteadOfColId(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	srcTable := schema.Table{
		Name:   "ITEMS",
		Id:     "t1",
		ColIds: []string{"c1", "c2", "c3"},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "NAME", Id: "c1", Type: schema.Type{Name: "VARCHAR2", Mods: []int64{50}}},
			"c2": {Name: "CODE", Id: "c2", Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			"c3": {Name: "REGION", Id: "c3", Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
		},
		Indexes: []schema.Index{
			{
				Id:     "idx1",
				Name:   "ITEMS_CODE_REGION_UK",
				Unique: true,
				Keys: []schema.Key{
					{ColId: "c2", Order: 1},
					{ColId: "c3", Order: 2},
				},
			},
		},
	}
	conv.SrcSchema["t1"] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, false).Return(ddl.Type{Name: ddl.String, Len: 50}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))
	conv.AddPrimaryKeys()
	// Simulate table restore re-running AddPrimaryKeys: UniquePKey should not duplicate columns.
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, true))
	conv.AddPrimaryKeys()

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	if assert.Equal(t, 1, len(rep.TableReports)) && assert.Equal(t, 1, len(rep.TableReports[0].Issues)) {
		assert.Equal(t, "Warning", rep.TableReports[0].Issues[0].IssueType)
		assert.Equal(t, []reports.Issue{
			{
				Category:    "UNIQUE_INDEX_PRIMARY_KEY_NULLABLE",
				Description: "UNIQUE constraint on column(s) 'CODE, REGION' replaced with primary key since table 'ITEMS' didn't have one. Spanner requires a primary key for every table. Note: a Spanner primary key allows at most one NULL value per key column combination, whereas source UNIQUE constraints on nullable columns may allow multiple NULLs",
			},
		}, rep.TableReports[0].Issues[0].IssueList)
	}
}

func TestUniquePKeyReport_NotNullIsNoteAndExcellent_NullableIsWarning(t *testing.T) {
	tests := []struct {
		name           string
		cols           map[string]schema.Column
		keyCols        []string
		wantIssueType  string
		wantRating     string
		wantWarnings   int64
		wantNullNotice bool
	}{
		{
			name: "single UNIQUE NOT NULL column is lossless Note and EXCELLENT",
			cols: map[string]schema.Column{
				"c1": {Name: "CODE", Id: "c1", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
				"c2": {Name: "NAME", Id: "c2", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			},
			keyCols:        []string{"c1"},
			wantIssueType:  "Note",
			wantRating:     "EXCELLENT",
			wantWarnings:   0,
			wantNullNotice: false,
		},
		{
			name: "composite UNIQUE NOT NULL columns are lossless Note and EXCELLENT",
			cols: map[string]schema.Column{
				"c1": {Name: "CODE", Id: "c1", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
				"c2": {Name: "REGION", Id: "c2", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
				"c3": {Name: "NAME", Id: "c3", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			},
			keyCols:        []string{"c1", "c2"},
			wantIssueType:  "Note",
			wantRating:     "EXCELLENT",
			wantWarnings:   0,
			wantNullNotice: false,
		},
		{
			name: "nullable UNIQUE column is Warning mentioning NULL difference",
			cols: map[string]schema.Column{
				"c1": {Name: "CODE", Id: "c1", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
				"c2": {Name: "NAME", Id: "c2", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			},
			keyCols:        []string{"c1"},
			wantIssueType:  "Warning",
			wantRating:     "POOR",
			wantWarnings:   1,
			wantNullNotice: true,
		},
		{
			name: "composite UNIQUE with one nullable column is Warning mentioning NULL difference",
			cols: map[string]schema.Column{
				"c1": {Name: "CODE", Id: "c1", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
				"c2": {Name: "REGION", Id: "c2", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{10}}},
			},
			keyCols:        []string{"c1", "c2"},
			wantIssueType:  "Warning",
			wantRating:     "POOR",
			wantWarnings:   1,
			wantNullNotice: true,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SetSchemaMode()
			colIds := make([]string, 0, len(tc.cols))
			for id := range tc.cols {
				colIds = append(colIds, id)
			}
			keys := make([]schema.Key, 0, len(tc.keyCols))
			for i, colId := range tc.keyCols {
				keys = append(keys, schema.Key{ColId: colId, Order: i + 1})
			}
			srcTable := schema.Table{
				Name:    "ITEMS",
				Id:      "t1",
				ColIds:  colIds,
				ColDefs: tc.cols,
				Indexes: []schema.Index{{Id: "idx1", Name: "ITEMS_UK", Unique: true, Keys: keys}},
			}
			conv.SrcSchema["t1"] = srcTable

			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, false).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

			ss := SchemaToSpannerImpl{}
			assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))
			conv.AddPrimaryKeys()

			rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
			assert.Equal(t, tc.wantRating, rep.Summary.Rating)
			if assert.Equal(t, 1, len(rep.TableReports)) {
				tr := rep.TableReports[0]
				assert.Equal(t, tc.wantRating, tr.SchemaReport.Rating)
				assert.Equal(t, tc.wantWarnings, tr.SchemaReport.Warnings)
				if assert.Equal(t, 1, len(tr.Issues)) && assert.Equal(t, 1, len(tr.Issues[0].IssueList)) {
					assert.Equal(t, tc.wantIssueType, tr.Issues[0].IssueType)
					if tc.wantNullNotice {
						assert.Equal(t, "UNIQUE_INDEX_PRIMARY_KEY_NULLABLE", tr.Issues[0].IssueList[0].Category)
						assert.Contains(t, tr.Issues[0].IssueList[0].Description, "at most one NULL")
					} else {
						assert.Equal(t, "UNIQUE_INDEX_PRIMARY_KEY", tr.Issues[0].IssueList[0].Category)
						assert.NotContains(t, tr.Issues[0].IssueList[0].Description, "at most one NULL")
					}
				}
			}
		})
	}
}

func TestAddPrimaryKeys_PrefersNotNullUniqueIndexOverNullable(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	srcTable := schema.Table{
		Name:   "USERS",
		Id:     "t1",
		ColIds: []string{"c1", "c2"},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "EMAIL", Id: "c1", NotNull: false, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{50}}},
			"c2": {Name: "USERNAME", Id: "c2", NotNull: true, Type: schema.Type{Name: "VARCHAR2", Mods: []int64{30}}},
		},
		Indexes: []schema.Index{
			{Id: "i1", Name: "idx_email", Unique: true, Keys: []schema.Key{{ColId: "c1", Order: 1}}},
			{Id: "i2", Name: "idx_username", Unique: true, Keys: []schema.Key{{ColId: "c2", Order: 1}}},
		},
	}
	conv.SrcSchema["t1"] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, false).Return(ddl.Type{Name: ddl.String, Len: 50}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))
	conv.AddPrimaryKeys()

	sp := conv.SpSchema["t1"]
	assert.Equal(t, []ddl.IndexKey{{ColId: "c2", Order: 1}}, sp.PrimaryKeys)
	if assert.Equal(t, 1, len(sp.Indexes)) {
		assert.Equal(t, "idx_email", sp.Indexes[0].Name)
	}
	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	assert.Equal(t, "EXCELLENT", rep.TableReports[0].SchemaReport.Rating)
	assert.Equal(t, "Note", rep.TableReports[0].Issues[0].IssueType)
	assert.Equal(t, "UNIQUE_INDEX_PRIMARY_KEY", rep.TableReports[0].Issues[0].IssueList[0].Category)
}

func TestSchemaToSpannerDDLHelper_ForeignKeyAndCheckConstraintStates(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	parentTable := schema.Table{
		Name:        "PARENT",
		Id:          "t1",
		ColIds:      []string{"p1"},
		PrimaryKeys: []schema.Key{{ColId: "p1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"p1": {Name: "ID", Id: "p1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
		},
		DisabledForeignKeys:      []string{"PARENT_FK_DISABLED"},
		DisabledCheckConstraints: []string{"PARENT_CK_DISABLED"},
	}
	childTable := schema.Table{
		Name:        "CHILD",
		Id:          "t2",
		ColIds:      []string{"c1", "c2", "c3", "c4", "c5", "c6"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "ID", Id: "c1", NotNull: true, Type: schema.Type{Name: "NUMBER"}},
			"c2": {Name: "CASCADE_PID", Id: "c2", Type: schema.Type{Name: "NUMBER"}},
			"c3": {Name: "SETNULL_PID", Id: "c3", Type: schema.Type{Name: "NUMBER"}},
			"c4": {Name: "DEFER_PID", Id: "c4", Type: schema.Type{Name: "NUMBER"}},
			"c5": {Name: "DISABLED_PID", Id: "c5", Type: schema.Type{Name: "NUMBER"}},
			"c6": {Name: "QTY", Id: "c6", Type: schema.Type{Name: "NUMBER"}},
		},
		ForeignKeys: []schema.ForeignKey{
			{
				Id:             "fk1",
				Name:           "FK_CASCADE",
				ColIds:         []string{"c2"},
				ReferTableId:   "t1",
				ReferColumnIds: []string{"p1"},
				OnDelete:       constants.FK_CASCADE,
				OnUpdate:       constants.FK_NO_ACTION,
			},
			{
				Id:             "fk2",
				Name:           "FK_SET_NULL",
				ColIds:         []string{"c3"},
				ReferTableId:   "t1",
				ReferColumnIds: []string{"p1"},
				OnDelete:       constants.FK_SET_NULL,
				OnUpdate:       constants.FK_NO_ACTION,
			},
			{
				Id:             "fk3",
				Name:           "FK_DEFERRED",
				ColIds:         []string{"c4"},
				ReferTableId:   "t1",
				ReferColumnIds: []string{"p1"},
				OnDelete:       constants.FK_NO_ACTION,
				OnUpdate:       constants.FK_NO_ACTION,
				IsDeferrable:   true,
			},
		},
		DisabledForeignKeys: []string{"FK_DISABLED"},
		DisabledIndexes:     []string{"IDX_UNUSABLE"},
		CheckConstraints: []schema.CheckConstraint{
			{
				Id:     "ck1",
				Name:   "CK_QTY_ENABLED",
				Expr:   "(QTY > 0)",
				ExprId: "e1",
			},
		},
		DisabledCheckConstraints: []string{"CK_QTY_DISABLED"},
	}
	conv.SrcSchema["t1"] = parentTable
	conv.SrcSchema["t2"] = childTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "NUMBER"}, mock.Anything).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, parentTable, false))
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, childTable, false))

	// Verify migrated ForeignKeys: FK_DISABLED is skipped; FK_CASCADE keeps CASCADE; FK_SET_NULL becomes NO ACTION.
	spFks := conv.SpSchema["t2"].ForeignKeys
	assert.Equal(t, 3, len(spFks))
	assert.Equal(t, "FK_CASCADE", spFks[0].Name)
	assert.Equal(t, constants.FK_CASCADE, spFks[0].OnDelete)
	assert.Equal(t, "FK_SET_NULL", spFks[1].Name)
	assert.Equal(t, constants.FK_NO_ACTION, spFks[1].OnDelete)
	assert.Equal(t, "FK_DEFERRED", spFks[2].Name)
	assert.Equal(t, constants.FK_NO_ACTION, spFks[2].OnDelete)

	// Verify migrated CheckConstraints: CK_QTY_DISABLED is skipped.
	spCks := conv.SpSchema["t2"].CheckConstraints
	assert.Equal(t, 1, len(spCks))
	assert.Equal(t, "CK_QTY_ENABLED", spCks[0].Name)

	// Verify TableLevelIssues on CHILD.
	assert.Equal(t, []internal.SchemaIssue{
		internal.DisabledObjectSkipped,
		internal.DisabledObjectSkipped,
		internal.DisabledObjectSkipped,
		internal.ForeignKeyOnDelete,
		internal.ForeignKeyDeferrableNotSupported,
	}, conv.SchemaIssues["t2"].TableLevelIssues)

	// Verify StructuredReport warnings and table ratings.
	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	var parentReport, childReport *reports.TableReport
	for i := range rep.TableReports {
		switch rep.TableReports[i].SrcTableName {
		case "PARENT":
			parentReport = &rep.TableReports[i]
		case "CHILD":
			childReport = &rep.TableReports[i]
		}
	}
	// Skipped disabled objects emit warnings without downgrading a clean table to POOR.
	if assert.NotNil(t, parentReport) && assert.Equal(t, 1, len(parentReport.Issues)) {
		assert.Equal(t, "EXCELLENT", parentReport.SchemaReport.Rating)
		assert.Equal(t, 2, len(parentReport.Issues[0].IssueList))
	}
	if assert.NotNil(t, childReport) && assert.Equal(t, 1, len(childReport.Issues)) {
		assert.Equal(t, "POOR", childReport.SchemaReport.Rating)
		assert.Equal(t, []reports.Issue{
			{
				Category:    "FOREIGN_KEY_ACTIONS",
				Description: "Table 'CHILD': ON DELETE action of Foreign Key 'FK_SET_NULL' mapped from SET NULL to NO ACTION - Spanner supports only ON DELETE CASCADE/NO ACTION",
			},
			{
				Category:    "FOREIGN_KEY_DEFERRABLE_NOT_SUPPORTED",
				Description: "Table 'CHILD': Foreign Key 'FK_DEFERRED' is deferrable in the source database - Spanner does not support deferrable foreign keys, so it will be enforced immediately",
			},
			{
				Category:    "DISABLED_OBJECT_SKIPPED",
				Description: "Table 'CHILD': Foreign Key 'FK_DISABLED' is disabled, not validated or unusable in the source database and has been skipped",
			},
			{
				Category:    "DISABLED_OBJECT_SKIPPED",
				Description: "Table 'CHILD': Check constraint 'CK_QTY_DISABLED' is disabled, not validated or unusable in the source database and has been skipped",
			},
			{
				Category:    "DISABLED_OBJECT_SKIPPED",
				Description: "Table 'CHILD': Index 'IDX_UNUSABLE' is disabled, not validated or unusable in the source database and has been skipped",
			},
		}, childReport.Issues[0].IssueList)
	}

	// Verify restoring PARENT via SrcTableToSpannerDDL does not duplicate FKs or TableLevelIssues on CHILD.
	assert.Nil(t, SrcTableToSpannerDDL(conv, mockToddl, parentTable, nil))
	assert.Equal(t, 3, len(conv.SpSchema["t2"].ForeignKeys))
	assert.Equal(t, []internal.SchemaIssue{
		internal.DisabledObjectSkipped,
		internal.DisabledObjectSkipped,
		internal.DisabledObjectSkipped,
		internal.ForeignKeyOnDelete,
		internal.ForeignKeyDeferrableNotSupported,
	}, conv.SchemaIssues["t2"].TableLevelIssues)
}

// An index named PRIMARY_KEY (in any letter case) is renamed, since Spanner
// reserves that name, and the rename is reported (#1485).
func TestSchemaToSpannerDDLHelper_ReservedIndexName(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()

	srcTable := schema.Table{
		Name:        "items",
		Id:          "t1",
		ColIds:      []string{"c1", "c2"},
		PrimaryKeys: []schema.Key{{ColId: "c1", Order: 1}},
		ColDefs: map[string]schema.Column{
			"c1": {Name: "id", Id: "c1", NotNull: true, Type: schema.Type{Name: "int"}},
			"c2": {Name: "v", Id: "c2", Type: schema.Type{Name: "varchar", Mods: []int64{10}}},
		},
		Indexes: []schema.Index{{Id: "i1", Name: "primary_key", Keys: []schema.Key{{ColId: "c2", Order: 1}}}},
	}
	conv.SrcSchema["t1"] = srcTable

	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "int"}, true).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))
	mockToddl.On("ToSpannerType", mock.Anything, "", schema.Type{Name: "varchar", Mods: []int64{10}}, false).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, mockToddl, srcTable, false))

	spIndexes := conv.SpSchema["t1"].Indexes
	if !assert.Equal(t, 1, len(spIndexes)) {
		return
	}
	spIndexName := spIndexes[0].Name
	assert.False(t, strings.EqualFold(spIndexName, "PRIMARY_KEY"), spIndexName)

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.MYSQL, "testdb", conv, nil, true, true)
	assert.Equal(t, []reports.NameChange{
		{
			NameChangeType: "Index",
			SourceTable:    "items",
			OldName:        "primary_key",
			NewName:        spIndexName,
		},
	}, rep.NameChanges)
	if assert.Equal(t, 1, len(rep.TableReports)) && assert.Equal(t, 1, len(rep.TableReports[0].Issues)) {
		assert.Equal(t, "Warning", rep.TableReports[0].Issues[0].IssueType)
		assert.Equal(t, []reports.Issue{
			{
				Category:    "RESERVED_INDEX_NAME",
				Description: "Spanner reserves the index name PRIMARY_KEY for the primary key of every table, Index 'primary_key' is mapped to '" + spIndexName + "' for table 'items'",
			},
		}, rep.TableReports[0].Issues[0].IssueList)
	}
}

// wideKeyTable returns a table with numCols VARCHAR columns k01, k02, ...
// (ids pk1, pk2, ..., which can't clash with generated column ids).
// Their key order is reversed, so k01 is the last key column. If unique is
// false they form its primary key; otherwise the table has no primary key and
// a unique index over them, which AddPrimaryKeys turns into the primary key.
func wideKeyTable(numCols int, unique bool) schema.Table {
	table := schema.Table{Name: "wide_pk", Id: "t1", ColDefs: map[string]schema.Column{}}
	var keys []schema.Key
	for i := 1; i <= numCols; i++ {
		id := fmt.Sprintf("pk%d", i)
		table.ColIds = append(table.ColIds, id)
		table.ColDefs[id] = schema.Column{Name: fmt.Sprintf("k%02d", i), Id: id, NotNull: true, Type: schema.Type{Name: "VARCHAR", Mods: []int64{10}}}
		keys = append(keys, schema.Key{ColId: id, Order: numCols + 1 - i})
	}
	if unique {
		table.Indexes = []schema.Index{{Name: "wide_uk", Id: "i1", Unique: true, Keys: keys}}
	} else {
		table.PrimaryKeys = keys
	}
	return table
}

// expectedKeyColumns returns the ids of the first n key columns of
// wideKeyTable(numCols, ...), in key order.
func expectedKeyColumns(numCols, n int) []string {
	var ids []string
	for i := 0; i < n; i++ {
		ids = append(ids, fmt.Sprintf("pk%d", numCols-i))
	}
	return ids
}

// keyColumnIds returns the ids of the key columns in key order, or nil if the
// key orders aren't 1, 2, ...
func keyColumnIds(keys []ddl.IndexKey) []string {
	keys = slices.Clone(keys)
	slices.SortFunc(keys, func(a, b ddl.IndexKey) int { return a.Order - b.Order })
	var ids []string
	for i, k := range keys {
		if k.Order != i+1 {
			return nil
		}
		ids = append(ids, k.ColId)
	}
	return ids
}

const truncatedPKWarning = "Table 'wide_pk': Spanner allows at most 16 primary key columns, so the primary key was cut to its first 16 columns: column 'k01' was removed from the key and kept as a regular column. " +
	"Rows that differ only in this column will have the same key and collide in Spanner. " +
	"Please review the primary key, e.g. use a synthetic key, or a composite or hashed key that keeps rows unique"

func TestSchemaToSpannerDDL_PrimaryKeyColumnLimit(t *testing.T) {
	tests := []struct {
		name            string
		srcTable        schema.Table
		sharded         bool
		expectedPK      []string
		expectedDropped []string
		expectedWarning []reports.Issue
	}{
		{
			name:       "primary key with 16 columns",
			srcTable:   wideKeyTable(16, false),
			expectedPK: expectedKeyColumns(16, 16),
		},
		{
			name:            "primary key with 17 columns",
			srcTable:        wideKeyTable(17, false),
			expectedPK:      expectedKeyColumns(17, 16),
			expectedDropped: []string{"pk1"},
			expectedWarning: []reports.Issue{{Category: "PRIMARY_KEY_TRUNCATED", Description: truncatedPKWarning}},
		},
		{
			name:            "primary key with 20 columns",
			srcTable:        wideKeyTable(20, false),
			expectedPK:      expectedKeyColumns(20, 16),
			expectedDropped: []string{"pk4", "pk3", "pk2", "pk1"},
			expectedWarning: []reports.Issue{{Category: "PRIMARY_KEY_TRUNCATED", Description: "Table 'wide_pk': Spanner allows at most 16 primary key columns, so the primary key was cut to its first 16 columns: columns 'k04', 'k03', 'k02', 'k01' were removed from the key and kept as regular columns. " +
				"Rows that differ only in these columns will have the same key and collide in Spanner. " +
				"Please review the primary key, e.g. use a synthetic key, or a composite or hashed key that keeps rows unique"}},
		},
		{
			name:            "primary key with 17 columns in a sharded migration",
			srcTable:        wideKeyTable(17, false),
			sharded:         true,
			expectedPK:      expectedKeyColumns(17, 16),
			expectedDropped: []string{"pk1"},
			expectedWarning: []reports.Issue{{Category: "PRIMARY_KEY_TRUNCATED", Description: truncatedPKWarning}},
		},
		{
			name:            "unique index with 17 columns used as primary key",
			srcTable:        wideKeyTable(17, true),
			expectedPK:      expectedKeyColumns(17, 16),
			expectedDropped: []string{"pk1"},
			expectedWarning: []reports.Issue{{Category: "PRIMARY_KEY_TRUNCATED", Description: truncatedPKWarning}},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SetSchemaMode()
			conv.SrcSchema[tc.srcTable.Id] = tc.srcTable
			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(ddl.Type{Name: ddl.String, Len: 10}, []internal.SchemaIssue(nil))

			ss := SchemaToSpannerImpl{}
			assert.Nil(t, ss.SchemaToSpannerDDL(conv, mockToddl, internal.AdditionalSchemaAttributes{IsSharded: tc.sharded}))

			spTable := conv.SpSchema["t1"]
			// The first 16 columns by key order form the key, and every column
			// stays on the table.
			assert.Equal(t, tc.expectedPK, keyColumnIds(spTable.PrimaryKeys))
			numCols := len(tc.srcTable.ColIds)
			if tc.sharded {
				assert.NotEmpty(t, spTable.ShardIdColumn)
				numCols++
			}
			assert.Equal(t, numCols, len(spTable.ColIds))

			assert.Equal(t, tc.expectedDropped != nil, slices.Contains(conv.SchemaIssues["t1"].TableLevelIssues, internal.PrimaryKeyTruncated))
			assert.Equal(t, tc.expectedDropped, conv.TruncatedPrimaryKeys["t1"])
			if len(tc.srcTable.Indexes) != 0 {
				// The key taken from the unique index lists only the kept
				// columns, and the removed column is no longer marked as part of it.
				assert.ElementsMatch(t, tc.expectedPK, conv.UniquePKey["t1"])
				assert.Empty(t, conv.SchemaIssues["t1"].ColumnLevelIssues["pk1"])
			}

			// The warning is in the schema report (CLI and web UI), and the
			// table has no errors.
			tableReports := reports.AnalyzeTables(conv, nil)
			assert.Equal(t, 1, len(tableReports))
			assert.Equal(t, int64(0), tableReports[0].Errors)
			rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.POSTGRES, "testdb", conv, nil, true, true)
			assert.Equal(t, 1, len(rep.TableReports))
			var warnings []reports.Issue
			for _, issues := range rep.TableReports[0].Issues {
				assert.NotEqual(t, "Error", issues.IssueType)
				if issues.IssueType != "Warning" {
					continue
				}
				for _, issue := range issues.IssueList {
					if issue.Category == "PRIMARY_KEY_TRUNCATED" {
						warnings = append(warnings, issue)
					}
				}
			}
			assert.Equal(t, tc.expectedWarning, warnings)
		})
	}
}

// keyTable returns a Spanner table whose primary key is made of numKeys
// columns c1, c2, ... in that order, plus the given extra columns.
func keyTable(numKeys int, extra ...ddl.ColumnDef) ddl.CreateTable {
	table := ddl.CreateTable{Name: "wide_pk", Id: "t1", ColDefs: map[string]ddl.ColumnDef{}}
	for i := 1; i <= numKeys; i++ {
		id := fmt.Sprintf("c%d", i)
		table.ColIds = append(table.ColIds, id)
		table.ColDefs[id] = ddl.ColumnDef{Name: fmt.Sprintf("k%02d", i), Id: id, T: ddl.Type{Name: ddl.Int64}}
		table.PrimaryKeys = append(table.PrimaryKeys, ddl.IndexKey{ColId: id, Order: i})
	}
	for _, col := range extra {
		table.ColIds = append(table.ColIds, col.Id)
		table.ColDefs[col.Id] = col
	}
	return table
}

func TestTruncatePrimaryKey(t *testing.T) {
	shardCol := ddl.ColumnDef{Name: "migration_shard_id", Id: "shard", T: ddl.Type{Name: ddl.String, Len: 50}}
	tests := []struct {
		name            string
		table           func() ddl.CreateTable
		expectedPK      []string
		expectedDropped []string
	}{
		{
			name:       "16 columns are left alone",
			table:      func() ddl.CreateTable { return keyTable(16) },
			expectedPK: expectedIds(1, 16),
		},
		{
			name:            "keys are taken by order, not by position",
			table:           func() ddl.CreateTable { tbl := keyTable(17); slices.Reverse(tbl.PrimaryKeys); return tbl },
			expectedPK:      expectedIds(1, 16),
			expectedDropped: []string{"c17"},
		},
		{
			name:            "20 columns lose the last 4 by order",
			table:           func() ddl.CreateTable { return keyTable(20) },
			expectedPK:      expectedIds(1, 16),
			expectedDropped: expectedIds(17, 20),
		},
		{
			name: "shard id column added at the start of the key is kept",
			table: func() ddl.CreateTable {
				tbl := keyTable(16, shardCol)
				tbl.ShardIdColumn = "shard"
				for i := range tbl.PrimaryKeys {
					tbl.PrimaryKeys[i].Order++
				}
				tbl.PrimaryKeys = append(tbl.PrimaryKeys, ddl.IndexKey{ColId: "shard", Order: 1})
				return tbl
			},
			expectedPK:      append([]string{"shard"}, expectedIds(1, 15)...),
			expectedDropped: []string{"c16"},
		},
		{
			name: "shard id column in the middle of the key is kept",
			table: func() ddl.CreateTable {
				tbl := keyTable(16, shardCol)
				tbl.ShardIdColumn = "shard"
				for i := range tbl.PrimaryKeys {
					if tbl.PrimaryKeys[i].Order > 8 {
						tbl.PrimaryKeys[i].Order++
					}
				}
				tbl.PrimaryKeys = append(tbl.PrimaryKeys, ddl.IndexKey{ColId: "shard", Order: 9})
				return tbl
			},
			expectedPK:      append(append(expectedIds(1, 8), "shard"), expectedIds(9, 15)...),
			expectedDropped: []string{"c16"},
		},
		{
			name: "shard id column added at the end of the key is kept",
			table: func() ddl.CreateTable {
				tbl := keyTable(16, shardCol)
				tbl.ShardIdColumn = "shard"
				tbl.PrimaryKeys = append(tbl.PrimaryKeys, ddl.IndexKey{ColId: "shard", Order: 17})
				return tbl
			},
			expectedPK:      append(expectedIds(1, 15), "shard"),
			expectedDropped: []string{"c16"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SpSchema["t1"] = tc.table()
			conv.SchemaIssues["t1"] = internal.TableIssues{ColumnLevelIssues: map[string][]internal.SchemaIssue{}}
			TruncatePrimaryKey(conv, "t1")

			spTable := conv.SpSchema["t1"]
			assert.Equal(t, tc.expectedPK, keyColumnIds(spTable.PrimaryKeys))
			assert.Equal(t, tc.expectedDropped, conv.TruncatedPrimaryKeys["t1"])
			assert.Equal(t, tc.expectedDropped != nil, slices.Contains(conv.SchemaIssues["t1"].TableLevelIssues, internal.PrimaryKeyTruncated))
			for _, colId := range tc.expectedDropped {
				assert.Contains(t, spTable.ColIds, colId)
			}

			// Truncating again changes nothing and doesn't repeat the warning.
			TruncatePrimaryKey(conv, "t1")
			assert.Equal(t, tc.expectedPK, keyColumnIds(conv.SpSchema["t1"].PrimaryKeys))
			assert.Equal(t, tc.expectedDropped, conv.TruncatedPrimaryKeys["t1"])
			count := 0
			for _, issue := range conv.SchemaIssues["t1"].TableLevelIssues {
				if issue == internal.PrimaryKeyTruncated {
					count++
				}
			}
			// The warning is added once per table, however many columns
			// were removed.
			expectedCount := 0
			if len(tc.expectedDropped) > 0 {
				expectedCount = 1
			}
			assert.Equal(t, expectedCount, count)
		})
	}
}

func expectedIds(from, to int) []string {
	var ids []string
	for i := from; i <= to; i++ {
		ids = append(ids, fmt.Sprintf("c%d", i))
	}
	return ids
}

func TestTruncatePrimaryKey_RecomputesNonKeyColumnSize(t *testing.T) {
	conv := internal.MakeConv()
	table := keyTable(17)
	// Column 17 is too large to be a non-key column, so once it leaves the key
	// the table exceeds Spanner's non-key column size limit.
	col := table.ColDefs["c17"]
	col.T = ddl.Type{Name: ddl.Bytes, Len: ddl.MaxNonKeyColumnLength + 1}
	table.ColDefs["c17"] = col
	conv.SpSchema["t1"] = table
	ComputeNonKeyColumnSize(conv, "t1")
	assert.NotContains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.RowLimitExceeded)

	TruncatePrimaryKey(conv, "t1")
	assert.Equal(t, []internal.SchemaIssue{internal.PrimaryKeyTruncated, internal.RowLimitExceeded}, conv.SchemaIssues["t1"].TableLevelIssues)
}

func TestSchemaToSpannerDDL_IndexKeyColumnLimit(t *testing.T) {
	// wideIdxTable returns a table with primary key columns pk1..pkN (none if
	// numPkCols is 0) and columns c1..c16, and an index on keyCols. Column ids
	// are the names prefixed with "id_", so that they can't collide with the
	// id of a synthetic primary key column.
	wideIdxTable := func(numPkCols int, keyCols ...string) schema.Table {
		table := schema.Table{Name: "wide_idx", Id: "t1", ColDefs: map[string]schema.Column{}}
		var names []string
		for i := 1; i <= numPkCols; i++ {
			names = append(names, fmt.Sprintf("pk%d", i))
			table.PrimaryKeys = append(table.PrimaryKeys, schema.Key{ColId: fmt.Sprintf("id_pk%d", i), Order: i})
		}
		for i := 1; i <= 16; i++ {
			names = append(names, fmt.Sprintf("c%d", i))
		}
		for _, name := range names {
			table.ColIds = append(table.ColIds, "id_"+name)
			table.ColDefs["id_"+name] = schema.Column{Name: name, Id: "id_" + name, Type: schema.Type{Name: "INT"}}
		}
		idx := schema.Index{Name: "wide_idx_ix", Id: "i1"}
		for i, col := range keyCols {
			idx.Keys = append(idx.Keys, schema.Key{ColId: "id_" + col, Order: i + 1})
		}
		table.Indexes = []schema.Index{idx}
		return table
	}
	cols := func(from, to int) []string {
		var l []string
		for i := from; i <= to; i++ {
			l = append(l, fmt.Sprintf("c%d", i))
		}
		return l
	}
	unique := func(table schema.Table) schema.Table {
		table.Indexes[0].Unique = true
		return table
	}
	ids := func(names ...string) []string {
		var l []string
		for _, name := range names {
			l = append(l, "id_"+name)
		}
		return l
	}
	tests := []struct {
		name     string
		srcTable schema.Table
		// keptKeys are the ids of the index key columns kept, in key order;
		// nil if the index is skipped.
		keptKeys []string
		// removed are the names of the index key columns removed; nil if the
		// index fits.
		removed     []string
		skippedKeys int // Key column count of a skipped index.
		cutKeys     int // Key column count of a cut index before the cut.
		warning     string
	}{
		{name: "15 columns and a 1-column primary key", srcTable: wideIdxTable(1, cols(1, 15)...), keptKeys: ids(cols(1, 15)...)},
		{name: "16 columns and a 1-column primary key", srcTable: wideIdxTable(1, cols(1, 16)...), keptKeys: ids(cols(1, 15)...), removed: []string{"c16"},
			warning: "Table 'wide_idx': Index 'wide_idx_ix' was cut to fit Spanner's 16 key-column limit (counting the table's primary key columns): column(s) 'c16' were removed from the index key"},
		{name: "unique index with 16 columns and a 1-column primary key", srcTable: unique(wideIdxTable(1, cols(1, 16)...)), keptKeys: ids(cols(1, 15)...), removed: []string{"c16"},
			warning: "Table 'wide_idx': Index 'wide_idx_ix' was cut to fit Spanner's 16 key-column limit (counting the table's primary key columns): column(s) 'c16' were removed from the index key. " +
				"The unique constraint now covers fewer columns, so rows that are unique only through the removed columns will collide"},
		{name: "primary key column and 15 columns", srcTable: wideIdxTable(1, append([]string{"pk1"}, cols(1, 15)...)...), keptKeys: ids(append([]string{"pk1"}, cols(1, 15)...)...)},
		{name: "primary key column and 16 columns", srcTable: wideIdxTable(1, append([]string{"pk1"}, cols(1, 16)...)...), keptKeys: ids(append([]string{"pk1"}, cols(1, 15)...)...), removed: []string{"c16"},
			warning: "Table 'wide_idx': Index 'wide_idx_ix' was cut to fit Spanner's 16 key-column limit (counting the table's primary key columns): column(s) 'c16' were removed from the index key"},
		{name: "14 columns and a 2-column primary key", srcTable: wideIdxTable(2, cols(1, 14)...), keptKeys: ids(cols(1, 14)...)},
		{name: "16 columns and a 2-column primary key", srcTable: wideIdxTable(2, cols(1, 16)...), keptKeys: ids(cols(1, 14)...), removed: []string{"c15", "c16"}, cutKeys: 18,
			warning: "Table 'wide_idx': Index 'wide_idx_ix' was cut to fit Spanner's 16 key-column limit (counting the table's primary key columns): column(s) 'c15', 'c16' were removed from the index key"},
		{name: "16 columns and a synthetic primary key", srcTable: wideIdxTable(0, cols(1, 16)...), keptKeys: ids(cols(1, 15)...), removed: []string{"c16"},
			warning: "Table 'wide_idx': Index 'wide_idx_ix' was cut to fit Spanner's 16 key-column limit (counting the table's primary key columns): column(s) 'c16' were removed from the index key"},
		// The 17-column primary key is cut to 16 columns first, which leaves
		// no room for the index's own column, so the index is skipped.
		{name: "1 column and a 17-column primary key", srcTable: func() schema.Table {
			table := wideKeyTable(17, false)
			table.ColIds = append(table.ColIds, "id_c1")
			table.ColDefs["id_c1"] = schema.Column{Name: "c1", Id: "id_c1", Type: schema.Type{Name: "INT"}}
			table.Indexes = []schema.Index{{Name: "wide_idx_ix", Id: "i1", Keys: []schema.Key{{ColId: "id_c1", Order: 1}}}}
			return table
		}(), skippedKeys: 17,
			warning: "Table 'wide_pk': Index 'wide_idx_ix' was skipped because its key has 17 columns, counting the primary key columns that Spanner adds to the index key, but Spanner allows at most 16"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SetSchemaMode()
			conv.SrcSchema[tc.srcTable.Id] = tc.srcTable
			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))

			ss := SchemaToSpannerImpl{}
			assert.Nil(t, ss.SchemaToSpannerDDL(conv, mockToddl, internal.AdditionalSchemaAttributes{}))

			spTable := conv.SpSchema["t1"]
			assert.LessOrEqual(t, len(spTable.PrimaryKeys), ddl.MaxKeyColumns)
			var warnings []reports.Issue
			rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.SQLSERVER, "testdb", conv, nil, true, true)
			for _, issues := range rep.TableReports[0].Issues {
				assert.NotEqual(t, "Error", issues.IssueType)
				for _, issue := range issues.IssueList {
					if issue.Category == "INDEX_KEY_TRUNCATED" {
						warnings = append(warnings, issue)
					}
				}
			}
			assert.Equal(t, int64(0), reports.AnalyzeTables(conv, nil)[0].Errors)
			if tc.warning == "" {
				assert.Equal(t, 1, len(spTable.Indexes))
				assert.Equal(t, tc.keptKeys, keyColumnIds(spTable.Indexes[0].Keys))
				assert.Empty(t, conv.TruncatedIndexes)
				assert.NotContains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.IndexKeyTruncated)
				assert.Empty(t, warnings)
				return
			}
			assert.Contains(t, conv.SchemaIssues["t1"].TableLevelIssues, internal.IndexKeyTruncated)
			assert.Equal(t, []reports.Issue{{Category: "INDEX_KEY_TRUNCATED", Description: tc.warning}}, warnings)
			if tc.skippedKeys > 0 {
				assert.Empty(t, spTable.Indexes)
				assert.False(t, conv.UsedNames["wide_idx_ix"])
				assert.Equal(t, []internal.TruncatedIndex{{Name: "wide_idx_ix", KeyColumns: tc.skippedKeys, Skipped: true}}, conv.TruncatedIndexes["t1"])
				return
			}
			// The index is kept with the start of its key; its name stays used.
			assert.Equal(t, 1, len(spTable.Indexes))
			assert.Equal(t, tc.keptKeys, keyColumnIds(spTable.Indexes[0].Keys))
			assert.Equal(t, tc.srcTable.Indexes[0].Unique, spTable.Indexes[0].Unique)
			assert.True(t, conv.UsedNames["wide_idx_ix"])
			assert.Equal(t, ids(tc.removed...), conv.TruncatedIndexes["t1"][0].RemovedColIds)
			cutKeys := tc.cutKeys
			if cutKeys == 0 {
				cutKeys = 17
			}
			assert.Equal(t, cutKeys, conv.TruncatedIndexes["t1"][0].KeyColumns)
			assert.Equal(t, ddl.MaxKeyColumns, IndexKeyColumnCount(spTable, spTable.Indexes[0]))
		})
	}
}

func TestSchemaToSpannerDDL_ForeignKeyKeyColumnLimit(t *testing.T) {
	// fkTables returns a parent table "p" with a primary key on numParentPk
	// columns k1, k2, ... and a child table "c" with columns f1..fN and a
	// foreign key from f1..f<numFkCols> to k1..k<numFkCols>. The child's
	// primary key is its column "id", or f1..f<numFkCols> if fkIsPk.
	fkTables := func(numParentPk, numFkCols int, fkIsPk bool) (schema.Table, schema.Table) {
		parent := schema.Table{Name: "parent", Id: "p", ColDefs: map[string]schema.Column{}}
		for i := 1; i <= numParentPk; i++ {
			id := fmt.Sprintf("p_k%d", i)
			parent.ColIds = append(parent.ColIds, id)
			parent.ColDefs[id] = schema.Column{Name: fmt.Sprintf("k%d", i), Id: id, NotNull: true, Type: schema.Type{Name: "INT"}}
			parent.PrimaryKeys = append(parent.PrimaryKeys, schema.Key{ColId: id, Order: i})
		}
		child := schema.Table{Name: "child", Id: "c", ColDefs: map[string]schema.Column{}}
		if !fkIsPk {
			child.ColIds = append(child.ColIds, "c_id")
			child.ColDefs["c_id"] = schema.Column{Name: "id", Id: "c_id", NotNull: true, Type: schema.Type{Name: "INT"}}
			child.PrimaryKeys = []schema.Key{{ColId: "c_id", Order: 1}}
		}
		fk := schema.ForeignKey{Name: "child_fk", Id: "fk1", ReferTableId: "p", IsDeferrable: true}
		for i := 1; i <= numFkCols; i++ {
			id := fmt.Sprintf("c_f%d", i)
			child.ColIds = append(child.ColIds, id)
			child.ColDefs[id] = schema.Column{Name: fmt.Sprintf("f%d", i), Id: id, NotNull: true, Type: schema.Type{Name: "INT"}}
			fk.ColIds = append(fk.ColIds, id)
			fk.ReferColumnIds = append(fk.ReferColumnIds, fmt.Sprintf("p_k%d", i))
			if fkIsPk {
				child.PrimaryKeys = append(child.PrimaryKeys, schema.Key{ColId: id, Order: i})
			}
		}
		child.ForeignKeys = []schema.ForeignKey{fk}
		return parent, child
	}
	tests := []struct {
		name        string
		numParentPk int
		numFkCols   int
		fkIsPk      bool
		// skippedKeys is the key column count reported for the skipped
		// foreign key, or 0 if the foreign key is kept.
		skippedKeys int
	}{
		// The parent key is cut to 16 columns, and the child's foreign key on
		// all 17 parent columns plus the child's primary key needs 18.
		{name: "17-column foreign key to a 17-column primary key", numParentPk: 17, numFkCols: 17, skippedKeys: 18},
		{name: "16-column foreign key and a separate child primary key", numParentPk: 16, numFkCols: 16, skippedKeys: 17},
		{name: "16-column foreign key that is the child primary key", numParentPk: 16, numFkCols: 16, fkIsPk: true},
		{name: "15-column foreign key and a separate child primary key", numParentPk: 15, numFkCols: 15},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			parent, child := fkTables(tc.numParentPk, tc.numFkCols, tc.fkIsPk)
			conv := internal.MakeConv()
			conv.SetSchemaMode()
			conv.SrcSchema[parent.Id] = parent
			conv.SrcSchema[child.Id] = child
			mockToddl := new(MockToDdl)
			mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, mock.Anything).Return(ddl.Type{Name: ddl.Int64}, []internal.SchemaIssue(nil))

			ss := SchemaToSpannerImpl{}
			assert.Nil(t, ss.SchemaToSpannerDDL(conv, mockToddl, internal.AdditionalSchemaAttributes{}))

			var warnings []reports.Issue
			rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.SQLSERVER, "testdb", conv, nil, true, true)
			for _, tr := range rep.TableReports {
				for _, issues := range tr.Issues {
					assert.NotEqual(t, "Error", issues.IssueType)
					for _, issue := range issues.IssueList {
						if issue.Category == "FOREIGN_KEY_KEY_LIMIT_EXCEEDED" {
							warnings = append(warnings, issue)
						}
					}
				}
			}
			if tc.skippedKeys == 0 {
				assert.Equal(t, 1, len(conv.SpSchema["c"].ForeignKeys))
				assert.True(t, conv.UsedNames["child_fk"])
				assert.Contains(t, conv.SchemaIssues["c"].TableLevelIssues, internal.ForeignKeyDeferrableNotSupported)
				assert.Empty(t, conv.SkippedWideForeignKeys)
				assert.NotContains(t, conv.SchemaIssues["c"].TableLevelIssues, internal.ForeignKeyKeyLimitExceeded)
				assert.Empty(t, warnings)
				return
			}
			assert.Empty(t, conv.SpSchema["c"].ForeignKeys)
			assert.Equal(t, []internal.SkippedWideKey{{Name: "child_fk", KeyColumns: tc.skippedKeys}}, conv.SkippedWideForeignKeys["c"])
			// The skipped foreign key frees its name and leaves no warning
			// about its deferrability.
			assert.False(t, conv.UsedNames["child_fk"])
			assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyKeyLimitExceeded}, conv.SchemaIssues["c"].TableLevelIssues)
			assert.Equal(t, []reports.Issue{{
				Category:    "FOREIGN_KEY_KEY_LIMIT_EXCEEDED",
				Description: fmt.Sprintf("Table 'child': Foreign key 'child_fk' was skipped because the index Spanner creates to back it would have %d key columns, counting the primary key columns of its table, but Spanner allows at most 16", tc.skippedKeys),
			}}, warnings)
		})
	}
}

// Cutting the same index again, e.g. after it was restored, records it once.
func TestTruncateIndexesOverKeyLimit_RecordsIndexOnce(t *testing.T) {
	conv := internal.MakeConv()
	table := keyTable(15)
	for _, id := range []string{"c16", "c17"} {
		table.ColIds = append(table.ColIds, id)
		table.ColDefs[id] = ddl.ColumnDef{Name: id, Id: id, T: ddl.Type{Name: ddl.Int64}}
	}
	index := ddl.CreateIndex{Name: "wide_idx", Id: "i1", TableId: "t1", Keys: []ddl.IndexKey{{ColId: "c16", Order: 1}, {ColId: "c17", Order: 2}}}
	for i := 0; i < 2; i++ {
		table.Indexes = []ddl.CreateIndex{index}
		conv.SpSchema["t1"] = table
		conv.UsedNames["wide_idx"] = true
		TruncateIndexesOverKeyLimit(conv, []string{"t1"})
	}
	assert.Equal(t, []ddl.IndexKey{{ColId: "c16", Order: 1}}, conv.SpSchema["t1"].Indexes[0].Keys)
	assert.True(t, conv.UsedNames["wide_idx"])
	assert.Equal(t, []internal.TruncatedIndex{{Name: "wide_idx", KeyColumns: 17, RemovedColIds: []string{"c17"}}}, conv.TruncatedIndexes["t1"])
	assert.Equal(t, []internal.SchemaIssue{internal.IndexKeyTruncated}, conv.SchemaIssues["t1"].TableLevelIssues)
}

func TestCutIndexKey(t *testing.T) {
	table := keyTable(15)
	// Keys out of position order; the cut follows key order. c3 is a primary
	// key column, so it adds no key column; the 16th key column is c16.
	index := ddl.CreateIndex{Keys: []ddl.IndexKey{{ColId: "c18", Order: 3}, {ColId: "c3", Order: 2, Desc: true}, {ColId: "c16", Order: 1}, {ColId: "c17", Order: 4}}}
	kept, removed := CutIndexKey(table, index)
	assert.Equal(t, []ddl.IndexKey{{ColId: "c16", Order: 1}, {ColId: "c3", Order: 2, Desc: true}}, kept)
	assert.Equal(t, []string{"c18", "c17"}, removed)

	// With a 16-column primary key not even the first non-key column fits.
	kept, removed = CutIndexKey(keyTable(16), ddl.CreateIndex{Keys: []ddl.IndexKey{{ColId: "c17", Order: 1}}})
	assert.Empty(t, kept)
	assert.Equal(t, []string{"c17"}, removed)
}

// In PostgreSQL dialect a NUMERIC primary key column is mapped to VARCHAR,
// but a primary key column past the first 16 by key order is mapped as a
// regular column, since it doesn't stay in the key.
func TestSchemaToSpannerDDL_PrimaryKeyColumnsPastLimitMappedAsRegular(t *testing.T) {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	// k01 (id pk1) is the 17th primary key column by key order.
	srcTable := wideKeyTable(17, false)
	conv.SrcSchema[srcTable.Id] = srcTable
	mockToddl := new(MockToDdl)
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, true).Return(ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, []internal.SchemaIssue{internal.NumericPKNotSupported})
	mockToddl.On("ToSpannerType", mock.Anything, "", mock.Anything, false).Return(ddl.Type{Name: ddl.Numeric}, []internal.SchemaIssue(nil))

	ss := SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDL(conv, mockToddl, internal.AdditionalSchemaAttributes{}))

	spTable := conv.SpSchema["t1"]
	assert.Equal(t, expectedKeyColumns(17, 16), keyColumnIds(spTable.PrimaryKeys))
	assert.Equal(t, ddl.Type{Name: ddl.Numeric}, spTable.ColDefs["pk1"].T)
	assert.NotContains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["pk1"], internal.NumericPKNotSupported)
	assert.Equal(t, ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, spTable.ColDefs["pk2"].T)
	assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["pk2"], internal.NumericPKNotSupported)
	assert.Equal(t, []string{"pk1"}, conv.TruncatedPrimaryKeys["t1"])
}
