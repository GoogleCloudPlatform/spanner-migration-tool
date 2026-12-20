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

package postgres

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"math/big"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"github.com/DATA-DOG/go-sqlmock"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/mocks"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/lib/pq"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/mock"
	"go.uber.org/zap"
)

func init() {
	logger.Log = zap.NewNop()
}

type mockSpec struct {
	query string
	args  []driver.Value   // Query args.
	cols  []string         // Columns names for returned rows.
	rows  [][]driver.Value // Set of rows returned.
}

func TestProcessSchema(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = \\$1",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows: [][]driver.Value{
				{"public", "user"},
				{"public", "cart"},
				{"public", "product"},
				{"public", "test"},
				{"public", "test_ref"}},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "user"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"user_id", "PRIMARY KEY"},
				{"ref", "FOREIGN KEY"}},
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "user"},
			cols:  []string{"conname", "pg_get_expr"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "user"},
			cols:  []string{"TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
			rows: [][]driver.Value{
				{"public", "test", "ref", "id", "fk_test", constants.FK_RESTRICT, constants.FK_CASCADE},
			},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.user"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.user"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.user"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "user"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"user_id", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"name", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"ref", "bigint", nil, "YES", nil, nil, nil, nil, nil, nil, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "user"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "cart"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"productid", "PRIMARY KEY"},
				{"userid", "PRIMARY KEY"}},
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "cart"},
			cols:  []string{"conname", "pg_get_expr"},
			rows: [][]driver.Value{
				{"cart_quantity_check", "(quantity > 0)"}},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "cart"},
			cols:  []string{"TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
			rows: [][]driver.Value{
				{"public", "product", "productid", "product_id", "fk_test2", constants.FK_NO_ACTION, constants.FK_SET_NULL},
				{"public", "user", "userid", "user_id", "fk_test3", constants.FK_SET_NULL, constants.FK_RESTRICT}},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.cart"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.cart"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.cart"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "cart"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"productid", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"userid", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"quantity", "bigint", nil, "YES", nil, nil, 64, 0, nil, nil, nil},
				{"gen_col", "text", nil, "YES", nil, nil, nil, nil, "ALWAYS", "((productid || userid))", nil},
			},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "cart"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
			rows: [][]driver.Value{{"index1", "userid", 1, "false", "ASC"},
				{"index2", "userid", 1, "true", "ASC"},
				{"index2", "productid", 2, "true", "DESC"},
				{"index3", "productid", 1, "true", "DESC"},
				{"index3", "userid", 2, "true", "ASC"},
			},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "product"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"product_id", "PRIMARY KEY"}},
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "product"},
			cols:  []string{"conname", "pg_get_expr"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "product"},
			cols:  []string{"REFERENCED_TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
			rows: [][]driver.Value{
				{"inventory", "vendor", "product_id", "vendor_id", "fk_cross_schema", constants.FK_NO_ACTION, constants.FK_NO_ACTION}},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.product"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.product"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.product"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "product"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"product_id", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"product_name", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "product"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "constraint_type"},
			rows:  [][]driver.Value{{"id", "PRIMARY KEY"}},
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"conname", "pg_get_expr"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
			rows: [][]driver.Value{{"public", "test_ref", "id", "ref_id", "fk_test4", constants.FK_CASCADE, constants.FK_NO_ACTION},
				{"public", "test_ref", "txt", "ref_txt", "fk_test4", constants.FK_CASCADE, constants.FK_NO_ACTION}},
		},

		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
			rows: [][]driver.Value{{"id"}},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"id", "bigint", nil, "NO", "nextval('public.test_id_seq'::regclass)", nil, 64, 0, nil, nil, nil},
				{"aint", "ARRAY", "integer", "YES", nil, nil, nil, nil, nil, nil, nil},
				{"atext", "ARRAY", "text", "YES", nil, nil, nil, nil, nil, nil, nil},
				{"b", "boolean", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"bs", "bigint", nil, "NO", "nextval('test11_bs_seq'::regclass)", nil, 64, 0, nil, nil, nil},
				{"by", "bytea", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"c", "character", nil, "YES", nil, 1, nil, nil, nil, nil, nil},
				{"c_8", "character", nil, "YES", nil, 8, nil, nil, nil, nil, nil},
				{"d", "date", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"f8", "double precision", nil, "YES", nil, nil, 53, nil, nil, nil, nil},
				{"f4", "real", nil, "YES", nil, nil, 24, nil, nil, nil, nil},
				{"i8", "bigint", nil, "YES", nil, nil, 64, 0, nil, nil, nil},
				{"i4", "integer", nil, "YES", nil, nil, 32, 0, nil, nil, nil},
				{"i2", "smallint", nil, "YES", nil, nil, 16, 0, nil, nil, nil},
				{"num", "numeric", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"s", "integer", nil, "NO", "nextval('test11_s_seq'::regclass)", nil, 32, 0, nil, nil, nil},
				{"ts", "timestamp without time zone", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"tz", "timestamp with time zone", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"txt", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"vc", "character varying", nil, "YES", nil, nil, nil, nil, nil, nil, nil},
				{"vc6", "character varying", nil, "YES", nil, 6, nil, nil, nil, nil, nil}},
		},
		{
			query: "SELECT a.attname, s.seqstart(.+) FROM pg_attribute a JOIN pg_sequence s (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname", "seqstart", "seqincrement"},
			rows:  [][]driver.Value{{"id", "1", "1"}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "test_ref"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"ref_id", "PRIMARY KEY"},
				{"ref_txt", "PRIMARY KEY"}},
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "test_ref"},
			cols:  []string{"conname", "pg_get_expr"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "test_ref"},
			cols:  []string{"TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test_ref"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test_ref"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test_ref"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test_ref"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"ref_id", "bigint", nil, "NO", nil, nil, 64, 0, nil, nil, nil},
				{"ref_txt", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"abc", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "test_ref"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	ctx := context.Background()
	mockAccessor.On("VerifyExpressions", ctx, mock.Anything).Return(internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1", "colId": "c1", "checkConstraintName": "check1"}, ExpressionId: "expr1"}},
		},
	})
	processSchema := common.ProcessSchemaImpl{}
	schemaToSpanner := common.SchemaToSpannerImpl{
		ExpressionVerificationAccessor: mockAccessor,
		DdlV:                           &expressions_api.MockDDLVerifier{},
	}
	err := processSchema.ProcessSchema(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}, 1, internal.AdditionalSchemaAttributes{}, &schemaToSpanner, &common.UtilsOrderImpl{}, &common.InfoSchemaImpl{})
	assert.Nil(t, err)
	expectedSchema := map[string]ddl.CreateTable{
		"user": ddl.CreateTable{
			Name:   "user",
			ColIds: []string{"user_id", "name", "ref"},
			ColDefs: map[string]ddl.ColumnDef{
				"user_id": ddl.ColumnDef{Name: "user_id", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"name":    ddl.ColumnDef{Name: "name", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"ref":     ddl.ColumnDef{Name: "ref", T: ddl.Type{Name: ddl.Int64}},
			},
			PrimaryKeys: []ddl.IndexKey{ddl.IndexKey{ColId: "user_id", Order: 1}},
			ForeignKeys: []ddl.Foreignkey{ddl.Foreignkey{Name: "fk_test", ColIds: []string{"ref"}, ReferTableId: "test", ReferColumnIds: []string{"id"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}}},
		"cart": ddl.CreateTable{
			Name:   "cart",
			ColIds: []string{"productid", "userid", "quantity", "gen_col"},
			ColDefs: map[string]ddl.ColumnDef{
				"productid": ddl.ColumnDef{Name: "productid", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"userid":    ddl.ColumnDef{Name: "userid", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"quantity":  ddl.ColumnDef{Name: "quantity", T: ddl.Type{Name: ddl.Int64}},
				"gen_col":   ddl.ColumnDef{Name: "gen_col", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
			},
			PrimaryKeys: []ddl.IndexKey{ddl.IndexKey{ColId: "productid", Order: 1}, ddl.IndexKey{ColId: "userid", Order: 2}},
			ForeignKeys: []ddl.Foreignkey{ddl.Foreignkey{Name: "fk_test2", ColIds: []string{"productid"}, ReferTableId: "product", ReferColumnIds: []string{"product_id"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
				ddl.Foreignkey{Name: "fk_test3", ColIds: []string{"userid"}, ReferTableId: "user", ReferColumnIds: []string{"user_id"}, OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION}},
			Indexes: []ddl.CreateIndex{ddl.CreateIndex{Name: "index1", TableId: "cart", Unique: false, Keys: []ddl.IndexKey{ddl.IndexKey{ColId: "userid", Desc: false, Order: 1}}},
				ddl.CreateIndex{Name: "index2", TableId: "cart", Unique: true, Keys: []ddl.IndexKey{ddl.IndexKey{ColId: "userid", Desc: false, Order: 1}, ddl.IndexKey{ColId: "productid", Desc: true, Order: 2}}},
				ddl.CreateIndex{Name: "index3", TableId: "cart", Unique: true, Keys: []ddl.IndexKey{ddl.IndexKey{ColId: "productid", Desc: true, Order: 1}, ddl.IndexKey{ColId: "userid", Desc: false, Order: 2}}}},
			CheckConstraints: []ddl.CheckConstraint{ddl.CheckConstraint{Name: "cart_quantity_check", Expr: "(quantity > 0)"}}},
		"product": ddl.CreateTable{
			Name:   "product",
			ColIds: []string{"product_id", "product_name"},
			ColDefs: map[string]ddl.ColumnDef{
				"product_id":   ddl.ColumnDef{Name: "product_id", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"product_name": ddl.ColumnDef{Name: "product_name", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
			},
			PrimaryKeys: []ddl.IndexKey{ddl.IndexKey{ColId: "product_id", Order: 1}}},
		"test": ddl.CreateTable{
			Name:   "test",
			ColIds: []string{"id", "aint", "atext", "b", "bs", "by", "c", "c_8", "d", "f8", "f4", "i8", "i4", "i2", "num", "s", "ts", "tz", "txt", "vc", "vc6"},
			ColDefs: map[string]ddl.ColumnDef{
				"id":    ddl.ColumnDef{Name: "id", T: ddl.Type{Name: ddl.Int64}, NotNull: true, AutoGen: ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY}},
				"aint":  ddl.ColumnDef{Name: "aint", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: false}},
				"atext": ddl.ColumnDef{Name: "atext", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: false}},
				"b":     ddl.ColumnDef{Name: "b", T: ddl.Type{Name: ddl.Bool}},
				"bs":    ddl.ColumnDef{Name: "bs", T: ddl.Type{Name: ddl.Int64}, NotNull: true},
				"by":    ddl.ColumnDef{Name: "by", T: ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}},
				"c":     ddl.ColumnDef{Name: "c", T: ddl.Type{Name: ddl.String, Len: int64(1)}},
				"c_8":   ddl.ColumnDef{Name: "c_8", T: ddl.Type{Name: ddl.String, Len: int64(8)}},
				"d":     ddl.ColumnDef{Name: "d", T: ddl.Type{Name: ddl.Date}},
				"f8":    ddl.ColumnDef{Name: "f8", T: ddl.Type{Name: ddl.Float64}},
				"f4":    ddl.ColumnDef{Name: "f4", T: ddl.Type{Name: ddl.Float32}},
				"i8":    ddl.ColumnDef{Name: "i8", T: ddl.Type{Name: ddl.Int64}},
				"i4":    ddl.ColumnDef{Name: "i4", T: ddl.Type{Name: ddl.Int64}},
				"i2":    ddl.ColumnDef{Name: "i2", T: ddl.Type{Name: ddl.Int64}},
				"num":   ddl.ColumnDef{Name: "num", T: ddl.Type{Name: ddl.Numeric}},
				"s":     ddl.ColumnDef{Name: "s", T: ddl.Type{Name: ddl.Int64}, NotNull: true},
				"ts":    ddl.ColumnDef{Name: "ts", T: ddl.Type{Name: ddl.Timestamp}},
				"tz":    ddl.ColumnDef{Name: "tz", T: ddl.Type{Name: ddl.Timestamp}},
				"txt":   ddl.ColumnDef{Name: "txt", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"vc":    ddl.ColumnDef{Name: "vc", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}},
				"vc6":   ddl.ColumnDef{Name: "vc6", T: ddl.Type{Name: ddl.String, Len: int64(6)}},
			},
			PrimaryKeys: []ddl.IndexKey{ddl.IndexKey{ColId: "id", Order: 1}},
			ForeignKeys: []ddl.Foreignkey{ddl.Foreignkey{Name: "fk_test4", ColIds: []string{"id", "txt"}, ReferTableId: "test_ref", ReferColumnIds: []string{"ref_id", "ref_txt"}, OnDelete: constants.FK_CASCADE, OnUpdate: constants.FK_NO_ACTION}}},
		"test_ref": ddl.CreateTable{
			Name:   "test_ref",
			ColIds: []string{"ref_id", "ref_txt", "abc"},
			ColDefs: map[string]ddl.ColumnDef{
				"ref_id":  ddl.ColumnDef{Name: "ref_id", T: ddl.Type{Name: ddl.Int64}, NotNull: true},
				"ref_txt": ddl.ColumnDef{Name: "ref_txt", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"abc":     ddl.ColumnDef{Name: "abc", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
			},
			PrimaryKeys: []ddl.IndexKey{ddl.IndexKey{ColId: "ref_id", Order: 1}, ddl.IndexKey{ColId: "ref_txt", Order: 2}}},
	}
	internal.AssertSpSchema(conv, t, expectedSchema, stripSchemaComments(conv.SpSchema))
	cartTableId, err := internal.GetTableIdFromSpName(conv.SpSchema, "cart")
	assert.Equal(t, nil, err)
	assert.Equal(t, len(conv.SchemaIssues[cartTableId].ColumnLevelIssues), 0)
	expectedIssues := map[string][]internal.SchemaIssue{
		"id":  []internal.SchemaIssue{internal.IdentitySkipRange},
		"aint":  []internal.SchemaIssue{internal.Widened, internal.ArrayTypeNotSupported},
		"i4":    []internal.SchemaIssue{internal.Widened},
		"i2":    []internal.SchemaIssue{internal.Widened},
		// num has no precision or scale.
		"num":   []internal.SchemaIssue{internal.Numeric},
		"s":     []internal.SchemaIssue{internal.Widened},
		"ts":    []internal.SchemaIssue{internal.Timestamp},
		"atext": []internal.SchemaIssue{internal.ArrayTypeNotSupported},
	}
	testTableId, err := internal.GetTableIdFromSpName(conv.SpSchema, "test")
	assert.Equal(t, nil, err)
	internal.AssertTableIssues(conv, t, testTableId, expectedIssues, conv.SchemaIssues[testTableId].ColumnLevelIssues)
	productTableId, err := internal.GetTableIdFromSpName(conv.SpSchema, "product")
	assert.Equal(t, nil, err)
	assert.Equal(t, map[string][]string{"product": {"inventory.vendor"}}, conv.NonPublicRefs)
	assert.Contains(t, conv.SchemaIssues[productTableId].TableLevelIssues, internal.NonPublicSchemaRef)
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

// TestProcessSqlData is a basic test of ProcessSqlData that checks
// handling of bad rows and table and column renaming. The core data
// conversion work of ProcessSqlData is done by ConvertData, which is
// extensively is tested by TestConvertSqlRow.
func TestProcessData(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "te st"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		},
		{
			query: `SELECT [*] FROM "public"."te st"`, // query is a regexp!
			cols:  []string{"a a", " b", " c "},
			rows: [][]driver.Value{
				{42.3, 3, "cat"},
				{6.6, 22, "dog"},
				{6.6, "2006-01-02", "dog"}}, // Test bad row logic.
		},
	}
	db := mkMockDB(t, ms)
	conv := buildConv(
		ddl.CreateTable{
			Name:   "te_st",
			Id:     "t1",
			ColIds: []string{"c1", "c2", "c3"},
			ColDefs: map[string]ddl.ColumnDef{
				"c1": ddl.ColumnDef{Name: "a_a", Id: "c1", T: ddl.Type{Name: ddl.Float64}},
				"c2": ddl.ColumnDef{Name: "Ab", Id: "c2", T: ddl.Type{Name: ddl.Int64}},
				"c3": ddl.ColumnDef{Name: "Ac_", Id: "c3", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, GeneratedColumn: ddl.GeneratedColumn{IsPresent: true}},
			}},
		schema.Table{
			Name:   "te st",
			Id:     "t1",
			Schema: "public",
			ColIds: []string{"c1", "c2", "c3"},
			ColDefs: map[string]schema.Column{
				"c1": schema.Column{Name: "a a", Id: "c1", Type: schema.Type{Name: "float8"}},
				"c2": schema.Column{Name: " b", Id: "c2", Type: schema.Type{Name: "int8"}},
				"c3": schema.Column{Name: " c ", Id: "c3", Type: schema.Type{Name: "text"}},
			}})
	conv.SetDataMode()
	var rows []spannerData
	conv.SetDataSink(
		func(table string, cols []string, vals []interface{}) {
			rows = append(rows, spannerData{table: table, cols: cols, vals: vals})
		})
	commonInfoSchema := common.InfoSchemaImpl{}
	commonInfoSchema.ProcessData(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}, internal.AdditionalDataAttributes{})

	assert.Equal(t,
		[]spannerData{
			spannerData{table: "te_st", cols: []string{"a_a", "Ab"}, vals: []interface{}{float64(42.3), int64(3)}},
			spannerData{table: "te_st", cols: []string{"a_a", "Ab"}, vals: []interface{}{float64(6.6), int64(22)}},
		},
		rows)
	assert.Equal(t, conv.BadRows(), int64(1))
	assert.Equal(t, conv.SampleBadRows(10), []string{"table=te st cols=[a a  b  c ] data=[6.6 2006-01-02 dog]\n"})
	assert.Equal(t, int64(1), conv.Unexpecteds()) // Bad row generates an entry in unexpected.
}

func TestConvertSqlRow_SingleCol(t *testing.T) {
	tDate, _ := time.Parse("2006-01-02", "2019-10-29")
	tc := []struct {
		name    string
		srcType schema.Type
		spType  ddl.Type
		in      interface{} // Input value for conversion.
		e       interface{} // Expected result.
	}{
		{name: "bool", srcType: schema.Type{Name: "bool"}, spType: ddl.Type{Name: ddl.Bool}, in: true, e: true},
		{name: "bool string", srcType: schema.Type{Name: "bool"}, spType: ddl.Type{Name: ddl.Bool}, in: "true", e: true},
		{name: "bytes", srcType: schema.Type{Name: "bytea"}, spType: ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, in: []byte{0x0, 0x1, 0xbe, 0xef}, e: []byte{0x0, 0x1, 0xbe, 0xef}},
		{name: "bytes string", srcType: schema.Type{Name: "bytea"}, spType: ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, in: "abc", e: []byte("abc")},
		{name: "numeric string", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Numeric}, in: "9999999999999999999999999999.999999999", e: func() *big.Rat { r, _ := new(big.Rat).SetString("9999999999999999999999999999.999999999"); return r }()},
		{name: "numeric float64", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Numeric}, in: float64(-999.99), e: big.NewRat(-99999, 100)},
		{name: "numeric int64", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Numeric}, in: int64(-999), e: big.NewRat(-999, 1)},
		{name: "numeric float32", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Numeric}, in: float32(999), e: big.NewRat(999, 1)},
		{name: "uuid string", srcType: schema.Type{Name: "uuid"}, spType: ddl.Type{Name: ddl.UUID}, in: "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11", e: "A0EEBC99-9C0B-4EF8-BB6D-6BB9BD380A11"},
		{name: "uuid byte", srcType: schema.Type{Name: "uuid"}, spType: ddl.Type{Name: ddl.UUID}, in: []byte("a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"), e: "a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11"},
		{name: "date", srcType: schema.Type{Name: "date"}, spType: ddl.Type{Name: ddl.Date}, in: tDate, e: getDate("2019-10-29")},
		{name: "date string", srcType: schema.Type{Name: "date"}, spType: ddl.Type{Name: ddl.Date}, in: "2019-10-29", e: getDate("2019-10-29")},
		{name: "int64", srcType: schema.Type{Name: "bigint"}, spType: ddl.Type{Name: ddl.Int64}, in: int64(42), e: int64(42)},
		{name: "int64 string", srcType: schema.Type{Name: "text"}, spType: ddl.Type{Name: ddl.Int64}, in: "42", e: int64(42)},
		{name: "int64 float32", srcType: schema.Type{Name: "float4"}, spType: ddl.Type{Name: ddl.Int64}, in: float32(42), e: int64(42)},
		{name: "int64 float64", srcType: schema.Type{Name: "float8"}, spType: ddl.Type{Name: ddl.Int64}, in: float64(42), e: int64(42)},
		{name: "int64 byte", srcType: schema.Type{Name: "bytea"}, spType: ddl.Type{Name: ddl.Int64}, in: []byte("42"), e: int64(42)},
		{name: "float32", srcType: schema.Type{Name: "float4"}, spType: ddl.Type{Name: ddl.Float32}, in: float32(42.6), e: float32(42.6)},
		{name: "float32 string", srcType: schema.Type{Name: "text"}, spType: ddl.Type{Name: ddl.Float32}, in: "42.6", e: float32(42.6)},
		{name: "float32 int", srcType: schema.Type{Name: "bigint"}, spType: ddl.Type{Name: ddl.Float32}, in: int64(42), e: float32(42)},
		{name: "float32 float64", srcType: schema.Type{Name: "float8"}, spType: ddl.Type{Name: ddl.Float32}, in: float64(42.6), e: float32(42.6)},
		{name: "float32 byte", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Float32}, in: []byte("42.6"), e: float32(42.6)},
		{name: "float64", srcType: schema.Type{Name: "float8"}, spType: ddl.Type{Name: ddl.Float64}, in: float64(42.6), e: float64(42.6)},
		{name: "float64 string", srcType: schema.Type{Name: "text"}, spType: ddl.Type{Name: ddl.Float64}, in: "42.6", e: float64(42.6)},
		{name: "float64 int", srcType: schema.Type{Name: "bigint"}, spType: ddl.Type{Name: ddl.Float64}, in: int64(42), e: float64(42)},
		{name: "float64 float32", srcType: schema.Type{Name: "float4"}, spType: ddl.Type{Name: ddl.Float64}, in: float32(42.6), e: float64(float32(42.6))},
		{name: "float64 byte", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Float64}, in: []byte("42.6"), e: float64(42.6)},
		{name: "numeric", srcType: schema.Type{Name: "numeric"}, spType: ddl.Type{Name: ddl.Numeric}, in: []byte("999.99999"), e: big.NewRat(99999999, 100000)},
		{name: "string", srcType: schema.Type{Name: "text"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: "eh", e: "eh"},
		{name: "string bool", srcType: schema.Type{Name: "bool"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: true, e: "true"},
		{name: "string byte", srcType: schema.Type{Name: "bytea"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: []byte("abc"), e: "abc"},
		{name: "string int64", srcType: schema.Type{Name: "bigint"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: int64(42), e: "42"},
		{name: "string float32", srcType: schema.Type{Name: "float4"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: float32(42.3), e: "42.3"},
		{name: "string float64", srcType: schema.Type{Name: "float8"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, in: float64(42.3), e: "42.3"},
		{name: "string time", srcType: schema.Type{Name: "timestamp"}, spType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength},
			in: getTime(t, "2019-10-29T05:30:00+10:00"), e: "2019-10-29 05:30:00 +1000 +1000"},
		{name: "timestamptz", srcType: schema.Type{Name: "timestamptz"}, spType: ddl.Type{Name: ddl.Timestamp},
			in: getTime(t, "2019-10-29T05:30:00+10:00"), e: getTime(t, "2019-10-29T05:30:00+10:00")},
		{name: "timestamptz string", srcType: schema.Type{Name: "timestamptz"}, spType: ddl.Type{Name: ddl.Timestamp},
			in: "2019-10-29 05:30:00+10:00", e: getTime(t, "2019-10-29T05:30:00+10:00")},
		{name: "timestamp", srcType: schema.Type{Name: "timestamptz"}, spType: ddl.Type{Name: ddl.Timestamp},
			in: getTime(t, "2019-10-29T05:30:00Z"), e: getTime(t, "2019-10-29T05:30:00Z")},
		{name: "timestamp string", srcType: schema.Type{Name: "timestamptz"}, spType: ddl.Type{Name: ddl.Timestamp},
			in: "2019-10-29 05:30:00", e: getTime(t, "2019-10-29T05:30:00Z")},

		// ConvertSqlRow uses convArray for conversion of array types.
		// Since convArray is extensively tested in data_test.go, we
		// only test a few cases here.
		{name: "array bool", srcType: schema.Type{Name: "bool", ArrayBounds: []int64{-1}}, spType: ddl.Type{Name: ddl.Bool, IsArray: true},
			in: []byte("{true,false,NULL}"), e: []spanner.NullBool{
				spanner.NullBool{Bool: true, Valid: true},
				spanner.NullBool{Bool: false, Valid: true},
				spanner.NullBool{Valid: false}}},
		{name: "timestamp array", srcType: schema.Type{Name: "timestamptz", ArrayBounds: []int64{-1}}, spType: ddl.Type{Name: ddl.Timestamp, IsArray: true},
			in: []byte(`{"2019-10-29 05:30:00+10",NULL}`),
			e: []spanner.NullTime{
				spanner.NullTime{Time: getTime(t, "2019-10-29T05:30:00+10:00"), Valid: true},
				spanner.NullTime{Valid: false}}},
	}
	tableName := "testtable"
	tableId := "t1"
	columnId := "c1"
	for _, tc := range tc {
		col := "a"
		cols := []string{col}

		conv := buildConv(ddl.CreateTable{
			Name:    tableName,
			Id:      tableId,
			ColIds:  []string{columnId},
			ColDefs: map[string]ddl.ColumnDef{columnId: ddl.ColumnDef{Name: col, Id: columnId, T: tc.spType}}},
			schema.Table{Name: tableName, Id: tableId, ColIds: []string{columnId}, ColDefs: map[string]schema.Column{columnId: schema.Column{Type: tc.srcType, Name: col, Id: columnId}}},
		)
		conv.SetLocation(time.UTC)
		srcSchema := schema.Table{Name: tableName, Id: tableId, ColIds: []string{columnId}, ColDefs: map[string]schema.Column{columnId: schema.Column{Type: tc.srcType, Name: col, Id: columnId}}}
		spSchema := ddl.CreateTable{
			Name:    tableName,
			Id:      tableId,
			ColIds:  []string{columnId},
			ColDefs: map[string]ddl.ColumnDef{columnId: ddl.ColumnDef{Name: col, Id: columnId, T: tc.spType}}}
		ac, av, err := convertSQLRow(conv, tableId, []string{columnId}, srcSchema, spSchema, []interface{}{tc.in})
		assert.Equal(t, cols, ac)
		assert.Equal(t, []interface{}{tc.e}, av)
		assert.Nil(t, err)
	}
}

func TestConvertSqlRow_MultiCol(t *testing.T) {
	// Tests multi-column behavior of ConvertSqlRow (including
	// handling of null ColIds and synthetic keys). Also tests
	// the combination of ProcessInfoSchema and ConvertSqlRow
	// i.e. ConvertSqlRow uses the schemas built by
	// ProcessInfoSchema.
	ms := []mockSpec{
		{
			query: "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = \\$1",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows:  [][]driver.Value{{"public", "test"}},
		}, {
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "constraint_type"},
			rows:  [][]driver.Value{}, // No primary key --> force generation of synthetic key.
		},
		{
			query: "SELECT (.+) FROM pg_constraint (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"conname", "pg_get_expr"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS (.+) JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE (.+) JOIN INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"TABLE_SCHEMA", "REFERENCED_TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "ON_DELETE", "ON_UPDATE"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"a", "text", nil, "NO", nil, nil, nil, nil, nil, nil, nil},
				{"b", "double precision", nil, "YES", nil, nil, 53, nil, nil, nil, nil},
				{"c", "bigint", nil, "YES", nil, nil, 64, 0, nil, nil, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM pg_index (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order"},
		},
		{
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{true}}, // inheritance parent: read with ONLY
		},
		{
			query: `SELECT [*] FROM ONLY "public"."test"`, // query is a regexp!
			cols:  []string{"a", "b", "c"},
			rows: [][]driver.Value{
				{"cat", 42.3, nil},
				{"dog", nil, 22}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	ctx := context.Background()
	mockAccessor.On("VerifyExpressions", ctx, mock.Anything).Return(internal.VerifyExpressionsOutput{
		ExpressionVerificationOutputList: []internal.ExpressionVerificationOutput{
			{Result: true, Err: nil, ExpressionDetail: internal.ExpressionDetail{Expression: "(col1 > 0)", Type: "CHECK", Metadata: map[string]string{"tableId": "t1", "colId": "c1", "checkConstraintName": "check1"}, ExpressionId: "expr1"}},
		},
	})
	processSchema := common.ProcessSchemaImpl{}
	schemaToSpanner := common.SchemaToSpannerImpl{
		ExpressionVerificationAccessor: mockAccessor,
		DdlV:                           &expressions_api.MockDDLVerifier{},
	}
	err := processSchema.ProcessSchema(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}, 1, internal.AdditionalSchemaAttributes{}, &schemaToSpanner, &common.UtilsOrderImpl{}, &common.InfoSchemaImpl{})
	assert.Nil(t, err)
	conv.SetDataMode()
	var rows []spannerData
	conv.SetDataSink(
		func(table string, cols []string, vals []interface{}) {
			rows = append(rows, spannerData{table: table, cols: cols, vals: vals})
		})
	commonInfoSchema := common.InfoSchemaImpl{}
	commonInfoSchema.ProcessData(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}, internal.AdditionalDataAttributes{})
	assert.Equal(t, []spannerData{
		{table: "test", cols: []string{"a", "b", "synth_id"}, vals: []interface{}{"cat", float64(42.3), "0"}},
		{table: "test", cols: []string{"a", "c", "synth_id"}, vals: []interface{}{"dog", int64(22), "-9223372036854775808"}}},
		rows)
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

func TestSetRowStats(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = \\$1",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows:  [][]driver.Value{{"public", "test1"}, {"public", "test2"}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "test1"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{true}}, // inheritance parent: count with ONLY
		}, {
			query: `SELECT COUNT[(][*][)] FROM ONLY "public"."test1"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{5}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "test2"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		}, {
			query: `SELECT COUNT[(][*][)] FROM "public"."test2"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{142}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SetDataMode()
	commonInfoSchema := common.InfoSchemaImpl{}
	commonInfoSchema.SetRowStats(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}})
	assert.Equal(t, int64(5), conv.Stats.Rows["test1"])
	assert.Equal(t, int64(142), conv.Stats.Rows["test2"])
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

// Selecting from a partitioned table returns the rows held by its partitions, so
// counting the partitions as well would report the same rows several times.
func TestSetRowStats_SkipsPartitions(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = \\$1",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows:  [][]driver.Value{{"public", "ml"}, {"public", "ml_b"}, {"public", "ml_c"}, {"public", "plain"}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "ml"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		}, {
			query: `SELECT COUNT[(][*][)] FROM "public"."ml"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{3}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "plain"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		}, {
			query: `SELECT COUNT[(][*][)] FROM "public"."plain"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{7}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SetDataMode()
	conv.SrcSchema = map[string]schema.Table{
		"t1": {Name: "ml", Id: "t1"},
		"t2": {Name: "ml_b", Id: "t2", PartitionParent: "ml"},
		"t3": {Name: "ml_c", Id: "t3", PartitionParent: "ml_b"},
		"t4": {Name: "plain", Id: "t4"},
	}
	conv.SpSchema = map[string]ddl.CreateTable{
		"t1": {Name: "ml", Id: "t1"},
		"t4": {Name: "plain", Id: "t4"},
	}

	commonInfoSchema := common.InfoSchemaImpl{}
	commonInfoSchema.SetRowStats(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}})

	// Only the root is counted; the two partitions it covers are not.
	assert.Equal(t, int64(3), conv.Stats.Rows["ml"])
	assert.Equal(t, int64(0), conv.Stats.Rows["ml_b"])
	assert.Equal(t, int64(0), conv.Stats.Rows["ml_c"])
	assert.Equal(t, int64(7), conv.Stats.Rows["plain"])
	assert.Equal(t, int64(10), conv.Rows())
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

// A restored partition is migrated in its own right, so its rows are written and
// must be counted.
func TestSetRowStats_CountsRestoredPartition(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = \\$1",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows:  [][]driver.Value{{"public", "a"}, {"public", "a1"}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "a"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		}, {
			query: `SELECT COUNT[(][*][)] FROM "public"."a"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{6}},
		}, {
			query: "SELECT EXISTS",
			args:  []driver.Value{"public", "a1"},
			cols:  []string{"exists"},
			rows:  [][]driver.Value{{false}},
		}, {
			query: `SELECT COUNT[(][*][)] FROM "public"."a1"`,
			cols:  []string{"count"},
			rows:  [][]driver.Value{{2}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SetDataMode()
	conv.SrcSchema = map[string]schema.Table{
		"t1": {Name: "a", Id: "t1"},
		"t2": {Name: "a1", Id: "t2", PartitionParent: "a"},
	}
	// a1 is present in SpSchema, i.e. the user restored it.
	conv.SpSchema = map[string]ddl.CreateTable{
		"t1": {Name: "a", Id: "t1"},
		"t2": {Name: "a1", Id: "t2"},
	}

	commonInfoSchema := common.InfoSchemaImpl{}
	commonInfoSchema.SetRowStats(conv, InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}})

	assert.Equal(t, int64(6), conv.Stats.Rows["a"])
	assert.Equal(t, int64(2), conv.Stats.Rows["a1"])
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

func mkMockDB(t *testing.T, ms []mockSpec) *sql.DB {
	db, mock, err := sqlmock.New()
	assert.Nil(t, err)
	for _, m := range ms {
		rows := sqlmock.NewRows(m.cols)
		for _, r := range m.rows {
			rows.AddRow(r...)
		}
		if len(m.args) > 0 {
			mock.ExpectQuery(m.query).WithArgs(m.args...).WillReturnRows(rows)
		} else {
			mock.ExpectQuery(m.query).WillReturnRows(rows)
		}

	}
	return db
}

func TestGetTableName(t *testing.T) {
	isi := InfoSchemaImpl{}
	assert.Equal(t, "orders", isi.GetTableName("public", "orders"))
}

// mkInfoSchema builds an InfoSchemaImpl over a caller-configured sqlmock, for
// tests that need to simulate query errors.
func mkInfoSchema(t *testing.T) (InfoSchemaImpl, sqlmock.Sqlmock) {
	db, mock, err := sqlmock.New()
	assert.Nil(t, err)
	return InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}, mock
}

func TestGetVirtualColumns(t *testing.T) {
	table := common.SchemaAndName{Schema: "public", Name: "test"}
	cases := []struct {
		name          string
		setup         func(sqlmock.Sqlmock)
		expected      []string
		expectUnexpec int64
	}{
		{
			name: "virtual columns returned",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT attname FROM pg_attribute (.+) attgenerated (.+)").
					WithArgs("public.test").
					WillReturnRows(sqlmock.NewRows([]string{"attname"}).AddRow("vcol1").AddRow("vcol2"))
			},
			expected: []string{"vcol1", "vcol2"},
		},
		{
			name: "undefined column is expected on old servers (lib/pq)",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT attname FROM pg_attribute (.+) attgenerated (.+)").
					WithArgs("public.test").
					WillReturnError(&pq.Error{Code: "42703", Message: "column attgenerated does not exist"})
			},
			expected: nil,
		},
		{
			name: "undefined column is expected on old servers (pgx)",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT attname FROM pg_attribute (.+) attgenerated (.+)").
					WithArgs("public.test").
					WillReturnError(&pgconn.PgError{Code: "42703", Message: "column attgenerated does not exist"})
			},
			expected: nil,
		},
		{
			name: "other query errors are reported",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT attname FROM pg_attribute (.+) attgenerated (.+)").
					WithArgs("public.test").
					WillReturnError(&pq.Error{Code: "42501", Message: "permission denied"})
			},
			expected:      nil,
			expectUnexpec: 1,
		},
		{
			name: "scan error returns columns read so far",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT attname FROM pg_attribute (.+) attgenerated (.+)").
					WithArgs("public.test").
					WillReturnRows(sqlmock.NewRows([]string{"attname"}).AddRow("vcol1").AddRow(nil))
			},
			expected:      []string{"vcol1"},
			expectUnexpec: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isi, mock := mkInfoSchema(t)
			tc.setup(mock)
			conv := internal.MakeConv()
			assert.Equal(t, tc.expected, isi.getVirtualColumns(conv, table))
			assert.Equal(t, tc.expectUnexpec, conv.Unexpecteds())
		})
	}
}

func TestGetColumns_BeforeGeneratedColumns(t *testing.T) {
	// Before PG 12, is_generated is always NEVER, generation_expression is NULL
	// and pg_attribute has no attgenerated.
	isi, mock := mkInfoSchema(t)
	table := common.SchemaAndName{Schema: "public", Name: "test"}
	mock.ExpectQuery("SELECT (.+) FROM pg_attribute (.+)").
		WithArgs("public.test").
		WillReturnRows(sqlmock.NewRows([]string{"attname"}))
	mock.ExpectQuery("SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)").
		WithArgs("public.test").
		WillReturnError(errors.New("column a.attgenerated does not exist"))
	mock.ExpectQuery("SELECT (.+) FROM information_schema.COLUMNS (.+)").
		WithArgs("public", "test").
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "data_type", "data_type", "is_nullable",
			"column_default", "character_maximum_length", "numeric_precision", "numeric_scale",
			"is_generated", "generation_expression", "collation_name"}).
			AddRow("a", "bigint", nil, "NO", nil, nil, 64, 0, "NEVER", nil, nil).
			AddRow("b", "text", nil, "YES", "'x'::text", nil, nil, nil, "NEVER", nil, nil))

	conv := internal.MakeConv()
	colDefs, colIds, err := isi.GetColumns(conv, table, nil, nil)
	assert.Nil(t, err)
	assert.Equal(t, 2, len(colIds))
	for _, c := range colDefs {
		assert.False(t, c.GeneratedColumn.IsPresent)
	}
	b := colDefs[colIds[1]]
	assert.Equal(t, "b", b.Name)
	assert.True(t, b.DefaultValue.IsPresent)
}

func TestGetColumns_StripsColumnTextCasts(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"id", "bigint", nil, "NO", nil, nil, 64, 0, "NEVER", nil, nil},
				{"up", "character varying", nil, "YES", nil, 50, nil, nil, "ALWAYS", "upper((sku)::text)", nil},
				{"label", "text", nil, "YES", nil, nil, nil, nil, "ALWAYS", "((id)::text || (sku)::text)", nil},
				{"sku", "character varying", nil, "YES", nil, 50, nil, nil, "NEVER", nil, nil},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}

	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "public", Name: "test"}, nil, nil)
	assert.Nil(t, err)
	assert.Equal(t, "upper(sku)", colDefs[colIds[1]].GeneratedColumn.Value.Statement)
	assert.Equal(t, "((id)::text || sku)", colDefs[colIds[2]].GeneratedColumn.Value.Statement)
}

func TestGetColumns_Collation(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"id", "bigint", nil, "NO", nil, nil, 64, 0, "NEVER", nil, nil},
				{"name_de", "text", nil, "YES", nil, nil, nil, nil, "NEVER", nil, "de-DE-x-icu"},
				{"name_us", "character varying", nil, "YES", nil, 50, nil, nil, "NEVER", nil, "en_US"},
				{"note", "text", nil, "YES", nil, nil, nil, nil, "NEVER", nil, nil},
				{"code_c", "text", nil, "YES", nil, nil, nil, nil, "NEVER", nil, "C"},
				{"code_posix", "text", nil, "YES", nil, nil, nil, nil, "NEVER", nil, "POSIX"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}
	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "public", Name: "test"}, nil, nil)
	assert.NoError(t, err)
	if assert.Equal(t, 6, len(colIds)) {
		want := []string{"", "de-DE-x-icu", "en_US", "", "", ""}
		for i, w := range want {
			assert.Equal(t, w, colDefs[colIds[i]].Collation, colDefs[colIds[i]].Name)
		}
	}
}

func TestGetCheckConstraints(t *testing.T) {
	table := common.SchemaAndName{Schema: "public", Name: "test"}
	cases := []struct {
		name          string
		setup         func(sqlmock.Sqlmock)
		expectedExprs []string
		expectErr     bool
		expectUnexpec int64
	}{
		{
			name: "casts on literals are stripped, casts on columns are kept",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT (.+) FROM pg_constraint (.+)").
					WithArgs("public", "test").
					WillReturnRows(sqlmock.NewRows([]string{"conname", "pg_get_expr"}).
						AddRow("chk_qty", "(quantity > (0)::numeric)").
						AddRow("chk_region", "((region)::text = 'US'::text)"))
			},
			expectedExprs: []string{"(quantity > (0))", "((region)::text = 'US')"},
		},
		{
			name: "query error is propagated",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT (.+) FROM pg_constraint (.+)").
					WithArgs("public", "test").
					WillReturnError(errors.New("permission denied for table pg_constraint"))
			},
			expectErr: true,
		},
		{
			name: "scan error skips the row",
			setup: func(m sqlmock.Sqlmock) {
				m.ExpectQuery("SELECT (.+) FROM pg_constraint (.+)").
					WithArgs("public", "test").
					WillReturnRows(sqlmock.NewRows([]string{"conname", "pg_get_expr"}).
						AddRow("chk_qty", nil).
						AddRow("chk_max", "(quantity < 100)"))
			},
			expectedExprs: []string{"(quantity < 100)"},
			expectUnexpec: 1,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			isi, mock := mkInfoSchema(t)
			tc.setup(mock)
			conv := internal.MakeConv()
			cc, err := isi.getCheckConstraints(conv, table)
			if tc.expectErr {
				assert.NotNil(t, err)
				return
			}
			assert.Nil(t, err)
			var exprs []string
			for _, c := range cc {
				exprs = append(exprs, c.Expr)
			}
			assert.Equal(t, tc.expectedExprs, exprs)
			assert.Equal(t, tc.expectUnexpec, conv.Unexpecteds())
		})
	}
}

func TestGetConstraints_CheckConstraintError(t *testing.T) {
	isi, mock := mkInfoSchema(t)
	mock.ExpectQuery("SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)").
		WithArgs("public", "test").
		WillReturnRows(sqlmock.NewRows([]string{"column_name", "constraint_type"}).
			AddRow("id", "PRIMARY KEY"))
	mock.ExpectQuery("SELECT (.+) FROM pg_constraint (.+)").
		WithArgs("public", "test").
		WillReturnError(errors.New("permission denied for table pg_constraint"))

	conv := internal.MakeConv()
	_, _, _, err := isi.GetConstraints(conv, common.SchemaAndName{Schema: "public", Name: "test"})
	assert.NotNil(t, err)
}

func TestToGeneratedColType(t *testing.T) {
	assert.Equal(t, ddl.GeneratedColVirtual, toGeneratedColType(true))
	assert.Equal(t, ddl.GeneratedColStored, toGeneratedColType(false))
}

func TestStripLiteralCasts(t *testing.T) {
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		// Dropped: cast only decorates a literal of the same kind.
		{"string literal", "'NEW'::bpchar", "'NEW'"},
		{"string literal with length", "'abc'::character varying(50)", "'abc'"},
		{"array literal", "'{}'::text[]", "'{}'"},
		{"literal inside expression", "a::text || '-'::text || b::text", "a::text || '-' || b::text"},
		{"numeric literal", "(0)::numeric", "(0)"},
		{"numeric literal with precision", "(0)::numeric(10,2)", "(0)"},
		{"float literal", "(1.0)::double precision", "(1.0)"},
		{"schema qualified type", "(0)::pg_catalog.int4", "(0)"},
		{"unparenthesised literal", "0::numeric", "0"},
		{"negative literal", "(-1)::integer", "(-1)"},
		{"int8 not matched as int", "0::int8", "0"},

		// Unquoted: the cast carries the type, so the quotes go with it.
		{"quoted bigint", "'9000000000'::bigint", "9000000000"},
		{"quoted negative integer", "'-7'::integer", "-7"},
		{"quoted numeric", "'3.14'::numeric", "3.14"},
		{"quoted bigint in expression", "(a + '9000000000'::bigint)", "(a + 9000000000)"},

		// Kept: the cast converts an operand.
		{"identifier", "a::text", "a::text"},
		{"identifier ending in digit", "col1::text", "col1::text"},
		{"parenthesised identifier", "(price * (qty)::numeric)", "(price * (qty)::numeric)"},
		{"function call", "(now())::date", "(now())::date"},
		{"timestamp with time zone", "(now())::timestamp with time zone", "(now())::timestamp with time zone"},
		{"arithmetic", "(a + 0)::numeric", "(a + 0)::numeric"},
		{"concatenation", "((a)::text || (b)::text)", "((a)::text || (b)::text)"},
		{"boolean operands", "((a)::text AND (b)::text)", "((a)::text AND (b)::text)"},

		// Kept: dropping the cast would change the type.
		{"date literal", "'2020-01-01'::date", "'2020-01-01'::date"},
		{"timestamp literal", "'2020-01-01 00:00:00+00'::timestamp with time zone", "'2020-01-01 00:00:00+00'::timestamp with time zone"},
		{"literal containing colons", "'::1'::inet", "'::1'::inet"},

		{"no cast", "(a > 0)", "(a > 0)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, stripLiteralCasts(test.input))
		})
	}
}

func TestStripColumnTextCasts(t *testing.T) {
	colDefs := map[string]schema.Column{
		"c1": {Name: "sku", Type: schema.Type{Name: "character varying"}},
		"c2": {Name: "name", Type: schema.Type{Name: "varchar"}},
		"c3": {Name: "note", Type: schema.Type{Name: "text"}},
		"c4": {Name: "id", Type: schema.Type{Name: "integer"}},
		"c5": {Name: "code", Type: schema.Type{Name: "character"}},
		"c6": {Name: "tags", Type: schema.Type{Name: "text", ArrayBounds: []int64{-1}}},
	}
	tests := []struct {
		name     string
		input    string
		expected string
	}{
		{"live database form", "upper((sku)::text)", "upper(sku)"},
		{"pg_dump form", "upper(name::text)", "upper(name)"},
		{"concat", "((sku)::text || (note)::text)", "(sku || note)"},

		{"integer column", "((id)::text || (sku)::text)", "((id)::text || sku)"},
		{"char column", "upper((code)::text)", "upper((code)::text)"},
		{"array column", "(tags)::text", "(tags)::text"},
		{"expression", "(sku || note)::text", "(sku || note)::text"},
		{"function result", "trim(sku)::text", "trim(sku)::text"},
		{"qualified column", "upper(t.sku::text)", "upper(t.sku::text)"},
		{"string literal", "upper('sku'::text)", "upper('sku'::text)"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assert.Equal(t, test.expected, stripColumnTextCasts(test.input, colDefs))
		})
	}
}

func TestPartitionParent(t *testing.T) {
	testCases := []struct {
		name       string
		row        []driver.Value
		queryErr   bool
		wantSchema string
		wantTable  string
		wantOK     bool
	}{
		{
			name:       "child of a partitioned table",
			row:        []driver.Value{"public", "orders"},
			wantSchema: "public",
			wantTable:  "orders",
			wantOK:     true,
		},
		{
			// The parent is not migrated, so the child is migrated as a table.
			name:   "parent in a different schema",
			row:    []driver.Value{"sales", "orders"},
			wantOK: false,
		},
		{
			// Also covers pre-PostgreSQL-10 servers, where relkind 'p' cannot
			// exist so the query is valid and simply matches nothing.
			name:   "regular table",
			row:    nil,
			wantOK: false,
		},
		{
			name:     "query error fails open",
			queryErr: true,
			wantOK:   false,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.Nil(t, err)
			defer db.Close()

			q := mock.ExpectQuery("pg_inherits").WithArgs("orders_2024", "public")
			switch {
			case tc.queryErr:
				q.WillReturnError(errors.New("connection lost"))
			case tc.row == nil:
				q.WillReturnRows(sqlmock.NewRows([]string{"nspname", "relname"}))
			default:
				q.WillReturnRows(sqlmock.NewRows([]string{"nspname", "relname"}).AddRow(tc.row...))
			}

			isi := InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}
			gotSchema, gotTable, gotOK := isi.PartitionParent("public", "orders_2024")
			assert.Equal(t, tc.wantOK, gotOK)
			assert.Equal(t, tc.wantSchema, gotSchema)
			assert.Equal(t, tc.wantTable, gotTable)
		})
	}
}

func TestGetIdentityColumns(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.my_table"},
			cols:  []string{"attname"},
			rows: [][]driver.Value{
				{"id"},
				{"user_id"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}

	identityCols := isi.getIdentityColumns(conv, common.SchemaAndName{Schema: "public", Name: "my_table"})
	assert.Equal(t, []string{"id", "user_id"}, identityCols)
}

// PG 9.6 has no pg_attribute.attidentity. lib/pq (direct) and pgx (Cloud SQL)
// report the resulting undefined_column on different error types.
func TestGetColumns_SequenceOptions(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM pg_attribute (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
			rows:  [][]driver.Value{{"ser"}},
		},
		{
			query: "SELECT (.+) FROM pg_attribute (.+) attgenerated (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
		},
		{
			query: "SELECT a.attname FROM pg_attribute a WHERE attrelid = (.+) AND attnum > 0 (.+) AND a.attidentity IN (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname"},
			rows:  [][]driver.Value{{"id"}},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"public", "test"},
			cols:  []string{"column_name", "data_type", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_generated", "generation_expression", "collation_name"},
			rows: [][]driver.Value{
				{"id", "bigint", nil, "NO", nil, nil, 64, 0, "NEVER", nil, nil},
				{"ser", "integer", nil, "NO", "nextval('test_ser_seq'::regclass)", nil, 32, 0, "NEVER", nil, nil},
				{"n", "bigint", nil, "YES", nil, nil, 64, 0, "NEVER", nil, nil},
			},
		},
		{
			query: "SELECT a.attname, s.seqstart(.+) FROM pg_attribute a JOIN pg_sequence s (.+)",
			args:  []driver.Value{"public.test"},
			cols:  []string{"attname", "seqstart", "seqincrement"},
			rows:  [][]driver.Value{{"id", "1000", "10"}, {"ser", "5", "-1"}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}

	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "public", Name: "test"}, nil, nil)
	assert.Nil(t, err)
	assert.Equal(t, int64(0), conv.Unexpecteds())
	assert.Equal(t, "1000", colDefs[colIds[0]].IdentitySeed)
	assert.Equal(t, "10", colDefs[colIds[0]].IdentityIncrement)
	assert.Equal(t, "5", colDefs[colIds[1]].IdentitySeed)
	assert.Equal(t, "-1", colDefs[colIds[1]].IdentityIncrement)
	assert.Equal(t, "", colDefs[colIds[2]].IdentitySeed)
	assert.Equal(t, "", colDefs[colIds[2]].IdentityIncrement)
}

// PG 9.6 has no pg_sequence catalog; the options are then not reported.
func TestGetSequenceOptionsUndefinedTable(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.Nil(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT a.attname, s.seqstart(.+) FROM pg_attribute a JOIN pg_sequence s (.+)").
		WithArgs("public.my_table").
		WillReturnError(&pq.Error{Code: "42P01", Message: `relation "pg_sequence" does not exist`})

	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}
	assert.Empty(t, isi.getSequenceOptions(conv, common.SchemaAndName{Schema: "public", Name: "my_table"}))
	assert.Equal(t, int64(0), conv.Unexpecteds())
}

func TestGetIdentityColumnsUndefinedColumn(t *testing.T) {
	msg := "column a.attidentity does not exist"
	tests := []struct {
		name string
		err  error
	}{
		{"lib/pq", &pq.Error{Code: "42703", Message: msg}},
		{"pgx", &pgconn.PgError{Code: "42703", Message: msg}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			db, mock, err := sqlmock.New()
			assert.Nil(t, err)
			defer db.Close()
			mock.ExpectQuery("SELECT (.+) FROM pg_attribute (.+)").
				WithArgs("public.my_table").WillReturnError(tc.err)

			conv := internal.MakeConv()
			isi := InfoSchemaImpl{Db: db}

			identityCols := isi.getIdentityColumns(conv, common.SchemaAndName{Schema: "public", Name: "my_table"})
			assert.Equal(t, []string{}, identityCols)
			assert.Equal(t, int64(0), conv.Unexpecteds())
		})
	}
}

func TestGetIdentityColumnsQueryError(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.Nil(t, err)
	defer db.Close()
	mock.ExpectQuery("SELECT (.+) FROM pg_attribute (.+)").
		WithArgs("public.my_table").
		WillReturnError(&pq.Error{Code: "42P01", Message: "relation does not exist"})

	conv := internal.MakeConv()
	isi := InfoSchemaImpl{Db: db}

	identityCols := isi.getIdentityColumns(conv, common.SchemaAndName{Schema: "public", Name: "my_table"})
	assert.Equal(t, []string{}, identityCols)
	assert.Equal(t, int64(1), conv.Unexpecteds())
}

func TestGetInheritedTables(t *testing.T) {
	ms := []mockSpec{
		{
			query: "FROM pg_catalog.pg_inherits",
			cols:  []string{"child_schema", "child_name", "parent_schema", "parent_name"},
			rows: [][]driver.Value{
				{"public", "child", "public", "p1"},
				{"public", "child", "public", "p2"},
				{"public", "capitals", "public", "cities"},
				{"other", "shape", "other", "base"},       // child outside public: ignored
				{"public", "orphan", "other", "template"}, // parent outside public: standalone
			},
		},
	}
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{mkMockDB(t, ms), "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}
	got, err := isi.GetInheritedTables(conv)
	assert.Nil(t, err)
	assert.Equal(t, map[string][]string{
		"child":    {"p1", "p2"},
		"capitals": {"cities"},
	}, got)
	assert.Equal(t, map[string][]string{"orphan": {"other.template"}}, conv.NonPublicRefs)
}

func TestGetNonPublicTables(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT t.table_schema, t.table_name FROM information_schema.tables t (.+) NOT EXISTS (.+)pg_inherits",
			args:  []driver.Value{constants.PG_DEFAULT_SCHEMA},
			cols:  []string{"table_schema", "table_name"},
			rows: [][]driver.Value{
				{"archive", "logs"},
				{"sales", "customers"},
			},
		},
	}
	isi := InfoSchemaImpl{mkMockDB(t, ms), "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}
	got, err := isi.GetNonPublicTables()
	assert.Nil(t, err)
	assert.Equal(t, []common.SchemaAndName{
		{Schema: "archive", Name: "logs"},
		{Schema: "sales", Name: "customers"},
	}, got)
}

// A failed parent lookup must fail the read rather than read without ONLY,
// which would copy child rows into the parent.
func TestInheritanceLookupErrors(t *testing.T) {
	db, mock, err := sqlmock.New()
	assert.Nil(t, err)
	defer db.Close()
	isi := InfoSchemaImpl{db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}
	denied := errors.New("permission denied for table pg_inherits")
	mock.ExpectQuery("FROM pg_catalog.pg_inherits").WillReturnError(denied)
	mock.ExpectQuery("FROM pg_catalog.pg_inherits").WillReturnRows(
		sqlmock.NewRows([]string{"child_schema"}).AddRow("public"))
	mock.ExpectQuery("SELECT EXISTS").WillReturnError(denied)
	mock.ExpectQuery("SELECT EXISTS").WillReturnError(denied)

	conv := internal.MakeConv()
	_, err = isi.GetInheritedTables(conv)
	assert.ErrorContains(t, err, "permission denied")
	_, err = isi.GetInheritedTables(conv)
	assert.ErrorContains(t, err, "couldn't scan")
	conv.SrcSchema["t1"] = schema.Table{Name: "cities", Schema: "public", Id: "t1"}
	_, err = isi.GetRowsFromTable(conv, "t1")
	assert.ErrorContains(t, err, "permission denied")
	_, err = isi.GetRowCount(common.SchemaAndName{Schema: "public", Name: "cities"})
	assert.ErrorContains(t, err, "permission denied")
	assert.Nil(t, mock.ExpectationsWereMet())
}
