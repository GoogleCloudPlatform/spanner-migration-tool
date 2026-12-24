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
	"database/sql"
	"database/sql/driver"
	"slices"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/mocks"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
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
			query: `SELECT (.+) WHERE TBL.type = 'U' AND TBL.is_ms_shipped = 0 AND TBL.name <> 'sysdiagrams'`,
			cols:  []string{"table_schema", "table_name"},
			rows: [][]driver.Value{
				{"dbo", "user"},
				{"dbo", "test"},
				{"dbo", "cart"},
				{"production", "product"},
				{"dbo", "test_ref"},
			},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"user_id", "PRIMARY KEY"},
				{"ref", "FOREIGN KEY"}},
		},
		{
			query: "SELECT (.+) FROM sys.check_constraints (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"name", "definition"},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
			rows: [][]driver.Value{
				{"dbo", "test", "ref", "Id", "fk_test", "NO_ACTION", "NO_ACTION"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"name", "definition", "is_persisted"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"user_id", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"name", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"ref", "bigint", "YES", nil, nil, nil, nil, 0, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"user", "dbo"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order", "is_included_column"},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys fk (.+)",
			args:  []driver.Value{"dbo", "user"},
			cols:  []string{"kind", "name"},
		},
		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"Id", "PRIMARY KEY"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.check_constraints (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"name", "definition"},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
			rows:  [][]driver.Value{{"dbo", "test_ref", "Id", "ref_id", "fk_test4", "NO_ACTION", "NO_ACTION"}},
		},
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"name", "definition", "is_persisted"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"Id", "int", "NO", nil, nil, 10, 0, 1, nil},
				{"BigInt", "bigint", "YES", nil, nil, 19, 0, 0, nil},
				{"Binary", "binary", "YES", nil, 50, nil, nil, 0, nil},
				{"Bit", "bit", "YES", nil, nil, nil, nil, 0, nil},
				{"Char", "char", "YES", nil, 10, nil, nil, 0, nil},
				{"Date", "date", "YES", nil, nil, nil, nil, 0, nil},
				{"DateTime", "datetime", "YES", nil, nil, nil, nil, 0, nil},
				{"DateTime2", "datetime2", "YES", nil, nil, nil, nil, 0, nil},
				{"DateTimeOffset", "datetimeoffset", "YES", nil, nil, nil, nil, 0, nil},
				{"Decimal", "decimal", "YES", nil, nil, 18, 9, 0, nil},
				{"Float", "float", "YES", nil, nil, 53, nil, 0, nil},
				{"Geography", "geography", "YES", nil, -1, nil, nil, 0, nil},
				{"Geometry", "geometry", "YES", nil, -1, nil, nil, 0, nil},
				{"HierarchyId", "hierarchyid", "YES", nil, 892, nil, nil, 0, nil},
				{"Image", "image", "YES", nil, 2147483647, nil, nil, 0, nil},
				{"Int", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"Money", "money", "YES", nil, nil, 19, 4, 0, nil},
				{"NChar", "nchar", "YES", nil, 10, nil, nil, 0, nil},
				{"NText", "ntext", "YES", nil, 1073741823, nil, nil, 0, nil},
				{"Numeric", "numeric", "YES", nil, nil, 18, 17, 0, nil},
				{"NVarChar", "nvarchar", "YES", nil, 50, nil, nil, 0, nil},
				{"NVarCharMax", "nvarchar", "YES", nil, -1, nil, nil, 0, nil},
				{"Real", "real", "YES", nil, nil, 24, nil, 0, nil},
				{"SmallDateTime", "smalldatetime", "YES", nil, nil, nil, nil, 0, nil},
				{"SmallInt", "smallint", "YES", nil, nil, 5, 0, 0, nil},
				{"SmallMoney", "smallmoney", "YES", nil, nil, 10, 4, 0, nil},
				{"SQLVariant", "sql_variant", "YES", nil, 0, nil, nil, 0, nil},
				{"Text", "text", "YES", nil, 2147483647, nil, nil, 0, nil},
				{"Time", "time", "YES", nil, nil, nil, nil, 0, nil},
				{"TimeStamp", "timestamp", "YES", nil, nil, nil, nil, 0, nil},
				{"TinyInt", "tinyint", "YES", nil, nil, 3, 0, 0, nil},
				{"UniqueIdentifier", "uniqueidentifier", "YES", nil, nil, nil, nil, 0, nil},
				{"VarBinary", "varbinary", "YES", nil, 50, nil, nil, 0, nil},
				{"VarBinaryMax", "varbinary", "YES", nil, -1, nil, nil, 0, nil},
				{"VarChar", "varchar", "YES", nil, 50, nil, nil, 0, nil},
				{"VarCharMax", "varchar", "YES", nil, -1, nil, nil, 0, nil},
				{"Xml", "xml", "YES", nil, -1, nil, nil, 0, nil},
			},
		},
		{
			query: "SELECT (.+) FROM sys.identity_columns (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"name", "seed_value", "increment_value"},
			rows:  [][]driver.Value{{"Id", "1000", "10"}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"test", "dbo"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order", "is_included_column"},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys fk (.+)",
			args:  []driver.Value{"dbo", "test"},
			cols:  []string{"kind", "name"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"productid", "PRIMARY KEY"},
				{"userid", "PRIMARY KEY"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.check_constraints (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"name", "definition"},
			rows: [][]driver.Value{
				{"cart_quantity_check", "([quantity] > 0)"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
			rows: [][]driver.Value{
				{"production", "product", "productid", "product_id", "fk_test2", "NO_ACTION", "NO_ACTION"},
				{"dbo", "user", "userid", "user_id", "fk_test3", "NO_ACTION", "NO_ACTION"}},
		},
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"name", "definition", "is_persisted"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"productid", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"userid", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"quantity", "bigint", "YES", nil, nil, 64, 0, 0, nil}},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"cart", "dbo"},
			cols:  []string{"index_name", "column_name", "is_unique", "order", "is_included_column", "type_desc", "is_disabled", "filter_definition"},
			rows: [][]driver.Value{{"index1", "userid", "false", "ASC", "false", "NONCLUSTERED", "false", nil},
				{"index2", "userid", "true", "ASC", "false", "NONCLUSTERED", "false", nil},
				{"index2", "productid", "true", "DESC", "true", "NONCLUSTERED", "false", nil},
				{"index3", "productid", "true", "DESC", "false", "NONCLUSTERED", "false", nil},
				{"index3", "userid", "true", "ASC", "false", "NONCLUSTERED", "false", nil},
			},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys fk (.+)",
			args:  []driver.Value{"dbo", "cart"},
			cols:  []string{"kind", "name"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"product_id", "PRIMARY KEY"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.check_constraints (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"name", "definition"},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
		},
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"name", "definition", "is_persisted"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"product_id", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"product_name", "text", "NO", nil, nil, nil, nil, 0, nil},
			},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"product", "production"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order", "is_included_column"},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys fk (.+)",
			args:  []driver.Value{"production", "product"},
			cols:  []string{"kind", "name"},
		},

		{
			query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"column_name", "constraint_type"},
			rows: [][]driver.Value{
				{"ref_id", "PRIMARY KEY"},
				{"ref_txt", "PRIMARY KEY"},
			},
		},
		{
			query: "SELECT (.+) FROM sys.check_constraints (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"name", "definition"},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
		},
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"name", "definition", "is_persisted"},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"ref_id", "bigint", "NO", nil, nil, 64, 0, 0, nil},
				{"ref_txt", "text", "NO", nil, nil, nil, nil, 0, nil},
				{"abc", "text", "NO", nil, nil, nil, nil, 0, nil},
			},
		},
		// db call to fetch index happens after fetching of column
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"test_ref", "dbo"},
			cols:  []string{"index_name", "column_name", "column_position", "is_unique", "order", "is_included_column"},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.foreign_keys fk (.+)",
			args:  []driver.Value{"dbo", "test_ref"},
			cols:  []string{"kind", "name"},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)

	processSchema := common.ProcessSchemaImpl{}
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
	err := processSchema.ProcessSchema(conv, InfoSchemaImpl{"test", db}, 1, internal.AdditionalSchemaAttributes{}, &schemaToSpanner, &common.UtilsOrderImpl{}, &common.InfoSchemaImpl{})
	assert.Nil(t, err)
	expectedSchema := map[string]ddl.CreateTable{
		"user": {
			Name:   "user",
			ColIds: []string{"user_id", "name", "ref"},
			ColDefs: map[string]ddl.ColumnDef{
				"user_id": {Name: "user_id", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"name":    {Name: "name", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"ref":     {Name: "ref", T: ddl.Type{Name: ddl.Int64}},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "user_id", Order: 1}},
			ForeignKeys: []ddl.Foreignkey{{Name: "fk_test", ColIds: []string{"ref"}, ReferTableId: "test", ReferColumnIds: []string{"Id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION"}}},
		"test": {
			Name: "test",
			ColIds: []string{"Id", "BigInt", "Binary", "Bit", "Char", "Date", "DateTime",
				"DateTime2", "DateTimeOffset", "Decimal", "Float", "Geography", "Geometry", "HierarchyId",
				"Image", "Int", "Money", "NChar", "NText", "Numeric", "NVarChar", "NVarCharMax", "Real", "SmallDateTime",
				"SmallInt", "SmallMoney", "SQLVariant", "Text", "Time", "TimeStamp",
				"TinyInt", "UniqueIdentifier", "VarBinary", "VarBinaryMax", "VarChar", "VarCharMax", "Xml"},
			ColDefs: map[string]ddl.ColumnDef{
				"Id":               {Name: "Id", T: ddl.Type{Name: ddl.Int64}, NotNull: true, AutoGen: ddl.AutoGenCol{Name: constants.IDENTITY, GenerationType: constants.IDENTITY}},
				"BigInt":           {Name: "BigInt", T: ddl.Type{Name: ddl.Int64}, NotNull: false},
				"Binary":           {Name: "Binary", T: ddl.Type{Name: ddl.Bytes, Len: 50}, NotNull: false},
				"Bit":              {Name: "Bit", T: ddl.Type{Name: ddl.Bool}, NotNull: false},
				"Char":             {Name: "Char", T: ddl.Type{Name: ddl.String, Len: 10, IsArray: false}, NotNull: false},
				"Date":             {Name: "Date", T: ddl.Type{Name: ddl.Date}, NotNull: false},
				"DateTime":         {Name: "DateTime", T: ddl.Type{Name: ddl.Timestamp}, NotNull: false},
				"DateTime2":        {Name: "DateTime2", T: ddl.Type{Name: ddl.Timestamp}, NotNull: false},
				"DateTimeOffset":   {Name: "DateTimeOffset", T: ddl.Type{Name: ddl.Timestamp}, NotNull: false},
				"Decimal":          {Name: "Decimal", T: ddl.Type{Name: ddl.Numeric}, NotNull: false},
				"Float":            {Name: "Float", T: ddl.Type{Name: ddl.Float64}, NotNull: false},
				"Geography":        {Name: "Geography", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"Geometry":         {Name: "Geometry", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"HierarchyId":      {Name: "HierarchyId", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"Image":            {Name: "Image", T: ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}, NotNull: false},
				"Int":              {Name: "Int", T: ddl.Type{Name: ddl.Int64}, NotNull: false},
				"Money":            {Name: "Money", T: ddl.Type{Name: ddl.Numeric}, NotNull: false},
				"NChar":            {Name: "NChar", T: ddl.Type{Name: ddl.String, Len: 10}, NotNull: false},
				"NText":            {Name: "NText", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"Numeric":          {Name: "Numeric", T: ddl.Type{Name: ddl.Numeric}, NotNull: false},
				"NVarChar":         {Name: "NVarChar", T: ddl.Type{Name: ddl.String, Len: 50}, NotNull: false},
				"NVarCharMax":      {Name: "NVarCharMax", T: ddl.Type{Name: ddl.String, Len: ddl.StringMaxLength}, NotNull: false},
				"Real":             {Name: "Real", T: ddl.Type{Name: ddl.Float32}, NotNull: false},
				"SmallDateTime":    {Name: "SmallDateTime", T: ddl.Type{Name: ddl.Timestamp}, NotNull: false},
				"SmallInt":         {Name: "SmallInt", T: ddl.Type{Name: ddl.Int64}, NotNull: false},
				"SmallMoney":       {Name: "SmallMoney", T: ddl.Type{Name: ddl.Numeric}, NotNull: false},
				"SQLVariant":       {Name: "SQLVariant", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"Text":             {Name: "Text", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"Time":             {Name: "Time", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
				"TimeStamp":        {Name: "TimeStamp", T: ddl.Type{Name: ddl.Bytes, Len: int64(8)}, NotNull: false},
				"TinyInt":          {Name: "TinyInt", T: ddl.Type{Name: ddl.Int64}, NotNull: false},
				"UniqueIdentifier": {Name: "UniqueIdentifier", T: ddl.Type{Name: ddl.UUID}, NotNull: false},
				"VarBinary":        {Name: "VarBinary", T: ddl.Type{Name: ddl.Bytes, Len: 50}, NotNull: false},
				"VarBinaryMax":     {Name: "VarBinaryMax", T: ddl.Type{Name: ddl.Bytes, Len: ddl.BytesMaxLength}, NotNull: false},
				"VarChar":          {Name: "VarChar", T: ddl.Type{Name: ddl.String, Len: 50}, NotNull: false},
				"VarCharMax":       {Name: "VarCharMax", T: ddl.Type{Name: ddl.String, Len: ddl.StringMaxLength}, NotNull: false},
				"Xml":              {Name: "Xml", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: false},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "Id", Order: 1}},
			ForeignKeys: []ddl.Foreignkey{{Name: "fk_test4", ColIds: []string{"Id"}, ReferTableId: "test_ref", ReferColumnIds: []string{"ref_id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION"}},
		},
		"cart": {
			Name:   "cart",
			ColIds: []string{"productid", "userid", "quantity"},
			ColDefs: map[string]ddl.ColumnDef{
				"productid": {Name: "productid", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"userid":    {Name: "userid", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"quantity":  {Name: "quantity", T: ddl.Type{Name: ddl.Int64}},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "productid", Order: 1}, {ColId: "userid", Order: 2}},
			ForeignKeys: []ddl.Foreignkey{{Name: "fk_test2", ColIds: []string{"productid"}, ReferTableId: "product", ReferColumnIds: []string{"product_id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION"},
				{Name: "fk_test3", ColIds: []string{"userid"}, ReferTableId: "user", ReferColumnIds: []string{"user_id"}, OnDelete: "NO ACTION", OnUpdate: "NO ACTION"}},
			Indexes: []ddl.CreateIndex{{Name: "index1", TableId: "cart", Unique: false, Keys: []ddl.IndexKey{{ColId: "userid", Desc: false, Order: 1}}},
				{Name: "index2", TableId: "cart", Unique: true, Keys: []ddl.IndexKey{{ColId: "userid", Desc: false, Order: 1}}, StoredColumnIds: []string{"productid"}},
				{Name: "index3", TableId: "cart", Unique: true, Keys: []ddl.IndexKey{{ColId: "productid", Desc: true, Order: 1}, {ColId: "userid", Desc: false, Order: 2}}}},
			CheckConstraints: []ddl.CheckConstraint{{Name: "cart_quantity_check", Expr: "(quantity > 0)"}}},
		"product": {
			Name:   "product",
			ColIds: []string{"product_id", "product_name"},
			ColDefs: map[string]ddl.ColumnDef{
				"product_id":   {Name: "product_id", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"product_name": {Name: "product_name", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "product_id", Order: 1}}},
		"test_ref": {
			Name:   "test_ref",
			ColIds: []string{"ref_id", "ref_txt", "abc"},
			ColDefs: map[string]ddl.ColumnDef{
				"ref_id":  {Name: "ref_id", T: ddl.Type{Name: ddl.Int64}, NotNull: true},
				"ref_txt": {Name: "ref_txt", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
				"abc":     {Name: "abc", T: ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, NotNull: true},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "ref_id", Order: 1}, {ColId: "ref_txt", Order: 2}}},
	}
	internal.AssertSpSchema(conv, t, expectedSchema, stripSchemaComments(conv.SpSchema))

	cartTableId, err := internal.GetTableIdFromSpName(conv.SpSchema, "cart")
	assert.Equal(t, nil, err)
	testTableId, err := internal.GetTableIdFromSpName(conv.SpSchema, "test")
	assert.Equal(t, nil, err)
	assert.Equal(t, len(conv.SchemaIssues[cartTableId].ColumnLevelIssues), 2)
	assert.Equal(t, 21, len(conv.SchemaIssues[testTableId].ColumnLevelIssues))
	// datetimeoffset keeps the instant but not its stored offset (#1489).
	offsetColId, err := internal.GetColIdFromSpName(conv.SpSchema[testTableId].ColDefs, "DateTimeOffset")
	assert.Equal(t, nil, err)
	assert.Equal(t, []internal.SchemaIssue{internal.TimestampOffsetDropped}, conv.SchemaIssues[testTableId].ColumnLevelIssues[offsetColId])
	// The identity column's seed and increment are read and reported.
	idColId, err := internal.GetColIdFromSpName(conv.SpSchema[testTableId].ColDefs, "Id")
	assert.Equal(t, nil, err)
	assert.Equal(t, "1000", conv.SrcSchema[testTableId].ColDefs[idColId].IdentitySeed)
	assert.Equal(t, "10", conv.SrcSchema[testTableId].ColDefs[idColId].IdentityIncrement)
	assert.Contains(t, conv.SchemaIssues[testTableId].ColumnLevelIssues[idColId], internal.IdentityOptionsNotMigrated)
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

// stripSchemaComments returns a schema with all comments removed.
// We mostly ignore schema comments in testing since schema comments
// are often changed and are not a core part of conversion functionality.
func stripSchemaComments(spSchema map[string]ddl.CreateTable) map[string]ddl.CreateTable {
	for t, ct := range spSchema {
		for c, cd := range ct.ColDefs {
			cd.Comment = ""
			ct.ColDefs[c] = cd
		}
		ct.Comment = ""
		spSchema[t] = ct
	}
	return spSchema
}

func TestSanitizeSQLServerExpressionAndDefault(t *testing.T) {
	// Expressions
	assert.Equal(t, "(col_a + col_b)", sanitizeSQLServerExpression("([col_a] + [col_b])", true))
	assert.Equal(t, "(quantity > 0)", sanitizeSQLServerExpression("(([quantity] > 0))", true))
	assert.Equal(t, "(price * 1.1)", sanitizeSQLServerExpression("[price] * 1.1", true))
	assert.Equal(t, "first_name || ' ' || last_name", sanitizeSQLServerExpression("[first name] || ' ' || [last name]", false))

	// Defaults
	gsql, pg := constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL
	assert.Equal(t, "'active'", sanitizeSQLServerDefault("('active')", "varchar", gsql))
	assert.Equal(t, "'active'", sanitizeSQLServerDefault("(N'active')", "nvarchar", gsql))
	assert.Equal(t, "1", sanitizeSQLServerDefault("((1))", "int", gsql))
	assert.Equal(t, "'5'", sanitizeSQLServerDefault("((5))", "varchar", gsql))

	// Current-time functions on columns that map to TIMESTAMP.
	for _, fn := range []string{"(getdate())", "(sysdatetime())", "(getutcdate())", "(sysutcdatetime())", "(sysdatetimeoffset())", "(GETDATE())"} {
		for _, ty := range []string{"datetime", "datetime2", "smalldatetime", "datetimeoffset"} {
			assert.Equal(t, "CURRENT_TIMESTAMP()", sanitizeSQLServerDefault(fn, ty, gsql), fn+" "+ty)
			assert.Equal(t, "CURRENT_TIMESTAMP", sanitizeSQLServerDefault(fn, ty, pg), fn+" "+ty)
		}
	}
	// Current-time functions on a date column.
	assert.Equal(t, "CURRENT_DATE()", sanitizeSQLServerDefault("(getdate())", "date", gsql))
	assert.Equal(t, "CURRENT_DATE", sanitizeSQLServerDefault("(sysdatetime())", "date", pg))
	// Not translated for other column types.
	assert.Equal(t, "getdate()", sanitizeSQLServerDefault("(getdate())", "varchar", gsql))
	assert.Equal(t, "getdate()", sanitizeSQLServerDefault("(getdate())", "time", gsql))

	// bit defaults become BOOL literals in both dialects.
	for _, dialect := range []string{gsql, pg} {
		assert.Equal(t, "TRUE", sanitizeSQLServerDefault("((1))", "bit", dialect))
		assert.Equal(t, "FALSE", sanitizeSQLServerDefault("((0))", "bit", dialect))
		assert.Equal(t, "TRUE", sanitizeSQLServerDefault("('true')", "bit", dialect))
		assert.Equal(t, "FALSE", sanitizeSQLServerDefault("('False')", "bit", dialect))
	}
	// An unrecognised bit default is passed through unchanged.
	assert.Equal(t, "2", sanitizeSQLServerDefault("((2))", "bit", gsql))

	// Expression defaults are not wrapped in quotes on string columns.
	assert.Equal(t, "upper('a')", sanitizeSQLServerDefault("(upper('a'))", "varchar", gsql))
	assert.Equal(t, "(1)+(1)", sanitizeSQLServerDefault("((1)+(1))", "int", gsql))
	assert.Equal(t, "upper('a')", sanitizeSQLServerDefault("(upper('a'))", "varchar", pg))
	// A string literal that contains a parenthesis stays a single quoted literal.
	assert.Equal(t, "'a (b)'", sanitizeSQLServerDefault("('a (b)')", "varchar", gsql))
	assert.Equal(t, "'a (b)'", sanitizeSQLServerDefault("(N'a (b)')", "nvarchar", gsql))

	// The UTC current-time functions pin the date to UTC in GoogleSQL. The
	// PostgreSQL dialect has no way to do so (timezone() is not supported).
	for _, fn := range []string{"(getutcdate())", "(sysutcdatetime())"} {
		assert.Equal(t, "CURRENT_DATE('UTC')", sanitizeSQLServerDefault(fn, "date", gsql), fn)
		assert.Equal(t, "CURRENT_DATE", sanitizeSQLServerDefault(fn, "date", pg), fn)
	}

	// String literals use GoogleSQL escapes in GoogleSQL; the PostgreSQL dialect
	// accepts the SQL Server form.
	assert.Equal(t, `'it\'s'`, sanitizeSQLServerDefault("('it''s')", "varchar", gsql))
	assert.Equal(t, `'it''s'`, sanitizeSQLServerDefault("('it''s')", "varchar", pg))
	assert.Equal(t, `'C:\\temp'`, sanitizeSQLServerDefault(`('C:\temp')`, "varchar", gsql))
	assert.Equal(t, `'C:\temp'`, sanitizeSQLServerDefault(`('C:\temp')`, "varchar", pg))
	assert.Equal(t, `'it\'s'`, sanitizeSQLServerDefault("(N'it''s')", "nvarchar", gsql))
	assert.Equal(t, `upper('it\'s')`, sanitizeSQLServerDefault("(upper('it''s'))", "varchar", gsql))
	// Backslashes are plain characters in SQL Server and are kept as they are.
	assert.Equal(t, `'\\\\server\\share'`, sanitizeSQLServerDefault(`('\\server\share')`, "varchar", gsql))
	assert.Equal(t, `'\\server\share'`, sanitizeSQLServerDefault(`('\\server\share')`, "varchar", pg))
	assert.Equal(t, `'a\\\'b'`, sanitizeSQLServerDefault(`('a\''b')`, "varchar", gsql))
	assert.Equal(t, `'a\''b'`, sanitizeSQLServerDefault(`('a\''b')`, "varchar", pg))
}

func TestIsNullDefault(t *testing.T) {
	for _, d := range []string{"(NULL)", "(null)", "((NULL))", " ( NULL ) "} {
		assert.True(t, isNullDefault(d), d)
	}
	for _, d := range []string{"('NULL')", "(N'NULL')", "((0))", "(getdate())"} {
		assert.False(t, isNullDefault(d), d)
	}
}

func TestGetCheckConstraints(t *testing.T) {
	ms := []mockSpec{
		{
			// Only enabled constraints that are trusted or NOT FOR REPLICATION
			// are migrated.
			query: `SELECT (.+) FROM sys.check_constraints (.+) AND cc.is_disabled = 0 AND \(cc.is_not_trusted = 0 OR cc.is_not_for_replication = 1\)`,
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"name", "definition"},
			rows: [][]driver.Value{
				{"ck_items_price", "(([price] > 0))"},
				{"ck_items_status", "([status] IN ('a', 'b'))"},
				{"ck_items_not_null", "([unit$price] IS NOT NULL AND [unit$price] > 0)"},
				{"ck prix ñ", "([price] < 1000)"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	cks, err := isi.getCheckConstraints(conv, common.SchemaAndName{Schema: "dbo", Name: "items"})
	assert.NoError(t, err)
	assert.Equal(t, 4, len(cks))
	assert.Equal(t, "ck_items_price", cks[0].Name)
	assert.Equal(t, "(price > 0)", cks[0].Expr)
	assert.Equal(t, "ck_items_status", cks[1].Name)
	assert.Equal(t, "(status IN ('a', 'b'))", cks[1].Expr)
	assert.Equal(t, "ck_items_not_null", cks[2].Name)
	assert.Equal(t, "(unit_price IS NOT NULL AND unit_price > 0)", cks[2].Expr)
	// The source name is kept as is; the Spanner name is fixed at conversion,
	// so the report can list the rename.
	assert.Equal(t, "ck prix ñ", cks[3].Name)
}

func TestGetForeignKeys_Actions(t *testing.T) {
	ms := []mockSpec{
		{
			// Only enabled foreign keys that are trusted or NOT FOR REPLICATION
			// are migrated.
			query: `SELECT (.+) FROM sys.foreign_keys AS FK (.+) AND FK.is_disabled = 0 AND \(FK.is_not_trusted = 0 OR FK.is_not_for_replication = 1\)`,
			args:  []driver.Value{"dbo", "child"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
			rows: [][]driver.Value{
				{"dbo", "parent", "p1", "id", "fk_cascade", "CASCADE", "CASCADE"},
				{"dbo", "pair", "a", "x", "fk_composite", "CASCADE", "NO_ACTION"},
				{"dbo", "pair", "b", "y", "fk_composite", "CASCADE", "NO_ACTION"},
				{"dbo", "parent", "p2", "id", "fk_no_action", "NO_ACTION", "NO_ACTION"},
				{"dbo", "parent", "p3", "id", "fk_set_default", "SET_DEFAULT", "SET_DEFAULT"},
				{"dbo", "parent", "p4", "id", "fk_set_null", "SET_NULL", "SET_NULL"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	fks, err := isi.GetForeignKeys(conv, common.SchemaAndName{Schema: "dbo", Name: "child"})
	assert.NoError(t, err)
	type action struct{ name, onDelete, onUpdate string }
	var got []action
	for _, fk := range fks {
		got = append(got, action{fk.Name, fk.OnDelete, fk.OnUpdate})
	}
	assert.Equal(t, []action{
		{"fk_cascade", "CASCADE", "CASCADE"},
		{"fk_composite", "CASCADE", "NO ACTION"},
		{"fk_no_action", "NO ACTION", "NO ACTION"},
		{"fk_set_default", "SET DEFAULT", "SET DEFAULT"},
		{"fk_set_null", "SET NULL", "SET NULL"},
	}, got)
	assert.Equal(t, []string{"a", "b"}, fks[1].ColumnNames)
	assert.Equal(t, []string{"x", "y"}, fks[1].ReferColumnNames)
}

func TestGetDisabledObjects(t *testing.T) {
	ms := []mockSpec{
		{
			// Disabled or untrusted (but not NOT FOR REPLICATION) foreign keys
			// and CHECK constraints, and disabled row-store indexes.
			query: `SELECT (.+) FROM sys.foreign_keys fk (.+) AND \(fk.is_disabled = 1 OR \(fk.is_not_trusted = 1 AND fk.is_not_for_replication = 0\)\)` +
				`(.+) FROM sys.check_constraints cc (.+) AND \(cc.is_disabled = 1 OR \(cc.is_not_trusted = 1 AND cc.is_not_for_replication = 0\)\)` +
				`(.+) FROM sys.indexes IX (.+) AND IX.type IN \(1, 2\)(.+) AND IX.is_hypothetical = 0 AND IX.is_disabled = 1`,
			args: []driver.Value{"dbo", "child"},
			cols: []string{"kind", "name"},
			rows: [][]driver.Value{
				{"CHECK", "ck_off"},
				{"FK", "fk_off"},
				{"FK", "fk_untrusted"},
				{"INDEX", "ix_off"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	fks, checks, indexes, err := isi.GetDisabledObjects(conv, common.SchemaAndName{Schema: "dbo", Name: "child"})
	assert.NoError(t, err)
	assert.Equal(t, []string{"fk_off", "fk_untrusted"}, fks)
	assert.Equal(t, []string{"ck_off"}, checks)
	assert.Equal(t, []string{"ix_off"}, indexes)
	var _ common.DisabledObjectsProvider = InfoSchemaImpl{}
}

func TestToFkAction(t *testing.T) {
	for in, want := range map[string]string{
		"NO_ACTION": "NO ACTION", "CASCADE": "CASCADE", "SET_NULL": "SET NULL",
		"SET_DEFAULT": "SET DEFAULT", "set_null": "SET NULL", " CASCADE ": "CASCADE",
	} {
		assert.Equal(t, want, toFkAction(in), in)
	}
}

func TestGetColumns_DefaultsAndComputed(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "computed_test"},
			cols:  []string{"name", "definition", "is_persisted"},
			rows: [][]driver.Value{
				{"virtual_col", "([col1] + [col2])", "0"},
				{"stored_col", "([col1] * 2)", "1"},
			},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "computed_test"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"col1", "int", "NO", "((10))", nil, 10, 0, 0, nil},
				{"col2", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"status", "varchar", "YES", "('pending')", 20, nil, nil, 0, nil},
				{"virtual_col", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"stored_col", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"created", "datetime", "YES", "(getdate())", nil, nil, nil, 0, nil},
				{"label", "varchar", "YES", "(upper('a'))", 5, nil, nil, 0, nil},
				{"day", "date", "YES", "(getdate())", nil, nil, nil, 0, nil},
				{"flag", "bit", "NO", "((1))", nil, nil, nil, 0, nil},
				{"v_null", "varchar", "YES", "(NULL)", 10, nil, nil, 0, nil},
				{"i_null", "int", "YES", "(NULL)", nil, 10, 0, 0, nil},
				{"v_null_text", "varchar", "YES", "('NULL')", 10, nil, nil, 0, nil},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "dbo", Name: "computed_test"}, nil, nil)
	assert.NoError(t, err)
	assert.Equal(t, 12, len(colIds))

	// An explicit DEFAULT NULL is no default, on any column type.
	assert.False(t, colDefs[colIds[9]].DefaultValue.IsPresent)
	assert.False(t, colDefs[colIds[10]].DefaultValue.IsPresent)
	// DEFAULT 'NULL' is a string literal and is kept.
	assert.True(t, colDefs[colIds[11]].DefaultValue.IsPresent)
	assert.Equal(t, "'NULL'", colDefs[colIds[11]].DefaultValue.Value.Statement)

	// day: current-time function on a date column.
	assert.Equal(t, "CURRENT_DATE()", colDefs[colIds[7]].DefaultValue.Value.Statement)

	// flag: bit default becomes a BOOL literal.
	assert.Equal(t, "TRUE", colDefs[colIds[8]].DefaultValue.Value.Statement)

	// created: current-time function is translated for the target dialect.
	cCreated := colDefs[colIds[5]]
	assert.True(t, cCreated.DefaultValue.IsPresent)
	assert.Equal(t, "CURRENT_TIMESTAMP()", cCreated.DefaultValue.Value.Statement)

	// label: a function-call default on a string column is not quoted.
	cLabel := colDefs[colIds[6]]
	assert.True(t, cLabel.DefaultValue.IsPresent)
	assert.Equal(t, "upper('a')", cLabel.DefaultValue.Value.Statement)

	// col1: Default = 10
	c1 := colDefs[colIds[0]]
	assert.True(t, c1.DefaultValue.IsPresent)
	assert.Equal(t, "10", c1.DefaultValue.Value.Statement)

	// status: Default = 'pending'
	cStatus := colDefs[colIds[2]]
	assert.True(t, cStatus.DefaultValue.IsPresent)
	assert.Equal(t, "'pending'", cStatus.DefaultValue.Value.Statement)

	// virtual_col: GeneratedColumn virtual
	cVirt := colDefs[colIds[3]]
	assert.True(t, cVirt.GeneratedColumn.IsPresent)
	assert.Equal(t, ddl.GeneratedColVirtual, cVirt.GeneratedColumn.Type)
	assert.Equal(t, "col1 + col2", cVirt.GeneratedColumn.Value.Statement)

	// stored_col: GeneratedColumn stored
	cStored := colDefs[colIds[4]]
	assert.True(t, cStored.GeneratedColumn.IsPresent)
	assert.Equal(t, ddl.GeneratedColStored, cStored.GeneratedColumn.Type)
	assert.Equal(t, "col1 * 2", cStored.GeneratedColumn.Value.Statement)
}

func TestGetColumns_DefaultsPostgreSQLDialect(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "defaults_pg"},
			cols:  []string{"name", "definition", "is_persisted"},
			rows:  [][]driver.Value{},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "defaults_pg"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"created", "datetime2", "YES", "(sysdatetime())", nil, nil, nil, 0, nil},
				{"day", "date", "YES", "(getdate())", nil, nil, nil, 0, nil},
				{"flag", "bit", "NO", "((0))", nil, nil, nil, 0, nil},
				{"label", "varchar", "YES", "(upper('a'))", 5, nil, nil, 0, nil},
				{"status", "nvarchar", "YES", "(N'pending')", 20, nil, nil, 0, nil},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	isi := InfoSchemaImpl{"testdb", db}
	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "dbo", Name: "defaults_pg"}, nil, nil)
	assert.NoError(t, err)
	assert.Equal(t, 5, len(colIds))

	want := []string{"CURRENT_TIMESTAMP", "CURRENT_DATE", "FALSE", "upper('a')", "'pending'"}
	for i, w := range want {
		c := colDefs[colIds[i]]
		assert.True(t, c.DefaultValue.IsPresent, c.Name)
		assert.Equal(t, w, c.DefaultValue.Value.Statement, c.Name)
	}
}

// TestGetColumns_Collation checks that a column declared with a collation other
// than the database default keeps it in the source schema, so that it can be
// reported, unless the collation is binary (compares like Spanner).
func TestGetColumns_Collation(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"name", "definition", "is_persisted"},
			rows:  [][]driver.Value{},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows: [][]driver.Value{
				{"id", "int", "NO", nil, nil, 10, 0, 0, nil},
				{"code", "char", "YES", nil, 10, nil, nil, 0, "Cyrillic_General_CI_AS"},
				{"title", "varchar", "YES", nil, 30, nil, nil, 0, "Cyrillic_General_CI_AS"},
				{"note", "varchar", "YES", nil, 30, nil, nil, 0, nil},
				{"tag", "varchar", "YES", nil, 30, nil, nil, 0, "Latin1_General_BIN2"},
				{"tag_utf8", "varchar", "YES", nil, 30, nil, nil, 0, "Latin1_General_100_BIN2_UTF8"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, nil, nil)
	assert.NoError(t, err)
	if assert.Equal(t, 6, len(colIds)) {
		want := []string{"", "Cyrillic_General_CI_AS", "Cyrillic_General_CI_AS", "", "", ""}
		for i, w := range want {
			assert.Equal(t, w, colDefs[colIds[i]].Collation, colDefs[colIds[i]].Name)
		}
	}
}

func TestGetForeignKeys_CompositeOrder(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)",
			args:  []driver.Value{"dbo", "child"},
			cols:  []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"},
			rows: [][]driver.Value{
				{"dbo", "parent", "col_a", "ref_a", "fk_composite", "NO_ACTION", "NO_ACTION"},
				{"dbo", "parent", "col_b", "ref_b", "fk_composite", "NO_ACTION", "NO_ACTION"},
			},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	fks, err := isi.GetForeignKeys(conv, common.SchemaAndName{Schema: "dbo", Name: "child"})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(fks))
	assert.Equal(t, "fk_composite", fks[0].Name)
	assert.Equal(t, []string{"col_a", "col_b"}, fks[0].ColumnNames)
	assert.Equal(t, []string{"ref_a", "ref_b"}, fks[0].ReferColumnNames)
}

func TestGetIndexes_UniqueAndBitDescAndEmptyKeys(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"order_table", "dbo"},
			cols:  []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"},
			rows: [][]driver.Value{
				// Index with bit "1" for unique and "1" for desc
				{"ix_desc_numeric", "amount", "1", "1", "0", "NONCLUSTERED", "0", nil},
				// Index with boolean strings "true" and "false"
				{"ix_composite", "cust_id", "false", "false", "0", "NONCLUSTERED", "0", nil},
				{"ix_composite", "order_date", "false", "true", "0", "NONCLUSTERED", "0", nil},
				{"ix_composite", "extra_info", "false", "false", "1", "NONCLUSTERED", "0", nil}, // stored column
				// Index with only stored columns and 0 key columns (should be skipped)
				{"ix_stored_only", "extra_info", "false", "false", "1", "NONCLUSTERED", "0", nil},
				// Indexes referencing a column absent from colNameIdMap (e.g. a HIDDEN
				// temporal period column) are skipped as a whole, whether the missing
				// column is a key or a stored column.
				{"ix_hidden_key", "cust_id", "false", "false", "0", "NONCLUSTERED", "0", nil},
				{"ix_hidden_key", "SysStartTime", "false", "false", "0", "NONCLUSTERED", "0", nil},
				{"ix_hidden_stored", "amount", "false", "false", "0", "NONCLUSTERED", "0", nil},
				{"ix_hidden_stored", "SysEndTime", "false", "false", "1", "NONCLUSTERED", "0", nil},
			},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "order_table"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	colNameIdMap := map[string]string{
		"amount":     "c_amount",
		"cust_id":    "c_cust_id",
		"order_date": "c_order_date",
		"extra_info": "c_extra_info",
	}
	indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "order_table"}, colNameIdMap)
	assert.NoError(t, err)
	assert.Equal(t, 2, len(indexes))
	for _, idx := range indexes {
		assert.NotContains(t, []string{"ix_hidden_key", "ix_hidden_stored"}, idx.Name)
		for _, k := range idx.Keys {
			assert.NotEmpty(t, k.ColId, idx.Name)
		}
	}

	// Index 1: ix_desc_numeric (unique = true, desc = true)
	assert.Equal(t, "ix_desc_numeric", indexes[0].Name)
	assert.True(t, indexes[0].Unique)
	assert.Equal(t, 1, len(indexes[0].Keys))
	assert.Equal(t, "c_amount", indexes[0].Keys[0].ColId)
	assert.True(t, indexes[0].Keys[0].Desc)

	// Index 2: ix_composite (unique = false, key 1 ASC, key 2 DESC, 1 stored col)
	assert.Equal(t, "ix_composite", indexes[1].Name)
	assert.False(t, indexes[1].Unique)
	assert.Equal(t, 2, len(indexes[1].Keys))
	assert.Equal(t, "c_cust_id", indexes[1].Keys[0].ColId)
	assert.False(t, indexes[1].Keys[0].Desc)
	assert.Equal(t, "c_order_date", indexes[1].Keys[1].ColId)
	assert.True(t, indexes[1].Keys[1].Desc)
	assert.Equal(t, []string{"c_extra_info"}, indexes[1].StoredColumnIds)
}

// rowversion (reported as timestamp) is read as a number so that convScalar can
// turn it back into its 8 bytes.
func TestGetSelectQuery_RowVersion(t *testing.T) {
	colDefs := map[string]schema.Column{
		"c1": {Name: "id", Type: schema.Type{Name: "int"}},
		"c2": {Name: "ts", Type: schema.Type{Name: "timestamp"}},
		"c3": {Name: "rv", Type: schema.Type{Name: "rowversion"}},
	}
	q := getSelectQuery("db", "dbo", "t", []string{"c1", "c2", "c3"}, colDefs)
	assert.Equal(t, "SELECT [id], CAST([ts] AS BIGINT) AS ts, CAST([rv] AS BIGINT) AS rv FROM [db].[dbo].[t]", q)
}

func TestGetIndexes_SkippedAndFilteredIndexes(t *testing.T) {
	cols := []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"}
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"items", "dbo"},
			cols:  cols,
			rows: [][]driver.Value{
				// A plain index is migrated.
				{"ix_plain", "a", "0", "0", "0", "NONCLUSTERED", "0", nil},
				// A clustered row-store index that is not the primary key is migrated.
				{"ix_clustered", "b", "false", "false", "false", "CLUSTERED", "false", nil},
				// A disabled index is skipped, whether the flag arrives as a bit or a
				// bool. GetDisabledObjects reports it, so it is not Unexpected.
				{"ix_disabled_bit", "a", "0", "0", "0", "NONCLUSTERED", "1", nil},
				{"ix_disabled_bool", "b", "0", "0", "0", "NONCLUSTERED", "true", nil},
				// Index types with no Spanner equivalent are skipped, on every row of the index.
				{"ix_columnstore", "a", "0", "0", "1", "NONCLUSTERED COLUMNSTORE", "0", nil},
				{"ix_columnstore", "b", "0", "0", "1", "NONCLUSTERED COLUMNSTORE", "0", nil},
				{"ix_xml", "doc", "0", "0", "0", "XML", "0", nil},
				{"ix_spatial", "place", "0", "0", "0", "SPATIAL", "0", nil},
				{"ix_hash", "a", "0", "0", "0", "NONCLUSTERED HASH", "0", nil},
				// A filtered index is migrated without its filter, and reported.
				{"ix_filtered", "code", "1", "0", "0", "NONCLUSTERED", "0", "([code] IS NOT NULL)"},
				// An empty filter definition is not a filter.
				{"ix_empty_filter", "code", "0", "0", "0", "NONCLUSTERED", "0", ""},
			},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{1}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	colNameIdMap := map[string]string{"a": "c_a", "b": "c_b", "doc": "c_doc", "place": "c_place", "code": "c_code"}
	indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, colNameIdMap)
	assert.NoError(t, err)

	var got []string
	for _, idx := range indexes {
		got = append(got, idx.Name)
		assert.NotEmpty(t, idx.Keys, idx.Name)
	}
	assert.Equal(t, []string{"ix_plain", "ix_clustered", "ix_filtered", "ix_empty_filter"}, got)
	assert.True(t, indexes[2].Unique)

	// Every skipped index and the dropped filter are reported, once each.
	want := []string{
		"Skipping index ix_columnstore on table dbo.items: index type NONCLUSTERED COLUMNSTORE has no Spanner equivalent",
		"Skipping index ix_xml on table dbo.items: index type XML has no Spanner equivalent",
		"Skipping index ix_spatial on table dbo.items: index type SPATIAL has no Spanner equivalent",
		"Skipping index ix_hash on table dbo.items: index type NONCLUSTERED HASH has no Spanner equivalent",
		"Index ix_filtered on table dbo.items has the filter ([code] IS NOT NULL), which is not migrated: the Spanner index covers all rows, so as a unique index it can reject rows that the source allowed",
		"Skipping the full-text index on table dbo.items: index type FULLTEXT has no Spanner equivalent",
	}
	assert.Equal(t, int64(len(want)), conv.Unexpecteds())
	for _, w := range want {
		assert.Equal(t, int64(1), conv.Stats.Unexpected[w], w)
	}
}

// Spanner's PostgreSQL dialect creates every unique index with WHERE <key
// column> IS NOT NULL on all of its key columns, so a source filter that only
// excludes rows with NULL keys is not lost and must not be reported when the
// table has a primary key. Any other filter still is.
func TestGetIndexes_FilteredIndexesPostgreSQLDialect(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"items", "dbo"},
			cols:  []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"},
			rows: [][]driver.Value{
				// IS NOT NULL on every key column of a unique index: same as Spanner.
				{"ix_unique_not_null", "code", "1", "0", "0", "NONCLUSTERED", "0", "([code] IS NOT NULL)"},
				{"ix_unique_not_null_2", "a", "1", "0", "0", "NONCLUSTERED", "0", "([a] IS NOT NULL AND [b] IS NOT NULL)"},
				{"ix_unique_not_null_2", "b", "1", "0", "0", "NONCLUSTERED", "0", "([a] IS NOT NULL AND [b] IS NOT NULL)"},
				// Names are case-insensitive: the column is declared [Sku]
				// and the filter written with sku.
				{"ix_unique_mixed_case", "Sku", "1", "0", "0", "NONCLUSTERED", "0", "([sku] IS NOT NULL)"},
				// IS NOT NULL on only some key columns: Spanner also leaves
				// out rows with a NULL in the other key columns.
				{"ix_unique_partial", "a", "1", "0", "0", "NONCLUSTERED", "0", "([a] IS NOT NULL)"},
				{"ix_unique_partial", "b", "1", "0", "0", "NONCLUSTERED", "0", "([a] IS NOT NULL)"},
				// Any other filter on a unique index: lost.
				{"ix_unique_other", "code", "1", "0", "0", "NONCLUSTERED", "0", "([code]>(0))"},
				// A non-unique index is not null-filtered by Spanner: lost.
				{"ix_nonunique", "code", "0", "0", "0", "NONCLUSTERED", "0", "([code] IS NOT NULL)"},
			},
		},
		{
			query: "SELECT COUNT(.+) FROM sys.indexes WHERE (.+) is_primary_key = 1",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	isi := InfoSchemaImpl{"testdb", db}
	indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, map[string]string{"a": "c_a", "b": "c_b", "code": "c_code", "Sku": "c_sku"})
	assert.NoError(t, err)
	assert.Equal(t, 6, len(indexes))

	want := []string{
		"Index ix_unique_partial on table dbo.items has the filter ([a] IS NOT NULL), which is not migrated: Spanner's PostgreSQL dialect leaves rows with a NULL in any key column out of a unique index, so it can accept rows that the source rejected",
		"Index ix_unique_other on table dbo.items has the filter ([code]>(0)), which is not migrated: the Spanner index covers all rows, so as a unique index it can reject rows that the source allowed",
		"Index ix_nonunique on table dbo.items has the filter ([code] IS NOT NULL), which is not migrated: the Spanner index covers all rows",
	}
	assert.Equal(t, int64(len(want)), conv.Unexpecteds(), conv.Stats.Unexpected)
	for _, w := range want {
		assert.Equal(t, int64(1), conv.Stats.Unexpected[w], w)
	}
}

// When the table has no primary key, SMT can promote a unique index to the
// primary key, which makes its columns NOT NULL and really loses the filter,
// so the filter is still reported in the PostgreSQL dialect.
func TestGetIndexes_FilteredIndexPostgreSQLDialectNoPrimaryKey(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.indexes (.+)",
			args:  []driver.Value{"items", "dbo"},
			cols:  []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"},
			rows: [][]driver.Value{
				{"ix_unique_not_null", "code", "1", "0", "0", "NONCLUSTERED", "0", "([code] IS NOT NULL)"},
			},
		},
		{
			query: "SELECT COUNT(.+) FROM sys.indexes WHERE (.+) is_primary_key = 1",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	isi := InfoSchemaImpl{"testdb", db}
	indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, map[string]string{"code": "c_code"})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(indexes))

	want := "Index ix_unique_not_null on table dbo.items has the filter ([code] IS NOT NULL), which is not migrated: the Spanner index covers all rows, so as a unique index it can reject rows that the source allowed"
	assert.Equal(t, int64(1), conv.Unexpecteds(), conv.Stats.Unexpected)
	assert.Equal(t, int64(1), conv.Stats.Unexpected[want], want)
}

// A filtered index that is skipped (here because a later column row is a
// hidden column) is not migrated, so its filter is not reported as lost.
func TestGetIndexes_SkippedFilteredIndexNotReported(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			ms := []mockSpec{
				{
					query: "SELECT (.+) FROM sys.indexes (.+)",
					args:  []driver.Value{"items", "dbo"},
					cols:  []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"},
					rows: [][]driver.Value{
						{"ix_filtered_hidden", "code", "1", "0", "0", "NONCLUSTERED", "0", "([code]>(0))"},
						{"ix_filtered_hidden", "SysStartTime", "1", "0", "0", "NONCLUSTERED", "0", "([code]>(0))"},
					},
				},
				{
					query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
					args:  []driver.Value{"dbo", "items"},
					cols:  []string{"count"},
					rows:  [][]driver.Value{{0}},
				},
			}
			db := mkMockDB(t, ms)
			conv := internal.MakeConv()
			conv.SpDialect = dialect
			isi := InfoSchemaImpl{"testdb", db}
			indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, map[string]string{"code": "c_code"})
			assert.NoError(t, err)
			assert.Empty(t, indexes)
			assert.Equal(t, int64(0), conv.Unexpecteds(), conv.Stats.Unexpected)
		})
	}
}

// Hypothetical indexes (e.g. left by the Database Engine Tuning Advisor) hold
// no data, so the query must filter them out. The mock only matches a query
// that has the filter.
func TestGetIndexes_SkipsHypotheticalIndexes(t *testing.T) {
	ms := []mockSpec{
		{
			query: "SELECT (.+) FROM sys.indexes (.+) AND IX.is_hypothetical = 0 (.+)",
			args:  []driver.Value{"items", "dbo"},
			cols:  []string{"IX.name", "Column Name", "IX.is_unique", "IXC.is_descending_key", "IXC.is_included_column", "IX.type_desc", "IX.is_disabled", "IX.filter_definition"},
			rows:  [][]driver.Value{{"ix_real", "a", "0", "0", "0", "NONCLUSTERED", "0", nil}},
		},
		{
			query: "SELECT (.+) FROM sys.fulltext_indexes (.+)",
			args:  []driver.Value{"dbo", "items"},
			cols:  []string{"count"},
			rows:  [][]driver.Value{{0}},
		},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	indexes, err := isi.GetIndexes(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, map[string]string{"a": "c_a"})
	assert.NoError(t, err)
	assert.Equal(t, 1, len(indexes))
	assert.Equal(t, "ix_real", indexes[0].Name)
}

func TestGetTableName(t *testing.T) {
	isi := InfoSchemaImpl{}
	assert.Equal(t, "orders", isi.GetTableName("dbo", "orders"))
	assert.Equal(t, "orders", isi.GetTableName("dimension", "orders"))
}

func TestSequenceDefault(t *testing.T) {
	tests := []struct {
		name       string
		def        sql.NullString
		srcType    schema.Type
		wantSchema string
		want       string
		ok         bool
	}{
		{"schema-qualified, bracketed", sql.NullString{String: "(NEXT VALUE FOR [dbo].[items_seq])", Valid: true}, schema.Type{Name: "int", Mods: []int64{10}}, "dbo", "items_seq", true},
		{"unqualified", sql.NullString{String: "(NEXT VALUE FOR items_seq)", Valid: true}, schema.Type{Name: "bigint", Mods: []int64{19}}, "", "items_seq", true},
		{"database-qualified, lower case", sql.NullString{String: "(next value for [shop].[sales].[order seq])", Valid: true}, schema.Type{Name: "smallint", Mods: []int64{5}}, "sales", "order seq", true},
		{"no parentheses", sql.NullString{String: "NEXT VALUE FOR dbo.items_seq", Valid: true}, schema.Type{Name: "tinyint", Mods: []int64{3}}, "dbo", "items_seq", true},
		{"decimal(18,0) maps to INT64", sql.NullString{String: "(NEXT VALUE FOR [dbo].[items_seq])", Valid: true}, schema.Type{Name: "decimal", Mods: []int64{18}}, "dbo", "items_seq", true},
		{"numeric(10,0) maps to INT64", sql.NullString{String: "(NEXT VALUE FOR [dbo].[items_seq])", Valid: true}, schema.Type{Name: "numeric", Mods: []int64{10}}, "dbo", "items_seq", true},
		{"decimal(38,0) keeps the default path", sql.NullString{String: "(NEXT VALUE FOR [dbo].[items_seq])", Valid: true}, schema.Type{Name: "decimal", Mods: []int64{38}}, "", "", false},
		{"decimal(10,2) keeps the default path", sql.NullString{String: "(NEXT VALUE FOR [dbo].[items_seq])", Valid: true}, schema.Type{Name: "decimal", Mods: []int64{10, 2}}, "", "", false},
		{"other default", sql.NullString{String: "((10))", Valid: true}, schema.Type{Name: "int", Mods: []int64{10}}, "", "", false},
		{"expression around NEXT VALUE FOR", sql.NullString{String: "((NEXT VALUE FOR [dbo].[items_seq])+(1))", Valid: true}, schema.Type{Name: "int", Mods: []int64{10}}, "", "", false},
		{"no default", sql.NullString{}, schema.Type{Name: "int", Mods: []int64{10}}, "", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSchema, got, ok := sequenceDefault(tc.def, tc.srcType)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.wantSchema, gotSchema)
			assert.Equal(t, tc.want, got)
		})
	}
}

func TestAssignSequenceNames(t *testing.T) {
	seqs := []sourceSequence{
		{"sales", "order_seq"},
		{"dbo", "items"},
		{"dbo", "order_seq"},
		{"hr", "emp_seq"},
		{"sales", "emp_seq"},
		{"dbo", "sales_order_seq"},
	}
	tables := []string{"Items", "orders"}
	want := map[string]string{
		"dbo.items":           "items_seq",         // a table has this name
		"dbo.order_seq":       "order_seq",         // dbo keeps the plain name
		"sales.order_seq":     "sales_order_seq_2", // sales_order_seq is taken by dbo.sales_order_seq
		"dbo.sales_order_seq": "sales_order_seq",
		"hr.emp_seq":          "hr_emp_seq", // no dbo: every schema is added
		"sales.emp_seq":       "sales_emp_seq",
	}
	assert.Equal(t, want, assignSequenceNames(seqs, tables))
	// The input order does not change the names.
	slices.Reverse(seqs)
	assert.Equal(t, want, assignSequenceNames(seqs, tables))
}

// sequenceMocks are the queries GetColumns runs once per conversion, when it
// first finds a default drawn from a sequence.
func sequenceMocks(seqs [][]driver.Value, tables [][]driver.Value) []mockSpec {
	return []mockSpec{
		{
			query: "SELECT SCHEMA_NAME\\(schema_id\\), name FROM sys.sequences",
			cols:  []string{"schema", "name"},
			rows:  seqs,
		},
		{
			query: "SELECT name FROM sys.tables (.+)",
			cols:  []string{"name"},
			rows:  tables,
		},
	}
}

func columnMocks(schemaName, table string, rows [][]driver.Value) []mockSpec {
	return []mockSpec{
		{
			query: "SELECT (.+) FROM sys.computed_columns (.+)",
			args:  []driver.Value{schemaName, table},
			cols:  []string{"name", "definition", "is_persisted"},
			rows:  [][]driver.Value{},
		},
		{
			query: "SELECT (.+) FROM information_schema.COLUMNS (.+)",
			args:  []driver.Value{schemaName, table},
			cols:  []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"},
			rows:  rows,
		},
	}
}

// A default drawn from a sequence becomes a column that uses a Spanner
// sequence, and the sequence is recorded once even if several columns use it.
func TestGetColumns_SequenceDefault(t *testing.T) {
	ms := columnMocks("dbo", "items", [][]driver.Value{
		{"id", "int", "NO", "(NEXT VALUE FOR [dbo].[items_seq])", nil, 10, 0, 0, nil},
		{"alt_id", "bigint", "YES", "(NEXT VALUE FOR items_seq)", nil, 19, 0, 0, nil},
		{"amount", "decimal", "YES", "(NEXT VALUE FOR [dbo].[amount_seq])", nil, 18, 0, 0, nil},
		{"big", "decimal", "YES", "(NEXT VALUE FOR [dbo].[amount_seq])", nil, 38, 0, 0, nil},
		{"price", "decimal", "YES", "(NEXT VALUE FOR [dbo].[amount_seq])", nil, 10, 2, 0, nil},
		{"v", "int", "YES", nil, nil, 10, 0, 0, nil},
	})
	ms = append(ms, sequenceMocks([][]driver.Value{{"dbo", "items_seq"}, {"dbo", "amount_seq"}, {"dbo", "unused_seq"}}, [][]driver.Value{{"items"}})...)
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	isi := InfoSchemaImpl{"testdb", db}
	colDefs, colIds, err := isi.GetColumns(conv, common.SchemaAndName{Schema: "dbo", Name: "items"}, nil, nil)
	assert.NoError(t, err)
	assert.Equal(t, 6, len(colIds))

	for _, i := range []int{0, 1} {
		c := colDefs[colIds[i]]
		assert.Equal(t, ddl.AutoGenCol{Name: "items_seq", GenerationType: constants.SEQUENCE}, c.AutoGen, c.Name)
		assert.False(t, c.DefaultValue.IsPresent, c.Name)
	}
	// decimal(18,0) maps to INT64, so it uses the sequence.
	amount := colDefs[colIds[2]]
	assert.Equal(t, ddl.AutoGenCol{Name: "amount_seq", GenerationType: constants.SEQUENCE}, amount.AutoGen)
	assert.False(t, amount.DefaultValue.IsPresent)
	// decimal(38,0) and decimal(10,2) map to NUMERIC and keep the default as
	// is (the Spanner verifier rejects it).
	for _, i := range []int{3, 4} {
		c := colDefs[colIds[i]]
		assert.Equal(t, ddl.AutoGenCol{}, c.AutoGen, c.Name)
		assert.True(t, c.DefaultValue.IsPresent, c.Name)
	}

	// Only the sequences that a column uses are migrated.
	var names []string
	for id, seq := range conv.SrcSequences {
		assert.Equal(t, id, seq.Id)
		names = append(names, seq.Name)
	}
	assert.ElementsMatch(t, []string{"items_seq", "amount_seq"}, names)
}

// End to end through the shared conversion and report: FK actions, disabled
// or untrusted FK/CHECK and a disabled index reported via GetDisabledObjects,
// and a renamed CHECK constraint.
func TestProcessSchema_ForeignKeyActionsDisabledObjectsAndCheckRename(t *testing.T) {
	tcCols := []string{"column_name", "constraint_type"}
	ccCols := []string{"name", "definition"}
	fkCols := []string{"TABLE_SCHEMA", "TABLE_NAME", "COLUMN_NAME", "REF_COLUMN_NAME", "CONSTRAINT_NAME", "DELETE_ACTION", "UPDATE_ACTION"}
	compCols := []string{"name", "definition", "is_persisted"}
	colCols := []string{"column_name", "data_type", "is_nullable", "column_default", "character_maximum_length", "numeric_precision", "numeric_scale", "is_identity", "explicit_collation"}
	ixCols := []string{"index_name", "column_name", "column_position", "is_unique", "order", "is_included_column"}
	disCols := []string{"kind", "name"}
	ms := []mockSpec{
		{
			query: `SELECT (.+) WHERE TBL.type = 'U' AND TBL.is_ms_shipped = 0 AND TBL.name <> 'sysdiagrams'`,
			cols:  []string{"table_schema", "table_name"},
			rows:  [][]driver.Value{{"dbo", "parent"}, {"dbo", "child"}},
		},
		// parent: no foreign keys, nothing disabled.
		{query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)", args: []driver.Value{"dbo", "parent"}, cols: tcCols, rows: [][]driver.Value{{"id", "PRIMARY KEY"}}},
		{query: "SELECT (.+) FROM sys.check_constraints (.+)", args: []driver.Value{"dbo", "parent"}, cols: ccCols},
		{query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)", args: []driver.Value{"dbo", "parent"}, cols: fkCols},
		{query: "SELECT (.+) FROM sys.computed_columns (.+)", args: []driver.Value{"dbo", "parent"}, cols: compCols},
		{query: "SELECT (.+) FROM information_schema.COLUMNS (.+)", args: []driver.Value{"dbo", "parent"}, cols: colCols, rows: [][]driver.Value{{"id", "int", "NO", nil, nil, 10, 0, 0, nil}}},
		{query: "SELECT (.+) FROM sys.indexes (.+)", args: []driver.Value{"parent", "dbo"}, cols: ixCols},
		{query: "SELECT (.+) FROM sys.foreign_keys fk (.+)", args: []driver.Value{"dbo", "parent"}, cols: disCols},
		// child: three foreign keys with actions, a CHECK whose name needs fixing,
		// a disabled FK and CHECK, an untrusted FK and a disabled index.
		{query: "SELECT (.+) FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS (.+)", args: []driver.Value{"dbo", "child"}, cols: tcCols,
			rows: [][]driver.Value{{"id", "PRIMARY KEY"}, {"p1", "FOREIGN KEY"}, {"p2", "FOREIGN KEY"}, {"p3", "FOREIGN KEY"}}},
		{query: "SELECT (.+) FROM sys.check_constraints (.+)", args: []driver.Value{"dbo", "child"}, cols: ccCols, rows: [][]driver.Value{{"ck qté", "([qty]>(0))"}}},
		{query: "SELECT (.+) FROM sys.foreign_keys AS FK (.+)", args: []driver.Value{"dbo", "child"}, cols: fkCols,
			rows: [][]driver.Value{
				{"dbo", "parent", "p1", "id", "fk_cascade", "CASCADE", "CASCADE"},
				{"dbo", "parent", "p2", "id", "fk_plain", "NO_ACTION", "NO_ACTION"},
				{"dbo", "parent", "p3", "id", "fk_set_null", "SET_NULL", "SET_NULL"},
			}},
		{query: "SELECT (.+) FROM sys.computed_columns (.+)", args: []driver.Value{"dbo", "child"}, cols: compCols},
		{query: "SELECT (.+) FROM information_schema.COLUMNS (.+)", args: []driver.Value{"dbo", "child"}, cols: colCols,
			rows: [][]driver.Value{
				{"id", "int", "NO", nil, nil, 10, 0, 0, nil},
				{"p1", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"p2", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"p3", "int", "YES", nil, nil, 10, 0, 0, nil},
				{"qty", "int", "YES", nil, nil, 10, 0, 0, nil},
			}},
		{query: "SELECT (.+) FROM sys.indexes (.+)", args: []driver.Value{"child", "dbo"}, cols: ixCols},
		{query: "SELECT (.+) FROM sys.foreign_keys fk (.+)", args: []driver.Value{"dbo", "child"}, cols: disCols,
			rows: [][]driver.Value{{"CHECK", "ck_off"}, {"FK", "fk_off"}, {"FK", "fk_untrusted"}, {"INDEX", "ix_off"}}},
	}
	db := mkMockDB(t, ms)
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	mockAccessor := new(mocks.MockExpressionVerificationAccessor)
	mockAccessor.On("VerifyExpressions", context.Background(), mock.Anything).Return(internal.VerifyExpressionsOutput{})
	schemaToSpanner := common.SchemaToSpannerImpl{ExpressionVerificationAccessor: mockAccessor, DdlV: &expressions_api.MockDDLVerifier{}}
	err := (&common.ProcessSchemaImpl{}).ProcessSchema(conv, InfoSchemaImpl{"test", db}, 1, internal.AdditionalSchemaAttributes{}, &schemaToSpanner, &common.UtilsOrderImpl{}, &common.InfoSchemaImpl{})
	assert.Nil(t, err)

	parentId, err := internal.GetTableIdFromSpName(conv.SpSchema, "parent")
	assert.Nil(t, err)
	childId, err := internal.GetTableIdFromSpName(conv.SpSchema, "child")
	assert.Nil(t, err)

	// ON DELETE CASCADE is kept; everything else becomes NO ACTION.
	type action struct{ name, onDelete, onUpdate string }
	var got []action
	for _, fk := range conv.SpSchema[childId].ForeignKeys {
		got = append(got, action{fk.Name, fk.OnDelete, fk.OnUpdate})
	}
	assert.Equal(t, []action{
		{"fk_cascade", "CASCADE", "NO ACTION"},
		{"fk_plain", "NO ACTION", "NO ACTION"},
		{"fk_set_null", "NO ACTION", "NO ACTION"},
	}, got)
	assert.Equal(t, []string{"fk_off", "fk_untrusted"}, conv.SrcSchema[childId].DisabledForeignKeys)
	assert.Equal(t, []string{"ck_off"}, conv.SrcSchema[childId].DisabledCheckConstraints)
	assert.Equal(t, []string{"ix_off"}, conv.SrcSchema[childId].DisabledIndexes)
	assert.NotContains(t, conv.SchemaIssues[childId].TableLevelIssues, internal.ForeignKeyActionNotSupported)
	assert.Empty(t, conv.SchemaIssues[parentId].TableLevelIssues)

	// The CHECK keeps its source name in the source schema; Spanner gets a fixed one.
	assert.Equal(t, "ck qté", conv.SrcSchema[childId].CheckConstraints[0].Name)
	spCheckName := conv.SpSchema[childId].CheckConstraints[0].Name
	assert.NotEqual(t, "ck qté", spCheckName)

	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.SQLSERVER, "testdb", conv, nil, true, true)
	var descriptions []string
	for _, tr := range rep.TableReports {
		if tr.SrcTableName != "child" {
			continue
		}
		for _, issues := range tr.Issues {
			for _, i := range issues.IssueList {
				descriptions = append(descriptions, i.Description)
			}
		}
	}
	for _, want := range []string{
		"Table 'child': ON UPDATE action of Foreign Key 'fk_cascade' mapped from CASCADE to NO ACTION - Spanner supports only ON UPDATE NO ACTION",
		"Table 'child': ON DELETE action of Foreign Key 'fk_set_null' mapped from SET NULL to NO ACTION - Spanner supports only ON DELETE CASCADE/NO ACTION",
		"Table 'child': ON UPDATE action of Foreign Key 'fk_set_null' mapped from SET NULL to NO ACTION - Spanner supports only ON UPDATE NO ACTION",
		"Table 'child': Foreign Key 'fk_off' is disabled, not validated or unusable in the source database and has been skipped",
		"Table 'child': Foreign Key 'fk_untrusted' is disabled, not validated or unusable in the source database and has been skipped",
		"Table 'child': Check constraint 'ck_off' is disabled, not validated or unusable in the source database and has been skipped",
		"Table 'child': Index 'ix_off' is disabled, not validated or unusable in the source database and has been skipped",
		"Check Constraint 'ck qté' is mapped to '" + spCheckName + "' for table 'child'",
	} {
		found := false
		for _, d := range descriptions {
			if strings.Contains(d, want) {
				found = true
			}
		}
		assert.True(t, found, "missing report line: %s\ngot: %v", want, descriptions)
	}
	for _, d := range descriptions {
		assert.NotContains(t, d, "fk_plain")
	}
	assert.Contains(t, rep.NameChanges, reports.NameChange{NameChangeType: "CheckConstraint", SourceTable: "child", OldName: "ck qté", NewName: spCheckName})
}

// TestGetTemporalTables checks that a system-versioned table is read with its
// period and history table, its history table with the table it belongs to,
// and a table with a period but system versioning off with its period.
func TestGetTemporalTables(t *testing.T) {
	db := mkMockDB(t, []mockSpec{{
		query: `FROM sys.tables AS t\s+LEFT JOIN sys.periods`,
		cols:  []string{"schema", "name", "temporal_type", "period", "start", "end", "hist_schema", "hist_name", "ver_schema", "ver_name"},
		rows: [][]driver.Value{
			{"dbo", "contracts", int64(2), "SYSTEM_TIME", "valid_from", "valid_to", "dbo", "contracts_history", nil, nil},
			{"dbo", "contracts_history", int64(1), nil, nil, nil, nil, nil, "dbo", "contracts"},
			// A period with system versioning off is still maintained by SQL Server.
			{"dbo", "prices", int64(0), "SYSTEM_TIME", "row_start", "row_end", nil, nil, nil, nil},
		},
	}})
	isi := InfoSchemaImpl{Db: db}
	got, err := isi.GetTemporalTables()
	assert.Nil(t, err)
	assert.Equal(t, map[string]schema.TemporalTable{
		"dbo.contracts":         {Periods: []schema.TemporalPeriod{{Name: "SYSTEM_TIME", StartColumn: "valid_from", EndColumn: "valid_to"}}, HistoryTable: "dbo.contracts_history"},
		"dbo.contracts_history": {HistoryOf: "dbo.contracts"},
		"dbo.prices":            {Periods: []schema.TemporalPeriod{{Name: "SYSTEM_TIME", StartColumn: "row_start", EndColumn: "row_end"}}},
	}, got)
}

// TestGetMaskedColumns checks that masked columns are read with their masking
// function.
func TestGetMaskedColumns(t *testing.T) {
	db := mkMockDB(t, []mockSpec{{
		query: `FROM sys.masked_columns`,
		cols:  []string{"schema", "table", "name", "masking_function"},
		rows: [][]driver.Value{
			{"dbo", "accounts", "secret", "default()"},
			{"Purchasing", "Suppliers", "BankAccountCode", "partial(0, \"XXXX\", 0)"},
			{"dbo", "accounts", "pin", nil},
		},
	}})
	isi := InfoSchemaImpl{Db: db}
	got, err := isi.GetMaskedColumns()
	assert.Nil(t, err)
	assert.Equal(t, map[string]map[string]string{
		"dbo.accounts":         {"secret": "default()", "pin": "masked"},
		"Purchasing.Suppliers": {"BankAccountCode": "partial(0, \"XXXX\", 0)"},
	}, got)
}
