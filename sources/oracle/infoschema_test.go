// Copyright 2022 Google LLC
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

package oracle

import (
	"database/sql"
	"fmt"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"database/sql/driver"
	"regexp"
	"strings"
	"testing"

	"github.com/DATA-DOG/go-sqlmock"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

type mockSpec struct {
	query string
	args  []driver.Value
	cols  []string
	rows  [][]driver.Value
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
	assert.Equal(t, "test_table", isi.GetTableName("test_db", "test_table"))
}

func TestGetTables(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME FROM ALL_TABLES T
		WHERE OWNER = UPPER(:1)
		AND TEMPORARY = 'N'
		AND SECONDARY = 'N'
		AND NESTED = 'NO'
		AND DROPPED = 'NO'
		AND (IOT_TYPE IS NULL OR IOT_TYPE = 'IOT')
		AND TABLE_NAME NOT LIKE 'MLOG$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'RUPD$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'AQ$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'SYS_FBA\_%' ESCAPE '\'
		AND NOT EXISTS (
			SELECT 1 FROM ALL_MVIEWS MV
			WHERE MV.OWNER = T.OWNER AND MV.CONTAINER_NAME = T.TABLE_NAME
		)
		AND NOT EXISTS (
			SELECT 1 FROM ALL_EXTERNAL_TABLES ET
			WHERE ET.OWNER = T.OWNER AND ET.TABLE_NAME = T.TABLE_NAME
		)`),
			args: []driver.Value{"testdb"},
			cols: []string{"TABLE_NAME"},
			rows: [][]driver.Value{{"ITEMS"}, {"IOT_TBL"}},
		},
	}
	db := mkMockDB(t, ms)
	defer db.Close()

	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	tables, err := isi.GetTables()
	assert.Nil(t, err)
	assert.Equal(t, []common.SchemaAndName{
		{Schema: "testdb", Name: "ITEMS"},
		{Schema: "testdb", Name: "IOT_TBL"},
	}, tables)
}

func TestToType(t *testing.T) {
	ty := toType("VARCHAR2", sql.NullInt64{Int64: 255, Valid: true}, sql.NullInt64{}, sql.NullInt64{})
	assert.Equal(t, "VARCHAR2", ty.Name)

	ty = toType("NUMBER", sql.NullInt64{}, sql.NullInt64{Int64: 38, Valid: true}, sql.NullInt64{Int64: 2, Valid: true})
	assert.Equal(t, "NUMBER", ty.Name)
	assert.Equal(t, []int64{38, 2}, ty.Mods)

	null := sql.NullInt64{}
	val := func(v int64) sql.NullInt64 { return sql.NullInt64{Int64: v, Valid: true} }
	tests := []struct {
		name      string
		dataType  string
		length    sql.NullInt64
		precision sql.NullInt64
		scale     sql.NullInt64
		expected  schema.Type
	}{
		{"NUMBER(9)", "NUMBER", val(0), val(9), val(0), schema.Type{Name: "NUMBER", Mods: []int64{9}}},
		{"NUMBER(10,2)", "NUMBER", val(0), val(10), val(2), schema.Type{Name: "NUMBER", Mods: []int64{10, 2}}},
		{"NUMBER(5,-2)", "NUMBER", val(0), val(5), val(-2), schema.Type{Name: "NUMBER", Mods: []int64{5, -2}}},
		{"NUMBER", "NUMBER", val(0), null, null, schema.Type{Name: "NUMBER"}},
		{"INTEGER / NUMBER(*,0)", "NUMBER", val(0), null, val(0), schema.Type{Name: "INTEGER"}},
		{"NUMBER(*,2)", "NUMBER", val(0), null, val(2), schema.Type{Name: "NUMBER"}},
		{"FLOAT(126)", "FLOAT", val(0), val(126), null, schema.Type{Name: "FLOAT", Mods: []int64{126}}},
		{"BINARY_DOUBLE", "BINARY_DOUBLE", val(0), null, null, schema.Type{Name: "BINARY_DOUBLE"}},
		{"INTERVAL DAY(3) TO SECOND(2)", "INTERVAL DAY(3) TO SECOND(2)", val(0), val(3), val(2), schema.Type{Name: "INTERVAL DAY(3) TO SECOND(2)"}},
		{"INTERVAL YEAR(4) TO MONTH", "INTERVAL YEAR(4) TO MONTH", val(0), val(4), val(0), schema.Type{Name: "INTERVAL YEAR(4) TO MONTH"}},
		{"VARCHAR2(100 CHAR)", "VARCHAR2", val(100), null, null, schema.Type{Name: "VARCHAR2", Mods: []int64{100}}},
		{"RAW(16)", "RAW", val(16), null, null, schema.Type{Name: "RAW", Mods: []int64{16}}},
		{"UROWID(100)", "UROWID", val(100), null, null, schema.Type{Name: "UROWID", Mods: []int64{100}}},
		{"ROWID has no length mod", "ROWID", val(10), null, null, schema.Type{Name: "ROWID"}},
		{"BLOB has no length", "BLOB", val(4000), null, null, schema.Type{Name: "BLOB"}},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.expected, toType(tc.dataType, tc.length, tc.precision, tc.scale))
		})
	}
}

func TestGetSelectQueryNumbersAsText(t *testing.T) {
	colDefs := map[string]schema.Column{
		"c1": {Name: "N", Type: schema.Type{Name: "NUMBER", Mods: []int64{10, 2}}},
		"c2": {Name: "I", Type: schema.Type{Name: "INTEGER"}},
		"c3": {Name: "F", Type: schema.Type{Name: "FLOAT", Mods: []int64{126}}},
		"c4": {Name: "BD", Type: schema.Type{Name: "BINARY_DOUBLE"}},
	}
	q := getSelectQuery("DB", "SCH", "T", []string{"c1", "c2", "c3", "c4"}, colDefs)
	assert.Equal(t, `SELECT TO_CHAR("N") AS "N", TO_CHAR("I") AS "I", TO_CHAR("F") AS "F", "BD" FROM "SCH"."T"`, q)
}

func TestGetSelectQueryXMLType(t *testing.T) {
	colDefs := map[string]schema.Column{
		"c1": {Name: "ID", Type: schema.Type{Name: "NUMBER", Mods: []int64{10}}},
		"c2": {Name: "DOC_XML", Type: schema.Type{Name: "XMLTYPE"}},
	}
	q := getSelectQuery("DB", "SCH", "T", []string{"c1", "c2"}, colDefs)
	assert.Equal(t, `SELECT TO_CHAR("ID") AS "ID", XMLSERIALIZE(CONTENT "DOC_XML" AS CLOB NO INDENT) AS "DOC_XML" FROM "SCH"."T"`, q)
}

func TestGenerateSrcSchema(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME FROM ALL_TABLES T
		WHERE OWNER = UPPER(:1)
		AND TEMPORARY = 'N'
		AND SECONDARY = 'N'
		AND NESTED = 'NO'
		AND DROPPED = 'NO'
		AND (IOT_TYPE IS NULL OR IOT_TYPE = 'IOT')
		AND TABLE_NAME NOT LIKE 'MLOG$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'RUPD$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'AQ$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'SYS_FBA\_%' ESCAPE '\'
		AND NOT EXISTS (
			SELECT 1 FROM ALL_MVIEWS MV
			WHERE MV.OWNER = T.OWNER AND MV.CONTAINER_NAME = T.TABLE_NAME
		)
		AND NOT EXISTS (
			SELECT 1 FROM ALL_EXTERNAL_TABLES ET
			WHERE ET.OWNER = T.OWNER AND ET.TABLE_NAME = T.TABLE_NAME
		)`),
			args: []driver.Value{"testdb"},
			cols: []string{"TABLE_NAME"},
			rows: [][]driver.Value{{"TEST_TABLE"}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
			args:  []driver.Value{},
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
			args:  []driver.Value{},
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
			args: []driver.Value{"TESTDB", "TEST_TABLE"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
			rows: [][]driver.Value{
				{"TEST_TABLE", "ID", "NUMBER", "N", `"TESTDB"."ISEQ$$_123".nextval`, nil, 38, 0, "YES", "NO", nil},
				{"TEST_TABLE", "NAME", "VARCHAR2", "Y", "'ACTIVE' ", 50, nil, nil, "NO", "NO", nil},
			},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, IDENTITY_OPTIONS FROM ALL_TAB_IDENTITY_COLS WHERE OWNER = :1 AND TABLE_NAME IN (:2)`),
			args:  []driver.Value{"TESTDB", "TEST_TABLE"},
			cols:  []string{"TABLE_NAME", "COLUMN_NAME", "IDENTITY_OPTIONS"},
			rows:  [][]driver.Value{{"TEST_TABLE", "ID", "START WITH: 1, INCREMENT BY: 1, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 1, CYCLE_FLAG: N, CACHE_SIZE: 20"}},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			k.table_name,
			k.column_name,
			t.constraint_type,
			t.search_condition,
			t.constraint_name,
			c.nullable,
			t.status
		FROM all_constraints t
		INNER JOIN all_cons_columns k
		ON (k.constraint_name = t.constraint_name AND k.owner = t.owner AND k.table_name = t.table_name)
		LEFT JOIN all_tab_cols c
		ON (c.owner = k.owner AND c.table_name = k.table_name AND c.column_name = k.column_name)
		WHERE t.owner = :1 AND k.table_name IN (:2)
		ORDER BY k.table_name, k.position, t.constraint_name`),
			args: []driver.Value{"TESTDB", "TEST_TABLE"},
			cols: []string{"table_name", "column_name", "constraint_type", "search_condition", "constraint_name", "nullable", "status"},
			rows: [][]driver.Value{
				{"TEST_TABLE", "ID", "P", nil, "PK_TEST", "N", "ENABLED"},
				{"TEST_TABLE", "NAME", "C", "IS JSON", "SYS_C1", "Y", "ENABLED"},
			},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			A.table_name,
			B.table_name AS ref_table, 
			A.column_name AS col_name,
			B.column_name AS ref_col_name,
			A.constraint_name AS name,
			C.delete_rule,
			C.deferrable,
			C.status
		FROM all_cons_columns A 
		JOIN all_constraints C ON A.owner = C.owner AND A.constraint_name = C.constraint_name
		JOIN all_cons_columns B ON B.owner = C.owner AND B.constraint_name = C.r_constraint_name AND B.position = A.position
		WHERE A.owner = :1 AND A.table_name IN (:2)
		ORDER BY A.table_name, A.constraint_name, A.position`),
			args: []driver.Value{"TESTDB", "TEST_TABLE"},
			cols: []string{"table_name", "ref_table", "col_name", "ref_col_name", "name", "delete_rule", "deferrable", "status"},
			rows: [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			IC.table_name,
			IC.index_name,
			IC.column_name,
			IC.descend,
			I.uniqueness,
			IE.column_expression,
			I.index_type,
			CASE
				WHEN I.status = 'N/A'
					AND NOT EXISTS (SELECT 1 FROM all_ind_partitions IP WHERE IP.index_owner = I.owner AND IP.index_name = I.index_name AND IP.status = 'USABLE')
					AND NOT EXISTS (SELECT 1 FROM all_ind_subpartitions ISP WHERE ISP.index_owner = I.owner AND ISP.index_name = I.index_name AND ISP.status = 'USABLE')
				THEN 'UNUSABLE'
				ELSE I.status
			END AS status,
			I.funcidx_status
		FROM all_ind_columns IC 
		LEFT JOIN all_ind_expressions IE ON IC.index_name = IE.index_name AND IC.column_position = IE.column_position AND IC.index_owner = IE.index_owner
		LEFT JOIN all_indexes I ON IC.index_name = I.index_name AND I.owner = IC.index_owner
		WHERE IC.index_owner = :1 AND IC.table_owner = IC.index_owner AND IC.table_name IN (:2)
		AND NOT EXISTS (
			SELECT 1 FROM all_nested_tables NT
			WHERE NT.owner = IC.table_owner AND NT.parent_table_name = IC.table_name
			AND NT.parent_table_column = IC.column_name)
		AND NOT EXISTS (
			SELECT 1 FROM all_constraints C
			WHERE C.constraint_type = 'P' AND C.owner = IC.table_owner AND C.table_name = IC.table_name
			AND NVL(C.index_owner, C.owner) = IC.index_owner AND C.index_name = IC.index_name
			AND (SELECT COUNT(*) FROM all_ind_columns X WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name)
				= (SELECT COUNT(*) FROM all_cons_columns CC WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name)
			AND NOT EXISTS (
				SELECT 1 FROM all_ind_columns X
				WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name
				AND NOT EXISTS (
					SELECT 1 FROM all_cons_columns CC
					WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name
					AND CC.position = X.column_position AND CC.column_name = X.column_name)))
		ORDER BY IC.table_name, IC.index_name, IC.column_position`),
			args: []driver.Value{"TESTDB", "TEST_TABLE"},
			cols: []string{"table_name", "index_name", "column_name", "descend", "uniqueness", "column_expression", "index_type", "status", "funcidx_status"},
			rows: [][]driver.Value{
				{"TEST_TABLE", "IDX_NAME", "NAME", "ASC", "NONUNIQUE", nil, "NORMAL", "VALID", nil},
			},
		},
		{
			query: `FROM all_tab_cols c\s+INNER JOIN all_constraints k`,
			args:  []driver.Value{"TESTDB"},
			cols:  []string{"table_name", "column_name", "constraint_name", "search_condition"},
			rows:  [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, TRIGGER_NAME, REFERENCING_NAMES, TRIGGER_BODY
		FROM ALL_TRIGGERS
		WHERE TABLE_OWNER = UPPER(:1)
		AND STATUS = 'ENABLED'
		AND TRIGGER_TYPE IN ('BEFORE EACH ROW', 'COMPOUND')
		AND TRIGGERING_EVENT LIKE '%INSERT%'
		ORDER BY TABLE_NAME, TRIGGER_NAME`),
			args: []driver.Value{"testdb"},
			cols: []string{"TABLE_NAME", "TRIGGER_NAME", "REFERENCING_NAMES", "TRIGGER_BODY"},
			rows: [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT PT.TABLE_NAME, PKC.COLUMN_NAME
		FROM ALL_PART_TABLES PT
		JOIN ALL_PART_KEY_COLUMNS PKC
		  ON PKC.OWNER = PT.OWNER
		 AND PKC.NAME = PT.TABLE_NAME
		 AND PKC.OBJECT_TYPE = 'TABLE'
		WHERE PT.OWNER = UPPER(:1)
		  AND PT.PARTITIONING_TYPE = 'RANGE'
		ORDER BY PT.TABLE_NAME, PKC.COLUMN_POSITION`),
			args: []driver.Value{"testdb"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME"},
			rows: [][]driver.Value{},
		},
	}

	db := mkMockDB(t, ms)
	defer db.Close()

	conv := internal.MakeConv()
	conv.SetSchemaMode()
	isi := InfoSchemaImpl{"testdb", db, "migration-project-id", profiles.SourceProfile{}, profiles.TargetProfile{}}
	commonInfoSchema := common.InfoSchemaImpl{}

	_, err := commonInfoSchema.GenerateSrcSchema(conv, isi, 1)
	assert.Nil(t, err)

	
var table schema.Table
var ok bool
for _, t := range conv.SrcSchema {
	if t.Name == "TEST_TABLE" {
		table = t
		ok = true
	}
}

	if fmt.Printf("SrcSchema = %+v\n", conv.SrcSchema)
	assert.True(t, ok) {
				assert.Equal(t, "TEST_TABLE", table.Name)
		assert.Equal(t, 2, len(table.ColDefs))
		
		colIdMapped := table.ColNameIdMap["ID"]
		assert.Equal(t, "NUMBER", table.ColDefs[colIdMapped].Type.Name)
		assert.Equal(t, true, table.ColDefs[colIdMapped].NotNull)
		assert.Equal(t, false, table.ColDefs[colIdMapped].DefaultValue.IsPresent)
		assert.Equal(t, false, table.ColDefs[colIdMapped].Ignored.Default)
		
		colNameMapped := table.ColNameIdMap["NAME"]
		assert.Equal(t, "VARCHAR2", table.ColDefs[colNameMapped].Type.Name)
		assert.Equal(t, false, table.ColDefs[colNameMapped].NotNull)
		assert.Equal(t, true, table.ColDefs[colNameMapped].DefaultValue.IsPresent)
		assert.Equal(t, "'ACTIVE'", table.ColDefs[colNameMapped].DefaultValue.Value.Statement)

		// Check primary key constraint accurately
		assert.Equal(t, 1, len(table.PrimaryKeys))
		assert.Equal(t, colIdMapped, table.PrimaryKeys[0].ColId)
		
		// Check JSON check constraint structures organically mapped
		assert.Equal(t, 1, len(table.CheckConstraints))
		assert.Equal(t, "(IS JSON)", table.CheckConstraints[0].Expr)
	}
}

func TestToSpannerDefault(t *testing.T) {
	tests := []struct {
		name     string
		raw      string
		dataType string
		gsqlStmt string
		pgStmt   string
		ok       bool
	}{
		{"numeric zero", "0\n", "NUMBER", "0", "0", true},
		{"negative number", " -1 ", "NUMBER", "-1", "-1", true},
		{"decimal", "1.5", "NUMBER", "1.5", "1.5", true},
		{"paren number", "(5)", "NUMBER", "(5)", "(5)", true},
		{"bare NUMBER numeric literal", "42", "NUMBER", "42", "42", true},
		{"string literal", "'ACTIVE' ", "VARCHAR2", "'ACTIVE'", "'ACTIVE'", true},
		{"string with escaped quote", "'it''s'", "VARCHAR2", `'it\'s'`, "'it''s'", true},
		{"string with backslash", `'a\b'`, "VARCHAR2", `'a\\b'`, `'a\b'`, true},
		{"null keyword", "NULL\n", "VARCHAR2", "", "", true},
		{"null lowercase in parens", "(null)", "VARCHAR2", "", "", true},
		{"empty string literal (null in Oracle)", "''", "VARCHAR2", "", "", true},
		{"whitespace only", "   \n", "VARCHAR2", "", "", true},
		{"SYSDATE", "SYSDATE", "DATE", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"current_date", "current_date", "DATE", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"SYSTIMESTAMP", "SYSTIMESTAMP", "TIMESTAMP(6)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"SYSTIMESTAMP(3)", "SYSTIMESTAMP(3)", "TIMESTAMP(3)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"CURRENT_TIMESTAMP", "CURRENT_TIMESTAMP", "TIMESTAMP(6)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"CURRENT_TIMESTAMP(6)", "CURRENT_TIMESTAMP(6)", "TIMESTAMP(6)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"LOCALTIMESTAMP", "LOCALTIMESTAMP", "TIMESTAMP(6)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"LOCALTIMESTAMP(3)", "LOCALTIMESTAMP(3)", "TIMESTAMP(3)", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"paren SYSDATE", "(SYSDATE)", "DATE", "CURRENT_TIMESTAMP()", "CURRENT_TIMESTAMP", true},
		{"DATE literal on DATE column", "DATE '2020-01-01'", "DATE", "TIMESTAMP '2020-01-01 00:00:00'", "'2020-01-01 00:00:00'::timestamptz", true},
		{"TO_DATE function", "TO_DATE('2020-01-01', 'YYYY-MM-DD')", "DATE", "", "", false},
		{"sequence nextval quoted", `"SMT"."ORD_SEQ"."NEXTVAL"`, "NUMBER", "", "", false},
		{"sequence nextval unquoted", "ord_seq.nextval", "NUMBER", "", "", false},
		{"sequence nextval in parens", `(ord_seq.nextval)`, "NUMBER", "", "", false},
		{"unsupported function passed to verifier", "SYS_GUID()", "RAW", "SYS_GUID()", "SYS_GUID()", true},
		{"date arithmetic passed to verifier", "SYSDATE + 1", "DATE", "SYSDATE + 1", "SYSDATE + 1", true},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			stmt, ok := toSpannerDefault(tc.raw, tc.dataType, constants.DIALECT_GOOGLESQL)
			assert.Equal(t, tc.ok, ok)
			assert.Equal(t, tc.gsqlStmt, stmt)

			pgStmt, pgOk := toSpannerDefault(tc.raw, tc.dataType, constants.DIALECT_POSTGRESQL)
			assert.Equal(t, tc.ok, pgOk)
			assert.Equal(t, tc.pgStmt, pgStmt)
		})
	}
}

func TestGetColumnsBatchDefaults(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
			args: []driver.Value{"TESTDB", "DEFS"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
			rows: [][]driver.Value{
				{"DEFS", "ID", "NUMBER", "N", `"TESTDB"."ISEQ$$_1".nextval`, nil, 10, 0, "YES", "NO", nil},
				{"DEFS", "STATUS", "VARCHAR2", "N", "'ACTIVE' ", 20, nil, nil, "NO", "NO", nil},
				{"DEFS", "CREATED_AT", "TIMESTAMP(6)", "N", "SYSTIMESTAMP", nil, nil, 6, "NO", "NO", nil},
				{"DEFS", "SEQ_COL", "NUMBER", "N", `"TESTDB"."ORD_SEQ"."NEXTVAL"`, nil, 10, 0, "NO", "NO", nil},
				{"DEFS", "SEQ_BIG", "NUMBER", "N", `"TESTDB"."BIG_SEQ"."NEXTVAL"`, nil, nil, nil, "NO", "NO", nil},
				{"DEFS", "NULL_DEF", "VARCHAR2", "Y", "NULL", 20, nil, nil, "NO", "NO", nil},
				{"DEFS", "VIRT_COL", "NUMBER", "Y", `"PRICE"*"QTY"`, nil, nil, nil, "NO", "YES", nil},
			},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, IDENTITY_OPTIONS FROM ALL_TAB_IDENTITY_COLS WHERE OWNER = :1 AND TABLE_NAME IN (:2)`),
			args:  []driver.Value{"TESTDB", "DEFS"},
			cols:  []string{"TABLE_NAME", "COLUMN_NAME", "IDENTITY_OPTIONS"},
			rows:  [][]driver.Value{{"DEFS", "ID", "START WITH: 1000, INCREMENT BY: -10, MAX_VALUE: 9999999999999999999999999999, MIN_VALUE: 1, CYCLE_FLAG: N, CACHE_SIZE: 20"}},
		},
	}
	db := mkMockDB(t, ms)
	defer db.Close()

	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	cols, err := isi.GetColumnsBatch(conv, []common.SchemaAndName{{Schema: "TESTDB", Name: "DEFS"}})
	assert.Nil(t, err)

	byName := map[string]schema.Column{}
	for _, c := range cols["DEFS"].ColDefs {
		byName[c.Name] = c
	}

	assert.False(t, byName["ID"].DefaultValue.IsPresent)
	assert.False(t, byName["ID"].Ignored.Default)
	assert.Equal(t, "1000", byName["ID"].IdentitySeed)
	assert.Equal(t, "-10", byName["ID"].IdentityIncrement)
	assert.Equal(t, "", byName["STATUS"].IdentitySeed)
	assert.Equal(t, int64(0), conv.Unexpecteds())

	assert.True(t, byName["STATUS"].DefaultValue.IsPresent)
	assert.Equal(t, "'ACTIVE'", byName["STATUS"].DefaultValue.Value.Statement)

	assert.True(t, byName["CREATED_AT"].DefaultValue.IsPresent)
	assert.Equal(t, "CURRENT_TIMESTAMP()", byName["CREATED_AT"].DefaultValue.Value.Statement)

	// INT64-fitting sequence default migrates to a Spanner BIT_REVERSED_POSITIVE sequence.
	assert.False(t, byName["SEQ_COL"].DefaultValue.IsPresent)
	assert.False(t, byName["SEQ_COL"].Ignored.Default)
	assert.Equal(t, ddl.AutoGenCol{Name: "ORD_SEQ", GenerationType: constants.SEQUENCE}, byName["SEQ_COL"].AutoGen)
	assert.Equal(t, "", byName["SEQ_COL"].UnmigratedSequence)
	assert.Len(t, conv.SrcSequences, 1)

	// Unqualified NUMBER (maps to NUMERIC, not INT64) cannot attach a Spanner sequence.
	assert.False(t, byName["SEQ_BIG"].DefaultValue.IsPresent)
	assert.True(t, byName["SEQ_BIG"].Ignored.Default)
	assert.Equal(t, ddl.AutoGenCol{}, byName["SEQ_BIG"].AutoGen)
	assert.Equal(t, "BIG_SEQ", byName["SEQ_BIG"].UnmigratedSequence)

	assert.False(t, byName["NULL_DEF"].DefaultValue.IsPresent)
	assert.False(t, byName["NULL_DEF"].Ignored.Default)

	assert.False(t, byName["VIRT_COL"].DefaultValue.IsPresent)
	assert.False(t, byName["VIRT_COL"].Ignored.Default)
	assert.True(t, byName["VIRT_COL"].GeneratedColumn.IsPresent)
	assert.Equal(t, ddl.GeneratedColVirtual, byName["VIRT_COL"].GeneratedColumn.Type)
	assert.Equal(t, "PRICE*QTY", byName["VIRT_COL"].GeneratedColumn.Value.Statement)
}

// TestGetColumnsBatchCollation checks that a column declared with a collation
// that does not compare by bytes (e.g. COLLATE BINARY_CI) keeps its collation in
// the source schema, so that it can be reported, while BINARY and the default
// USING_NLS_COMP are not kept.
func TestGetColumnsBatchCollation(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
			args: []driver.Value{"TESTDB", "ITEMS"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
			rows: [][]driver.Value{
				{"ITEMS", "ID", "NUMBER", "N", nil, nil, 9, 0, "NO", "NO", nil},
				{"ITEMS", "CODE", "CHAR", "Y", nil, 10, nil, nil, "NO", "NO", "BINARY_CI"},
				{"ITEMS", "TITLE", "VARCHAR2", "Y", nil, 30, nil, nil, "NO", "NO", "BINARY_CI"},
				{"ITEMS", "NOTE", "VARCHAR2", "Y", nil, 30, nil, nil, "NO", "NO", "USING_NLS_COMP"},
				{"ITEMS", "TAG", "VARCHAR2", "Y", nil, 30, nil, nil, "NO", "NO", "BINARY"},
			},
		},
	}
	db := mkMockDB(t, ms)
	defer db.Close()

	conv := internal.MakeConv()
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	cols, err := isi.GetColumnsBatch(conv, []common.SchemaAndName{{Schema: "TESTDB", Name: "ITEMS"}})
	assert.Nil(t, err)

	byName := map[string]schema.Column{}
	for _, c := range cols["ITEMS"].ColDefs {
		byName[c.Name] = c
	}
	assert.Equal(t, "", byName["ID"].Collation)
	assert.Equal(t, "BINARY_CI", byName["CODE"].Collation)
	assert.Equal(t, "BINARY_CI", byName["TITLE"].Collation)
	assert.Equal(t, "", byName["NOTE"].Collation)
	assert.Equal(t, "", byName["TAG"].Collation)
}

// TestGetColumnsBatchNoCollationColumn checks that ALL_TAB_COLS.COLLATION is
// not queried on Oracle releases before 12.2, which do not have it.
func TestGetColumnsBatchNoCollationColumn(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, NULL AS COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
			args: []driver.Value{"TESTDB", "ITEMS"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
			rows: [][]driver.Value{
				{"ITEMS", "CODE", "CHAR", "Y", nil, 10, nil, nil, "NO", "NO", nil},
			},
		},
	}
	db := mkMockDB(t, ms)
	defer db.Close()

	conv := internal.MakeConv()
	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	cols, err := isi.GetColumnsBatch(conv, []common.SchemaAndName{{Schema: "TESTDB", Name: "ITEMS"}})
	assert.Nil(t, err)
	if assert.Equal(t, 1, len(cols["ITEMS"].ColDefs)) {
		for _, c := range cols["ITEMS"].ColDefs {
			assert.Equal(t, "", c.Collation)
		}
	}
}

func TestToSpannerGeneratedExpr(t *testing.T) {
	colDefs := map[string]schema.Column{
		"c1": {Id: "c1", Name: "PRICE"},
		"c2": {Id: "c2", Name: "QTY"},
		"c3": {Id: "c3", Name: "FIRST_NAME"},
		"c4": {Id: "c4", Name: "LAST_NAME"},
		"c5": {Id: "c5", Name: "BAD$COL"},
	}
	tests := []struct {
		name     string
		raw      string
		gsqlStmt string
		pgStmt   string
	}{
		{"arithmetic", `"PRICE"*"QTY"`, "PRICE*QTY", `"PRICE"*"QTY"`},
		{"outer parens stripped", `("PRICE" + "QTY")`, "PRICE + QTY", `"PRICE" + "QTY"`},
		{"string concat", `"FIRST_NAME"||' '||"LAST_NAME"`, "FIRST_NAME||' '||LAST_NAME", `"FIRST_NAME"||' '||"LAST_NAME"`},
		{"function call", `UPPER("FIRST_NAME")`, "UPPER(FIRST_NAME)", `UPPER("FIRST_NAME")`},
		{"quotes and escapes inside string literal", `"FIRST_NAME"||' "quoted" it''s a\b'`, `FIRST_NAME||' "quoted" it\'s a\\b'`, `"FIRST_NAME"||' "quoted" it''s a\b'`},
		{"renamed column via FixName", `"BAD$COL"+1`, "BAD_COL+1", `"BAD_COL"+1`},
		{"empty expression", "   ", "", ""},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			assert.Equal(t, tc.gsqlStmt, toSpannerGeneratedExpr(tc.raw, colDefs, constants.DIALECT_GOOGLESQL))
			assert.Equal(t, tc.pgStmt, toSpannerGeneratedExpr(tc.raw, colDefs, constants.DIALECT_POSTGRESQL))
		})
	}
}

func TestGetConstraintsBatchNotNullChecks(t *testing.T) {
	// Oracle stores each NOT NULL column as a check constraint `"COL" IS NOT NULL`. Only those
	// are skipped; user-written checks mentioning IS NOT NULL are kept.
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT 
			k.table_name,
			k.column_name,
			t.constraint_type,
			t.search_condition,
			t.constraint_name,
			c.nullable,
			t.status
		FROM all_constraints t
		INNER JOIN all_cons_columns k
		ON (k.constraint_name = t.constraint_name AND k.owner = t.owner AND k.table_name = t.table_name)
		LEFT JOIN all_tab_cols c
		ON (c.owner = k.owner AND c.table_name = k.table_name AND c.column_name = k.column_name)
		WHERE t.owner = :1 AND k.table_name IN (:2)
		ORDER BY k.table_name, k.position, t.constraint_name`),
			args: []driver.Value{"TESTDB", "CONTACTS"},
			cols: []string{"table_name", "column_name", "constraint_type", "search_condition", "constraint_name", "nullable", "status"},
			rows: [][]driver.Value{
				{"CONTACTS", "ID", "P", nil, "CONTACTS_PK", "N", "ENABLED"},
				// System NOT NULL constraint of a NOT NULL column: skipped.
				{"CONTACTS", "ID", "C", `"ID" IS NOT NULL`, "SYS_C001", "N", "ENABLED"},
				// Named NOT NULL constraint (CONSTRAINT NN_EMAIL NOT NULL): skipped.
				{"CONTACTS", "EMAIL", "C", `"EMAIL" IS NOT NULL`, "NN_EMAIL", "N", "ENABLED"},
				// Multi-column checks: one row per column, kept once.
				{"CONTACTS", "EMAIL", "C", "email IS NOT NULL OR phone IS NOT NULL", "CK_CONTACT", "N", "ENABLED"},
				{"CONTACTS", "PHONE", "C", "email IS NOT NULL OR phone IS NOT NULL", "CK_CONTACT", "Y", "ENABLED"},
				{"CONTACTS", "STATUS", "C", "status <> 'X' AND end_date IS NOT NULL", "CK_STATUS", "Y", "ENABLED"},
				{"CONTACTS", "END_DATE", "C", "status <> 'X' AND end_date IS NOT NULL", "CK_STATUS", "Y", "ENABLED"},
				// User-written single-column checks on nullable columns: kept.
				{"CONTACTS", "NICK", "C", "nick IS NOT NULL", "CK_NICK", "Y", "ENABLED"},
				{"CONTACTS", "CODE", "C", `"CODE" IS NOT NULL`, "CK_CODE", "Y", "ENABLED"},
				// Unrelated check on a NOT NULL column: kept.
				{"CONTACTS", "AGE", "C", "age > 0", "CK_AGE", "N", "ENABLED"},
			},
		},
	}
	db := mkMockDB(t, ms)
	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	result, err := isi.GetConstraintsBatch(internal.MakeConv(), []common.SchemaAndName{{Schema: "TESTDB", Name: "CONTACTS"}})
	assert.Nil(t, err)

	checks := map[string]string{}
	for _, ck := range result["CONTACTS"].CheckConstraints {
		checks[ck.Name] = ck.Expr
	}
	assert.Equal(t, map[string]string{
		"CK_CONTACT": "(email IS NOT NULL OR phone IS NOT NULL)",
		"CK_STATUS":  "(status <> 'X' AND end_date IS NOT NULL)",
		"CK_NICK":    "(nick IS NOT NULL)",
		"CK_CODE":    "(CODE IS NOT NULL)",
		"CK_AGE":     "(age > 0)",
	}, checks)
	assert.Equal(t, []string{"ID"}, result["CONTACTS"].PrimaryKeys)
}

func TestIsNotNullConstraint(t *testing.T) {
	tests := []struct {
		condition, col, nullable string
		want                     bool
	}{
		{`"EMAIL" IS NOT NULL`, "EMAIL", "N", true},
		{` "EMAIL" IS NOT NULL `, "EMAIL", "N", true},
		{`"Mixed Case" IS NOT NULL`, "Mixed Case", "N", true},
		{`"EMAIL" IS NOT NULL`, "EMAIL", "Y", false},
		{`"EMAIL" IS NOT NULL`, "EMAIL", "", false},
		{`"PHONE" IS NOT NULL`, "EMAIL", "N", false},
		{`email IS NOT NULL`, "EMAIL", "N", false},
		{`"EMAIL" IS NOT NULL OR "PHONE" IS NOT NULL`, "EMAIL", "N", false},
		{`"EMAIL" IS NULL`, "EMAIL", "N", false},
	}
	for _, tc := range tests {
		assert.Equal(t, tc.want, isNotNullConstraint(tc.condition, tc.col, tc.nullable), "condition %q col %q nullable %q", tc.condition, tc.col, tc.nullable)
	}
}

func TestGetForeignKeysBatchComposite(t *testing.T) {
	// Rows as returned by Oracle once the referencing and referenced columns are paired
	// by position: one row per column pair of each foreign key.
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT 
			A.table_name,
			B.table_name AS ref_table, 
			A.column_name AS col_name,
			B.column_name AS ref_col_name,
			A.constraint_name AS name,
			C.delete_rule,
			C.deferrable,
			C.status
		FROM all_cons_columns A 
		JOIN all_constraints C ON A.owner = C.owner AND A.constraint_name = C.constraint_name
		JOIN all_cons_columns B ON B.owner = C.owner AND B.constraint_name = C.r_constraint_name AND B.position = A.position
		WHERE A.owner = :1 AND A.table_name IN (:2)
		ORDER BY A.table_name, A.constraint_name, A.position`),
			args: []driver.Value{"TESTDB", "CHILD"},
			cols: []string{"table_name", "ref_table", "col_name", "ref_col_name", "name", "delete_rule", "deferrable", "status"},
			rows: [][]driver.Value{
				{"CHILD", "PARENT", "REGION_ID", "REGION_ID", "CHILD_FK", "CASCADE", "NOT DEFERRABLE", "ENABLED"},
				{"CHILD", "PARENT", "ITEM_ID", "ITEM_ID", "CHILD_FK", "CASCADE", "NOT DEFERRABLE", "ENABLED"},
				{"CHILD", "OTHER", "OTHER_ID", "ID", "CHILD_OTHER_FK", "SET NULL", "DEFERRABLE", "ENABLED"},
				{"CHILD", "DEFAULT_REF", "DEF_ID", "ID", "CHILD_NULL_RULE_FK", nil, "NOT DEFERRABLE", "ENABLED"},
				{"CHILD", "DISABLED_REF", "DIS_A", "A", "CHILD_DISABLED_FK", "NO ACTION", "NOT DEFERRABLE", "DISABLED"},
				{"CHILD", "DISABLED_REF", "DIS_B", "B", "CHILD_DISABLED_FK", "NO ACTION", "NOT DEFERRABLE", "DISABLED"},
			},
		},
	}
	db := mkMockDB(t, ms)
	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	result, err := isi.GetForeignKeysBatch(internal.MakeConv(), []common.SchemaAndName{{Schema: "TESTDB", Name: "CHILD"}})
	assert.Nil(t, err)

	fks := map[string]schema.ForeignKey{}
	for _, fk := range result["CHILD"].ForeignKeys {
		fks[fk.Name] = fk
	}
	assert.Equal(t, 3, len(fks))
	assert.Equal(t, []string{"REGION_ID", "ITEM_ID"}, fks["CHILD_FK"].ColumnNames)
	assert.Equal(t, []string{"REGION_ID", "ITEM_ID"}, fks["CHILD_FK"].ReferColumnNames)
	assert.Equal(t, "PARENT", fks["CHILD_FK"].ReferTableName)
	assert.Equal(t, constants.FK_CASCADE, fks["CHILD_FK"].OnDelete)
	assert.Equal(t, constants.FK_NO_ACTION, fks["CHILD_FK"].OnUpdate)
	assert.False(t, fks["CHILD_FK"].IsDeferrable)

	assert.Equal(t, []string{"OTHER_ID"}, fks["CHILD_OTHER_FK"].ColumnNames)
	assert.Equal(t, []string{"ID"}, fks["CHILD_OTHER_FK"].ReferColumnNames)
	assert.Equal(t, constants.FK_SET_NULL, fks["CHILD_OTHER_FK"].OnDelete)
	assert.Equal(t, constants.FK_NO_ACTION, fks["CHILD_OTHER_FK"].OnUpdate)
	assert.True(t, fks["CHILD_OTHER_FK"].IsDeferrable)

	assert.Equal(t, constants.FK_NO_ACTION, fks["CHILD_NULL_RULE_FK"].OnDelete)
	assert.Equal(t, []string{"CHILD_DISABLED_FK"}, result["CHILD"].DisabledForeignKeys)
}

func TestGetIndexesBatchExpressions(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT 
			IC.table_name,
			IC.index_name,
			IC.column_name,
			IC.descend,
			I.uniqueness,
			IE.column_expression,
			I.index_type,
			CASE
				WHEN I.status = 'N/A'
					AND NOT EXISTS (SELECT 1 FROM all_ind_partitions IP WHERE IP.index_owner = I.owner AND IP.index_name = I.index_name AND IP.status = 'USABLE')
					AND NOT EXISTS (SELECT 1 FROM all_ind_subpartitions ISP WHERE ISP.index_owner = I.owner AND ISP.index_name = I.index_name AND ISP.status = 'USABLE')
				THEN 'UNUSABLE'
				ELSE I.status
			END AS status,
			I.funcidx_status
		FROM all_ind_columns IC 
		LEFT JOIN all_ind_expressions IE ON IC.index_name = IE.index_name AND IC.column_position = IE.column_position AND IC.index_owner = IE.index_owner
		LEFT JOIN all_indexes I ON IC.index_name = I.index_name AND I.owner = IC.index_owner
		WHERE IC.index_owner = :1 AND IC.table_owner = IC.index_owner AND IC.table_name IN (:2)
		AND NOT EXISTS (
			SELECT 1 FROM all_nested_tables NT
			WHERE NT.owner = IC.table_owner AND NT.parent_table_name = IC.table_name
			AND NT.parent_table_column = IC.column_name)
		AND NOT EXISTS (
			SELECT 1 FROM all_constraints C
			WHERE C.constraint_type = 'P' AND C.owner = IC.table_owner AND C.table_name = IC.table_name
			AND NVL(C.index_owner, C.owner) = IC.index_owner AND C.index_name = IC.index_name
			AND (SELECT COUNT(*) FROM all_ind_columns X WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name)
				= (SELECT COUNT(*) FROM all_cons_columns CC WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name)
			AND NOT EXISTS (
				SELECT 1 FROM all_ind_columns X
				WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name
				AND NOT EXISTS (
					SELECT 1 FROM all_cons_columns CC
					WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name
					AND CC.position = X.column_position AND CC.column_name = X.column_name)))
		ORDER BY IC.table_name, IC.index_name, IC.column_position`),
			args: []driver.Value{"TESTDB", "VCOLS"},
			cols: []string{"table_name", "index_name", "column_name", "descend", "uniqueness", "column_expression", "index_type", "status", "funcidx_status"},
			rows: [][]driver.Value{
				{"VCOLS", "IDX_NORM", "QTY", "ASC", "NONUNIQUE", nil, "NORMAL", "VALID", nil},
				{"VCOLS", "IDX_DESC", "SYS_NC00012$", "DESC", "NONUNIQUE", `"FIRST_NAME"`, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_DESC", "QTY", "ASC", "NONUNIQUE", nil, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_VCOL", "TOTAL", "ASC", "NONUNIQUE", `"PRICE"*"QTY"`, "FUNCTION-BASED NORMAL", "N/A", "ENABLED"},
				{"VCOLS", "IDX_FUNC", "SYS_NC00014$", "ASC", "NONUNIQUE", `LOWER("LAST_NAME")`, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_ARITH", "SYS_NC00013$", "ASC", "NONUNIQUE", `"PRICE"+"QTY"`, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_MIXED", "QTY", "ASC", "NONUNIQUE", nil, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_MIXED", "SYS_NC00015$", "ASC", "NONUNIQUE", `"PRICE"+"QTY"`, "FUNCTION-BASED NORMAL", "VALID", "ENABLED"},
				{"VCOLS", "IDX_UNUSABLE", "FIRST_NAME", "ASC", "NONUNIQUE", nil, "NORMAL", "UNUSABLE", nil},
				{"VCOLS", "IDX_UNUSABLE", "LAST_NAME", "ASC", "NONUNIQUE", nil, "NORMAL", "UNUSABLE", nil},
				{"VCOLS", "IDX_DESC_DISABLED", "SYS_NC00016$", "DESC", "NONUNIQUE", `"LAST_NAME"`, "FUNCTION-BASED NORMAL", "VALID", "DISABLED"},
				// Partitioned index with no USABLE partition: the query reports its 'N/A' status as UNUSABLE.
				{"VCOLS", "IDX_PART_UNUSABLE", "QTY", "ASC", "NONUNIQUE", nil, "NORMAL", "UNUSABLE", nil},
				// Partitioned index with at least one USABLE partition keeps its 'N/A' status and is migrated.
				{"VCOLS", "IDX_PART_USABLE", "PRICE", "ASC", "NONUNIQUE", nil, "NORMAL", "N/A", nil},
				// Specialized index types (e.g. Oracle Text CONTEXT, Spatial, XMLIndex) have no Spanner equivalent and are skipped.
				{"VCOLS", "IDX_TEXT_DOMAIN", "FIRST_NAME", "ASC", "NONUNIQUE", nil, "DOMAIN", "VALID", nil},
				{"VCOLS", "IDX_TEXT_DOMAIN", "LAST_NAME", "ASC", "NONUNIQUE", nil, "DOMAIN", "VALID", nil},
				{"VCOLS", "IDX_FUNC_DOMAIN", "FIRST_NAME", "ASC", "NONUNIQUE", nil, "FUNCTION-BASED DOMAIN", "VALID", nil},
				{"VCOLS", "IDX_DOMAIN_UNUSABLE", "FIRST_NAME", "ASC", "NONUNIQUE", nil, "DOMAIN", "UNUSABLE", nil},
				{"VCOLS", "IDX_VECTOR", "FIRST_NAME", "ASC", "NONUNIQUE", nil, "VECTOR", "VALID", nil},
				// Bitmap and reverse-key indexes preserve lookup semantics and are still migrated.
				{"VCOLS", "IDX_BITMAP", "LAST_NAME", "ASC", "NONUNIQUE", nil, "BITMAP", "VALID", nil},
			},
		},
	}
	db := mkMockDB(t, ms)
	defer db.Close()

	isi := InfoSchemaImpl{DbName: "testdb", Db: db}
	colDefs := map[string]common.TableColumns{
		"VCOLS": {
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "FIRST_NAME"},
				"c2": {Id: "c2", Name: "LAST_NAME"},
				"c3": {Id: "c3", Name: "PRICE"},
				"c4": {Id: "c4", Name: "QTY"},
				"c5": {Id: "c5", Name: "TOTAL"},
				"c6": {Id: "c6", Name: "SYS_NC00012$"},
				"c7": {Id: "c7", Name: "SYS_NC00013$"},
			},
		},
	}
	conv := internal.MakeConv()
	result, err := isi.GetIndexesBatch(conv, []common.SchemaAndName{{Schema: "TESTDB", Name: "VCOLS"}}, colDefs)
	assert.Nil(t, err)

	byName := map[string]schema.Index{}
	for _, idx := range result["VCOLS"].Indexes {
		byName[idx.Name] = idx
	}
	assert.Equal(t, 5, len(byName))
	assert.Equal(t, []schema.Key{{ColId: "c4", Desc: false}}, byName["IDX_NORM"].Keys)
	assert.Equal(t, []schema.Key{{ColId: "c1", Desc: true}, {ColId: "c4", Desc: false}}, byName["IDX_DESC"].Keys)
	assert.Equal(t, []schema.Key{{ColId: "c5", Desc: false}}, byName["IDX_VCOL"].Keys)
	assert.Equal(t, []schema.Key{{ColId: "c3", Desc: false}}, byName["IDX_PART_USABLE"].Keys)
	assert.Equal(t, []schema.Key{{ColId: "c2", Desc: false}}, byName["IDX_BITMAP"].Keys)
	assert.Equal(t, []string{"IDX_UNUSABLE", "IDX_DESC_DISABLED", "IDX_PART_UNUSABLE"}, result["VCOLS"].DisabledIndexes)
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping function-based index IDX_FUNC on table VCOLS"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping function-based index IDX_ARITH on table VCOLS"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping function-based index IDX_MIXED on table VCOLS"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping index IDX_TEXT_DOMAIN on table VCOLS: index type DOMAIN has no Spanner equivalent"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping index IDX_FUNC_DOMAIN on table VCOLS: index type FUNCTION-BASED DOMAIN has no Spanner equivalent"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping index IDX_DOMAIN_UNUSABLE on table VCOLS: index type DOMAIN has no Spanner equivalent"])
	assert.Equal(t, int64(1), conv.Stats.Unexpected["Skipping index IDX_VECTOR on table VCOLS: index type VECTOR has no Spanner equivalent"])
}

func TestGetConstraintsBatchCheckExpressions(t *testing.T) {
	query := regexp.QuoteMeta(`SELECT 
			k.table_name,
			k.column_name,
			t.constraint_type,
			t.search_condition,
			t.constraint_name,
			c.nullable,
			t.status
		FROM all_constraints t
		INNER JOIN all_cons_columns k
		ON (k.constraint_name = t.constraint_name AND k.owner = t.owner AND k.table_name = t.table_name)
		LEFT JOIN all_tab_cols c
		ON (c.owner = k.owner AND c.table_name = k.table_name AND c.column_name = k.column_name)
		WHERE t.owner = :1 AND k.table_name IN (:2)
		ORDER BY k.table_name, k.position, t.constraint_name`)
	rows := [][]driver.Value{
		{"ORDERS", "QTY", "C", `"QTY" > 0`, "CK_QTY", "Y", "ENABLED"},
		{"ORDERS", "STATUS", "C", `"STATUS" IN ('A', 'B') AND "NOTE" <> 'it''s'`, "CK_STATUS", "Y", "ENABLED"},
		{"ORDERS", "START_DT", "C", `"END_DT" > "START_DT"`, "CK_DATES_DISABLED", "Y", "DISABLED"},
		{"ORDERS", "END_DT", "C", `"END_DT" > "START_DT"`, "CK_DATES_DISABLED", "Y", "DISABLED"},
		{"ORDERS", "DOC", "C", `"DOC" IS JSON`, "CK_DOC_JSON_DISABLED", "Y", "DISABLED"},
	}

	for _, tc := range []struct {
		dialect      string
		expectedQty  string
		expectedStat string
	}{
		{
			dialect:      constants.DIALECT_GOOGLESQL,
			expectedQty:  "(QTY > 0)",
			expectedStat: `(STATUS IN ('A', 'B') AND NOTE <> 'it\'s')`,
		},
		{
			dialect:      constants.DIALECT_POSTGRESQL,
			expectedQty:  `("QTY" > 0)`,
			expectedStat: `("STATUS" IN ('A', 'B') AND "NOTE" <> 'it''s')`,
		},
	} {
		t.Run(tc.dialect, func(t *testing.T) {
			db := mkMockDB(t, []mockSpec{{
				query: query,
				args:  []driver.Value{"TESTDB", "ORDERS"},
				cols:  []string{"table_name", "column_name", "constraint_type", "search_condition", "constraint_name", "nullable", "status"},
				rows:  rows,
			}})
			defer db.Close()

			conv := internal.MakeConv()
			conv.SpDialect = tc.dialect
			isi := InfoSchemaImpl{DbName: "testdb", Db: db}
			res, err := isi.GetConstraintsBatch(conv, []common.SchemaAndName{{Schema: "TESTDB", Name: "ORDERS"}})
			assert.Nil(t, err)

			byName := map[string]schema.CheckConstraint{}
			for _, ck := range res["ORDERS"].CheckConstraints {
				byName[ck.Name] = ck
			}
			assert.Equal(t, 2, len(byName))
			assert.Equal(t, tc.expectedQty, byName["CK_QTY"].Expr)
			assert.Equal(t, tc.expectedStat, byName["CK_STATUS"].Expr)
			assert.Equal(t, []string{"CK_DATES_DISABLED", "CK_DOC_JSON_DISABLED"}, res["ORDERS"].DisabledCheckConstraints)
			// A disabled IS JSON check must not mark the column as JSON.
			assert.NotContains(t, res["ORDERS"].ColumnConstraints["DOC"], "J")
		})
	}
}

func TestGenerateSrcSchemaISJSONPreservesColumnType(t *testing.T) {
	ms := []mockSpec{
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME FROM ALL_TABLES T
		WHERE OWNER = UPPER(:1)
		AND TEMPORARY = 'N'
		AND SECONDARY = 'N'
		AND NESTED = 'NO'
		AND DROPPED = 'NO'
		AND (IOT_TYPE IS NULL OR IOT_TYPE = 'IOT')
		AND TABLE_NAME NOT LIKE 'MLOG$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'RUPD$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'AQ$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'SYS_FBA\_%' ESCAPE '\'
		AND NOT EXISTS (
			SELECT 1 FROM ALL_MVIEWS MV
			WHERE MV.OWNER = T.OWNER AND MV.CONTAINER_NAME = T.TABLE_NAME
		)
		AND NOT EXISTS (
			SELECT 1 FROM ALL_EXTERNAL_TABLES ET
			WHERE ET.OWNER = T.OWNER AND ET.TABLE_NAME = T.TABLE_NAME
		)`),
			args: []driver.Value{"APP_SCHEMA"},
			cols: []string{"TABLE_NAME"},
			rows: [][]driver.Value{{"JSON_DOCS"}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
			args:  []driver.Value{},
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{1}},
		},
		{
			query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
			args:  []driver.Value{},
			cols:  []string{"COUNT"},
			rows:  [][]driver.Value{{0}},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, NULL AS COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
			args: []driver.Value{"APP_SCHEMA", "JSON_DOCS"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
			rows: [][]driver.Value{
				{"JSON_DOCS", "ID", "NUMBER", "N", nil, nil, 18, 0, "NO", "NO", nil},
				{"JSON_DOCS", "PAYLOAD", "CLOB", "Y", nil, nil, nil, nil, "NO", "NO", nil},
				{"JSON_DOCS", "META", "VARCHAR2", "Y", nil, 4000, nil, nil, "NO", "NO", nil},
				{"JSON_DOCS", "DISABLED_JSON", "CLOB", "Y", nil, nil, nil, nil, "NO", "NO", nil},
				{"JSON_DOCS", "QTY", "NUMBER", "Y", nil, nil, 10, 0, "NO", "NO", nil},
			},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			k.table_name,
			k.column_name,
			t.constraint_type,
			t.search_condition,
			t.constraint_name,
			c.nullable,
			t.status
		FROM all_constraints t
		INNER JOIN all_cons_columns k
		ON (k.constraint_name = t.constraint_name AND k.owner = t.owner AND k.table_name = t.table_name)
		LEFT JOIN all_tab_cols c
		ON (c.owner = k.owner AND c.table_name = k.table_name AND c.column_name = k.column_name)
		WHERE t.owner = :1 AND k.table_name IN (:2)
		ORDER BY k.table_name, k.position, t.constraint_name`),
			args: []driver.Value{"APP_SCHEMA", "JSON_DOCS"},
			cols: []string{"table_name", "column_name", "constraint_type", "search_condition", "constraint_name", "nullable", "status"},
			rows: [][]driver.Value{
				{"JSON_DOCS", "ID", "P", nil, "PK_JSON_DOCS", "N", "ENABLED"},
				{"JSON_DOCS", "PAYLOAD", "C", "payload is json", "CK_PAYLOAD_JSON", "Y", "ENABLED"},
				{"JSON_DOCS", "META", "C", `"META" IS JSON (STRICT)`, "CK_META_JSON", "Y", "ENABLED"},
				{"JSON_DOCS", "DISABLED_JSON", "C", `"DISABLED_JSON" IS JSON`, "CK_DISABLED_JSON", "Y", "DISABLED"},
				{"JSON_DOCS", "QTY", "C", `"QTY" > 0`, "CK_QTY_POS", "Y", "ENABLED"},
			},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			A.table_name,
			B.table_name AS ref_table, 
			A.column_name AS col_name,
			B.column_name AS ref_col_name,
			A.constraint_name AS name,
			C.delete_rule,
			C.deferrable,
			C.status
		FROM all_cons_columns A 
		JOIN all_constraints C ON A.owner = C.owner AND A.constraint_name = C.constraint_name
		JOIN all_cons_columns B ON B.owner = C.owner AND B.constraint_name = C.r_constraint_name AND B.position = A.position
		WHERE A.owner = :1 AND A.table_name IN (:2)
		ORDER BY A.table_name, A.constraint_name, A.position`),
			args: []driver.Value{"APP_SCHEMA", "JSON_DOCS"},
			cols: []string{"table_name", "ref_table", "col_name", "ref_col_name", "name", "delete_rule", "deferrable", "status"},
			rows: [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT 
			IC.table_name,
			IC.index_name,
			IC.column_name,
			IC.descend,
			I.uniqueness,
			IE.column_expression,
			I.index_type,
			CASE
				WHEN I.status = 'N/A'
					AND NOT EXISTS (SELECT 1 FROM all_ind_partitions IP WHERE IP.index_owner = I.owner AND IP.index_name = I.index_name AND IP.status = 'USABLE')
					AND NOT EXISTS (SELECT 1 FROM all_ind_subpartitions ISP WHERE ISP.index_owner = I.owner AND ISP.index_name = I.index_name AND ISP.status = 'USABLE')
				THEN 'UNUSABLE'
				ELSE I.status
			END AS status,
			I.funcidx_status
		FROM all_ind_columns IC 
		LEFT JOIN all_ind_expressions IE ON IC.index_name = IE.index_name AND IC.column_position = IE.column_position AND IC.index_owner = IE.index_owner
		LEFT JOIN all_indexes I ON IC.index_name = I.index_name AND I.owner = IC.index_owner
		WHERE IC.index_owner = :1 AND IC.table_owner = IC.index_owner AND IC.table_name IN (:2)
		AND NOT EXISTS (
			SELECT 1 FROM all_nested_tables NT
			WHERE NT.owner = IC.table_owner AND NT.parent_table_name = IC.table_name
			AND NT.parent_table_column = IC.column_name)
		AND NOT EXISTS (
			SELECT 1 FROM all_constraints C
			WHERE C.constraint_type = 'P' AND C.owner = IC.table_owner AND C.table_name = IC.table_name
			AND NVL(C.index_owner, C.owner) = IC.index_owner AND C.index_name = IC.index_name
			AND (SELECT COUNT(*) FROM all_ind_columns X WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name)
				= (SELECT COUNT(*) FROM all_cons_columns CC WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name)
			AND NOT EXISTS (
				SELECT 1 FROM all_ind_columns X
				WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name
				AND NOT EXISTS (
					SELECT 1 FROM all_cons_columns CC
					WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name
					AND CC.position = X.column_position AND CC.column_name = X.column_name)))
		ORDER BY IC.table_name, IC.index_name, IC.column_position`),
			args: []driver.Value{"APP_SCHEMA", "JSON_DOCS"},
			cols: []string{"table_name", "index_name", "column_name", "descend", "uniqueness", "column_expression", "index_type", "status", "funcidx_status"},
			rows: [][]driver.Value{},
		},
		{
			query: `FROM all_tab_cols c\s+INNER JOIN all_constraints k`,
			args:  []driver.Value{"APP_SCHEMA"},
			cols:  []string{"table_name", "column_name", "constraint_name", "search_condition"},
			rows:  [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT TABLE_NAME, TRIGGER_NAME, REFERENCING_NAMES, TRIGGER_BODY
		FROM ALL_TRIGGERS
		WHERE TABLE_OWNER = UPPER(:1)
		AND STATUS = 'ENABLED'
		AND TRIGGER_TYPE IN ('BEFORE EACH ROW', 'COMPOUND')
		AND TRIGGERING_EVENT LIKE '%INSERT%'
		ORDER BY TABLE_NAME, TRIGGER_NAME`),
			args: []driver.Value{"APP_SCHEMA"},
			cols: []string{"TABLE_NAME", "TRIGGER_NAME", "REFERENCING_NAMES", "TRIGGER_BODY"},
			rows: [][]driver.Value{},
		},
		{
			query: regexp.QuoteMeta(`SELECT PT.TABLE_NAME, PKC.COLUMN_NAME
		FROM ALL_PART_TABLES PT
		JOIN ALL_PART_KEY_COLUMNS PKC
		  ON PKC.OWNER = PT.OWNER
		 AND PKC.NAME = PT.TABLE_NAME
		 AND PKC.OBJECT_TYPE = 'TABLE'
		WHERE PT.OWNER = UPPER(:1)
		  AND PT.PARTITIONING_TYPE = 'RANGE'
		ORDER BY PT.TABLE_NAME, PKC.COLUMN_POSITION`),
			args: []driver.Value{"APP_SCHEMA"},
			cols: []string{"TABLE_NAME", "COLUMN_NAME"},
			rows: [][]driver.Value{},
		},
	}

	db := mkMockDB(t, ms)
	defer db.Close()

	conv := internal.MakeConv()
	conv.SetSchemaMode()
	isi := InfoSchemaImpl{DbName: "APP_SCHEMA", Db: db}
	commonInfoSchema := common.InfoSchemaImpl{}

	_, err := commonInfoSchema.GenerateSrcSchema(conv, isi, 1)
	assert.Nil(t, err)

	var table schema.Table
	for _, tbl := range conv.SrcSchema {
		if tbl.Name == "JSON_DOCS" {
			table = tbl
		}
	}
	assert.Equal(t, "JSON_DOCS", table.Name)

	// IS JSON constraints must not auto-convert columns to JSON (to avoid losing
	// lax JSON, duplicate keys, NOVALIDATE rows, or breaking indexed/PK columns).
	payloadCol := table.ColDefs[table.ColNameIdMap["PAYLOAD"]]
	assert.Equal(t, schema.Type{Name: "CLOB"}, payloadCol.Type)
	metaCol := table.ColDefs[table.ColNameIdMap["META"]]
	assert.Equal(t, schema.Type{Name: "VARCHAR2", Mods: []int64{4000}}, metaCol.Type)

	// Disabled IS JSON constraint leaves CLOB untouched and records the disabled check.
	disabledCol := table.ColDefs[table.ColNameIdMap["DISABLED_JSON"]]
	assert.Equal(t, "CLOB", disabledCol.Type.Name)
	assert.Equal(t, []string{"CK_DISABLED_JSON"}, table.DisabledCheckConstraints)

	// Enabled IS JSON checks flow through CheckConstraints so Spanner expression
	// verification drops them and reports InvalidCondition alongside valid checks.
	checksByName := map[string]string{}
	for _, ck := range table.CheckConstraints {
		checksByName[ck.Name] = ck.Expr
	}
	assert.Equal(t, 3, len(checksByName))
	assert.Equal(t, "(payload is json)", checksByName["CK_PAYLOAD_JSON"])
	assert.Equal(t, "(META IS JSON (STRICT))", checksByName["CK_META_JSON"])
	assert.Equal(t, "(QTY > 0)", checksByName["CK_QTY_POS"])

	// Verify CLOB with IS JSON keeps its normal STRING mapping in both dialects.
	toddl := ToDdlImpl{}
	conv.SpDialect = constants.DIALECT_GOOGLESQL
	spTypeGSQL, _ := toddl.ToSpannerType(conv, "", payloadCol.Type, false)
	assert.Equal(t, ddl.String, spTypeGSQL.Name)

	conv.SpDialect = constants.DIALECT_POSTGRESQL
	spTypePG, _ := toddl.ToSpannerType(conv, "", payloadCol.Type, false)
	assert.Equal(t, ddl.String, spTypePG.Name)
}

func TestParseSequenceNextval(t *testing.T) {
	tests := []struct {
		name       string
		raw        string
		wantSchema string
		wantSeq    string
		wantOk     bool
	}{
		{"quoted schema and seq", `"APP_SCHEMA"."ORD_SEQ"."NEXTVAL"`, "APP_SCHEMA", "ORD_SEQ", true},
		{"unquoted schema and seq", `app_schema.ord_seq.nextval`, "APP_SCHEMA", "ORD_SEQ", true},
		{"unqualified unquoted", `ord_seq.nextval`, "", "ORD_SEQ", true},
		{"wrapped in parens", `( "MySchema"."mySeq".nextval )`, "MySchema", "mySeq", true},
		{"non-sequence default", `SYSDATE`, "", "", false},
		{"string literal", `'ord_seq.nextval'`, "", "", false},
		{"expression with nextval", `ord_seq.nextval + 1`, "", "", false},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			gotSchema, gotSeq, gotOk := parseSequenceNextval(tc.raw)
			assert.Equal(t, tc.wantOk, gotOk)
			assert.Equal(t, tc.wantSchema, gotSchema)
			assert.Equal(t, tc.wantSeq, gotSeq)
		})
	}
}

func TestExtractSequenceTriggerColumns(t *testing.T) {
	tests := []struct {
		name     string
		refNames string
		body     string
		wantCols []string
	}{
		{
			name:     "PLSQL direct assignment",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body:     "BEGIN IF :NEW.id IS NULL THEN :NEW.id := orders_seq.NEXTVAL; END IF; END;",
			wantCols: []string{"ID"},
		},
		{
			name:     "NVL with schema-qualified quoted sequence",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body:     `BEGIN :NEW."ORDER_ID" := NVL(:NEW."ORDER_ID", "APP"."ORDERS_SEQ"."NEXTVAL"); END;`,
			wantCols: []string{"ORDER_ID"},
		},
		{
			name:     "SELECT INTO FROM DUAL",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body:     "BEGIN IF :NEW.id IS NULL THEN SELECT app.ord_seq.nextval INTO :NEW.id FROM DUAL; END IF; END;",
			wantCols: []string{"ID"},
		},
		{
			name:     "custom NEW alias",
			refNames: "REFERENCING OLD AS o NEW AS n",
			body:     "BEGIN :n.item_id := item_seq.nextval; END;",
			wantCols: []string{"ITEM_ID"},
		},
		{
			name:     "compound trigger BEFORE EACH ROW",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body:     "COMPOUND TRIGGER BEFORE EACH ROW IS BEGIN :NEW.id := comp_seq.NEXTVAL; END BEFORE EACH ROW; END;",
			wantCols: []string{"ID"},
		},
		{
			name:     "ignores comments and string literals",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body: `BEGIN
				-- :NEW.id := commented_seq.NEXTVAL;
				/* SELECT block_seq.NEXTVAL INTO :NEW.id FROM DUAL; */
				:NEW.note := 'fake_seq.nextval';
				:NEW.updated_at := SYSDATE;
			END;`,
			wantCols: nil,
		},
		{
			name:     "only captures assigned column, not other columns in trigger",
			refNames: "REFERENCING NEW AS NEW OLD AS OLD",
			body:     "BEGIN IF :NEW.id > 0 THEN :NEW.audit_seq_no := audit_seq.NEXTVAL; END IF; END;",
			wantCols: []string{"AUDIT_SEQ_NO"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			got := extractSequenceTriggerColumns(tc.body, tc.refNames)
			assert.Equal(t, tc.wantCols, got)
		})
	}
}

func TestGenerateSrcSchemaSequenceTriggersAndRangePartitions(t *testing.T) {
	for _, dialect := range []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL} {
		t.Run(dialect, func(t *testing.T) {
			ms := []mockSpec{
				{
					query: regexp.QuoteMeta(`SELECT TABLE_NAME FROM ALL_TABLES T
		WHERE OWNER = UPPER(:1)
		AND TEMPORARY = 'N'
		AND SECONDARY = 'N'
		AND NESTED = 'NO'
		AND DROPPED = 'NO'
		AND (IOT_TYPE IS NULL OR IOT_TYPE = 'IOT')
		AND TABLE_NAME NOT LIKE 'MLOG$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'RUPD$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'AQ$\_%' ESCAPE '\'
		AND TABLE_NAME NOT LIKE 'SYS_FBA\_%' ESCAPE '\'
		AND NOT EXISTS (
			SELECT 1 FROM ALL_MVIEWS MV
			WHERE MV.OWNER = T.OWNER AND MV.CONTAINER_NAME = T.TABLE_NAME
		)
		AND NOT EXISTS (
			SELECT 1 FROM ALL_EXTERNAL_TABLES ET
			WHERE ET.OWNER = T.OWNER AND ET.TABLE_NAME = T.TABLE_NAME
		)`),
					args: []driver.Value{"APP_SCHEMA"},
					cols: []string{"TABLE_NAME"},
					rows: [][]driver.Value{
						{"ORDERS"},
						{"INVOICES"},
						{"LEGACY_EVENTS"},
						{"NUMERIC_PART"},
					},
				},
				{
					query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'`),
					cols:  []string{"COUNT"},
					rows:  [][]driver.Value{{1}},
				},
				{
					query: regexp.QuoteMeta(`SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'`),
					cols:  []string{"COUNT"},
					rows:  [][]driver.Value{{1}},
				},
				{
					query: regexp.QuoteMeta(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, COLLATION 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (:2,:3,:4,:5) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`),
					args: []driver.Value{"APP_SCHEMA", "ORDERS", "INVOICES", "LEGACY_EVENTS", "NUMERIC_PART"},
					cols: []string{"TABLE_NAME", "COLUMN_NAME", "DATA_TYPE", "NULLABLE", "DATA_DEFAULT", "COL_LENGTH", "DATA_PRECISION", "DATA_SCALE", "IDENTITY_COLUMN", "VIRTUAL_COLUMN", "COLLATION"},
					rows: [][]driver.Value{
						// ORDERS: INT64 DEFAULT sequence colliding with table name "ORDERS"
						{"ORDERS", "ID", "NUMBER", "N", `"APP_SCHEMA"."ORDERS"."NEXTVAL"`, nil, 10, 0, "NO", "NO", nil},
						{"ORDERS", "EVENT_DATE", "DATE", "N", nil, nil, nil, nil, "NO", "NO", nil},
						// INVOICES: shares the same sequence "ORDERS" + has non-INT64 unqualified NUMBER sequence PK
						{"INVOICES", "ID", "NUMBER", "N", `"APP_SCHEMA"."BIG_INV_SEQ"."NEXTVAL"`, nil, nil, nil, "NO", "NO", nil},
						{"INVOICES", "ORDER_REF", "NUMBER", "Y", `"APP_SCHEMA"."ORDERS"."NEXTVAL"`, nil, 10, 0, "NO", "NO", nil},
						// LEGACY_EVENTS: populated via BEFORE INSERT trigger on leading PK + date range partitioned
						{"LEGACY_EVENTS", "EVENT_ID", "NUMBER", "N", nil, nil, 18, 0, "NO", "NO", nil},
						{"LEGACY_EVENTS", "CREATED_AT", "TIMESTAMP(6)", "N", nil, nil, nil, 6, "NO", "NO", nil},
						// NUMERIC_PART: RANGE-partitioned on NUMBER (should NOT suggest TTL) + trigger on non-leading PK col
						{"NUMERIC_PART", "TENANT_ID", "NUMBER", "N", nil, nil, 10, 0, "NO", "NO", nil},
						{"NUMERIC_PART", "SEQ_NUM", "NUMBER", "N", nil, nil, 10, 0, "NO", "NO", nil},
					},
				},
				{
					query: regexp.QuoteMeta(`SELECT 
			k.table_name,
			k.column_name,
			t.constraint_type,
			t.search_condition,
			t.constraint_name,
			c.nullable,
			t.status
		FROM all_constraints t
		INNER JOIN all_cons_columns k
		ON (k.constraint_name = t.constraint_name AND k.owner = t.owner AND k.table_name = t.table_name)
		LEFT JOIN all_tab_cols c
		ON (c.owner = k.owner AND c.table_name = k.table_name AND c.column_name = k.column_name)
		WHERE t.owner = :1 AND k.table_name IN (:2,:3,:4,:5)
		ORDER BY k.table_name, k.position, t.constraint_name`),
					args: []driver.Value{"APP_SCHEMA", "ORDERS", "INVOICES", "LEGACY_EVENTS", "NUMERIC_PART"},
					cols: []string{"table_name", "column_name", "constraint_type", "search_condition", "constraint_name", "nullable", "status"},
					rows: [][]driver.Value{
						{"ORDERS", "ID", "P", nil, "PK_ORDERS", "N", "ENABLED"},
						{"INVOICES", "ID", "P", nil, "PK_INVOICES", "N", "ENABLED"},
						{"LEGACY_EVENTS", "EVENT_ID", "P", nil, "PK_LEGACY_EVENTS", "N", "ENABLED"},
						{"NUMERIC_PART", "TENANT_ID", "P", nil, "PK_NUMERIC_PART", "N", "ENABLED"},
						{"NUMERIC_PART", "SEQ_NUM", "P", nil, "PK_NUMERIC_PART", "N", "ENABLED"},
					},
				},
				{
					query: regexp.QuoteMeta(`SELECT 
			A.table_name,
			B.table_name AS ref_table, 
			A.column_name AS col_name,
			B.column_name AS ref_col_name,
			A.constraint_name AS name,
			C.delete_rule,
			C.deferrable,
			C.status
		FROM all_cons_columns A 
		JOIN all_constraints C ON A.owner = C.owner AND A.constraint_name = C.constraint_name
		JOIN all_cons_columns B ON B.owner = C.owner AND B.constraint_name = C.r_constraint_name AND B.position = A.position
		WHERE A.owner = :1 AND A.table_name IN (:2,:3,:4,:5)
		ORDER BY A.table_name, A.constraint_name, A.position`),
					args: []driver.Value{"APP_SCHEMA", "ORDERS", "INVOICES", "LEGACY_EVENTS", "NUMERIC_PART"},
					cols: []string{"table_name", "ref_table", "col_name", "ref_col_name", "name", "delete_rule", "deferrable", "status"},
					rows: [][]driver.Value{},
				},
				{
					query: regexp.QuoteMeta(`SELECT 
			IC.table_name,
			IC.index_name,
			IC.column_name,
			IC.descend,
			I.uniqueness,
			IE.column_expression,
			I.index_type,
			CASE
				WHEN I.status = 'N/A'
					AND NOT EXISTS (SELECT 1 FROM all_ind_partitions IP WHERE IP.index_owner = I.owner AND IP.index_name = I.index_name AND IP.status = 'USABLE')
					AND NOT EXISTS (SELECT 1 FROM all_ind_subpartitions ISP WHERE ISP.index_owner = I.owner AND ISP.index_name = I.index_name AND ISP.status = 'USABLE')
				THEN 'UNUSABLE'
				ELSE I.status
			END AS status,
			I.funcidx_status
		FROM all_ind_columns IC 
		LEFT JOIN all_ind_expressions IE ON IC.index_name = IE.index_name AND IC.column_position = IE.column_position AND IC.index_owner = IE.index_owner
		LEFT JOIN all_indexes I ON IC.index_name = I.index_name AND I.owner = IC.index_owner
		WHERE IC.index_owner = :1 AND IC.table_owner = IC.index_owner AND IC.table_name IN (:2,:3,:4,:5)
		AND NOT EXISTS (
			SELECT 1 FROM all_nested_tables NT
			WHERE NT.owner = IC.table_owner AND NT.parent_table_name = IC.table_name
			AND NT.parent_table_column = IC.column_name)
		AND NOT EXISTS (
			SELECT 1 FROM all_constraints C
			WHERE C.constraint_type = 'P' AND C.owner = IC.table_owner AND C.table_name = IC.table_name
			AND NVL(C.index_owner, C.owner) = IC.index_owner AND C.index_name = IC.index_name
			AND (SELECT COUNT(*) FROM all_ind_columns X WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name)
				= (SELECT COUNT(*) FROM all_cons_columns CC WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name)
			AND NOT EXISTS (
				SELECT 1 FROM all_ind_columns X
				WHERE X.index_owner = IC.index_owner AND X.index_name = IC.index_name
				AND NOT EXISTS (
					SELECT 1 FROM all_cons_columns CC
					WHERE CC.owner = C.owner AND CC.constraint_name = C.constraint_name
					AND CC.position = X.column_position AND CC.column_name = X.column_name)))
		ORDER BY IC.table_name, IC.index_name, IC.column_position`),
					args: []driver.Value{"APP_SCHEMA", "ORDERS", "INVOICES", "LEGACY_EVENTS", "NUMERIC_PART"},
					cols: []string{"table_name", "index_name", "column_name", "descend", "uniqueness", "column_expression", "index_type", "status", "funcidx_status"},
					rows: [][]driver.Value{},
				},
				{
					query: `FROM all_tab_cols c\s+INNER JOIN all_constraints k`,
					args:  []driver.Value{"APP_SCHEMA"},
					cols:  []string{"table_name", "column_name", "constraint_name", "search_condition"},
					rows:  [][]driver.Value{},
				},
				{
					query: regexp.QuoteMeta(`SELECT TABLE_NAME, TRIGGER_NAME, REFERENCING_NAMES, TRIGGER_BODY
		FROM ALL_TRIGGERS
		WHERE TABLE_OWNER = UPPER(:1)
		AND STATUS = 'ENABLED'
		AND TRIGGER_TYPE IN ('BEFORE EACH ROW', 'COMPOUND')
		AND TRIGGERING_EVENT LIKE '%INSERT%'
		ORDER BY TABLE_NAME, TRIGGER_NAME`),
					args: []driver.Value{"APP_SCHEMA"},
					cols: []string{"TABLE_NAME", "TRIGGER_NAME", "REFERENCING_NAMES", "TRIGGER_BODY"},
					rows: [][]driver.Value{
						{"LEGACY_EVENTS", "TRG_LEGACY_EVENTS_BI", "REFERENCING NEW AS NEW OLD AS OLD", "BEGIN SELECT legacy_seq.NEXTVAL INTO :NEW.event_id FROM DUAL; END;"},
						{"NUMERIC_PART", "TRG_NUMERIC_PART_BI", "REFERENCING NEW AS NEW OLD AS OLD", "BEGIN :NEW.seq_num := num_part_seq.NEXTVAL; END;"},
					},
				},
				{
					query: regexp.QuoteMeta(`SELECT PT.TABLE_NAME, PKC.COLUMN_NAME
		FROM ALL_PART_TABLES PT
		JOIN ALL_PART_KEY_COLUMNS PKC
		  ON PKC.OWNER = PT.OWNER
		 AND PKC.NAME = PT.TABLE_NAME
		 AND PKC.OBJECT_TYPE = 'TABLE'
		WHERE PT.OWNER = UPPER(:1)
		  AND PT.PARTITIONING_TYPE = 'RANGE'
		ORDER BY PT.TABLE_NAME, PKC.COLUMN_POSITION`),
					args: []driver.Value{"APP_SCHEMA"},
					cols: []string{"TABLE_NAME", "COLUMN_NAME"},
					rows: [][]driver.Value{
						{"ORDERS", "EVENT_DATE"},
						{"LEGACY_EVENTS", "CREATED_AT"},
						{"NUMERIC_PART", "TENANT_ID"},
					},
				},
			}

			db := mkMockDB(t, ms)
			defer db.Close()

			conv := internal.MakeConv()
			conv.SetSchemaMode()
			conv.SpDialect = dialect
			isi := InfoSchemaImpl{DbName: "APP_SCHEMA", Db: db}
			ps := &common.ProcessSchemaImpl{}
			err := ps.ProcessSchema(conv, isi, 1, internal.AdditionalSchemaAttributes{}, &common.SchemaToSpannerImpl{}, &common.UtilsOrderImpl{}, &common.InfoSchemaImpl{})
			assert.NoError(t, err)

			tableIdByName := map[string]string{}
			for id, tbl := range conv.SpSchema {
				tableIdByName[tbl.Name] = id
			}

			// 1. Sequence colliding with table "ORDERS" is renamed via internal.GetSpannerValidName
			// (to "ORDERS_4" across 4 tables), table keeps "ORDERS", and both ORDERS.ID and INVOICES.ORDER_REF share it.
			assert.Contains(t, tableIdByName, "ORDERS")
			assert.Len(t, conv.SpSequences, 1)
			var spSeq ddl.Sequence
			for _, s := range conv.SpSequences {
				spSeq = s
			}
			assert.Equal(t, "ORDERS_4", spSeq.Name)

			ordersId := tableIdByName["ORDERS"]
			ordersIdCol := conv.SrcSchema[ordersId].ColNameIdMap["ID"]
			ordersDateCol := conv.SrcSchema[ordersId].ColNameIdMap["EVENT_DATE"]
			assert.Equal(t, ddl.AutoGenCol{Name: "ORDERS_4", GenerationType: constants.SEQUENCE}, conv.SpSchema[ordersId].ColDefs[ordersIdCol].AutoGen)
			assert.Contains(t, conv.SchemaIssues[ordersId].ColumnLevelIssues[ordersIdCol], internal.SequenceCreated)
			assert.NotContains(t, conv.SchemaIssues[ordersId].ColumnLevelIssues[ordersIdCol], internal.SequenceHotspot)
			// ORDERS.EVENT_DATE (DATE -> TIMESTAMP) is RANGE-partitioned -> RowDeletionPolicySuggestion.
			assert.Contains(t, conv.SchemaIssues[ordersId].ColumnLevelIssues[ordersDateCol], internal.RowDeletionPolicySuggestion)

			// 2. INVOICES.ID (unqualified NUMBER DEFAULT BIG_INV_SEQ.NEXTVAL): non-INT64 -> not migrated,
			// emits SequenceHotspot (and does NOT create a synth_id). INVOICES.ORDER_REF shares ORDERS_4.
			invoicesId := tableIdByName["INVOICES"]
			invoicesPkCol := conv.SrcSchema[invoicesId].ColNameIdMap["ID"]
			invoicesRefCol := conv.SrcSchema[invoicesId].ColNameIdMap["ORDER_REF"]
			assert.Equal(t, ddl.AutoGenCol{}, conv.SpSchema[invoicesId].ColDefs[invoicesPkCol].AutoGen)
			assert.Contains(t, conv.SchemaIssues[invoicesId].ColumnLevelIssues[invoicesPkCol], internal.SequenceHotspot)
			assert.Empty(t, conv.SyntheticPKeys[invoicesId].ColId)
			assert.Equal(t, ddl.AutoGenCol{Name: "ORDERS_4", GenerationType: constants.SEQUENCE}, conv.SpSchema[invoicesId].ColDefs[invoicesRefCol].AutoGen)

			// 3. LEGACY_EVENTS: BEFORE INSERT trigger on leading PK -> SequenceHotspot;
			// CREATED_AT (TIMESTAMP) is RANGE-partitioned -> RowDeletionPolicySuggestion.
			legacyId := tableIdByName["LEGACY_EVENTS"]
			legacyPkCol := conv.SrcSchema[legacyId].ColNameIdMap["EVENT_ID"]
			legacyTsCol := conv.SrcSchema[legacyId].ColNameIdMap["CREATED_AT"]
			assert.Equal(t, "TRG_LEGACY_EVENTS_BI", conv.SrcSchema[legacyId].ColDefs[legacyPkCol].SequenceTrigger)
			assert.Contains(t, conv.SchemaIssues[legacyId].ColumnLevelIssues[legacyPkCol], internal.SequenceHotspot)
			assert.Contains(t, conv.SchemaIssues[legacyId].ColumnLevelIssues[legacyTsCol], internal.RowDeletionPolicySuggestion)

			// 4. NUMERIC_PART: trigger on 2nd PK col (SEQ_NUM) -> NO SequenceHotspot;
			// RANGE partition on NUMBER (TENANT_ID -> INT64) -> NO RowDeletionPolicySuggestion.
			numPartId := tableIdByName["NUMERIC_PART"]
			tenantCol := conv.SrcSchema[numPartId].ColNameIdMap["TENANT_ID"]
			seqNumCol := conv.SrcSchema[numPartId].ColNameIdMap["SEQ_NUM"]
			assert.NotContains(t, conv.SchemaIssues[numPartId].ColumnLevelIssues[seqNumCol], internal.SequenceHotspot)
			assert.NotContains(t, conv.SchemaIssues[numPartId].ColumnLevelIssues[tenantCol], internal.SequenceHotspot)
			assert.NotContains(t, conv.SchemaIssues[numPartId].ColumnLevelIssues[tenantCol], internal.RowDeletionPolicySuggestion)

			// 5. Verify generated DDL includes CREATE SEQUENCE and sequence default for both dialects.
			stmts := ddl.GetDDL(ddl.Config{SpDialect: dialect, Tables: true}, conv.SpSchema, conv.SpSequences, conv.DatabaseOptions)
			fullDDL := strings.Join(stmts, "\n")
			if dialect == constants.DIALECT_GOOGLESQL {
				assert.Contains(t, fullDDL, "CREATE SEQUENCE ORDERS_4 OPTIONS (sequence_kind='bit_reversed_positive')")
				assert.Contains(t, fullDDL, "DEFAULT (GET_NEXT_SEQUENCE_VALUE(SEQUENCE ORDERS_4))")
			} else {
				assert.Contains(t, fullDDL, "CREATE SEQUENCE ORDERS_4 BIT_REVERSED_POSITIVE")
				assert.Contains(t, fullDDL, "DEFAULT NEXTVAL('ORDERS_4')")
			}
		})
	}
}

// TestGetTemporalTables checks that a PERIOD FOR period is read from its
// hidden column and the check constraint Oracle creates for it, that every
// period of a table with several is read, and that a hidden column with
// another check constraint is not taken as a period.
func TestGetTemporalTables(t *testing.T) {
	db := mkMockDB(t, []mockSpec{{
		query: `FROM all_tab_cols c\s+INNER JOIN all_constraints k`,
		args:  []driver.Value{"TEST"},
		cols:  []string{"table_name", "column_name", "constraint_name", "search_condition"},
		rows: [][]driver.Value{
			{"CONTRACTS", "VALID_TIME", "SYS_C007345", `"ID" IS NOT NULL`},
			{"CONTRACTS", "VALID_TIME", "VALID_TIMEF425B0", "(VALID_FROM < VALID_TO) and (VALID_TIME > 0)"},
			{"CONTRACTS", "VALID_TIME", "BOOKED_TIMEF8DEC2", "BOOKED_TIME_START < BOOKED_TIME_END"},
			// A period declared without columns: Oracle adds hidden
			// BOOKED_TIME_START and BOOKED_TIME_END columns.
			{"CONTRACTS", "BOOKED_TIME", "VALID_TIMEF425B0", "(VALID_FROM < VALID_TO) and (VALID_TIME > 0)"},
			{"CONTRACTS", "BOOKED_TIME", "BOOKED_TIMEF8DEC2", "BOOKED_TIME_START < BOOKED_TIME_END"},
			{"ORDERS", "SYS_NC00004$", "ORDERS_RANGE", "LO < HI"},
			// Parenthesized form of a column-less period's check constraint.
			{"SHIFTS", "WORK_TIME", "WORK_TIME1B2C3D", "(WORK_TIME_START < WORK_TIME_END)"},
			{"ORDERS", "SYS_NC00005$", "ORDERS_CK", "(A < B) and (C > 0)"},
		},
	}})
	isi := InfoSchemaImpl{Db: db, DbName: "test"}
	got, err := isi.GetTemporalTables()
	assert.Nil(t, err)
	assert.Equal(t, map[string]schema.TemporalTable{
		"test.CONTRACTS": {Periods: []schema.TemporalPeriod{
			{Name: "VALID_TIME", StartColumn: "VALID_FROM", EndColumn: "VALID_TO", CheckConstraint: "VALID_TIMEF425B0"},
			{Name: "BOOKED_TIME", StartColumn: "BOOKED_TIME_START", EndColumn: "BOOKED_TIME_END", CheckConstraint: "BOOKED_TIMEF8DEC2"},
		}},
		"test.SHIFTS": {Periods: []schema.TemporalPeriod{
			{Name: "WORK_TIME", StartColumn: "WORK_TIME_START", EndColumn: "WORK_TIME_END", CheckConstraint: "WORK_TIME1B2C3D"},
		}},
	}, got)
}
