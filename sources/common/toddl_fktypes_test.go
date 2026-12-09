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

// This is an external test package so that the foreign key type alignment in
// SchemaToSpannerDDL can be tested with the type mappings of real sources
// (which import package common).
package common_test

import (
	"fmt"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal/reports"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/oracle"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/sqlserver"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

var (
	fkInt64   = ddl.Type{Name: ddl.Int64}
	fkNumeric = ddl.Type{Name: ddl.Numeric}
	fkVarchar = ddl.Type{Name: ddl.String, Len: ddl.MaxLength}
)

// fkTable builds a source table with a primary key on its first column and
// the given foreign keys. Column ids are "<table id>_<column name>". Each
// column is {name, type}, with its type modifiers in mods.
func fkTable(id, name string, cols [][2]string, mods map[string][]int64, fks []schema.ForeignKey, uniqueCol string) schema.Table {
	t := schema.Table{Id: id, Name: name, ColDefs: map[string]schema.Column{}, ForeignKeys: fks}
	for _, c := range cols {
		colId := id + "_" + c[0]
		t.ColIds = append(t.ColIds, colId)
		t.ColDefs[colId] = schema.Column{Id: colId, Name: c[0], NotNull: true, Type: schema.Type{Name: c[1], Mods: mods[c[0]]}}
	}
	t.PrimaryKeys = []schema.Key{{ColId: t.ColIds[0], Order: 1}}
	if uniqueCol != "" {
		t.Indexes = []schema.Index{{Id: id + "_uk", Name: name + "_UK", Unique: true, Keys: []schema.Key{{ColId: id + "_" + uniqueCol, Order: 1}}}}
	}
	return t
}

// fk returns a single-column foreign key whose id is its name.
func fk(name, col, referTable, referCol string) schema.ForeignKey {
	return schema.ForeignKey{Id: name, Name: name, ColIds: []string{col}, ReferTableId: referTable, ReferColumnIds: []string{referCol}}
}

// convertFkTables runs SchemaToSpannerDDL on the given tables.
func convertFkTables(t *testing.T, toddl common.ToDdl, dialect string, tables ...schema.Table) *internal.Conv {
	conv := internal.MakeConv()
	conv.SetSchemaMode()
	conv.SpDialect = dialect
	for _, table := range tables {
		conv.SrcSchema[table.Id] = table
	}
	ss := common.SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDL(conv, toddl, internal.AdditionalSchemaAttributes{}))
	return conv
}

// fkReportIssues returns the report issues of each Spanner table, by category.
func fkReportIssues(conv *internal.Conv) map[string]map[string][]string {
	rep := (&reports.ReportImpl{}).GenerateStructuredReport(constants.ORACLE, "testdb", conv, nil, true, true)
	issues := map[string]map[string][]string{}
	for _, tr := range rep.TableReports {
		issues[tr.SpTableName] = map[string][]string{}
		for _, is := range tr.Issues {
			for _, i := range is.IssueList {
				issues[tr.SpTableName][i.Category] = append(issues[tr.SpTableName][i.Category], i.Description)
			}
		}
	}
	return issues
}

func spFkNames(conv *internal.Conv, tableId string) []string {
	var names []string
	for _, fk := range conv.SpSchema[tableId].ForeignKeys {
		names = append(names, fk.Name)
	}
	return names
}

func spIndexNames(conv *internal.Conv, tableId string) []string {
	var names []string
	for _, index := range conv.SpSchema[tableId].Indexes {
		names = append(names, index.Name)
	}
	return names
}

func countIssue(issues []internal.SchemaIssue, issue internal.SchemaIssue) int {
	n := 0
	for _, i := range issues {
		if i == issue {
			n++
		}
	}
	return n
}

var bothDialects = []string{constants.DIALECT_GOOGLESQL, constants.DIALECT_POSTGRESQL}

func TestSchemaToSpannerDDL_ForeignKeyColumnTypes(t *testing.T) {
	tests := []struct {
		name           string
		dialect        string
		parent, child  schema.Table
		expectedChild  ddl.Type            // Type of the child's foreign key column.
		expectedParent map[string]ddl.Type // Types of changed parent columns; the others keep their mapping.
		fkDropped      bool
		expectedIssue  []string // Report issue of the child table: category, then description.
	}{
		{
			name:          "INT64 column referencing a NUMERIC key gets NUMERIC (#1464)",
			dialect:       constants.DIALECT_GOOGLESQL,
			parent:        fkTable("t1", "CUSTOMERS", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {19}}, nil, ""),
			child:         fkTable("t2", "ORDERS", [][2]string{{"ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "CUSTOMER_ID": {18}}, []schema.ForeignKey{fk("ORDERS_CUSTOMER_FK", "t2_CUSTOMER_ID", "t1", "t1_ID")}, ""),
			expectedChild: fkNumeric,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_ALIGNED", "Table 'ORDERS': Column 'CUSTOMER_ID', type NUMBER(18) is mapped to numeric, the type of column 'ID' of table 'CUSTOMERS' that foreign key 'ORDERS_CUSTOMER_FK' references. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			name:          "NUMERIC column referencing an INT64 key gets INT64",
			dialect:       constants.DIALECT_GOOGLESQL,
			parent:        fkTable("t1", "PRODUCTS", [][2]string{{"PROD_ID", "NUMBER"}}, map[string][]int64{"PROD_ID": {6}}, nil, ""),
			child:         fkTable("t2", "COSTS", [][2]string{{"ID", "NUMBER"}, {"PROD_ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, []schema.ForeignKey{fk("COSTS_PRODUCT_FK", "t2_PROD_ID", "t1", "t1_PROD_ID")}, ""),
			expectedChild: fkInt64,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_ALIGNED", "Table 'COSTS': Column 'PROD_ID', type NUMBER is mapped to int64, the type of column 'PROD_ID' of table 'PRODUCTS' that foreign key 'COSTS_PRODUCT_FK' references. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			name:          "PostgreSQL: NUMERIC column referencing a NUMERIC key mapped to varchar gets varchar (#1430)",
			dialect:       constants.DIALECT_POSTGRESQL,
			parent:        fkTable("t1", "CUSTOMER", [][2]string{{"CUSTOMER_ID", "NUMBER"}}, nil, nil, ""),
			child:         fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_ID", "t1", "t1_CUSTOMER_ID")}, ""),
			expectedChild: fkVarchar,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_ALIGNED", "Table 'CUSTOMER_ORDER': Column 'CUSTOMER_ID', type NUMBER is mapped to varchar(2621440), the type of column 'CUSTOMER_ID' of table 'CUSTOMER' that foreign key 'FK_ORDER_CUSTOMER' references. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			name:          "PostgreSQL: INT64 column referencing a NUMERIC key mapped to varchar gets varchar",
			dialect:       constants.DIALECT_POSTGRESQL,
			parent:        fkTable("t1", "CUSTOMER", [][2]string{{"CUSTOMER_ID", "NUMBER"}}, nil, nil, ""),
			child:         fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}, "CUSTOMER_ID": {10, 0}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_ID", "t1", "t1_CUSTOMER_ID")}, ""),
			expectedChild: fkVarchar,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_ALIGNED", "Table 'CUSTOMER_ORDER': Column 'CUSTOMER_ID', type NUMBER(10,0) is mapped to varchar(2621440), the type of column 'CUSTOMER_ID' of table 'CUSTOMER' that foreign key 'FK_ORDER_CUSTOMER' references. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			name:          "matching types are unchanged",
			dialect:       constants.DIALECT_GOOGLESQL,
			parent:        fkTable("t1", "CUSTOMERS", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, ""),
			child:         fkTable("t2", "ORDERS", [][2]string{{"ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "CUSTOMER_ID": {10}}, []schema.ForeignKey{fk("ORDERS_CUSTOMER_FK", "t2_CUSTOMER_ID", "t1", "t1_ID")}, ""),
			expectedChild: fkInt64,
		},
		{
			name:          "PostgreSQL: matching types are unchanged",
			dialect:       constants.DIALECT_POSTGRESQL,
			parent:        fkTable("t1", "CUSTOMER", [][2]string{{"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"CUSTOMER_ID": {10, 0}}, nil, ""),
			child:         fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10, 0}, "CUSTOMER_ID": {10, 0}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_ID", "t1", "t1_CUSTOMER_ID")}, ""),
			expectedChild: fkInt64,
		},
		{
			name:          "a string column referencing an INT64 key is unchanged and its foreign key dropped",
			dialect:       constants.DIALECT_GOOGLESQL,
			parent:        fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, ""),
			child:         fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_REF", "VARCHAR2"}}, map[string][]int64{"ID": {10}, "P_REF": {20}}, []schema.ForeignKey{fk("C_P_FK", "t2_P_REF", "t1", "t1_ID")}, ""),
			expectedChild: ddl.Type{Name: ddl.String, Len: 20},
			fkDropped:     true,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_MISMATCH", "Table 'C': Foreign key 'C_P_FK' was not migrated, as it joins column 'P_REF' (string(20)) to column 'ID' (int64) of table 'P'. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			// Without #1582, the unique column is still NUMERIC here, and is
			// mapped to varchar like a NUMERIC primary key so that the foreign
			// key can reference it. With #1582 it is already varchar.
			name:           "PostgreSQL: a NUMERIC column referencing a NUMERIC unique column gets varchar, as does the unique column",
			dialect:        constants.DIALECT_POSTGRESQL,
			parent:         fkTable("t1", "CUSTOMER", [][2]string{{"ID", "NUMBER"}, {"CODE", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "CODE"),
			child:          fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_CODE", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_CODE", "t1", "t1_CODE")}, ""),
			expectedChild:  fkVarchar,
			expectedParent: map[string]ddl.Type{"t1_CODE": fkVarchar},
			expectedIssue:  []string{"FOREIGN_KEY_TYPE_ALIGNED", "Table 'CUSTOMER_ORDER': Column 'CUSTOMER_CODE', type NUMBER is mapped to varchar(2621440), the type of column 'CODE' of table 'CUSTOMER' that foreign key 'FK_ORDER_CUSTOMER' references. Spanner requires the columns of a foreign key to have the same type"},
		},
		{
			name:          "PostgreSQL: a NUMERIC column referencing a NUMERIC column that is not a key is unchanged and its foreign key dropped",
			dialect:       constants.DIALECT_POSTGRESQL,
			parent:        fkTable("t1", "CUSTOMER", [][2]string{{"ID", "NUMBER"}, {"CODE", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, ""),
			child:         fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_CODE", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_CODE", "t1", "t1_CODE")}, ""),
			expectedChild: fkNumeric,
			fkDropped:     true,
			expectedIssue: []string{"FOREIGN_KEY_TYPE_MISMATCH", "Table 'CUSTOMER_ORDER': Foreign key 'FK_ORDER_CUSTOMER' was not migrated, as it joins column 'CUSTOMER_CODE' (numeric) to column 'CODE' (numeric) of table 'CUSTOMER'. Spanner PostgreSQL does not support numeric columns in foreign keys"},
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			conv := convertFkTables(t, oracle.ToDdlImpl{}, tc.dialect, tc.parent, tc.child)

			childCol := tc.child.ForeignKeys[0].ColIds[0]
			assert.Equal(t, tc.expectedChild, conv.SpSchema["t2"].ColDefs[childCol].T)
			if tc.fkDropped {
				assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
				assert.Equal(t, 1, countIssue(conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch))
			} else {
				assert.Equal(t, 1, len(conv.SpSchema["t2"].ForeignKeys))
				assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
			}
			for colId, col := range tc.parent.ColDefs {
				ty, _ := oracle.ToDdlImpl{}.ToSpannerType(conv, "", col.Type, common.IsPrimaryKey(colId, tc.parent))
				if expected, ok := tc.expectedParent[colId]; ok {
					ty = expected
				}
				assert.Equal(t, ty, conv.SpSchema["t1"].ColDefs[colId].T)
			}
			// ForeignKeyTypeMismatch is a table-level issue only.
			for _, issues := range conv.SchemaIssues["t2"].ColumnLevelIssues {
				assert.NotContains(t, issues, internal.ForeignKeyTypeMismatch)
			}

			childIssues := fkReportIssues(conv)[tc.child.Name]
			if tc.expectedIssue == nil {
				assert.Empty(t, childIssues["FOREIGN_KEY_TYPE_ALIGNED"])
				assert.Empty(t, childIssues["FOREIGN_KEY_TYPE_MISMATCH"])
				return
			}
			assert.Equal(t, []string{tc.expectedIssue[1]}, childIssues[tc.expectedIssue[0]])
		})
	}
}

// Foreign keys between columns of the same type but different lengths are
// accepted by Spanner, so they are kept as they are in both dialects.
func TestSchemaToSpannerDDL_ForeignKeyDifferentLengthsSameType(t *testing.T) {
	tests := []struct {
		name                      string
		parentType, childType     string
		parentMods, childMods     []int64
		parentSpType, childSpType ddl.Type
	}{
		{"VARCHAR2(10) -> VARCHAR2(50)", "VARCHAR2", "VARCHAR2", []int64{50}, []int64{10}, ddl.Type{Name: ddl.String, Len: 50}, ddl.Type{Name: ddl.String, Len: 10}},
		{"RAW(16) -> RAW(32)", "RAW", "RAW", []int64{32}, []int64{16}, ddl.Type{Name: ddl.Bytes, Len: 32}, ddl.Type{Name: ddl.Bytes, Len: 16}},
		// BLOB maps to BYTES(MAX), which is bytea in the PostgreSQL dialect.
		{"RAW(16) -> BLOB", "BLOB", "RAW", nil, []int64{16}, ddl.Type{Name: ddl.Bytes, Len: ddl.MaxLength}, ddl.Type{Name: ddl.Bytes, Len: 16}},
	}
	for _, dialect := range bothDialects {
		for _, tc := range tests {
			t.Run(dialect+" "+tc.name, func(t *testing.T) {
				// The referenced column is a key of a unique index, as BLOB
				// cannot be a primary key.
				parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}, {"CODE", tc.parentType}}, map[string][]int64{"ID": {10}, "CODE": tc.parentMods}, nil, "CODE")
				child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_CODE", tc.childType}}, map[string][]int64{"ID": {10}, "P_CODE": tc.childMods},
					[]schema.ForeignKey{fk("C_P_FK", "t2_P_CODE", "t1", "t1_CODE")}, "")
				conv := convertFkTables(t, oracle.ToDdlImpl{}, dialect, parent, child)

				assert.Equal(t, tc.parentSpType, conv.SpSchema["t1"].ColDefs["t1_CODE"].T)
				assert.Equal(t, tc.childSpType, conv.SpSchema["t2"].ColDefs["t2_P_CODE"].T)
				assert.Equal(t, []string{"C_P_FK"}, spFkNames(conv, "t2"))
				assert.NotContains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_CODE"], internal.ForeignKeyTypeAligned)
				assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
			})
		}
	}
}

// A 3-table cycle of mixed types, A(INT64) -> B(NUMERIC) -> C(INT64) -> A,
// converges to a type that keeps all three foreign keys, instead of changing
// types back and forth and then dropping foreign keys that could be kept.
func TestSchemaToSpannerDDL_ForeignKeyMixedTypeCycle(t *testing.T) {
	tests := []struct {
		dialect  string
		expected ddl.Type
	}{
		{constants.DIALECT_GOOGLESQL, fkNumeric},
		// B's NUMERIC primary key is varchar in the PostgreSQL dialect.
		{constants.DIALECT_POSTGRESQL, fkVarchar},
	}
	for _, tc := range tests {
		t.Run(tc.dialect, func(t *testing.T) {
			// Each table's primary key references the next table's primary key.
			a := fkTable("t1", "A", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, []schema.ForeignKey{fk("A_B_FK", "t1_ID", "t2", "t2_ID")}, "")
			b := fkTable("t2", "B", [][2]string{{"ID", "NUMBER"}}, nil, []schema.ForeignKey{fk("B_C_FK", "t2_ID", "t3", "t3_ID")}, "")
			c := fkTable("t3", "C", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, []schema.ForeignKey{fk("C_A_FK", "t3_ID", "t1", "t1_ID")}, "")
			conv := convertFkTables(t, oracle.ToDdlImpl{}, tc.dialect, a, b, c)

			for _, tableId := range []string{"t1", "t2", "t3"} {
				assert.Equal(t, tc.expected, conv.SpSchema[tableId].ColDefs[tableId+"_ID"].T, tableId)
				assert.NotContains(t, conv.SchemaIssues[tableId].TableLevelIssues, internal.ForeignKeyTypeMismatch, tableId)
			}
			assert.Equal(t, []string{"A_B_FK"}, spFkNames(conv, "t1"))
			assert.Equal(t, []string{"B_C_FK"}, spFkNames(conv, "t2"))
			assert.Equal(t, []string{"C_A_FK"}, spFkNames(conv, "t3"))
			assert.Contains(t, conv.SchemaIssues["t1"].ColumnLevelIssues["t1_ID"], internal.ForeignKeyTypeAligned)
			assert.Contains(t, conv.SchemaIssues["t3"].ColumnLevelIssues["t3_ID"], internal.ForeignKeyTypeAligned)
			assert.NotContains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_ID"], internal.ForeignKeyTypeAligned)
		})
	}
}

// Grandchild(INT64) -> Child(NUMERIC primary key) -> Parent(INT64 primary
// key): the child gets INT64, and the grandchild, whose type may change on the
// way, ends with its own INT64 type and no ForeignKeyTypeAligned issue.
func TestSchemaToSpannerDDL_ForeignKeyNarrowingChain(t *testing.T) {
	for _, dialect := range bothDialects {
		t.Run(dialect, func(t *testing.T) {
			parent := fkTable("t1", "PARENT", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
			child := fkTable("t2", "CHILD", [][2]string{{"ID", "NUMBER"}}, nil, []schema.ForeignKey{fk("CHILD_PARENT_FK", "t2_ID", "t1", "t1_ID")}, "")
			grandchild := fkTable("t3", "GRANDCHILD", [][2]string{{"ID", "NUMBER"}, {"CHILD_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "CHILD_ID": {10}},
				[]schema.ForeignKey{fk("GRANDCHILD_CHILD_FK", "t3_CHILD_ID", "t2", "t2_ID")}, "")
			conv := convertFkTables(t, oracle.ToDdlImpl{}, dialect, parent, child, grandchild)

			assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_ID"].T)
			assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeAligned}, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_ID"])
			assert.Equal(t, fkInt64, conv.SpSchema["t3"].ColDefs["t3_CHILD_ID"].T)
			assert.Empty(t, conv.SchemaIssues["t3"].ColumnLevelIssues["t3_CHILD_ID"])
			assert.Equal(t, []string{"CHILD_PARENT_FK"}, spFkNames(conv, "t2"))
			assert.Equal(t, []string{"GRANDCHILD_CHILD_FK"}, spFkNames(conv, "t3"))
			issues := fkReportIssues(conv)
			assert.Empty(t, issues["GRANDCHILD"]["FOREIGN_KEY_TYPE_ALIGNED"])
			assert.Empty(t, issues["CHILD"]["NUMERIC_PK_NOT_SUPPORTED"])
		})
	}
}

// SQL Server (#1478): a BIGINT column referencing a DECIMAL(19,0) primary key.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesSQLServer(t *testing.T) {
	tests := []struct {
		dialect  string
		expected ddl.Type
	}{
		{constants.DIALECT_GOOGLESQL, fkNumeric},
		{constants.DIALECT_POSTGRESQL, fkVarchar},
	}
	for _, tc := range tests {
		t.Run(tc.dialect, func(t *testing.T) {
			parent := fkTable("t1", "accounts", [][2]string{{"id", "decimal"}}, map[string][]int64{"id": {19}}, nil, "")
			child := fkTable("t2", "transfers", [][2]string{{"id", "bigint"}, {"account_id", "bigint"}}, nil,
				[]schema.ForeignKey{fk("fk_transfers_accounts", "t2_account_id", "t1", "t1_id")}, "")
			conv := convertFkTables(t, sqlserver.ToDdlImpl{}, tc.dialect, parent, child)

			assert.Equal(t, tc.expected, conv.SpSchema["t1"].ColDefs["t1_id"].T)
			assert.Equal(t, tc.expected, conv.SpSchema["t2"].ColDefs["t2_account_id"].T)
			assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeAligned}, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_account_id"])
			assert.Equal(t, []string{"fk_transfers_accounts"}, spFkNames(conv, "t2"))
		})
	}
}

// PostgreSQL dialect: a unique NUMERIC column referenced by a foreign key is
// mapped to varchar with NumericPKNotSupported, keeps its unique index, and the
// referencing column gets varchar. The same holds when the unique column is
// already varchar (as #1582 maps it).
func TestSchemaToSpannerDDL_ForeignKeyToPGUniqueNumericColumn(t *testing.T) {
	parent := fkTable("t1", "CUSTOMER", [][2]string{{"ID", "NUMBER"}, {"CODE", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "CODE")
	child := fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_CODE", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}}, []schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_CODE", "t1", "t1_CODE")}, "")
	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_POSTGRESQL, parent, child)

	assert.Equal(t, fkVarchar, conv.SpSchema["t1"].ColDefs["t1_CODE"].T)
	assert.Equal(t, []internal.SchemaIssue{internal.NumericPKNotSupported}, conv.SchemaIssues["t1"].ColumnLevelIssues["t1_CODE"])
	assert.Equal(t, []string{"CUSTOMER_UK"}, spIndexNames(conv, "t1"))
	assert.Equal(t, fkVarchar, conv.SpSchema["t2"].ColDefs["t2_CUSTOMER_CODE"].T)
	assert.Equal(t, []string{"FK_ORDER_CUSTOMER"}, spFkNames(conv, "t2"))

	// The unique column is already varchar with NumericPKNotSupported, as #1582
	// maps it. Convert the parent table, map its unique column as #1582 does,
	// then restore the child table, which runs the same foreign key pass.
	conv = internal.MakeConv()
	conv.SetSchemaMode()
	conv.SpDialect = constants.DIALECT_POSTGRESQL
	conv.SrcSchema["t1"] = parent
	conv.SrcSchema["t2"] = child
	ss := common.SchemaToSpannerImpl{}
	assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, oracle.ToDdlImpl{}, parent, false))
	col := conv.SpSchema["t1"].ColDefs["t1_CODE"]
	col.T = fkVarchar
	conv.SpSchema["t1"].ColDefs["t1_CODE"] = col
	conv.SchemaIssues["t1"].ColumnLevelIssues["t1_CODE"] = []internal.SchemaIssue{internal.NumericPKNotSupported}

	assert.Nil(t, common.SrcTableToSpannerDDL(conv, oracle.ToDdlImpl{}, child, nil))
	assert.Equal(t, fkVarchar, conv.SpSchema["t2"].ColDefs["t2_CUSTOMER_CODE"].T)
	assert.Equal(t, fkVarchar, conv.SpSchema["t1"].ColDefs["t1_CODE"].T)
	assert.Equal(t, []internal.SchemaIssue{internal.NumericPKNotSupported}, conv.SchemaIssues["t1"].ColumnLevelIssues["t1_CODE"])
	assert.Equal(t, []string{"FK_ORDER_CUSTOMER"}, spFkNames(conv, "t2"))
}

// A foreign key that is still invalid is dropped: its table-level foreign key
// issues are removed (one instance each, so another foreign key keeps its own)
// and its name is freed, while the type mismatch is reported once, on the
// table.
func TestSchemaToSpannerDDL_ForeignKeyTypeMismatchDropped(t *testing.T) {
	parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
	child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_REF", "VARCHAR2"}, {"P_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "P_REF": {20}, "P_ID": {10}}, nil, "")
	bad := fk("C_P_REF_FK", "t2_P_REF", "t1", "t1_ID")
	bad.OnDelete, bad.OnUpdate, bad.IsDeferrable = "SET NULL", "CASCADE", true
	good := fk("C_P_ID_FK", "t2_P_ID", "t1", "t1_ID")
	good.OnDelete, good.OnUpdate, good.IsDeferrable = "SET NULL", "CASCADE", true
	child.ForeignKeys = []schema.ForeignKey{bad, good}

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)

	assert.Equal(t, []string{"C_P_ID_FK"}, spFkNames(conv, "t2"))
	assert.ElementsMatch(t, []internal.SchemaIssue{internal.ForeignKeyOnDelete, internal.ForeignKeyOnUpdate, internal.ForeignKeyDeferrableNotSupported, internal.ForeignKeyTypeMismatch}, conv.SchemaIssues["t2"].TableLevelIssues)
	assert.Empty(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_REF"])
	assert.NotContains(t, conv.UsedNames, "c_p_ref_fk")
	assert.Contains(t, conv.UsedNames, "c_p_id_fk")
	issues := fkReportIssues(conv)["C"]
	assert.Equal(t, []string{"Table 'C': Foreign key 'C_P_REF_FK' was not migrated, as it joins column 'P_REF' (string(20)) to column 'ID' (int64) of table 'P'. Spanner requires the columns of a foreign key to have the same type"}, issues["FOREIGN_KEY_TYPE_MISMATCH"])
	for _, category := range []string{"FOREIGN_KEY_ACTIONS", "FOREIGN_KEY_DEFERRABLE_NOT_SUPPORTED"} {
		for _, description := range issues[category] {
			assert.NotContains(t, description, "C_P_REF_FK")
		}
	}
	assert.Equal(t, 2, len(issues["FOREIGN_KEY_ACTIONS"]))
	assert.Equal(t, 1, len(issues["FOREIGN_KEY_DEFERRABLE_NOT_SUPPORTED"]))
}

// When the only table-level issue of a table is that of the dropped foreign
// key, no empty issue list is left behind.
func TestSchemaToSpannerDDL_ForeignKeyDroppedIssuesNormalized(t *testing.T) {
	parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
	bad := fk("C_P_REF_FK", "t2_P_REF", "t1", "t1_ID")
	bad.IsDeferrable = true
	child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_REF", "VARCHAR2"}}, map[string][]int64{"ID": {10}, "P_REF": {20}}, []schema.ForeignKey{bad}, "")

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)

	assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeMismatch}, conv.SchemaIssues["t2"].TableLevelIssues)
	// The parent table's issues were not touched, and are still nil.
	assert.Nil(t, conv.SchemaIssues["t1"].TableLevelIssues)
}

// PostgreSQL dialect: a non-unique index that cvtIndexes skipped because its
// key column was NUMERIC is restored once that column gets the varchar or int8
// type of the column it references.
func TestSchemaToSpannerDDL_ForeignKeyAlignedPGIndexRestored(t *testing.T) {
	varcharParent := fkTable("t1", "CUSTOMER", [][2]string{{"ID", "NUMBER"}}, nil, nil, "")
	int8Parent := fkTable("t3", "REGION", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {6}}, nil, "")
	child := fkTable("t2", "CUSTOMER_ORDER", [][2]string{{"ORDER_ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}, {"REGION_ID", "NUMBER"}, {"AMOUNT", "NUMBER"}}, map[string][]int64{"ORDER_ID": {10}},
		[]schema.ForeignKey{fk("FK_ORDER_CUSTOMER", "t2_CUSTOMER_ID", "t1", "t1_ID"), fk("FK_ORDER_REGION", "t2_REGION_ID", "t3", "t3_ID")}, "")
	child.Indexes = []schema.Index{
		{Id: "i1", Name: "ORDER_CUSTOMER_IX", Keys: []schema.Key{{ColId: "t2_CUSTOMER_ID", Order: 1}}},
		{Id: "i2", Name: "ORDER_REGION_IX", Keys: []schema.Key{{ColId: "t2_REGION_ID", Order: 1}}},
		// Still has a NUMERIC key column, so it stays skipped.
		{Id: "i3", Name: "ORDER_REGION_AMOUNT_IX", Keys: []schema.Key{{ColId: "t2_REGION_ID", Order: 1}, {ColId: "t2_AMOUNT", Order: 2}}},
	}

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_POSTGRESQL, varcharParent, int8Parent, child)

	assert.Equal(t, fkVarchar, conv.SpSchema["t2"].ColDefs["t2_CUSTOMER_ID"].T)
	assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_REGION_ID"].T)
	assert.Equal(t, []string{"ORDER_CUSTOMER_IX", "ORDER_REGION_IX"}, spIndexNames(conv, "t2"))
	assert.ElementsMatch(t, []string{"FK_ORDER_CUSTOMER", "FK_ORDER_REGION"}, spFkNames(conv, "t2"))
	for _, index := range conv.SpSchema["t2"].Indexes {
		assert.Equal(t, "t2", index.TableId)
		assert.NotEmpty(t, index.Id)
	}
}

// PostgreSQL dialect: a column that references a column changed by another
// foreign key also changes (Grandchild -> Child -> Parent).
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesPGMultiHop(t *testing.T) {
	// Tables are converted in name order: A_GRANDCHILD, B_CHILD, C_PARENT.
	parent := fkTable("t1", "C_PARENT", [][2]string{{"ID", "NUMBER"}}, nil, nil, "")
	child := fkTable("t2", "B_CHILD", [][2]string{{"ID", "NUMBER"}, {"PARENT_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "PARENT_ID": {10}},
		[]schema.ForeignKey{fk("CHILD_PARENT_FK", "t2_PARENT_ID", "t1", "t1_ID")}, "PARENT_ID")
	grandchild := fkTable("t3", "A_GRANDCHILD", [][2]string{{"ID", "NUMBER"}, {"CHILD_PARENT_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "CHILD_PARENT_ID": {12}},
		[]schema.ForeignKey{fk("GRANDCHILD_CHILD_FK", "t3_CHILD_PARENT_ID", "t2", "t2_PARENT_ID")}, "")

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_POSTGRESQL, parent, child, grandchild)

	assert.Equal(t, fkVarchar, conv.SpSchema["t1"].ColDefs["t1_ID"].T)
	assert.Equal(t, fkVarchar, conv.SpSchema["t2"].ColDefs["t2_PARENT_ID"].T)
	assert.Equal(t, fkVarchar, conv.SpSchema["t3"].ColDefs["t3_CHILD_PARENT_ID"].T)
	assert.Equal(t, []string{"CHILD_PARENT_FK"}, spFkNames(conv, "t2"))
	assert.Equal(t, []string{"GRANDCHILD_CHILD_FK"}, spFkNames(conv, "t3"))
	issues := fkReportIssues(conv)
	assert.Equal(t, 1, len(issues["A_GRANDCHILD"]["FOREIGN_KEY_TYPE_ALIGNED"]))
	assert.Equal(t, 1, len(issues["B_CHILD"]["FOREIGN_KEY_TYPE_ALIGNED"]))
}

// A changed foreign key column also changes the columns that reference it,
// whatever the order the tables are converted in.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesChain(t *testing.T) {
	// Tables are converted in name order: A_ITEM, then B_ORDER, then C_CUSTOMER.
	customers := fkTable("t1", "C_CUSTOMER", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {19}}, nil, "")
	orders := fkTable("t2", "B_ORDER", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {18}},
		[]schema.ForeignKey{fk("ORDER_CUSTOMER_FK", "t2_ID", "t1", "t1_ID")}, "")
	items := fkTable("t3", "A_ITEM", [][2]string{{"ID", "NUMBER"}, {"ORDER_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "ORDER_ID": {18}},
		[]schema.ForeignKey{fk("ITEM_ORDER_FK", "t3_ORDER_ID", "t2", "t2_ID")}, "")

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, customers, orders, items)

	assert.Equal(t, fkNumeric, conv.SpSchema["t1"].ColDefs["t1_ID"].T)
	assert.Equal(t, fkNumeric, conv.SpSchema["t2"].ColDefs["t2_ID"].T)
	assert.Equal(t, fkNumeric, conv.SpSchema["t3"].ColDefs["t3_ORDER_ID"].T)
	assert.Equal(t, fkInt64, conv.SpSchema["t3"].ColDefs["t3_ID"].T)
	issues := fkReportIssues(conv)
	assert.Equal(t, 1, len(issues["B_ORDER"]["FOREIGN_KEY_TYPE_ALIGNED"]))
	assert.Equal(t, 1, len(issues["A_ITEM"]["FOREIGN_KEY_TYPE_ALIGNED"]))
	assert.Empty(t, issues["A_ITEM"]["FOREIGN_KEY_TYPE_MISMATCH"])
}

// Auto-generated (IDENTITY) and generated columns are not changed, and a
// composite foreign key is fixed only if all of its columns can be.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesGuardrails(t *testing.T) {
	parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}, {"CODE", "VARCHAR2"}}, map[string][]int64{"ID": {19}, "CODE": {10}}, nil, "")

	t.Run("identity column", func(t *testing.T) {
		child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "P_ID": {10}},
			[]schema.ForeignKey{fk("C_P_FK", "t2_P_ID", "t1", "t1_ID")}, "")
		col := child.ColDefs["t2_P_ID"]
		col.AutoGen = ddl.AutoGenCol{Name: constants.AUTO_INCREMENT, GenerationType: constants.AUTO_INCREMENT}
		child.ColDefs["t2_P_ID"] = col
		conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)
		assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_P_ID"].T)
		assert.Equal(t, constants.IDENTITY, conv.SpSchema["t2"].ColDefs["t2_P_ID"].AutoGen.GenerationType)
		assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	})

	t.Run("generated column", func(t *testing.T) {
		child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "P_ID": {10}},
			[]schema.ForeignKey{fk("C_P_FK", "t2_P_ID", "t1", "t1_ID")}, "")
		col := child.ColDefs["t2_P_ID"]
		col.GeneratedColumn = ddl.GeneratedColumn{IsPresent: true, Value: ddl.Expression{Statement: "ID + 1"}, Type: ddl.GeneratedColStored}
		child.ColDefs["t2_P_ID"] = col
		conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)
		assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_P_ID"].T)
		assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
	})

	t.Run("composite foreign key", func(t *testing.T) {
		// P_ID could get NUMERIC, but P_CODE (int64) cannot match CODE
		// (string), so neither column changes, and the foreign key is
		// reported once.
		child := fkTable("t2", "C", [][2]string{{"ID", "NUMBER"}, {"P_ID", "NUMBER"}, {"P_CODE", "NUMBER"}}, map[string][]int64{"ID": {10}, "P_ID": {10}, "P_CODE": {10}},
			[]schema.ForeignKey{{Id: "C_P_FK", Name: "C_P_FK", ColIds: []string{"t2_P_ID", "t2_P_CODE"}, ReferTableId: "t1", ReferColumnIds: []string{"t1_ID", "t1_CODE"}}}, "")
		conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)
		assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_P_ID"].T)
		assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_P_CODE"].T)
		assert.Empty(t, conv.SpSchema["t2"].ForeignKeys)
		assert.Empty(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_ID"])
		assert.Empty(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_CODE"])
		assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeMismatch}, conv.SchemaIssues["t2"].TableLevelIssues)
		assert.Equal(t, []string{"Table 'C': Foreign key 'C_P_FK' was not migrated, as it joins column 'P_ID' (int64) to column 'ID' (numeric) and column 'P_CODE' (int64) to column 'CODE' (string(10)) of table 'P'. Spanner requires the columns of a foreign key to have the same type"},
			fkReportIssues(conv)["C"]["FOREIGN_KEY_TYPE_MISMATCH"])
	})
}

// PostgreSQL dialect: a NUMERIC primary key column, already mapped to varchar
// (NumericPKNotSupported), that references an int8 column gets int8, and the
// stale NumericPKNotSupported warning is removed.
func TestSchemaToSpannerDDL_ForeignKeyPGNumericPrimaryKeyToInt64(t *testing.T) {
	parent := fkTable("t1", "ACCOUNT", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
	// A 1:1 table whose primary key is also a foreign key.
	child := fkTable("t2", "ACCOUNT_DETAIL", [][2]string{{"ACCOUNT_ID", "NUMBER"}}, nil,
		[]schema.ForeignKey{fk("DETAIL_ACCOUNT_FK", "t2_ACCOUNT_ID", "t1", "t1_ID")}, "")

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_POSTGRESQL, parent, child)

	assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_ACCOUNT_ID"].T)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeAligned}, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_ACCOUNT_ID"])
	assert.Equal(t, []string{"DETAIL_ACCOUNT_FK"}, spFkNames(conv, "t2"))
	assert.Empty(t, fkReportIssues(conv)["ACCOUNT_DETAIL"]["NUMERIC_PK_NOT_SUPPORTED"])
}

// Cyclic foreign keys and a column referencing columns of different types do
// not make the pass change types back and forth.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesCyclesAndConflicts(t *testing.T) {
	t.Run("2-table cycle", func(t *testing.T) {
		a := fkTable("t1", "A", [][2]string{{"ID", "NUMBER"}, {"B_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "B_ID": {10}},
			[]schema.ForeignKey{fk("A_B_FK", "t1_B_ID", "t2", "t2_A_ID")}, "B_ID")
		b := fkTable("t2", "B", [][2]string{{"ID", "NUMBER"}, {"A_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "A_ID": {20}},
			[]schema.ForeignKey{fk("B_A_FK", "t2_A_ID", "t1", "t1_B_ID")}, "A_ID")
		conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, a, b)
		assert.Equal(t, fkNumeric, conv.SpSchema["t1"].ColDefs["t1_B_ID"].T)
		assert.Equal(t, fkNumeric, conv.SpSchema["t2"].ColDefs["t2_A_ID"].T)
		assert.Equal(t, []string{"A_B_FK"}, spFkNames(conv, "t1"))
		assert.Equal(t, []string{"B_A_FK"}, spFkNames(conv, "t2"))
	})

	t.Run("conflicting referenced types", func(t *testing.T) {
		p1 := fkTable("t1", "P1", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
		p2 := fkTable("t2", "P2", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {20}}, nil, "")
		child := fkTable("t3", "C", [][2]string{{"ID", "NUMBER"}, {"REF", "NUMBER"}}, map[string][]int64{"ID": {10}, "REF": {10}},
			[]schema.ForeignKey{fk("C_P1_FK", "t3_REF", "t1", "t1_ID"), fk("C_P2_FK", "t3_REF", "t2", "t2_ID")}, "")
		conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, p1, p2, child)
		assert.Equal(t, fkInt64, conv.SpSchema["t3"].ColDefs["t3_REF"].T)
		assert.Equal(t, []string{"C_P1_FK"}, spFkNames(conv, "t3"))
		assert.Equal(t, 1, countIssue(conv.SchemaIssues["t3"].TableLevelIssues, internal.ForeignKeyTypeMismatch))
		assert.Empty(t, conv.SchemaIssues["t3"].ColumnLevelIssues["t3_REF"])
	})
}

// A changed column type replaces the warnings of its original type mapping,
// and the row size limit is checked again.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesIssuesAndRowLimit(t *testing.T) {
	parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
	// NUMBER without precision maps to NUMERIC with a Numeric warning (values
	// may not fit NUMERIC). The string columns put the row just over the limit
	// with NUMERIC (22 bytes), and just under it with INT64 (8 bytes).
	cols := [][2]string{{"ID", "NUMBER"}, {"P_ID", "NUMBER"}}
	mods := map[string][]int64{"ID": {10}}
	for i := 0; i < 639; i++ {
		cols = append(cols, [2]string{fmt.Sprintf("S%d", i), "VARCHAR2"})
	}
	cols = append(cols, [2]string{"LAST", "VARCHAR2"})
	mods["LAST"] = []int64{ddl.StringMaxLength - 10}
	child := fkTable("t2", "C", cols, mods, []schema.ForeignKey{fk("C_P_FK", "t2_P_ID", "t1", "t1_ID")}, "")

	// Without the foreign key, the column keeps its warning and the row is too large.
	noFk := child
	noFk.ForeignKeys = nil
	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, noFk)
	assert.Equal(t, []internal.SchemaIssue{internal.Numeric}, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_ID"])
	assert.Contains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.RowLimitExceeded)

	conv = convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)
	assert.Equal(t, fkInt64, conv.SpSchema["t2"].ColDefs["t2_P_ID"].T)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyTypeAligned}, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_P_ID"])
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.RowLimitExceeded)
}

// A table without a primary key gets one from its unique index before foreign
// key types are aligned, so the promoted key column is aligned like any other.
func TestSchemaToSpannerDDL_ForeignKeyColumnTypesAfterPrimaryKeyPromotion(t *testing.T) {
	parent := fkTable("t1", "P", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {19}}, nil, "")
	child := fkTable("t2", "C", [][2]string{{"P_ID", "NUMBER"}}, map[string][]int64{"P_ID": {10}},
		[]schema.ForeignKey{fk("C_P_FK", "t2_P_ID", "t1", "t1_ID")}, "P_ID")
	child.PrimaryKeys = nil

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)

	assert.Equal(t, []string{"t2_P_ID"}, conv.UniquePKey["t2"])
	assert.Equal(t, []ddl.IndexKey{{ColId: "t2_P_ID", Order: 1}}, conv.SpSchema["t2"].PrimaryKeys)
	assert.Empty(t, conv.SpSchema["t2"].Indexes)
	assert.Equal(t, fkNumeric, conv.SpSchema["t2"].ColDefs["t2_P_ID"].T)
	assert.Equal(t, []string{"C_P_FK"}, spFkNames(conv, "t2"))
}

// Restoring a table (SrcTableToSpannerDDL) also aligns the foreign keys from
// and to that table, and drops the ones that are still invalid.
func TestSrcTableToSpannerDDL_ForeignKeyColumnTypes(t *testing.T) {
	parent := fkTable("t1", "CUSTOMERS", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {19}}, nil, "")
	child := fkTable("t2", "ORDERS", [][2]string{{"ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}, {"CUSTOMER_REF", "VARCHAR2"}}, map[string][]int64{"ID": {10}, "CUSTOMER_ID": {18}, "CUSTOMER_REF": {20}},
		[]schema.ForeignKey{fk("ORDERS_CUSTOMER_FK", "t2_CUSTOMER_ID", "t1", "t1_ID"), fk("ORDERS_CUSTOMER_REF_FK", "t2_CUSTOMER_REF", "t1", "t1_ID")}, "")

	for _, restored := range []string{"parent", "child"} {
		t.Run("restore "+restored, func(t *testing.T) {
			conv := internal.MakeConv()
			conv.SetSchemaMode()
			conv.SpDialect = constants.DIALECT_GOOGLESQL
			conv.SrcSchema["t1"] = parent
			conv.SrcSchema["t2"] = child
			ss := common.SchemaToSpannerImpl{}
			// The other table is already converted; the restored one is not.
			table := parent
			if restored == "parent" {
				assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, oracle.ToDdlImpl{}, child, true))
			} else {
				table = child
				assert.Nil(t, ss.SchemaToSpannerDDLHelper(conv, oracle.ToDdlImpl{}, parent, true))
			}

			assert.Nil(t, common.SrcTableToSpannerDDL(conv, oracle.ToDdlImpl{}, table, nil))

			assert.Equal(t, fkNumeric, conv.SpSchema["t2"].ColDefs["t2_CUSTOMER_ID"].T)
			assert.Equal(t, []string{"ORDERS_CUSTOMER_FK"}, spFkNames(conv, "t2"))
			assert.Contains(t, conv.SchemaIssues["t2"].ColumnLevelIssues["t2_CUSTOMER_ID"], internal.ForeignKeyTypeAligned)
			assert.Equal(t, 1, countIssue(conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch))
		})
	}
}

// Restoring a table clears a ForeignKeyTypeMismatch issue that no longer
// applies: the foreign key from the restored table is now valid.
func TestSrcTableToSpannerDDL_ClearsStaleForeignKeyTypeMismatch(t *testing.T) {
	parent := fkTable("t1", "CUSTOMERS", [][2]string{{"ID", "NUMBER"}}, map[string][]int64{"ID": {10}}, nil, "")
	child := fkTable("t2", "ORDERS", [][2]string{{"ID", "NUMBER"}, {"CUSTOMER_ID", "NUMBER"}}, map[string][]int64{"ID": {10}, "CUSTOMER_ID": {10}},
		[]schema.ForeignKey{fk("ORDERS_CUSTOMER_FK", "t2_CUSTOMER_ID", "t1", "t1_ID")}, "")

	conv := convertFkTables(t, oracle.ToDdlImpl{}, constants.DIALECT_GOOGLESQL, parent, child)
	assert.Equal(t, []string{"ORDERS_CUSTOMER_FK"}, spFkNames(conv, "t2"))
	// The referencing table carries a mismatch left from an earlier state,
	// e.g. before the referenced table was dropped and restored.
	issues := conv.SchemaIssues["t2"]
	issues.TableLevelIssues = append(issues.TableLevelIssues, internal.ForeignKeyTypeMismatch)
	conv.SchemaIssues["t2"] = issues
	spTable := conv.SpSchema["t2"]
	spTable.ForeignKeys = nil
	conv.SpSchema["t2"] = spTable
	delete(conv.UsedNames, "orders_customer_fk")
	delete(conv.SpSchema, "t1")

	assert.Nil(t, common.SrcTableToSpannerDDL(conv, oracle.ToDdlImpl{}, parent, nil))

	assert.Equal(t, []string{"ORDERS_CUSTOMER_FK"}, spFkNames(conv, "t2"))
	assert.NotContains(t, conv.SchemaIssues["t2"].TableLevelIssues, internal.ForeignKeyTypeMismatch)
}
