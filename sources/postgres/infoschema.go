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
	"database/sql"
	"errors"
	"fmt"
	"math/bits"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"time"

	"cloud.google.com/go/civil"
	// Used via database/sql; imported directly only to read the SQLSTATE off a
	// server error, see sqlState.
	"github.com/lib/pq"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

// Type names are longest-first so "int8" isn't matched as "int".
const (
	pgStringType = `(?:character varying|character|varchar|bpchar|char|text|name)`
	pgNumberType = `(?:double precision|numeric|decimal|real|float4|float8|float|bigint|smallint|integer|int2|int4|int8|int)`
	pgTypeSuffix = `(?:\([0-9, ]+\))?(?:\[\])?`
)

// 'NEW'::character varying -> 'NEW'
var pgStringCastRegex = regexp.MustCompile(
	`('(?:[^']|'')*')::(?:pg_catalog\.)?` + pgStringType + pgTypeSuffix)

// '9000000000'::bigint -> 9000000000, quotes included.
var pgQuotedNumberCastRegex = regexp.MustCompile(
	`'(-?\d+(?:\.\d+)?)'::(?:pg_catalog\.)?` + pgNumberType + pgTypeSuffix)

// (0)::numeric -> (0). The leading char is captured, and put back by replace,
// because RE2 has no lookbehind to stop "col1::text" matching the literal 1.
var pgNumberCastRegex = regexp.MustCompile(
	`(^|[^\w$.'])(\(-?\d+(?:\.\d+)?\)|-?\d+(?:\.\d+)?)::(?:pg_catalog\.)?` + pgNumberType + pgTypeSuffix)

// stripLiteralCasts drops casts that only decorate a literal. Casts on columns,
// and casts that change the type, are kept: dropping those would change what the
// expression computes. PostgreSQL stores and dumps defaults with these casts:
//
//	status varchar(10) DEFAULT 'NEW'  -> 'NEW'::character varying -> 'NEW'
//	big bigint DEFAULT 9000000000     -> '9000000000'::bigint      -> 9000000000
//	price numeric DEFAULT 0::numeric  -> (0)::numeric              -> (0)
//	e int GENERATED ALWAYS AS (a + (-1)) STORED -> (a + '-1'::integer) -> (a + -1)
func stripLiteralCasts(expr string) string {
	expr = pgStringCastRegex.ReplaceAllString(expr, "$1")
	expr = pgQuotedNumberCastRegex.ReplaceAllString(expr, "$1")
	return pgNumberCastRegex.ReplaceAllString(expr, "$1$2")
}

// (sku)::text from the live database, sku::text from pg_dump.
var pgColumnTextCastRegex = regexp.MustCompile(`(^|[^\w$.'])(?:\((\w+)\)|(\w+))::text\b`)

// stripColumnTextCasts drops the ::text PostgreSQL adds to a varchar or text
// column inside an expression. The cast changes nothing, but GoogleSQL rejects
// "::". Casts on other column types are kept. With sku varchar(20) and n int:
//
//	GENERATED ALWAYS AS (upper(sku)) STORED      -> upper((sku)::text)      -> upper(sku)
//	GENERATED ALWAYS AS ((n)::text || sku) STORED -> ((n)::text || (sku)::text) -> ((n)::text || sku)
func stripColumnTextCasts(expr string, colDefs map[string]schema.Column) string {
	textCols := map[string]bool{}
	for _, cd := range colDefs {
		switch cd.Type.Name {
		case "character varying", "varchar", "text":
			textCols[cd.Name] = len(cd.Type.ArrayBounds) == 0
		}
	}
	return pgColumnTextCastRegex.ReplaceAllStringFunc(expr, func(m string) string {
		sm := pgColumnTextCastRegex.FindStringSubmatch(m)
		if col := sm[2] + sm[3]; textCols[col] {
			return sm[1] + col
		}
		return m
	})
}

// InfoSchemaImpl postgres specific implementation for InfoSchema.
type InfoSchemaImpl struct {
	Db                 *sql.DB
	MigrationProjectId string
	SourceProfile      profiles.SourceProfile
	TargetProfile      profiles.TargetProfile
}

// GetToDdl function below implement the common.InfoSchema interface.
func (isi InfoSchemaImpl) GetToDdl() common.ToDdl {
	return ToDdlImpl{}
}

// GetTableName returns table name.
func (isi InfoSchemaImpl) GetTableName(schema string, tableName string) string {
	return tableName
}

// GetRowsFromTable returns a sql Rows object for a table.
func (isi InfoSchemaImpl) GetRowsFromTable(conv *internal.Conv, tableId string) (interface{}, error) {
	// PostgreSQL schema and name can be arbitrary strings.
	// Ideally we would pass schema/name as a query parameter,
	// but PostgreSQL doesn't support this. So we quote it instead.
	extractionTableName, err := isi.getExtractionTableName(conv.SrcSchema[tableId].Schema, conv.SrcSchema[tableId].Name)
	if err != nil {
		return nil, err
	}
	q := fmt.Sprintf(`SELECT * FROM %s;`, extractionTableName)
	rows, err := isi.Db.Query(q)
	if err != nil {
		return nil, err
	}
	return rows, err
}

// ProcessDataRows performs data conversion for source database
// 'db'. For each table, we extract data using a "SELECT *" query,
// convert the data to Spanner data (based on the source and Spanner
// schemas), and write it to Spanner.  If we can't get/process data
// for a table, we skip that table and process the remaining tables.
//
// Note that the database/sql library has a somewhat complex model for
// returning data from rows.Scan. Scalar values can be returned using
// the native value used by the underlying driver (by passing
// *interface{} to rows.Scan), or they can be converted to specific go
// types. Array values are always returned as []byte, a string
// encoding of the array values. This string encoding is
// database/driver specific. For example, for PostgreSQL, array values
// are returned in the form "{v1,v2,..,vn}", where each v1,v2,...,vn
// is a PostgreSQL encoding of the respective array value.
//
// We choose to do all type conversions explicitly ourselves so that
// we can generate more targeted error messages: hence we pass
// *interface{} parameters to row.Scan.
func (isi InfoSchemaImpl) ProcessData(conv *internal.Conv, tableId string, srcSchema schema.Table, colIds []string, spSchema ddl.CreateTable, additionalAttributes internal.AdditionalDataAttributes) error {
	srcTableName := conv.SrcSchema[tableId].Name
	rowsInterface, err := isi.GetRowsFromTable(conv, tableId)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("Couldn't get data for table %s : err = %s", srcTableName, err))
		return err
	}
	rows := rowsInterface.(*sql.Rows)
	defer rows.Close()
	srcCols, _ := rows.Columns()
	v, iv := buildVals(len(srcCols))
	colNameIdMap := internal.GetSrcColNameIdMap(conv.SrcSchema[tableId])
	for rows.Next() {
		err := rows.Scan(iv...)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Couldn't process sql data row: %s", err))
			// Scan failed, so we don't have any data to add to bad rows.
			conv.StatsAddBadRow(srcTableName, conv.DataMode())
			continue
		}
		newValues, err1 := common.PrepareValues(conv, tableId, colNameIdMap, colIds, srcCols, v)
		cvtCols, cvtVals, err2 := convertSQLRow(conv, tableId, colIds, srcSchema, spSchema, newValues)
		if err1 != nil || err2 != nil {
			conv.Unexpected(fmt.Sprintf("Couldn't process sql data row: %s", err))
			conv.StatsAddBadRow(srcTableName, conv.DataMode())
			conv.CollectBadRow(srcTableName, srcCols, valsToStrings(v))
			continue
		}
		conv.WriteRow(srcTableName, conv.SpSchema[tableId].Name, cvtCols, cvtVals)
	}
	return nil
}

// ConvertSQLRow performs data conversion for a single row of data
// returned from a 'SELECT *' query. ConvertSQLRow assumes that
// srcCols, spCols and srcVals all have the same length. Note that
// ConvertSQLRow returns cols as well as converted values. This is
// because cols can change when we add a column (synthetic primary
// key) or because we drop columns (handling of NULL values).
func convertSQLRow(conv *internal.Conv, tableId string, colIds []string, srcSchema schema.Table, spSchema ddl.CreateTable, srcVals []interface{}) ([]string, []interface{}, error) {
	var vs []interface{}
	var cs []string
	for i, colId := range colIds {
		srcCd, ok1 := srcSchema.ColDefs[colId]
		spCd, ok2 := spSchema.ColDefs[colId]
		if !ok1 || !ok2 {
			return nil, nil, fmt.Errorf("data conversion: can't find schema for column id %s of table %s", colId, conv.SrcSchema[tableId].Name)
		}
		if spCd.GeneratedColumn.IsPresent {
			continue // Spanner will automatically compute generated columns.
		}
		if srcVals[i] == nil {
			continue // Skip NULL values (nil is used by database/sql to represent NULL values).
		}
		var spVal interface{}
		var err error
		if spCd.T.IsArray {
			spVal, err = cvtSQLArray(conv, srcCd, spCd, srcVals[i])
		} else {
			spVal, err = cvtSQLScalar(conv, srcCd, spCd, srcVals[i])
		}
		if err != nil { // Skip entire row if we hit error.
			return nil, nil, fmt.Errorf("can't convert sql data for column id %s of table %s: %w", colIds, conv.SrcSchema[tableId].Name, err)
		}
		vs = append(vs, spVal)
		cs = append(cs, spCd.Name)
	}
	if aux, ok := conv.SyntheticPKeys[tableId]; ok {
		cs = append(cs, conv.SpSchema[tableId].ColDefs[aux.ColId].Name)
		vs = append(vs, fmt.Sprintf("%d", int64(bits.Reverse64(uint64(aux.Sequence)))))
		aux.Sequence++
		conv.SyntheticPKeys[tableId] = aux
	}
	return cs, vs, nil
}

// GetRowCount with number of rows in each table.
func (isi InfoSchemaImpl) GetRowCount(table common.SchemaAndName) (int64, error) {
	// PostgreSQL schema and name can be arbitrary strings.
	// Ideally we would pass schema/name as a query parameter,
	// but PostgreSQL doesn't support this. So we quote it instead.
	extractionTableName, err := isi.getExtractionTableName(table.Schema, table.Name)
	if err != nil {
		return 0, err
	}
	q := fmt.Sprintf(`SELECT COUNT(*) FROM %s;`, extractionTableName)
	rows, err := isi.Db.Query(q)
	if err != nil {
		return 0, err
	}
	defer rows.Close()
	var count int64
	if rows.Next() {
		err := rows.Scan(&count)
		return count, err
	}
	return 0, nil //Check if 0 is ok to return
}

// GetTables return list of tables in the selected database.
// TODO: All of the queries to get tables and table data should be in
// a single transaction to ensure we obtain a consistent snapshot of
// schema information and table data (pg_dump does something
// similar).
func (isi InfoSchemaImpl) GetTables() ([]common.SchemaAndName, error) {
	q := "SELECT table_schema, table_name FROM information_schema.tables where table_type = 'BASE TABLE' and table_schema = $1"
	rows, err := isi.Db.Query(q, constants.PG_DEFAULT_SCHEMA)
	if err != nil {
		return nil, fmt.Errorf("couldn't get tables: %w", err)
	}
	defer rows.Close()
	var tableSchema, tableName string
	var tables []common.SchemaAndName
	for rows.Next() {
		rows.Scan(&tableSchema, &tableName)
		tables = append(tables, common.SchemaAndName{Schema: tableSchema, Name: tableName})
	}
	return tables, nil
}

// GetNonPublicTables returns the skipped non-public tables, excluding partitions of public partitioned tables.
func (isi InfoSchemaImpl) GetNonPublicTables() ([]common.SchemaAndName, error) {
	q := `SELECT t.table_schema, t.table_name FROM information_schema.tables t
	      WHERE t.table_type = 'BASE TABLE'
	      AND t.table_schema NOT IN ($1, 'pg_catalog', 'information_schema')
	      AND NOT EXISTS (
	        WITH RECURSIVE ancestors(oid) AS (
	          SELECT inhparent FROM pg_catalog.pg_inherits
	          WHERE inhrelid = format('%I.%I', t.table_schema, t.table_name)::regclass
	          UNION
	          SELECT i.inhparent FROM ancestors a JOIN pg_catalog.pg_inherits i ON i.inhrelid = a.oid)
	        SELECT 1 FROM ancestors a
	        JOIN pg_catalog.pg_class p ON p.oid = a.oid
	        JOIN pg_catalog.pg_namespace n ON n.oid = p.relnamespace
	        WHERE p.relkind = 'p' AND n.nspname = $1)
	      ORDER BY t.table_schema, t.table_name`
	rows, err := isi.Db.Query(q, constants.PG_DEFAULT_SCHEMA)
	if err != nil {
		return nil, fmt.Errorf("couldn't get non-public tables: %w", err)
	}
	defer rows.Close()
	var tableSchema, tableName string
	var tables []common.SchemaAndName
	for rows.Next() {
		if err := rows.Scan(&tableSchema, &tableName); err != nil {
			return nil, fmt.Errorf("couldn't scan non-public tables: %w", err)
		}
		tables = append(tables, common.SchemaAndName{Schema: tableSchema, Name: tableName})
	}
	return tables, rows.Err()
}

// GetInheritedTables returns, for each child table, the parent tables it
// directly inherits from. Parents can be regular or foreign tables; declarative
// partitions (relkind 'p') are excluded.
func (isi InfoSchemaImpl) GetInheritedTables(conv *internal.Conv) (map[string][]string, error) {
	q := `SELECT cn.nspname AS child_schema, c.relname AS child_name,
	             pn.nspname AS parent_schema, p.relname AS parent_name
	      FROM pg_catalog.pg_inherits i
	      JOIN pg_catalog.pg_class c ON c.oid = i.inhrelid
	      JOIN pg_catalog.pg_namespace cn ON cn.oid = c.relnamespace
	      JOIN pg_catalog.pg_class p ON p.oid = i.inhparent
	      JOIN pg_catalog.pg_namespace pn ON pn.oid = p.relnamespace
	      WHERE p.relkind IN ('r', 'f')
	      ORDER BY c.relname, i.inhseqno`
	rows, err := isi.Db.Query(q)
	if err != nil {
		return nil, fmt.Errorf("couldn't get table inheritance information: %w", err)
	}
	defer rows.Close()
	inherited := make(map[string][]string)
	for rows.Next() {
		var childSchema, childName, parentSchema, parentName string
		if err := rows.Scan(&childSchema, &childName, &parentSchema, &parentName); err != nil {
			return nil, fmt.Errorf("couldn't scan table inheritance information: %w", err)
		}
		if childSchema != constants.PG_DEFAULT_SCHEMA {
			continue
		}
		if parentSchema != constants.PG_DEFAULT_SCHEMA {
			// The parent is not migrated, so the child is migrated standalone.
			conv.AddNonPublicRef(isi.GetTableName(childSchema, childName), parentSchema, parentName)
			logger.Log.Warn(fmt.Sprintf("%s.%s inherits from %s.%s, which is outside the %s schema and will not be migrated; treating it as a standalone table", childSchema, childName, parentSchema, parentName, constants.PG_DEFAULT_SCHEMA))
			continue
		}
		child := isi.GetTableName(childSchema, childName)
		inherited[child] = append(inherited[child], isi.GetTableName(parentSchema, parentName))
	}
	return inherited, rows.Err()
}

// GetColumns returns a list of Column objects and names
func (isi InfoSchemaImpl) GetColumns(conv *internal.Conv, table common.SchemaAndName, constraints map[string][]string, primaryKeys []string) (map[string]schema.Column, []string, error) {
	// is_generated and generation_expression exist on every PostgreSQL version;
	// before 12 they are always NEVER and NULL. collation_name is the collation
	// of a column declared with a collation other than the database default
	// (e.g. COLLATE "de-DE-x-icu"), and NULL otherwise.
	q := `SELECT c.column_name, c.data_type, e.data_type, c.is_nullable, c.column_default, c.character_maximum_length, c.numeric_precision, c.numeric_scale, c.is_generated, c.generation_expression, c.collation_name
              FROM information_schema.COLUMNS c LEFT JOIN information_schema.element_types e
                 ON ((c.table_catalog, c.table_schema, c.table_name, 'TABLE', c.dtd_identifier)
                     = (e.object_catalog, e.object_schema, e.object_name, e.object_type, e.collection_type_identifier))
              where table_schema = $1 and table_name = $2 ORDER BY c.ordinal_position;`
	serialCols := isi.getSerialColumns(conv, table)
	virtualCols := isi.getVirtualColumns(conv, table)
	identityCols := isi.getIdentityColumns(conv, table)
	cols, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get schema for table %s.%s: %s", table.Schema, table.Name, err)
	}
	defer cols.Close()
	colDefs := make(map[string]schema.Column)
	var colIds []string
	var colName, dataType, isNullable string
	var colDefault, elementDataType, isGenerated, generationExpression, collation sql.NullString
	var charMaxLen, numericPrecision, numericScale sql.NullInt64
	for cols.Next() {
		err := cols.Scan(&colName, &dataType, &elementDataType, &isNullable, &colDefault, &charMaxLen, &numericPrecision, &numericScale, &isGenerated, &generationExpression, &collation)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		ignored := schema.Ignored{}
		for _, c := range constraints[colName] {
			// c can be UNIQUE, PRIMARY KEY, FOREIGN KEY,
			// or CHECK (based on msql, sql server, postgres docs).
			// We've already filtered out PRIMARY KEY.
			switch c {
			case "CHECK":
				ignored.Check = true
			case "FOREIGN KEY", "PRIMARY KEY", "UNIQUE":
				// Nothing to do here -- these are handled elsewhere.
			}
		}
		isSerialColumn := slices.Contains(serialCols, colName)
		isIdentityColumn := slices.Contains(identityCols, colName)

		ty := toType(dataType, elementDataType, charMaxLen, numericPrecision, numericScale)
		var defaultVal ddl.DefaultValue
		// A serial column's default is nextval('t_id_seq'::regclass). It isn't
		// copied: the column is migrated as auto-generated instead (AutoGen below).
		if colDefault.Valid && !isSerialColumn {
			defaultVal = ddl.DefaultValue{
				IsPresent: true,
				Value: ddl.Expression{
					ExpressionId: internal.GenerateExpressionId(),
					Statement:    common.SanitizeExpressionsValue(stripLiteralCasts(colDefault.String), ty.Name, false),
				},
			}
		}
		var generatedCol ddl.GeneratedColumn
		// is_generated is ALWAYS for a GENERATED ALWAYS AS (expr) column and NEVER
		// for every other column. Identity columns are reported in is_identity.
		if isGenerated.Valid && isGenerated.String == "ALWAYS" && generationExpression.Valid {
			generatedCol = ddl.GeneratedColumn{
				IsPresent: true,
				Type:      toGeneratedColType(slices.Contains(virtualCols, colName)),
				Value: ddl.Expression{
					ExpressionId: internal.GenerateExpressionId(),
					Statement:    common.SanitizeExpressionsValue(stripLiteralCasts(generationExpression.String), ty.Name, true),
				},
			}
		}

		colId := internal.GenerateColumnId()
		c := schema.Column{
			Id:              colId,
			Name:            colName,
			Type:            ty,
			NotNull:         common.ToNotNull(conv, isNullable),
			Ignored:         ignored,
			AutoGen:         toAutoGen(isSerialColumn || isIdentityColumn),
			DefaultValue:    defaultVal,
			GeneratedColumn: generatedCol,
			Collation:       nonByteOrderCollation(collation.String),
		}
		colDefs[colId] = c
		colIds = append(colIds, colId)
	}
	// Done after the loop, as an expression can reference a later column.
	for id, cd := range colDefs {
		if cd.GeneratedColumn.IsPresent {
			cd.GeneratedColumn.Value.Statement = stripColumnTextCasts(cd.GeneratedColumn.Value.Statement, colDefs)
			colDefs[id] = cd
		}
	}
	if len(serialCols) > 0 || len(identityCols) > 0 {
		seqOpts := isi.getSequenceOptions(conv, table)
		for id, cd := range colDefs {
			if opts, ok := seqOpts[cd.Name]; ok && cd.AutoGen.GenerationType == constants.SERIAL {
				cd.IdentitySeed, cd.IdentityIncrement = opts.start, opts.increment
				colDefs[id] = cd
			}
		}
	}
	return colDefs, colIds, nil
}

// sequenceOptions holds the start value and increment of a column's sequence.
type sequenceOptions struct {
	start, increment string
}

// getSequenceOptions returns, by column name, the start value and increment of
// the sequences behind the table's serial and identity columns. Spanner
// identity columns have no increment and generate bit-reversed values, so these
// are only reported, not migrated.
func (isi InfoSchemaImpl) getSequenceOptions(conv *internal.Conv, table common.SchemaAndName) map[string]sequenceOptions {
	q := `SELECT a.attname, s.seqstart::text, s.seqincrement::text FROM pg_attribute a
        JOIN pg_sequence s ON s.seqrelid = pg_get_serial_sequence(a.attrelid::regclass::text, a.attname)::regclass
        WHERE a.attrelid = $1::regclass AND a.attnum > 0 AND NOT a.attisdropped;`
	rows, err := isi.Db.Query(q, table.Schema+"."+table.Name)
	if err != nil {
		// pg_sequence is absent before PG 10.
		if sqlState(err) == undefinedTable {
			return nil
		}
		conv.Unexpected(fmt.Sprintf("Couldn't get sequence start value and increment for table %s.%s: %s", table.Schema, table.Name, err))
		return nil
	}
	defer rows.Close()
	res := make(map[string]sequenceOptions)
	for rows.Next() {
		var colName string
		var opts sequenceOptions
		if err := rows.Scan(&colName, &opts.start, &opts.increment); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan sequence options for table %s.%s: %s", table.Schema, table.Name, err))
			continue
		}
		res[colName] = opts
	}
	return res
}

// getVirtualColumns returns a table's VIRTUAL generated columns (PostgreSQL 18+).
// information_schema cannot distinguish VIRTUAL from STORED; pg_attribute can.
func (isi InfoSchemaImpl) getVirtualColumns(conv *internal.Conv, table common.SchemaAndName) []string {
	q := `SELECT attname FROM pg_attribute
              WHERE attrelid = $1::regclass AND attnum > 0 AND attgenerated = 'v';`
	rows, err := isi.Db.Query(q, table.Schema+"."+table.Name)
	if err != nil {
		// attgenerated is absent before PG 12, where no column can be virtual.
		if sqlState(err) == undefinedColumn {
			return nil
		}
		conv.Unexpected(fmt.Sprintf("Couldn't get information about virtual columns for table %s.%s: %s", table.Schema, table.Name, err))
		return nil
	}
	defer rows.Close()
	var virtualCols []string
	for rows.Next() {
		var colName string
		if err := rows.Scan(&colName); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan virtual column for table %s.%s: %s", table.Schema, table.Name, err))
			return virtualCols
		}
		virtualCols = append(virtualCols, colName)
	}
	return virtualCols
}

// undefinedColumn is the SQLSTATE for a reference to a column that doesn't exist.
const undefinedColumn = "42703"

// undefinedTable is the SQLSTATE for a reference to a table that doesn't exist.
const undefinedTable = "42P01"

// sqlState returns the SQLSTATE of a Postgres server error, or "" if err didn't
// come from the server.
func sqlState(err error) string {
	var coded interface{ SQLState() string }
	if errors.As(err, &coded) {
		return coded.SQLState()
	}
	var pqErr *pq.Error
	if errors.As(err, &pqErr) {
		return string(pqErr.Code)
	}
	return ""
}

// getIdentityColumns returns the columns of table declared GENERATED ALWAYS /
// BY DEFAULT AS IDENTITY. These have no nextval() default to detect: Postgres
// records them in pg_attribute.attidentity ('a' or 'd') and reports a NULL
// column_default. Postgres already restricts identity to smallint/integer/
// bigint; the type filter just keeps that in step with Spanner, whose identity
// columns must be INT64.
func (isi InfoSchemaImpl) getIdentityColumns(conv *internal.Conv, table common.SchemaAndName) []string {
	identityColsQuery := `SELECT a.attname FROM pg_attribute a
        WHERE attrelid = $1::regclass AND attnum > 0
        AND a.atttypid = ANY ('{int,int8,int2}'::regtype[])
        AND a.attidentity IN ('a', 'd');`
	identityColsResult, err := isi.Db.Query(identityColsQuery, table.Schema+"."+table.Name)
	if err != nil {
		if sqlState(err) == undefinedColumn {
			return []string{}
		}

		conv.Unexpected(fmt.Sprintf("Couldn't get information about identity columns for table %s.%s: %s", table.Schema, table.Name, err))
		return []string{}
	}
	defer identityColsResult.Close()
	identityCols := []string{}
	var identityColName string
	for identityColsResult.Next() {
		identityColsResult.Scan(&identityColName)
		identityCols = append(identityCols, identityColName)
	}
	return identityCols
}

func (isi InfoSchemaImpl) getSerialColumns(conv *internal.Conv, table common.SchemaAndName) []string {
	serialColsQuery := `SELECT a.attname FROM pg_attribute a
        WHERE  attrelid = $1::regclass AND attnum > 0 AND a.atttypid = ANY ('{int,int8,int2}'::regtype[]) AND EXISTS (
            SELECT FROM pg_attrdef ad
            WHERE  ad.adrelid = a.attrelid
            AND    ad.adnum   = a.attnum
            AND    pg_get_expr(ad.adbin, ad.adrelid) = 'nextval('''
                || (pg_get_serial_sequence(a.attrelid::regclass::text, a.attname))::regclass
                || '''::regclass)'
        );`
	serialColsResult, err := isi.Db.Query(serialColsQuery, table.Schema + "." + table.Name)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("Couldn't get information about serial columns for table %s.%s: %s", table.Schema, table.Name, err))
		return []string{}
	}
	defer serialColsResult.Close()
	serialCols := []string{}
	var serialColName string
	for serialColsResult.Next() {
		serialColsResult.Scan(&serialColName)
		serialCols = append(serialCols, serialColName)
	}
	return serialCols
}

// GetConstraints returns a list of primary keys and by-column map of
// other constraints.  Note: we need to preserve ordinal order of
// columns in primary key constraints.
// Note that foreign key constraints are handled in getForeignKeys.
func (isi InfoSchemaImpl) GetConstraints(conv *internal.Conv, table common.SchemaAndName) ([]string, []schema.CheckConstraint, map[string][]string, error) {
	q := `SELECT k.COLUMN_NAME, t.CONSTRAINT_TYPE
              FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS t
                INNER JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS k
                  ON t.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND t.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA
              WHERE k.TABLE_SCHEMA = $1 AND k.TABLE_NAME = $2 ORDER BY k.ordinal_position;`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	var primaryKeys []string
	var col, constraint string
	m := make(map[string][]string)
	for rows.Next() {
		err := rows.Scan(&col, &constraint)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		if col == "" || constraint == "" {
			conv.Unexpected(fmt.Sprintf("Got empty col or constraint"))
			continue
		}
		switch constraint {
		case "PRIMARY KEY":
			primaryKeys = append(primaryKeys, col)
		default:
			m[col] = append(m[col], constraint)
		}
	}
	checkConstraints, err := isi.getCheckConstraints(conv, table)
	if err != nil {
		return nil, nil, nil, err
	}
	return primaryKeys, checkConstraints, m, nil
}

// getCheckConstraints returns a table's CHECK constraints. Uses pg_catalog because
// information_schema also lists the NOT NULL constraints Postgres synthesizes per
// column; pg_get_expr returns the bare expression, unlike pg_get_constraintdef.
func (isi InfoSchemaImpl) getCheckConstraints(conv *internal.Conv, table common.SchemaAndName) ([]schema.CheckConstraint, error) {
	q := `SELECT con.conname, pg_get_expr(con.conbin, con.conrelid)
              FROM pg_constraint con
                JOIN pg_class rel ON rel.oid = con.conrelid
                JOIN pg_namespace nsp ON nsp.oid = rel.relnamespace
              WHERE con.contype = 'c' AND nsp.nspname = $1 AND rel.relname = $2
              ORDER BY con.conname;`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var checkConstraints []schema.CheckConstraint
	var name, expr string
	for rows.Next() {
		if err := rows.Scan(&name, &expr); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan check constraint: %v", err))
			continue
		}
		checkConstraints = append(checkConstraints, schema.CheckConstraint{
			Id:     internal.GenerateCheckConstrainstId(),
			Name:   name,
			Expr:   common.SanitizeExpressionsValue(stripLiteralCasts(expr), "", true),
			ExprId: internal.GenerateExpressionId(),
		})
	}
	return checkConstraints, nil
}

// GetForeignKeys returns a list of all the foreign key constraints.
func (isi InfoSchemaImpl) GetForeignKeys(conv *internal.Conv, table common.SchemaAndName) (foreignKeys []schema.ForeignKey, err error) {
	q := `SELECT
			ccu.table_schema AS "REFERENCED_TABLE_SCHEMA",
			ccu.table_name AS "REFERENCED_TABLE_NAME",
			kcu.column_name AS "COLUMN_NAME",
			ccu.column_name AS "REF_COLUMN_NAME",
			rc.constraint_name AS "CONSTRAINT_NAME",
			rc.delete_rule AS "ON_DELETE",
			rc.update_rule AS "ON_UPDATE"
		FROM
			INFORMATION_SCHEMA.REFERENTIAL_CONSTRAINTS rc
		INNER JOIN
			INFORMATION_SCHEMA.KEY_COLUMN_USAGE kcu
			ON rc.constraint_name = kcu.constraint_name
			AND rc.constraint_schema = kcu.constraint_schema
		INNER JOIN
			INFORMATION_SCHEMA.CONSTRAINT_COLUMN_USAGE ccu
			ON rc.constraint_name = ccu.constraint_name
			AND rc.constraint_schema = ccu.constraint_schema
		WHERE
			rc.constraint_schema = $1
			AND kcu.table_name = $2;`

	rows, err := isi.Db.Query(q, table.Schema, table.Name)

	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var refTable common.SchemaAndName
	var col, refCol, fKeyName, onDelete, onUpdate string
	fKeys := make(map[string]common.FkConstraint)
	var keyNames []string
	for rows.Next() {
		err := rows.Scan(&refTable.Schema, &refTable.Name, &col, &refCol, &fKeyName, &onDelete, &onUpdate)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		if refTable.Schema != constants.PG_DEFAULT_SCHEMA {
			// The referenced table is not migrated, so drop the foreign key.
			conv.AddNonPublicRef(isi.GetTableName(table.Schema, table.Name), refTable.Schema, refTable.Name)
			logger.Log.Warn(fmt.Sprintf("Skipping foreign key %s on %s.%s: it references %s.%s, which is outside the %s schema", fKeyName, table.Schema, table.Name, refTable.Schema, refTable.Name, constants.PG_DEFAULT_SCHEMA))
			continue
		}
		tableName := isi.GetTableName(refTable.Schema, refTable.Name)
		if _, found := fKeys[fKeyName]; found {
			fk := fKeys[fKeyName]
			fk.Cols = append(fk.Cols, col)
			fk.Refcols = append(fk.Refcols, refCol)
			fKeys[fKeyName] = fk
			fk.OnDelete = onDelete
			fk.OnUpdate = onUpdate
			continue
		}
		fKeys[fKeyName] = common.FkConstraint{Name: fKeyName, Table: tableName, Refcols: []string{refCol}, Cols: []string{col}, OnDelete: onDelete, OnUpdate: onUpdate}
		keyNames = append(keyNames, fKeyName)
	}

	sort.Strings(keyNames)
	for _, k := range keyNames {
		foreignKeys = append(foreignKeys,
			schema.ForeignKey{
				Id:               internal.GenerateForeignkeyId(),
				Name:             fKeys[k].Name,
				ColumnNames:      fKeys[k].Cols,
				ReferTableName:   fKeys[k].Table,
				ReferColumnNames: fKeys[k].Refcols,
				OnDelete:         fKeys[k].OnDelete,
				OnUpdate:         fKeys[k].OnUpdate,
			})
	}
	return foreignKeys, nil
}

// GetIndexes return a list of all indexes for the specified table.
// Note: Extracting index definitions from PostgreSQL information schema tables is complex.
// See https://stackoverflow.com/questions/6777456/list-all-index-names-column-names-and-its-table-name-of-a-postgresql-database/44460269#44460269
// for background.
func (isi InfoSchemaImpl) GetIndexes(conv *internal.Conv, table common.SchemaAndName, colNameIdMap map[string]string) ([]schema.Index, error) {
	q := `SELECT
			irel.relname AS index_name,
			a.attname AS column_name,
			1 + Array_position(i.indkey, a.attnum) AS column_position,
			i.indisunique AS is_unique,
			CASE o.OPTION & 1 WHEN 1 THEN 'DESC' ELSE 'ASC' END AS order
		FROM pg_index AS i
		JOIN pg_class AS trel
		ON trel.oid = i.indrelid
		JOIN pg_namespace AS tnsp
		ON trel.relnamespace = tnsp.oid
		JOIN pg_class AS irel
		ON irel.oid = i.indexrelid
		CROSS JOIN LATERAL UNNEST (i.indkey) WITH ordinality AS c (colnum, ordinality)
		LEFT JOIN LATERAL UNNEST (i.indoption) WITH ordinality AS o (OPTION, ordinality)
		ON c.ordinality = o.ordinality
		JOIN pg_attribute AS a
		ON trel.oid = a.attrelid
			AND a.attnum = c.colnum
		WHERE tnsp.nspname= $1
			AND trel.relname= $2
			AND i.indisprimary = false
		GROUP BY tnsp.nspname,
           		trel.relname,
           		irel.relname,
           		a.attname,
           		array_position(i.indkey, a.attnum),
           		o.OPTION,i.indisunique
		ORDER BY irel.relname, array_position(i.indkey, a.attnum);`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var name, column, sequence, isUnique, collation string
	indexMap := make(map[string]schema.Index)
	var indexNames []string
	var indexes []schema.Index
	for rows.Next() {
		if err := rows.Scan(&name, &column, &sequence, &isUnique, &collation); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		if _, found := indexMap[name]; !found {
			indexNames = append(indexNames, name)
			indexMap[name] = schema.Index{
				Id:     internal.GenerateIndexesId(),
				Name:   name,
				Unique: (isUnique == "true")}
		}
		index := indexMap[name]
		index.Keys = append(index.Keys, schema.Key{
			ColId: colNameIdMap[column],
			Desc:  (collation == "DESC")})
		indexMap[name] = index
	}
	for _, k := range indexNames {
		indexes = append(indexes, indexMap[k])
	}
	return indexes, nil
}

func toType(dataType string, elementDataType sql.NullString, charLen sql.NullInt64, numericPrecision, numericScale sql.NullInt64) schema.Type {
	switch {
	case dataType == "ARRAY" && elementDataType.Valid:
		return schema.Type{Name: elementDataType.String, ArrayBounds: []int64{-1}}
		// TODO: handle error cases.
		// TODO: handle case of multiple array bounds.
	case charLen.Valid:
		return schema.Type{Name: dataType, Mods: []int64{charLen.Int64}}
	case numericPrecision.Valid && numericScale.Valid && numericScale.Int64 != 0:
		return schema.Type{Name: dataType, Mods: []int64{numericPrecision.Int64, numericScale.Int64}}
	case numericPrecision.Valid:
		return schema.Type{Name: dataType, Mods: []int64{numericPrecision.Int64}}
	default:
		return schema.Type{Name: dataType}
	}
}

func toAutoGen(isSerial bool) ddl.AutoGenCol {
	autoGen := ddl.AutoGenCol{}
	if isSerial {
		autoGen.Name = constants.SERIAL
		autoGen.GenerationType = constants.SERIAL
	}
	return autoGen
}

func toGeneratedColType(isVirtual bool) ddl.GeneratedColType {
	if isVirtual {
		return ddl.GeneratedColVirtual
	}
	return ddl.GeneratedColStored
}

func cvtSQLArray(conv *internal.Conv, srcCd schema.Column, spCd ddl.ColumnDef, val interface{}) (interface{}, error) {
	a, ok := val.([]byte)
	if !ok {
		return nil, fmt.Errorf("can't convert array values to []byte")
	}
	return convArray(spCd.T, srcCd.Type.Name, conv.Location, string(a))
}

// cvtSQLScalar converts a values returned from a SQL query to a
// Spanner value.  In principle, we could just hand the values we get
// from the driver over to Spanner and have the Spanner client handle
// conversions and errors. However we handle the conversions
// explicitly ourselves so that we can generate more targeted error
// messages. Note that the caller is responsible for handling nil
// values (used to represent NULL). We handle each of the remaining
// cases of values returned by the database/sql library:
//
//	bool
//	[]byte
//	int64
//	float32
//	float64
//	string
//	time.Time
func cvtSQLScalar(conv *internal.Conv, srcCd schema.Column, spCd ddl.ColumnDef, val interface{}) (interface{}, error) {
	switch spCd.T.Name {
	case ddl.Bool:
		switch v := val.(type) {
		case bool:
			return v, nil
		case string:
			return convBool(v)
		}
	case ddl.Bytes:
		switch v := val.(type) {
		case []byte:
			return v, nil
		case string:
			return []byte(v), nil
		}
	case ddl.Date:
		// The PostgreSQL driver uses time.Time to represent
		// dates.  Note that the database/sql library doesn't
		// document how dates are represented, so maybe this
		// isn't a driver issue, but a generic database/sql
		// issue.  We explicitly convert from time.Time to
		// civil.Date (used by the Spanner client library).
		switch v := val.(type) {
		case string:
			return convDate(v)
		case time.Time:
			return civil.DateOf(v), nil
		}
	case ddl.Int64:
		switch v := val.(type) {
		case []byte: // Parse as int64.
			return convInt64(string(v))
		case int64:
			return v, nil
		case float32: // Truncate.
			return int64(v), nil
		case float64: // Truncate.
			return int64(v), nil
		case string: // Parse as int64.
			return convInt64(v)
		}
	case ddl.Float32:
		switch v := val.(type) {
		case []byte: // Note: PostgreSQL uses []byte for numeric.
			return convFloat32(string(v))
		case int64:
			return float32(v), nil
		case float32:
			return v, nil
		case float64:
			return float32(v), nil
		case string:
			return convFloat32(v)
		}
	case ddl.Float64:
		switch v := val.(type) {
		case []byte: // Note: PostgreSQL uses []byte for numeric.
			return convFloat64(string(v))
		case int64:
			return float64(v), nil
		case float32:
			return float64(v), nil
		case float64:
			return v, nil
		case string:
			return convFloat64(v)
		}
	case ddl.Numeric:
		switch v := val.(type) {
		case []byte: // Note: PostgreSQL uses []byte for numeric.
			return convNumeric(conv, string(v))
		case string:
			return convNumeric(conv, v)
		case float64:
			return convNumeric(conv, strconv.FormatFloat(v, 'f', -1, 64))
		case float32:
			return convNumeric(conv, strconv.FormatFloat(float64(v), 'f', -1, 32))
		case int64:
			return convNumeric(conv, strconv.FormatInt(v, 10))
		}
	case ddl.String:
		switch v := val.(type) {
		case bool:
			return strconv.FormatBool(v), nil
		case []byte:
			return string(v), nil
		case int64:
			return strconv.FormatInt(v, 10), nil
		case float32:
			return strconv.FormatFloat(float64(v), 'g', -1, 32), nil
		case float64:
			return strconv.FormatFloat(v, 'g', -1, 64), nil
		case string:
			return v, nil
		case time.Time:
			return v.String(), nil
		}
	case ddl.Timestamp:
		switch v := val.(type) {
		case string:
			return convTimestamp(srcCd.Type.Name, conv.Location, v)
		case time.Time:
			return v, nil
		}
	case ddl.JSON:
		switch v := val.(type) {
		case string:
			return string(v), nil
		case []uint8:
			return string(v), nil
		}
	case ddl.UUID:
		switch v := val.(type) {
		case string:
			return v, nil
		case []byte:
			return string(v), nil
		}
	}
	return nil, fmt.Errorf("can't convert value of type %s to Spanner type %s", reflect.TypeOf(val), reflect.TypeOf(spCd.T))
}

// buildVals contructs interface{} value containers to scan row
// results into.  Returns both the underlying containers (as a slice)
// as well as an interface{} of pointers to containers to pass to
// rows.Scan.
func buildVals(n int) (v []interface{}, iv []interface{}) {
	v = make([]interface{}, n)
	for i := range v {
		iv = append(iv, &v[i])
	}
	return v, iv
}

func valsToStrings(vals []interface{}) []string {
	toString := func(val interface{}) string {
		if val == nil {
			return "NULL"
		}
		switch v := val.(type) {
		case *interface{}:
			val = *v
		}
		return fmt.Sprintf("%v", val)
	}
	var s []string
	for _, v := range vals {
		s = append(s, toString(v))
	}
	return s
}

// getExtractionTableName quotes schema.table and prefixes ONLY for inheritance
// parents (relkind = 'r') so child table rows are not read twice.
func (isi InfoSchemaImpl) getExtractionTableName(schemaName, tableName string) (string, error) {
	name := fmt.Sprintf(`"%s"."%s"`, schemaName, tableName)
	q := `SELECT EXISTS (
	        SELECT 1
	        FROM pg_catalog.pg_inherits i
	        JOIN pg_catalog.pg_class p ON p.oid = i.inhparent
	        JOIN pg_catalog.pg_namespace pn ON pn.oid = p.relnamespace
	        WHERE p.relkind = 'r' AND pn.nspname = $1 AND p.relname = $2)`
	var isParent bool
	if err := isi.Db.QueryRow(q, schemaName, tableName).Scan(&isParent); err != nil {
		// Reading without ONLY would migrate the child tables' rows twice.
		return "", fmt.Errorf("couldn't determine whether %s is an inheritance parent: %w", name, err)
	}
	if isParent {
		return "ONLY " + name, nil
	}
	return name, nil
}

// PartitionParent returns the schema and name of the partitioned table that
// schema.table is a child partition of; false if that table is outside public.
func (isi InfoSchemaImpl) PartitionParent(schema string, table string) (string, string, bool) {
	q := `
	SELECT pn.nspname, parent.relname
	FROM pg_inherits i
	JOIN pg_class child ON child.oid = i.inhrelid
	JOIN pg_class parent ON parent.oid = i.inhparent
	JOIN pg_namespace n ON n.oid = child.relnamespace
	JOIN pg_namespace pn ON pn.oid = parent.relnamespace
	WHERE child.relname = $1 AND n.nspname = $2 AND parent.relkind = 'p'`
	var parentSchema, parentTable string
	err := isi.Db.QueryRow(q, table, schema).Scan(&parentSchema, &parentTable)
	if err == sql.ErrNoRows {
		return "", "", false
	}
	if err != nil {
		logger.Log.Warn(fmt.Sprintf("couldn't determine if %s.%s is a partition, treating it as a regular table: %s", schema, table, err))
		return "", "", false
	}
	if parentSchema != constants.PG_DEFAULT_SCHEMA {
		logger.Log.Warn(fmt.Sprintf("%s.%s is a partition of %s.%s, which is outside the %s schema and will not be migrated; treating it as a regular table", schema, table, parentSchema, parentTable, constants.PG_DEFAULT_SCHEMA))
		return "", "", false
	}
	return parentSchema, parentTable, true
}

// nonByteOrderCollation returns a column collation if it compares values
// differently from Spanner, which compares strings by their bytes, and ""
// otherwise. The C and POSIX collations compare by bytes, and "default" is the
// database default; any other collation, such as "de-DE-x-icu" or "en_US",
// does not compare by bytes.
func nonByteOrderCollation(collation string) string {
	switch collation {
	case "", "default", "C", "POSIX":
		return ""
	}
	return collation
}
