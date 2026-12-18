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
	"database/sql"
	"fmt"
	"regexp"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"weak"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

var bracketIdentRegex = regexp.MustCompile(`\[([^\]\[]+)\]`)

// nextValueForReg matches a column default that draws from a sequence, e.g.
// NEXT VALUE FOR [dbo].[items_seq], once the outer parentheses are removed.
var nextValueForReg = regexp.MustCompile(`(?i)^NEXT\s+VALUE\s+FOR\s+((?:\[[^\]]+\]|[^\s.\[\]()]+)(?:\s*\.\s*(?:\[[^\]]+\]|[^\s.\[\]()]+)){0,2})$`)

// sequenceNamePartReg matches one part of a (possibly qualified) sequence name.
var sequenceNamePartReg = regexp.MustCompile(`\[[^\]]+\]|[^\s.\[\]()]+`)

type sqlServerComputedCol struct {
	definition  string
	isPersisted bool
}

func trimOuterParens(expr string) string {
	s := strings.TrimSpace(expr)
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' {
		depth := 0
		validOuter := true
		inSingleQuote := false
		for i := 0; i < len(s)-1; i++ {
			ch := s[i]
			if ch == '\'' {
				inSingleQuote = !inSingleQuote
			}
			if inSingleQuote {
				continue
			}
			if ch == '(' {
				depth++
			} else if ch == ')' {
				depth--
				if depth == 0 {
					validOuter = false
					break
				}
			}
		}
		if validOuter && depth == 1 && !inSingleQuote {
			s = strings.TrimSpace(s[1 : len(s)-1])
		} else {
			break
		}
	}
	return s
}

func sanitizeSQLServerExpression(expr string, wrapParens bool) string {
	s := trimOuterParens(expr)
	s = bracketIdentRegex.ReplaceAllStringFunc(s, func(m string) string {
		inner := m[1 : len(m)-1]
		fixed, _ := internal.FixName(inner)
		return fixed
	})
	if wrapParens {
		return "(" + s + ")"
	}
	return s
}

// currentTimeDefaultReg matches the SQL Server functions that return the current
// date and time. information_schema reports DEFAULT CURRENT_TIMESTAMP as getdate().
var currentTimeDefaultReg = regexp.MustCompile(`(?i)^(getdate|sysdatetime|getutcdate|sysutcdatetime|sysdatetimeoffset)\(\s*\)$`)

// utcTimeDefaultReg matches the current-time functions that return UTC.
var utcTimeDefaultReg = regexp.MustCompile(`(?i)^(getutcdate|sysutcdatetime)\(\s*\)$`)

// isTimestampSourceType reports whether a SQL Server type maps to Spanner
// TIMESTAMP by default.
func isTimestampSourceType(dataType string) bool {
	switch strings.ToLower(dataType) {
	case dateTimeType, dateTime2Type, smallDateTimeType, dateTimeOffsetType:
		return true
	}
	return false
}

// isStringSourceType reports whether a SQL Server type is one whose plain
// default values need quoting, the same types the common sanitizer quoted.
func isStringSourceType(dataType string) bool {
	switch strings.ToLower(dataType) {
	case "char", "varchar", "text":
		return true
	}
	return false
}

// toSpannerBoolDefault converts the default of a bit column, which SQL Server
// reports as a number or a quoted 'true'/'false', into a Spanner BOOL literal.
// The second return value is false when the default is not a recognised literal.
func toSpannerBoolDefault(s string) (string, bool) {
	switch strings.ToLower(strings.Trim(s, "'")) {
	case "1", "true":
		return "TRUE", true
	case "0", "false":
		return "FALSE", true
	}
	return "", false
}

// isNullDefault reports whether a column default is an explicit NULL,
// which SQL Server reports as (NULL). It is the same as having no default.
// It must look at the raw value: after sanitizing, (NULL) and ('NULL') are the
// same string on string columns.
func isNullDefault(defVal string) bool {
	return strings.EqualFold(trimOuterParens(defVal), "NULL")
}

// sanitizeSQLServerDefault converts a SQL Server column default, as reported by
// information_schema.COLUMNS.column_default, into a candidate Spanner default
// expression. Spanner's DDL verifier decides whether the result is kept.
func sanitizeSQLServerDefault(defVal string, dataType string, dialect string) string {
	s := trimOuterParens(defVal)
	if (strings.HasPrefix(s, "N'") || strings.HasPrefix(s, "n'")) && strings.HasSuffix(s, "'") {
		s = s[1:]
	}
	s = bracketIdentRegex.ReplaceAllStringFunc(s, func(m string) string {
		inner := m[1 : len(m)-1]
		fixed, _ := internal.FixName(inner)
		return fixed
	})
	// A bit column maps to BOOL. The PostgreSQL dialect does not accept 0 or 1
	// as a BOOL default (GoogleSQL does, through the CAST in the generated DDL),
	// so they are rewritten as FALSE and TRUE, which work in both dialects.
	if strings.EqualFold(dataType, bitType) {
		if b, ok := toSpannerBoolDefault(s); ok {
			return b
		}
	}
	// Current-time functions have no Spanner equivalent by name. They are
	// translated to the function that matches the Spanner type of the column
	// (TIMESTAMP or DATE), and left untouched for any other column type so that
	// no type-mismatched default is produced.
	if currentTimeDefaultReg.MatchString(s) {
		pg := dialect == constants.DIALECT_POSTGRESQL
		switch {
		case isTimestampSourceType(dataType) && pg:
			return "CURRENT_TIMESTAMP"
		case isTimestampSourceType(dataType):
			return "CURRENT_TIMESTAMP()"
		case strings.EqualFold(dataType, dateType) && pg:
			return "CURRENT_DATE"
		case strings.EqualFold(dataType, dateType) && utcTimeDefaultReg.MatchString(s):
			// CURRENT_DATE() uses the database default time zone; the UTC
			// functions return the UTC date, so pin it.
			return "CURRENT_DATE('UTC')"
		case strings.EqualFold(dataType, dateType):
			return "CURRENT_DATE()"
		}
	}
	// SQL Server reports string literals already quoted, so an expression that
	// contains a call or a parenthesised term (e.g. upper('a')) must not be
	// wrapped in quotes by the common sanitizer.
	// A plain value on a string column is quoted if it is not already. The
	// common sanitizer is not used: its MySQL-specific unescaping of \\ and \'
	// would change SQL Server string values, where backslash is a plain character.
	if !strings.Contains(s, "(") && isStringSourceType(dataType) && !strings.HasPrefix(s, "'") && !strings.HasSuffix(s, "'") {
		s = "'" + s + "'"
	}
	// SQL Server escapes a quote inside a string literal by doubling it ('') and
	// treats backslashes as plain characters. GoogleSQL needs \' and \\ instead;
	// the PostgreSQL dialect accepts the SQL Server form as is.
	if dialect != constants.DIALECT_POSTGRESQL {
		s = normalizeGSQLStringLiterals(s)
	}
	return s
}

// normalizeGSQLStringLiterals rewrites SQL doubled single quotes ('') and raw
// backslashes inside single-quoted string literals to GoogleSQL escapes (\' and
// \\). Same as the Oracle reader's helper of the same name.
func normalizeGSQLStringLiterals(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	inSingle := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if !inSingle {
			if ch == '\'' {
				inSingle = true
			}
			b.WriteByte(ch)
			continue
		}
		if ch == '\'' {
			if i+1 < len(s) && s[i+1] == '\'' {
				b.WriteString(`\'`)
				i++
				continue
			}
			inSingle = false
			b.WriteByte(ch)
			continue
		}
		if ch == '\\' {
			b.WriteString(`\\`)
			continue
		}
		b.WriteByte(ch)
	}
	return b.String()
}

const (
	uuidType           string = "uniqueidentifier"
	geographyType      string = "geography"
	geometryType       string = "geometry"
	timeType           string = "time"
	hierarchyIdType    string = "hierarchyid"
	timestampType      string = "timestamp"
	rowVersionType     string = "rowversion"
	dateTimeType       string = "datetime"
	dateTime2Type      string = "datetime2"
	dateTimeOffsetType string = "datetimeoffset"
	smallDateTimeType  string = "smalldatetime"
	dateType           string = "date"
	bitType            string = "bit"
)

type InfoSchemaImpl struct {
	DbName string
	Db     *sql.DB
}

// GetToDdl function below implement the common.InfoSchema interface.
func (isi InfoSchemaImpl) GetToDdl() common.ToDdl {
	return ToDdlImpl{}
}

// GetTableName returns table name.
func (isi InfoSchemaImpl) GetTableName(schema string, tableName string) string {
	return tableName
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
// types.
// We choose to do all type conversions explicitly ourselves so that
// we can generate more targeted error messages: hence we pass
// *interface{} parameters to row.Scan.
func (isi InfoSchemaImpl) ProcessData(conv *internal.Conv, tableId string, srcSchema schema.Table, commonColIds []string, spSchema ddl.CreateTable, additionalAttributes internal.AdditionalDataAttributes) error {
	srcTableName := conv.SrcSchema[tableId].Name
	rowsInterface, err := isi.GetRowsFromTable(conv, tableId)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("Couldn't get data for table %s : err = %s", srcTableName, err))
		return err
	}
	rows := rowsInterface.(*sql.Rows)
	defer rows.Close()
	srcCols, _ := rows.Columns()
	v, scanArgs := buildVals(len(srcCols))
	colNameIdMap := internal.GetSrcColNameIdMap(conv.SrcSchema[tableId])
	for rows.Next() {
		// get RawBytes from data.
		err := rows.Scan(scanArgs...)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Couldn't process sql data row: %s", err))
			// Scan failed, so we don't have any data to add to bad rows.
			conv.StatsAddBadRow(srcTableName, conv.DataMode())
			continue
		}
		values := valsToStrings(v)
		newValues, err := common.PrepareValues(conv, tableId, colNameIdMap, commonColIds, srcCols, values)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Error while converting data: %s\n", err))
			conv.StatsAddBadRow(srcTableName, conv.DataMode())
			conv.CollectBadRow(srcTableName, srcCols, values)
			continue
		}
		ProcessDataRow(conv, tableId, commonColIds, srcSchema, spSchema, newValues)
	}
	return nil
}

// GetRowsFromTable returns a sql Rows object for a table.
func (isi InfoSchemaImpl) GetRowsFromTable(conv *internal.Conv, tableId string) (interface{}, error) {
	tbl := conv.SrcSchema[tableId]
	q := getSelectQuery(isi.DbName, tbl.Schema, tbl.Name, tbl.ColIds, tbl.ColDefs)
	rows, err := isi.Db.Query(q)
	if err != nil {
		return nil, err
	}
	return rows, err
}

func getSelectQuery(srcDb string, schemaName string, tableName string, colIds []string, colDefs map[string]schema.Column) string {
	var selects = make([]string, len(colIds))

	for i, colId := range colIds {
		cn := colDefs[colId].Name
		var s string
		switch colDefs[colId].Type.Name {
		case geometryType, geographyType:
			s = fmt.Sprintf("[%s].STAsText() AS %s", cn, cn)
		case uuidType:
			s = fmt.Sprintf("CAST([%s] AS VARCHAR(36)) AS %s", cn, cn)
		case hierarchyIdType:
			s = fmt.Sprintf("CAST([%s] AS VARCHAR(4000)) AS %s", cn, cn)
		case timeType:
			s = fmt.Sprintf("CAST([%s] AS VARCHAR(12)) AS %s", cn, cn)
		case timestampType, rowVersionType:
			s = fmt.Sprintf("CAST([%s] AS BIGINT) AS %s", cn, cn)
		case smallDateTimeType, dateTimeType, dateTime2Type, dateTimeOffsetType:
			s = fmt.Sprintf("CONVERT(VARCHAR(33), [%s], 126) AS %s", cn, cn)
		case dateType:
			s = fmt.Sprintf("CONVERT(VARCHAR(10), [%s], 23) AS %s", cn, cn)
		default:
			s = fmt.Sprintf("[%s]", cn)
		}
		selects[i] = s
	}

	return fmt.Sprintf("SELECT %s FROM [%s].[%s].[%s]", strings.Join(selects, ", "), srcDb, schemaName, tableName)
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

// GetRowCount with number of rows in each table.
func (isi InfoSchemaImpl) GetRowCount(table common.SchemaAndName) (int64, error) {
	q := fmt.Sprintf(`SELECT COUNT(1) FROM [%s].[%s].[%s];`, isi.DbName, table.Schema, table.Name)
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
	return 0, nil
}

// GetTables return list of tables in the selected database.
func (isi InfoSchemaImpl) GetTables() ([]common.SchemaAndName, error) {
	q := `
	SELECT 
		SCH.name AS table_schema, 
		TBL.name AS table_name
	FROM sys.tables AS TBL
	INNER JOIN sys.schemas AS SCH 
	ON SCH.schema_id = TBL.schema_id
	WHERE TBL.type = 'U' AND TBL.is_ms_shipped = 0 AND TBL.name <> 'sysdiagrams'
	`
	rows, err := isi.Db.Query(q)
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

// sequenceDefault returns the schema (empty if the default does not name one)
// and name of the sequence that a column default draws from
// (NEXT VALUE FOR [schema].[seq]). Only columns that map to INT64 are matched,
// since a Spanner sequence returns INT64. Other defaults are left to the
// default value handling.
func sequenceDefault(colDefault sql.NullString, srcType schema.Type) (string, string, bool) {
	if !colDefault.Valid {
		return "", "", false
	}
	switch strings.ToLower(srcType.Name) {
	case "tinyint", "smallint", "int", "bigint":
	case "decimal", "numeric":
		if classifyNumeric(srcType.Mods) != numberFitsInt64 {
			return "", "", false
		}
	default:
		return "", "", false
	}
	m := nextValueForReg.FindStringSubmatch(trimOuterParens(colDefault.String))
	if m == nil {
		return "", "", false
	}
	parts := sequenceNamePartReg.FindAllString(m[1], -1)
	for i := range parts {
		parts[i] = strings.TrimSuffix(strings.TrimPrefix(parts[i], "["), "]")
	}
	name := parts[len(parts)-1]
	schemaName := ""
	if len(parts) > 1 {
		schemaName = parts[len(parts)-2]
	}
	return schemaName, name, name != ""
}

// sourceSequence is a sequence in the source database.
type sourceSequence struct {
	schema, name string
}

// sequenceKey is the key of a source sequence in the map of Spanner names.
func sequenceKey(schemaName, name string) string {
	return strings.ToLower(schemaName + "." + name)
}

// assignSequenceNames gives each source sequence its Spanner name, keyed by
// sequenceKey. Sequences are named in sorted order, so the names are the same
// on every run:
//   - the sequence name, if no other schema has a sequence with that name;
//     otherwise dbo keeps the plain name and other schemas get schema_name;
//   - "_seq" is appended if the name is the name of a source table;
//   - a number is appended to a name that is still taken.
func assignSequenceNames(seqs []sourceSequence, tables []string) map[string]string {
	sorted := slices.Clone(seqs)
	sort.Slice(sorted, func(i, j int) bool {
		return sequenceKey(sorted[i].schema, sorted[i].name) < sequenceKey(sorted[j].schema, sorted[j].name)
	})
	schemasPerName := map[string]int{}
	for _, s := range sorted {
		schemasPerName[strings.ToLower(s.name)]++
	}
	tableNames := map[string]bool{}
	for _, t := range tables {
		fixed, _ := internal.FixName(t)
		tableNames[strings.ToLower(t)] = true
		tableNames[strings.ToLower(fixed)] = true
	}
	used := map[string]bool{}
	names := map[string]string{}
	for _, s := range sorted {
		base := s.name
		if schemasPerName[strings.ToLower(s.name)] > 1 && !strings.EqualFold(s.schema, "dbo") {
			base = s.schema + "_" + s.name
		}
		name, _ := internal.FixName(base)
		if tableNames[strings.ToLower(name)] {
			name += "_seq"
		}
		candidate := name
		for i := 2; used[strings.ToLower(candidate)] || tableNames[strings.ToLower(candidate)]; i++ {
			candidate = fmt.Sprintf("%s_%d", name, i)
		}
		used[strings.ToLower(candidate)] = true
		names[sequenceKey(s.schema, s.name)] = candidate
	}
	return names
}

// sequenceNamer holds the Spanner names of the source sequences for one
// conversion. The names are read once, when the first column default that
// uses a sequence is found.
type sequenceNamer struct {
	once  sync.Once
	names map[string]string // sequenceKey -> Spanner name
	// mu guards added and conv.SrcSequences: GetColumns runs in parallel for
	// several tables.
	mu    sync.Mutex
	added map[string]bool // Spanner names already in conv.SrcSequences
}

var (
	sequenceNamersMu sync.Mutex
	// sequenceNamers has one entry per conversion. The key is a weak pointer,
	// so the entry does not keep the conversion alive, and it is removed when
	// the conversion is freed.
	sequenceNamers = map[weak.Pointer[internal.Conv]]*sequenceNamer{}
)

func getSequenceNamer(conv *internal.Conv) *sequenceNamer {
	key := weak.Make(conv)
	sequenceNamersMu.Lock()
	defer sequenceNamersMu.Unlock()
	if n, ok := sequenceNamers[key]; ok {
		return n
	}
	n := &sequenceNamer{added: map[string]bool{}}
	sequenceNamers[key] = n
	runtime.AddCleanup(conv, func(k weak.Pointer[internal.Conv]) {
		sequenceNamersMu.Lock()
		defer sequenceNamersMu.Unlock()
		delete(sequenceNamers, k)
	}, key)
	return n
}

// getSequencesAndTables returns all sequences and table names in the source
// database.
func (isi InfoSchemaImpl) getSequencesAndTables() ([]sourceSequence, []string, error) {
	rows, err := isi.Db.Query(`SELECT SCHEMA_NAME(schema_id), name FROM sys.sequences`)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get sequences: %w", err)
	}
	defer rows.Close()
	var seqs []sourceSequence
	for rows.Next() {
		var s sourceSequence
		if err := rows.Scan(&s.schema, &s.name); err != nil {
			return nil, nil, fmt.Errorf("couldn't read sequence: %w", err)
		}
		seqs = append(seqs, s)
	}
	tableRows, err := isi.Db.Query(`SELECT name FROM sys.tables WHERE type = 'U' AND is_ms_shipped = 0 AND name <> 'sysdiagrams'`)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get tables: %w", err)
	}
	defer tableRows.Close()
	var tables []string
	for tableRows.Next() {
		var t string
		if err := tableRows.Scan(&t); err != nil {
			return nil, nil, fmt.Errorf("couldn't read table: %w", err)
		}
		tables = append(tables, t)
	}
	return seqs, tables, nil
}

// registerSequence returns the Spanner name of a source sequence and records
// the sequence in conv.SrcSequences, so that a Spanner sequence is created for
// it. If the sequence is not in the source database, it is not recorded, and
// GetColumnAutoGen reports the column.
func (isi InfoSchemaImpl) registerSequence(conv *internal.Conv, schemaName, seqName string) string {
	n := getSequenceNamer(conv)
	n.once.Do(func() {
		seqs, tables, err := isi.getSequencesAndTables()
		if err != nil {
			conv.Unexpected(err.Error())
		}
		n.names = assignSequenceNames(seqs, tables)
	})
	name, ok := n.names[sequenceKey(schemaName, seqName)]
	if !ok {
		fixed, _ := internal.FixName(seqName)
		return fixed
	}
	n.mu.Lock()
	defer n.mu.Unlock()
	if !n.added[name] {
		if conv.SrcSequences == nil {
			conv.SrcSequences = make(map[string]ddl.Sequence)
		}
		id := internal.GenerateSequenceId()
		conv.SrcSequences[id] = ddl.Sequence{Id: id, Name: name}
		n.added[name] = true
	}
	return name
}

// GetColumns returns a list of Column objects and names
func (isi InfoSchemaImpl) GetColumns(conv *internal.Conv, table common.SchemaAndName, constraints map[string][]string, primaryKeys []string) (map[string]schema.Column, []string, error) {
	computedCols := isi.getComputedColumns(conv, table)

	// information_schema.COLUMNS carries no identity information, so IsIdentity
	// is fetched via COLUMNPROPERTY. QUOTENAME handles table names containing
	// dots (e.g. [go.get]).
	//
	// explicit_collation is the collation of a column declared with a collation
	// other than the database default (e.g. COLLATE Cyrillic_General_CI_AS), and
	// NULL otherwise.
	q := `
		SELECT 
			column_name, 
			data_type, 
			is_nullable, 
			column_default, 
			character_maximum_length, 
			numeric_precision, 
			numeric_scale,
			COLUMNPROPERTY(OBJECT_ID(QUOTENAME(table_schema) + '.' + QUOTENAME(table_name)), column_name, 'IsIdentity') AS is_identity,
			CASE WHEN collation_name COLLATE DATABASE_DEFAULT <> CONVERT(sysname, DATABASEPROPERTYEX(DB_NAME(), 'Collation')) COLLATE DATABASE_DEFAULT
				THEN collation_name END AS explicit_collation
		FROM information_schema.COLUMNS 
		WHERE table_schema = @p1 and table_name = @p2 
			AND ISNULL(COLUMNPROPERTY(OBJECT_ID(QUOTENAME(table_schema) + '.' + QUOTENAME(table_name)), column_name, 'IsHidden'), 0) = 0
		ORDER BY ordinal_position;
	`
	cols, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, nil, fmt.Errorf("couldn't get schema for table %s.%s: %s", table.Schema, table.Name, err)
	}
	defer cols.Close()
	colDefs := make(map[string]schema.Column)
	var colIds []string
	identityColIds := make(map[string]string) // column name -> column id
	var colName, dataType string
	var isNullable string
	var colDefault, explicitCollation sql.NullString
	// elementDataType
	var charMaxLen, numericPrecision, numericScale, isIdentity sql.NullInt64
	for cols.Next() {
		err := cols.Scan(&colName, &dataType, &isNullable, &colDefault, &charMaxLen, &numericPrecision, &numericScale, &isIdentity, &explicitCollation)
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
		var colAutoGen ddl.AutoGenCol
		if isIdentity.Valid && isIdentity.Int64 == 1 {
			colAutoGen = ddl.AutoGenCol{
				Name:           constants.IDENTITY,
				GenerationType: constants.IDENTITY,
			}
		}
		srcType := toType(dataType, charMaxLen, numericPrecision, numericScale)
		var defaultVal ddl.DefaultValue
		if seqSchema, seqName, ok := sequenceDefault(colDefault, srcType); ok && colAutoGen.Name == "" {
			// A default drawn from a sequence becomes a default drawn from a
			// Spanner sequence created for it. An unqualified sequence name
			// is in the table's schema.
			if seqSchema == "" {
				seqSchema = table.Schema
			}
			colAutoGen = ddl.AutoGenCol{
				Name:           isi.registerSequence(conv, seqSchema, seqName),
				GenerationType: constants.SEQUENCE,
			}
		} else if colDefault.Valid && strings.TrimSpace(colDefault.String) != "" && !isNullDefault(colDefault.String) {
			defaultVal = ddl.DefaultValue{
				IsPresent: true,
				Value: ddl.Expression{
					ExpressionId: internal.GenerateExpressionId(),
					Statement:    sanitizeSQLServerDefault(colDefault.String, dataType, conv.SpDialect),
				},
			}
		}
		var generatedCol ddl.GeneratedColumn
		if cc, ok := computedCols[colName]; ok && strings.TrimSpace(cc.definition) != "" {
			genType := ddl.GeneratedColVirtual
			if cc.isPersisted {
				genType = ddl.GeneratedColStored
			}
			generatedCol = ddl.GeneratedColumn{
				IsPresent: true,
				Type:      genType,
				Value: ddl.Expression{
					ExpressionId: internal.GenerateExpressionId(),
					Statement:    sanitizeSQLServerExpression(cc.definition, false),
				},
			}
		}
		colId := internal.GenerateColumnId()
		c := schema.Column{
			Id:              colId,
			Name:            colName,
			Type:            srcType,
			NotNull:         strings.ToUpper(isNullable) == "NO",
			Ignored:         ignored,
			AutoGen:         colAutoGen,
			DefaultValue:    defaultVal,
			GeneratedColumn: generatedCol,
			Collation:       nonBinaryCollation(explicitCollation),
		}
		colDefs[colId] = c
		colIds = append(colIds, colId)
		if colAutoGen.GenerationType == constants.IDENTITY {
			identityColIds[colName] = colId
		}
	}
	if len(identityColIds) > 0 {
		for name, opts := range isi.getIdentityOptions(conv, table) {
			if colId, ok := identityColIds[name]; ok {
				c := colDefs[colId]
				c.IdentitySeed, c.IdentityIncrement = opts.seed, opts.increment
				colDefs[colId] = c
			}
		}
	}
	return colDefs, colIds, nil
}

// sqlServerIdentityOptions holds the seed and increment of an identity column.
type sqlServerIdentityOptions struct {
	seed, increment string
}

// getIdentityOptions returns the seed and increment of the table's identity
// column, by column name. Spanner identity columns have no increment and
// generate bit-reversed values, so these are only reported, not migrated.
func (isi InfoSchemaImpl) getIdentityOptions(conv *internal.Conv, table common.SchemaAndName) map[string]sqlServerIdentityOptions {
	res := make(map[string]sqlServerIdentityOptions)
	q := `
		SELECT
			name,
			CAST(seed_value AS VARCHAR(40)),
			CAST(increment_value AS VARCHAR(40))
		FROM sys.identity_columns
		WHERE object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2));
	`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("couldn't get identity seed and increment for table %s.%s: %s", table.Schema, table.Name, err))
		return res
	}
	defer rows.Close()
	var name string
	var seed, increment sql.NullString
	for rows.Next() {
		if err := rows.Scan(&name, &seed, &increment); err != nil {
			conv.Unexpected(fmt.Sprintf("can't scan identity column: %v", err))
			continue
		}
		res[name] = sqlServerIdentityOptions{seed: seed.String, increment: increment.String}
	}
	return res
}

// nonBinaryCollation returns a column collation if it compares values
// differently from Spanner, which compares strings by their bytes, and ""
// otherwise. Binary collations (a _BIN or _BIN2 part in the name, e.g.
// Latin1_General_100_BIN2_UTF8) compare by code point; any other collation,
// such as Cyrillic_General_CI_AS, does not.
func nonBinaryCollation(collation sql.NullString) string {
	c := strings.TrimSpace(collation.String)
	if !collation.Valid || c == "" {
		return ""
	}
	for _, part := range strings.Split(strings.ToUpper(c), "_") {
		if part == "BIN" || part == "BIN2" {
			return ""
		}
	}
	return c
}

func (isi InfoSchemaImpl) getComputedColumns(conv *internal.Conv, table common.SchemaAndName) map[string]sqlServerComputedCol {
	res := make(map[string]sqlServerComputedCol)
	q := `
		SELECT 
			name, 
			definition, 
			is_persisted 
		FROM sys.computed_columns 
		WHERE object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2));
	`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("couldn't get computed columns for table %s.%s: %s", table.Schema, table.Name, err))
		return res
	}
	defer rows.Close()
	var name, definition, isPersisted string
	for rows.Next() {
		if err := rows.Scan(&name, &definition, &isPersisted); err != nil {
			conv.Unexpected(fmt.Sprintf("can't scan computed column: %v", err))
			continue
		}
		res[name] = sqlServerComputedCol{
			definition:  definition,
			isPersisted: isPersisted == "true" || isPersisted == "1",
		}
	}
	return res
}

// GetConstraints returns a list of primary keys and by-column map of
// other constraints.  Note: we need to preserve ordinal order of
// columns in primary key constraints.
// Note that foreign key constraints are handled in getForeignKeys.
func (isi InfoSchemaImpl) GetConstraints(conv *internal.Conv, table common.SchemaAndName) ([]string, []schema.CheckConstraint, map[string][]string, error) {
	q := `
		SELECT 
			k.COLUMN_NAME, 
			t.CONSTRAINT_TYPE
		FROM INFORMATION_SCHEMA.TABLE_CONSTRAINTS AS t
		INNER JOIN INFORMATION_SCHEMA.KEY_COLUMN_USAGE AS k 
			ON t.CONSTRAINT_NAME = k.CONSTRAINT_NAME AND t.CONSTRAINT_SCHEMA = k.CONSTRAINT_SCHEMA
		WHERE k.TABLE_SCHEMA = @p1 AND k.TABLE_NAME = @p2 ORDER BY k.ordinal_position;
	`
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
			conv.Unexpected("Got empty col or constraint")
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

func (isi InfoSchemaImpl) getCheckConstraints(conv *internal.Conv, table common.SchemaAndName) ([]schema.CheckConstraint, error) {
	q := `
		SELECT 
			cc.name, 
			cc.definition 
		FROM sys.check_constraints cc 
		WHERE cc.parent_object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2))
			AND cc.is_disabled = 0 AND (cc.is_not_trusted = 0 OR cc.is_not_for_replication = 1) -- the others are reported by GetDisabledObjects
		ORDER BY cc.name;
	`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var checkConstraints []schema.CheckConstraint
	var name, definition string
	for rows.Next() {
		if err := rows.Scan(&name, &definition); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan check constraint: %v", err))
			continue
		}
		if name == "" || definition == "" {
			continue
		}
		// The source name is kept as is: the Spanner name is fixed when the
		// constraint is converted, so the report can list the rename.
		checkConstraints = append(checkConstraints, schema.CheckConstraint{
			Id:     internal.GenerateCheckConstrainstId(),
			Name:   name,
			Expr:   sanitizeSQLServerExpression(definition, true),
			ExprId: internal.GenerateExpressionId(),
		})
	}
	return checkConstraints, nil
}

// GetForeignKeys returns a list of all the foreign key constraints.
func (isi InfoSchemaImpl) GetForeignKeys(conv *internal.Conv, table common.SchemaAndName) (foreignKeys []schema.ForeignKey, err error) {
	q := `
	SELECT 
		OBJECT_SCHEMA_NAME (FK.referenced_object_id) AS [schema_name],
		OBJECT_NAME (FK.referenced_object_id) AS [referenced_table],
		COL_NAME(FKC.parent_object_id, FKC.parent_column_id) AS [column],  
		COL_NAME(FKC.referenced_object_id, FKC.referenced_column_id) AS [referenced_column],  
		FK.name AS [foreign_key_name],
		FK.delete_referential_action_desc,
		FK.update_referential_action_desc
	FROM sys.foreign_keys AS FK  
	INNER JOIN sys.foreign_key_columns AS FKC   
    ON FK.object_id = FKC.constraint_object_id  
	WHERE FK.parent_object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2))
		AND FK.is_disabled = 0 AND (FK.is_not_trusted = 0 OR FK.is_not_for_replication = 1) -- the others are reported by GetDisabledObjects
	ORDER BY FK.name, FKC.constraint_column_id;
	`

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
		tableName := isi.GetTableName(refTable.Schema, refTable.Name)
		if _, found := fKeys[fKeyName]; found {
			fk := fKeys[fKeyName]
			fk.Cols = append(fk.Cols, col)
			fk.Refcols = append(fk.Refcols, refCol)
			fKeys[fKeyName] = fk
			continue
		}
		fKeys[fKeyName] = common.FkConstraint{Name: fKeyName, Table: tableName, Refcols: []string{refCol}, Cols: []string{col}, OnDelete: toFkAction(onDelete), OnUpdate: toFkAction(onUpdate)}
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
				OnUpdate:         fKeys[k].OnUpdate})
	}
	return foreignKeys, nil
}

// toFkAction converts a referential action as reported by
// sys.foreign_keys.*_referential_action_desc (NO_ACTION, CASCADE, SET_NULL,
// SET_DEFAULT) to the form used by the other sources (constants.FK_*).
func toFkAction(desc string) string {
	switch strings.ToUpper(strings.TrimSpace(desc)) {
	case "NO_ACTION":
		return constants.FK_NO_ACTION
	case "CASCADE":
		return constants.FK_CASCADE
	case "SET_NULL":
		return constants.FK_SET_NULL
	case "SET_DEFAULT":
		return constants.FK_SET_DEFAULT
	}
	return strings.ReplaceAll(strings.ToUpper(strings.TrimSpace(desc)), "_", " ")
}

// GetDisabledObjects returns the names of the table's foreign keys and CHECK
// constraints that are disabled or not trusted, and of its disabled indexes.
// They are not migrated (GetForeignKeys, GetConstraints and GetIndexes skip
// them) and are reported instead.
//
// A constraint is not trusted when its existing rows were not checked (it was
// added WITH NOCHECK, or enabled again without WITH CHECK), so the data may
// violate it. A NOT FOR REPLICATION constraint is also marked as not trusted,
// but it is enforced for normal writes, so it is migrated.
//
// Only the indexes that GetIndexes would otherwise convert (row-store
// clustered or nonclustered, not the primary key, not hypothetical) are
// returned: GetIndexes reports the other index types as Unexpected.
func (isi InfoSchemaImpl) GetDisabledObjects(conv *internal.Conv, table common.SchemaAndName) (foreignKeys, checkConstraints, indexes []string, err error) {
	q := `
		SELECT 'FK' AS kind, fk.name FROM sys.foreign_keys fk
		WHERE fk.parent_object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2))
			AND (fk.is_disabled = 1 OR (fk.is_not_trusted = 1 AND fk.is_not_for_replication = 0))
		UNION ALL
		SELECT 'CHECK' AS kind, cc.name FROM sys.check_constraints cc
		WHERE cc.parent_object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2))
			AND (cc.is_disabled = 1 OR (cc.is_not_trusted = 1 AND cc.is_not_for_replication = 0))
		UNION ALL
		SELECT 'INDEX' AS kind, IX.name FROM sys.indexes IX
		INNER JOIN sys.tables TAB ON IX.object_id = TAB.object_id
		WHERE IX.is_primary_key = 0
			AND TAB.is_ms_shipped = 0
			AND TAB.name = @p2
			AND TAB.schema_id = SCHEMA_ID(@p1)
			AND IX.type IN (1, 2) -- 1: clustered, 2: nonclustered (row-store)
			AND IX.is_hypothetical = 0
			AND IX.is_disabled = 1
		ORDER BY kind, name;
	`
	rows, err := isi.Db.Query(q, table.Schema, table.Name)
	if err != nil {
		return nil, nil, nil, err
	}
	defer rows.Close()
	var kind, name string
	for rows.Next() {
		if err := rows.Scan(&kind, &name); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan disabled object: %v", err))
			continue
		}
		switch kind {
		case "FK":
			foreignKeys = append(foreignKeys, name)
		case "CHECK":
			checkConstraints = append(checkConstraints, name)
		case "INDEX":
			indexes = append(indexes, name)
		}
	}
	return foreignKeys, checkConstraints, indexes, rows.Err()
}

// GetIndexes return a list of all indexes for the specified table.
func (isi InfoSchemaImpl) GetIndexes(conv *internal.Conv, table common.SchemaAndName, colNameIdMap map[string]string) ([]schema.Index, error) {
	q2 := `
		SELECT
			IX.name, 
			COL_NAME(IX.object_id, IXC.column_id) as [Column Name],
			IX.is_unique,
			IXC.is_descending_key,
			IXC.is_included_column,
			IX.type_desc,
			IX.is_disabled,
			IX.filter_definition
		FROM sys.indexes IX 
		INNER JOIN sys.index_columns IXC 
			ON  IX.object_id = IXC.object_id AND IX.index_id = IXC.index_id
		INNER JOIN sys.tables TAB 
			ON IX.object_id = TAB.object_id 
		WHERE
			IX.is_primary_key = 0          
			AND TAB.is_ms_shipped = 0   
			AND TAB.name=@p1
			AND TAB.schema_id = SCHEMA_ID(@p2)
			AND IX.type NOT IN (0, 5)      -- 0: heap, 5: clustered columnstore (table storage, not a secondary index)
			AND IX.is_hypothetical = 0     -- hypothetical indexes (e.g. left by the Database Engine Tuning Advisor) hold no data
		ORDER BY IX.name, IXC.is_included_column, IXC.key_ordinal, IXC.index_column_id;
	`
	rows, err := isi.Db.Query(q2, table.Name, table.Schema)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var name, column, isUnique, collation, isStored, typeDesc, isDisabled string
	var filterDefinition sql.NullString
	indexMap := make(map[string]schema.Index)
	var indexNames []string
	var indexes []schema.Index
	// Indexes that cannot be expressed in Spanner are skipped as a whole:
	//   - an index of a type other than a row-store B-tree (XML, spatial,
	//     columnstore, hash; full-text indexes are reported separately by
	//     reportFullTextIndex),
	//   - an index that is disabled in the source (GetDisabledObjects
	//     reports it),
	//   - an index that references a column not present in colNameIdMap (e.g. a
	//     HIDDEN temporal period column filtered out by GetColumns).
	skipped := make(map[string]bool)
	// Filters are reported after all rows are read, since whether the
	// Spanner index is equivalent depends on the index's key columns.
	filters := make(map[string]string)
	keyColumns := make(map[string][]string)
	for rows.Next() {
		if err := rows.Scan(&name, &column, &isUnique, &collation, &isStored, &typeDesc, &isDisabled, &filterDefinition); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}

		if _, found := indexMap[name]; !found {
			indexNames = append(indexNames, name)
			indexMap[name] = schema.Index{
				Id:     internal.GenerateIndexesId(),
				Name:   name,
				Unique: (isUnique == "true" || isUnique == "1")}
			// The checks below depend only on the index, so they run once per
			// index, on its first row. Each one is reported in the conversion
			// report, since the Spanner schema differs from the source.
			filter := strings.TrimSpace(filterDefinition.String)
			switch {
			case !isRowStoreIndexType(typeDesc):
				skipped[name] = true
				conv.Unexpected(fmt.Sprintf("Skipping index %s on table %s.%s: index type %s has no Spanner equivalent", name, table.Schema, table.Name, strings.ToUpper(strings.TrimSpace(typeDesc))))
			case isDisabled == "true" || isDisabled == "1":
				skipped[name] = true
			case filterDefinition.Valid && filter != "":
				filters[name] = filter
			}
		}
		if skipped[name] {
			continue
		}
		colId, ok := colNameIdMap[column]
		if !ok || colId == "" {
			if !skipped[name] {
				skipped[name] = true
				logger.Log.Warn(fmt.Sprintf("Skipping index %s on table %s.%s: column %s is not part of the migrated schema (hidden or unsupported)", name, table.Schema, table.Name, column))
			}
			continue
		}
		index := indexMap[name]
		if isStored == "false" || isStored == "0" {
			keyColumns[name] = append(keyColumns[name], column)
			index.Keys = append(index.Keys, schema.Key{
				ColId: colId,
				Desc:  (collation == "true" || collation == "1" || collation == "DESC")})
		} else {
			index.StoredColumnIds = append(index.StoredColumnIds, colId)
		}
		indexMap[name] = index
	}
	// hasPK is looked up only if an index needs it.
	var hasPK *bool
	for _, k := range indexNames {
		filter, ok := filters[k]
		// A skipped index is not migrated at all, so its filter isn't reported
		// separately.
		if !ok || skipped[k] || len(indexMap[k].Keys) == 0 {
			continue
		}
		msg := fmt.Sprintf("Index %s on table %s.%s has the filter %s, which is not migrated", k, table.Schema, table.Name, filter)
		// Spanner's PostgreSQL dialect creates every unique index with
		// WHERE <key column> IS NOT NULL on all of its key columns, even
		// when the source index has no filter. A source filter of
		// IS NOT NULL terms on key columns is therefore covered by it.
		if indexMap[k].Unique && conv.SpDialect == constants.DIALECT_POSTGRESQL {
			if onKeys, allKeys := notNullFilterKeyCoverage(filter, keyColumns[k]); onKeys {
				if !allKeys {
					// Spanner also leaves out rows with a NULL in the other
					// key columns, which the source index still checks.
					conv.Unexpected(msg + ": Spanner's PostgreSQL dialect leaves rows with a NULL in any key column out of a unique index, so it can accept rows that the source rejected")
					continue
				}
				if hasPK == nil {
					b := isi.tableHasPrimaryKey(table)
					hasPK = &b
				}
				// Without a primary key, SMT can promote this index to the
				// primary key, whose columns are NOT NULL, so the filter is
				// lost and still reported.
				if *hasPK {
					continue
				}
			}
		}
		msg += ": the Spanner index covers all rows"
		if indexMap[k].Unique {
			msg += ", so as a unique index it can reject rows that the source allowed"
		}
		conv.Unexpected(msg)
	}
	for _, k := range indexNames {
		if skipped[k] || len(indexMap[k].Keys) == 0 {
			continue
		}
		indexes = append(indexes, indexMap[k])
	}
	isi.reportFullTextIndex(conv, table)
	return indexes, nil
}

// notNullTermRegex matches one term of a filter_definition such as
// ([a] IS NOT NULL AND [b] IS NOT NULL), as SQL Server normalizes it.
var notNullTermRegex = regexp.MustCompile(`(?i)^\[((?:[^\]]|\]\])+)\]\s+IS\s+NOT\s+NULL$`)

var andRegex = regexp.MustCompile(`(?i)\s+AND\s+`)

// notNullFilterKeyCoverage reports whether filter is a conjunction of
// <col> IS NOT NULL terms on key columns only (onKeys) and, if so, whether
// the terms name every key column (allKeys). Names are compared
// case-insensitively, as SQL Server does under its default collation.
func notNullFilterKeyCoverage(filter string, columns []string) (onKeys, allKeys bool) {
	named := make([]bool, len(columns))
	for _, term := range andRegex.Split(trimOuterParens(filter), -1) {
		m := notNullTermRegex.FindStringSubmatch(trimOuterParens(term))
		if m == nil {
			return false, false
		}
		col := strings.ReplaceAll(m[1], "]]", "]")
		found := false
		for i, c := range columns {
			if strings.EqualFold(c, col) {
				named[i] = true
				found = true
			}
		}
		if !found {
			return false, false
		}
	}
	for _, n := range named {
		if !n {
			return true, false
		}
	}
	return true, true
}

// GetTemporalTables returns the tables with a SYSTEM_TIME period (sys.periods),
// including those with system versioning off, and the history tables of
// system-versioned tables (sys.tables.temporal_type 1), keyed by
// common.TableKey (SQL Server 2016 and later). The source database maintains
// the period columns and copies old rows of a system-versioned table into its
// history table; Spanner has no equivalent, so this is reported, not migrated.
func (isi InfoSchemaImpl) GetTemporalTables() (map[string]schema.TemporalTable, error) {
	q := `
		SELECT
			SCHEMA_NAME(t.schema_id), t.name, t.temporal_type,
			p.name, COL_NAME(p.object_id, p.start_column_id), COL_NAME(p.object_id, p.end_column_id),
			OBJECT_SCHEMA_NAME(t.history_table_id), OBJECT_NAME(t.history_table_id),
			SCHEMA_NAME(v.schema_id), v.name
		FROM sys.tables AS t
		LEFT JOIN sys.periods AS p ON p.object_id = t.object_id
		LEFT JOIN sys.tables AS v ON v.history_table_id = t.object_id
		WHERE t.temporal_type IN (1, 2) OR p.object_id IS NOT NULL;
	`
	rows, err := isi.Db.Query(q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	res := make(map[string]schema.TemporalTable)
	for rows.Next() {
		var schemaName, name string
		var temporalType int64
		var period, startCol, endCol, histSchema, histName, versionedSchema, versionedName sql.NullString
		if err := rows.Scan(&schemaName, &name, &temporalType, &period, &startCol, &endCol, &histSchema, &histName, &versionedSchema, &versionedName); err != nil {
			return nil, err
		}
		t := schema.TemporalTable{}
		if period.Valid {
			t.Periods = []schema.TemporalPeriod{{Name: period.String, StartColumn: startCol.String, EndColumn: endCol.String}}
		}
		if temporalType == 2 && histName.Valid {
			t.HistoryTable = histSchema.String + "." + histName.String
		}
		if temporalType == 1 && versionedName.Valid {
			t.HistoryOf = versionedSchema.String + "." + versionedName.String
		}
		res[common.TableKey(schemaName, name)] = t
	}
	return res, rows.Err()
}

// GetMaskedColumns returns the dynamic data masking function of each masked
// column (sys.masked_columns, SQL Server 2016 and later), keyed by
// common.TableKey and column name. Spanner has no column masking, so it is
// reported, not migrated.
func (isi InfoSchemaImpl) GetMaskedColumns() (map[string]map[string]string, error) {
	q := `
		SELECT OBJECT_SCHEMA_NAME(object_id), OBJECT_NAME(object_id), name, masking_function
		FROM sys.masked_columns
		WHERE is_masked = 1;
	`
	rows, err := isi.Db.Query(q)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	res := make(map[string]map[string]string)
	for rows.Next() {
		var schemaName, tableName, colName string
		var fn sql.NullString
		if err := rows.Scan(&schemaName, &tableName, &colName, &fn); err != nil {
			return nil, err
		}
		key := common.TableKey(schemaName, tableName)
		if res[key] == nil {
			res[key] = make(map[string]string)
		}
		// The function is shown in the report; a masked column is reported
		// even if the function can't be read.
		maskFn := strings.TrimSpace(fn.String)
		if maskFn == "" {
			maskFn = "masked"
		}
		res[key][colName] = maskFn
	}
	return res, rows.Err()
}

// tableHasPrimaryKey reports whether the table has a primary key. If that
// can't be checked, it returns false, so that a filter is still reported.
func (isi InfoSchemaImpl) tableHasPrimaryKey(table common.SchemaAndName) bool {
	q := `SELECT COUNT(*) FROM sys.indexes WHERE object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2)) AND is_primary_key = 1;`
	var count int64
	if err := isi.Db.QueryRow(q, table.Schema, table.Name).Scan(&count); err != nil {
		logger.Log.Warn(fmt.Sprintf("Couldn't check for a primary key on table %s.%s: %v", table.Schema, table.Name, err))
		return false
	}
	return count > 0
}

// reportFullTextIndex reports the table's full-text index, if any, as skipped.
// SQL Server keeps full-text indexes in sys.fulltext_indexes, not in
// sys.indexes, and a table has at most one. Spanner has no equivalent index
// type, so it is not migrated.
func (isi InfoSchemaImpl) reportFullTextIndex(conv *internal.Conv, table common.SchemaAndName) {
	q := `SELECT COUNT(*) FROM sys.fulltext_indexes WHERE object_id = OBJECT_ID(QUOTENAME(@p1) + '.' + QUOTENAME(@p2));`
	var count int64
	if err := isi.Db.QueryRow(q, table.Schema, table.Name).Scan(&count); err != nil {
		logger.Log.Warn(fmt.Sprintf("Couldn't check for a full-text index on table %s.%s: %v", table.Schema, table.Name, err))
		return
	}
	if count > 0 {
		conv.Unexpected(fmt.Sprintf("Skipping the full-text index on table %s.%s: index type FULLTEXT has no Spanner equivalent", table.Schema, table.Name))
	}
}

// isRowStoreIndexType reports whether sys.indexes.type_desc names a row-store
// B-tree index (CLUSTERED or NONCLUSTERED), the only kind that maps to a
// Spanner secondary index.
func isRowStoreIndexType(typeDesc string) bool {
	switch strings.ToUpper(strings.TrimSpace(typeDesc)) {
	case "CLUSTERED", "NONCLUSTERED":
		return true
	}
	return false
}

func toType(dataType string, charLen sql.NullInt64, numericPrecision, numericScale sql.NullInt64) schema.Type {
	switch {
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

func valsToStrings(vals []interface{}) []string {
	toString := func(val interface{}) string {
		if val == nil {
			return "NULL"
		}
		switch v := val.(type) {
		case []uint8:
			val = string([]byte(v))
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
