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
	"regexp"
	"runtime"
	"strings"
	"sync"
	"weak"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/profiles"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/sources/common"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

type InfoSchemaImpl struct {
	DbName             string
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
func (isi InfoSchemaImpl) GetTableName(dbName string, tableName string) string {
	return tableName
}

// GetRowsFromTable returns a sql Rows object for a table.
func (isi InfoSchemaImpl) GetRowsFromTable(conv *internal.Conv, tableId string) (interface{}, error) {
	tbl := conv.SrcSchema[tableId]
	srcCols := tbl.ColIds
	if len(srcCols) == 0 {
		conv.Unexpected(fmt.Sprintf("Couldn't get source columns for table %s ", tbl.Name))
		return nil, nil
	}
	q := getSelectQuery(isi.DbName, tbl.Schema, tbl.Name, tbl.ColIds, tbl.ColDefs)
	rows, err := isi.Db.Query(q)
	return rows, err
}

func getSelectQuery(srcDb string, schemaName string, tableName string, colIds []string, colDefs map[string]schema.Column) string {
	var selects = make([]string, len(colIds))

	for i, colId := range colIds {
		cn := colDefs[colId].Name
		var s string
		if TimestampReg.MatchString(colDefs[colId].Type.Name) {
			s = fmt.Sprintf(`SYS_EXTRACT_UTC("%s") AS "%s"`, cn, cn)
		} else if len(colDefs[colId].Type.ArrayBounds) == 1 {
			s = fmt.Sprintf(`(SELECT JSON_ARRAYAGG(COLUMN_VALUE RETURNING VARCHAR2(4000))
				FROM TABLE ("%s"."%s")) AS "%s"`, tableName, cn, cn)
		} else {
			switch colDefs[colId].Type.Name {
			case "NUMBER", "INTEGER", "FLOAT":
				// Read numbers as text so that the driver does not convert them to
				// float64 and lose precision (FLOAT holds up to 38 decimal digits).
				s = fmt.Sprintf(`TO_CHAR("%s") AS "%s"`, cn, cn)
			case "XMLTYPE":
				s = fmt.Sprintf(`XMLSERIALIZE(CONTENT "%s" AS CLOB NO INDENT) AS "%s"`, cn, cn)
			case "SDO_GEOMETRY":
				s = fmt.Sprintf(`SDO_UTIL.TO_WKTGEOMETRY("%s") AS "%s"`, cn, cn)
			case "OBJECT":
				s = fmt.Sprintf(`
				(
					CASE WHEN "%s" IS NULL THEN ''
					ELSE
						XMLTYPE("%s").getStringVal()
					END
				) AS "%s"
				`, cn, cn, cn)
			default:
				s = fmt.Sprintf(`"%s"`, cn)
			}
		}
		selects[i] = s
	}

	return fmt.Sprintf(`SELECT %s FROM "%s"."%s"`, strings.Join(selects, ", "), schemaName, tableName)
}

// ProcessData performs data conversion for source database.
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

// GetRowCount with number of rows in each table.
func (isi InfoSchemaImpl) GetRowCount(table common.SchemaAndName) (int64, error) {
	q := fmt.Sprintf("SELECT COUNT(*) FROM \"%s\".\"%s\"", table.Schema, table.Name)
	var count int64
	err := isi.Db.QueryRow(q).Scan(&count)
	return count, err
}

// GetTables fetches user base tables associated with the mapped DB owner from ALL_TABLES.
// It filters out Oracle internal/backing tables and non-permanent tables:
//   - Global temporary tables (TEMPORARY = 'Y') and updatable MV log tables (RUPD$_*)
//   - Domain index secondary tables (SECONDARY = 'Y', e.g. Oracle Text DR$* and Spatial MDRT_*$)
//   - Nested table storage tables (NESTED = 'YES')
//   - Recycle bin dropped tables (DROPPED = 'YES')
//   - Index-organized table overflow and mapping segments (IOT_TYPE IN ('IOT_OVERFLOW', 'IOT_MAPPING'))
//   - Materialized view log tables (MLOG$_*, RUPD$_*), AQ internal tables (AQ$_*), and Flashback Archive tables (SYS_FBA_*)
//   - Materialized view container tables (ALL_MVIEWS) and external tables (ALL_EXTERNAL_TABLES)
func (isi InfoSchemaImpl) GetTables() ([]common.SchemaAndName, error) {
	q := `SELECT TABLE_NAME FROM ALL_TABLES T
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
		)`
	rows, err := isi.Db.Query(q, isi.DbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var tables []common.SchemaAndName
	var tableName string
	for rows.Next() {
		err := rows.Scan(&tableName)
		if err == nil {
			tables = append(tables, common.SchemaAndName{Schema: isi.DbName, Name: tableName})
		}
	}
	return tables, nil
}

// identityStartRegex and identityIncrementRegex read the start value and step
// from ALL_TAB_IDENTITY_COLS.IDENTITY_OPTIONS, such as
// "START WITH: 1000, INCREMENT BY: 10, MAX_VALUE: 9999999999999999999999999999, ...".
var (
	identityStartRegex     = regexp.MustCompile(`START WITH: (-?\d+)`)
	identityIncrementRegex = regexp.MustCompile(`INCREMENT BY: (-?\d+)`)
)

// addIdentityOptions records the start value and increment of the identity
// columns in colDefs, which Spanner identity columns don't keep. placeholders
// and args are the owner and table name bind values of GetColumnsBatch.
func (isi InfoSchemaImpl) addIdentityOptions(conv *internal.Conv, placeholders []string, args []interface{}, colDefs map[string]map[string]schema.Column) {
	q := fmt.Sprintf(`SELECT TABLE_NAME, COLUMN_NAME, IDENTITY_OPTIONS FROM ALL_TAB_IDENTITY_COLS WHERE OWNER = :1 AND TABLE_NAME IN (%s)`, strings.Join(placeholders, ","))
	rows, err := isi.Db.Query(q, args...)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("couldn't get identity start value and increment: %s", err))
		return
	}
	defer rows.Close()
	for rows.Next() {
		var tableName, colName string
		var options sql.NullString
		if err := rows.Scan(&tableName, &colName, &options); err != nil {
			conv.Unexpected(fmt.Sprintf("can't scan identity column: %v", err))
			continue
		}
		for colId, c := range colDefs[tableName] {
			if c.Name != colName {
				continue
			}
			if m := identityStartRegex.FindStringSubmatch(options.String); m != nil {
				c.IdentitySeed = m[1]
			}
			if m := identityIncrementRegex.FindStringSubmatch(options.String); m != nil {
				c.IdentityIncrement = m[1]
			}
			colDefs[tableName][colId] = c
		}
	}
}

// GetColumnsBatch fetches column metadata simultaneously for multiple tables via ALL_TAB_COLS.
// It extracts the column data types, nullable bounds, character capacities, precision/scales,
// and implicitly generated identities (such as AUTO_INCREMENT mappings for IDENTITY_COLUMN='YES').
// Invisible columns and virtual columns are handled inherently as they appear in ALL_TAB_COLS.
// Limitations: complex abstract domains (like custom object schemas) may fall back to default mappings.
func (isi InfoSchemaImpl) GetColumnsBatch(conv *internal.Conv, tables []common.SchemaAndName) (map[string]common.TableColumns, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	tableNames := make([]string, len(tables))
	for i, t := range tables {
		tableNames[i] = t.Name
	}

	owner := strings.ToUpper(isi.DbName)

	// Create numbered placeholders :2, :3, etc.
	placeholders := make([]string, len(tables))
	args := make([]interface{}, len(tables)+1)
	args[0] = owner
	for i, name := range tableNames {
		placeholders[i] = fmt.Sprintf(":%d", i+2)
		args[i+1] = name
	}

	var hasIdentityColumn int
	err := isi.Db.QueryRow("SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'IDENTITY_COLUMN'").Scan(&hasIdentityColumn)
	if err != nil {
		hasIdentityColumn = 0
	}

	// ALL_TAB_COLS.COLLATION (column-level collation) exists from Oracle 12.2.
	var hasCollationColumn int
	err = isi.Db.QueryRow("SELECT COUNT(*) FROM all_tab_cols WHERE table_name = 'ALL_TAB_COLS' AND column_name = 'COLLATION'").Scan(&hasCollationColumn)
	if err != nil {
		hasCollationColumn = 0
	}
	collationCol := "NULL AS COLLATION"
	if hasCollationColumn > 0 {
		collationCol = "COLLATION"
	}

	var q string
	// CHAR_LENGTH (declared length in characters) is used instead of DATA_LENGTH
	// (length in bytes) so that VARCHAR2(n CHAR), NVARCHAR2(n), NCHAR(n) etc. map
	// to Spanner STRING(n), which is also measured in characters. RAW(n) and
	// UROWID(n) have no character length (CHAR_LENGTH is 0), so their declared
	// length in bytes (DATA_LENGTH) is used instead.
	//
	// Hidden system generated columns are skipped (USER_GENERATED = 'YES' from 12c,
	// HIDDEN_COLUMN = 'NO' in 11g), such as the SYS_NC...$ columns behind function based
	// indexes, the SYS_C...$ columns left by SET UNUSED and the storage columns of XMLTYPE.
	// This matches the MySQL and PostgreSQL sources (information_schema.COLUMNS), while
	// keeping ALL_TAB_COLS for VIRTUAL_COLUMN and preserving user INVISIBLE columns (12c+).
	if hasIdentityColumn > 0 {
		q = fmt.Sprintf(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, IDENTITY_COLUMN, VIRTUAL_COLUMN, %s 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (%s) AND USER_GENERATED = 'YES' 
		ORDER BY TABLE_NAME, COLUMN_ID`, collationCol, strings.Join(placeholders, ","))
	} else {
		q = fmt.Sprintf(`SELECT TABLE_NAME, COLUMN_NAME, DATA_TYPE, NULLABLE, DATA_DEFAULT, CASE WHEN DATA_TYPE IN ('RAW', 'UROWID') THEN DATA_LENGTH ELSE CHAR_LENGTH END AS COL_LENGTH, DATA_PRECISION, DATA_SCALE, 'NO' AS IDENTITY_COLUMN, VIRTUAL_COLUMN, %s 
		FROM ALL_TAB_COLS 
		WHERE OWNER = :1 AND TABLE_NAME IN (%s) AND HIDDEN_COLUMN = 'NO' 
		ORDER BY TABLE_NAME, COLUMN_ID`, collationCol, strings.Join(placeholders, ","))
	}

	rows, err := isi.Db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	colDefs := make(map[string]map[string]schema.Column)
	colIds := make(map[string][]string)
	hasIdentity := false

	for rows.Next() {
		var tableName, colName, dataType, isNullable, identityCol, virtualCol string
		var colDefault, collation sql.NullString
		var colLength, numericPrecision, numericScale sql.NullInt64

		err := rows.Scan(&tableName, &colName, &dataType, &isNullable, &colDefault, &colLength, &numericPrecision, &numericScale, &identityCol, &virtualCol, &collation)
		if err != nil {
			continue
		}

		colId := internal.GenerateColumnId()

		var colAutoGen ddl.AutoGenCol
		if identityCol == "YES" {
			colAutoGen = ddl.AutoGenCol{
				Name:           constants.AUTO_INCREMENT,
				GenerationType: constants.AUTO_INCREMENT,
			}
			hasIdentity = true
		}

		c := schema.Column{
			Id:        colId,
			Name:      colName,
			Type:      toType(dataType, colLength, numericPrecision, numericScale),
			NotNull:   isNullable == "N",
			AutoGen:   colAutoGen,
			Collation: nonBinaryCollation(collation),
		}

		// DATA_DEFAULT holds the sequence nextval for identity columns and the
		// generation expression for virtual columns; only populate DefaultValue for
		// regular column defaults. Sequence-backed defaults (DEFAULT seq.NEXTVAL)
		// on INT64-fitting columns are migrated to Spanner BIT_REVERSED_POSITIVE
		// sequences; non-INT64 sequence defaults are recorded in UnmigratedSequence
		// so leading primary keys receive a hotspot warning.
		if colDefault.Valid && identityCol != "YES" && virtualCol != "YES" {
			if seqSchema, seqName, isSeq := parseSequenceNextval(colDefault.String); isSeq {
				if seqSchema == "" {
					seqSchema = owner
				}
				if oracleFitsInt64(c.Type) {
					c.AutoGen = ddl.AutoGenCol{
						Name:           isi.registerSequence(conv, seqSchema, seqName),
						GenerationType: constants.SEQUENCE,
					}
				} else {
					c.Ignored.Default = true
					c.UnmigratedSequence = seqName
				}
			} else {
				stmt, ok := toSpannerDefault(colDefault.String, dataType, conv.SpDialect)
				if !ok {
					c.Ignored.Default = true
				} else if stmt != "" {
					c.DefaultValue = ddl.DefaultValue{
						IsPresent: true,
						Value: ddl.Expression{
							ExpressionId: internal.GenerateExpressionId(),
							Statement:    stmt,
						},
					}
				}
			}
		} else if colDefault.Valid && virtualCol == "YES" && !strings.HasPrefix(colName, "SYS_") {
			c.GeneratedColumn = ddl.GeneratedColumn{
				IsPresent: true,
				Type:      ddl.GeneratedColVirtual,
				Value: ddl.Expression{
					ExpressionId: internal.GenerateExpressionId(),
					Statement:    colDefault.String,
				},
			}
		}

		if _, ok := colDefs[tableName]; !ok {
			colDefs[tableName] = make(map[string]schema.Column)
		}
		colDefs[tableName][colId] = c
		colIds[tableName] = append(colIds[tableName], colId)
	}

	if hasIdentity {
		isi.addIdentityOptions(conv, placeholders, args, colDefs)
	}

	result := make(map[string]common.TableColumns)
	for _, t := range tables {
		for id, cd := range colDefs[t.Name] {
			if cd.GeneratedColumn.IsPresent {
				stmt := toSpannerGeneratedExpr(cd.GeneratedColumn.Value.Statement, colDefs[t.Name], conv.SpDialect)
				if stmt == "" {
					cd.GeneratedColumn = ddl.GeneratedColumn{}
				} else {
					cd.GeneratedColumn.Value.Statement = stmt
				}
				colDefs[t.Name][id] = cd
			}
		}
		result[t.Name] = common.TableColumns{
			ColDefs: colDefs[t.Name],
			ColIds:  colIds[t.Name],
		}
	}
	return result, nil
}

// nonBinaryCollation returns the collation of a column (ALL_TAB_COLS.COLLATION)
// if it compares values differently from Spanner, which compares strings by
// their bytes, and "" otherwise. BINARY and the default USING_NLS_COMP (BINARY
// unless NLS_COMP is changed) compare by bytes; any other collation, such as
// BINARY_CI or a linguistic collation, does not.
func nonBinaryCollation(collation sql.NullString) string {
	c := strings.ToUpper(strings.TrimSpace(collation.String))
	if !collation.Valid || c == "" || c == "BINARY" || c == "USING_NLS_COMP" {
		return ""
	}
	return c
}

// toType builds the source schema type of a column. length is the declared length
// of the column: in characters for character types (CHAR_LENGTH) and in bytes for
// RAW and UROWID (DATA_LENGTH).
func toType(dataType string, length sql.NullInt64, numericPrecision sql.NullInt64, numericScale sql.NullInt64) schema.Type {
	// Simple mapping for now
	if strings.HasPrefix(dataType, "INTERVAL") {
		// Oracle reports intervals with their precisions in the type name (e.g.
		// INTERVAL DAY(3) TO SECOND(2)), so they are not added again as modifiers.
		return schema.Type{Name: dataType}
	}
	if dataType == "NUMBER" && !numericPrecision.Valid && numericScale.Valid && numericScale.Int64 == 0 {
		// INTEGER, INT, SMALLINT and NUMBER(*,0) are all reported as NUMBER with a
		// NULL precision and a scale of 0. Report them as INTEGER so that they are
		// not mistaken for an unconstrained NUMBER.
		return schema.Type{Name: "INTEGER"}
	} else if numericPrecision.Valid && numericScale.Valid && numericScale.Int64 != 0 {
		return schema.Type{Name: dataType, Mods: []int64{numericPrecision.Int64, numericScale.Int64}}
	} else if numericPrecision.Valid {
		return schema.Type{Name: dataType, Mods: []int64{numericPrecision.Int64}}
	} else if length.Valid && (strings.Contains(dataType, "CHAR") || dataType == "RAW" || dataType == "UROWID") {
		return schema.Type{Name: dataType, Mods: []int64{length.Int64}}
	}
	return schema.Type{Name: dataType}
}

// GetConstraintsBatch filters ALL_CONSTRAINTS to selectively capture primary keys ('P')
// and Check constraints ('C'). It filters out the check constraints Oracle creates for NOT NULL
// columns since they are processed directly via table column definitions.
// It does not capture foreign key constraints directly; they are fetched securely in GetForeignKeysBatch.
// Functional dependencies or advanced check constraints using user-defined functions are unsupported
// via standard schema mapping.
func (isi InfoSchemaImpl) GetConstraintsBatch(conv *internal.Conv, tables []common.SchemaAndName) (map[string]common.TableConstraints, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	tableNames := make([]string, len(tables))
	for i, t := range tables {
		tableNames[i] = t.Name
	}

	owner := strings.ToUpper(isi.DbName)
	placeholders := make([]string, len(tables))
	args := make([]interface{}, len(tables)+1)
	args[0] = owner
	for i, name := range tableNames {
		placeholders[i] = fmt.Sprintf(":%d", i+2)
		args[i+1] = name
	}

	// The column's nullability is fetched to recognise the check constraints Oracle creates
	// for NOT NULL columns (see isNotNullConstraint).
	q := fmt.Sprintf(`SELECT 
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
		WHERE t.owner = :1 AND k.table_name IN (%s)
		ORDER BY k.table_name, k.position, t.constraint_name`, strings.Join(placeholders, ","))

	rows, err := isi.Db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	primaryKeys := make(map[string][]string)
	m := make(map[string]map[string][]string)
	checkKeys := make(map[string]map[string]schema.CheckConstraint)
	checkKeyOrder := make(map[string][]string)
	disabledChecks := make(map[string][]string)
	disabledCheckSeen := make(map[string]map[string]bool)

	var tableName, col, constraint, constraintName string
	var condition, nullable, status sql.NullString

	for rows.Next() {
		err := rows.Scan(&tableName, &col, &constraint, &condition, &constraintName, &nullable, &status)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		if col == "" || constraint == "" {
			continue
		}

		switch constraint {
		case "P":
			primaryKeys[tableName] = append(primaryKeys[tableName], col)
		case "C":
			if _, ok := m[tableName]; !ok {
				m[tableName] = make(map[string][]string)
			}
			m[tableName][col] = append(m[tableName][col], constraint)

			if condition.Valid && !isNotNullConstraint(condition.String, col, nullable.String) {
				if status.String == "DISABLED" {
					if _, ok := disabledCheckSeen[tableName]; !ok {
						disabledCheckSeen[tableName] = make(map[string]bool)
					}
					if !disabledCheckSeen[tableName][constraintName] {
						disabledCheckSeen[tableName][constraintName] = true
						disabledChecks[tableName] = append(disabledChecks[tableName], constraintName)
					}
					continue
				}
				if _, ok := checkKeys[tableName]; !ok {
					checkKeys[tableName] = make(map[string]schema.CheckConstraint)
				}
				if _, exists := checkKeys[tableName][constraintName]; !exists {
					checkKeyOrder[tableName] = append(checkKeyOrder[tableName], constraintName)
					checkKeys[tableName][constraintName] = schema.CheckConstraint{
						Id:     internal.GenerateCheckConstrainstId(),
						Name:   constraintName,
						Expr:   "(" + toSpannerGeneratedExpr(condition.String, nil, conv.SpDialect) + ")",
						ExprId: internal.GenerateExpressionId(),
					}
				}
			}

		default:
			if _, ok := m[tableName]; !ok {
				m[tableName] = make(map[string][]string)
			}
			m[tableName][col] = append(m[tableName][col], constraint)
		}
	}

	result := make(map[string]common.TableConstraints)
	for _, t := range tables {
		var checks []schema.CheckConstraint
		if ckMap, ok := checkKeys[t.Name]; ok {
			for _, ckName := range checkKeyOrder[t.Name] {
				checks = append(checks, ckMap[ckName])
			}
		}

		result[t.Name] = common.TableConstraints{
			PrimaryKeys:              primaryKeys[t.Name],
			ColumnConstraints:        m[t.Name],
			CheckConstraints:         checks,
			DisabledCheckConstraints: disabledChecks[t.Name],
		}
	}
	return result, nil
}

// periodCheckReg matches the check constraint Oracle creates for a period
// declared with its columns (PERIOD FOR p (start, end)):
// "(START < END) and (P > 0)", where P is the hidden column Oracle adds for
// the period.
var periodCheckReg = regexp.MustCompile(`(?i)^\(\s*("[^"]+"|[^\s()<>"]+)\s*<\s*("[^"]+"|[^\s()<>"]+)\s*\)\s+and\s+\(\s*("[^"]+"|[^\s()<>"]+)\s*>\s*0\s*\)$`)

// hiddenPeriodCheckReg matches the check constraint Oracle creates for a
// period declared without columns (PERIOD FOR p): "P_START < P_END", on the
// hidden columns Oracle adds for the period's start and end.
var hiddenPeriodCheckReg = regexp.MustCompile(`^(?:\(\s*("[^"]+"|[^\s()<>"]+)\s*<\s*("[^"]+"|[^\s()<>"]+)\s*\)|("[^"]+"|[^\s()<>"]+)\s*<\s*("[^"]+"|[^\s()<>"]+))$`)

// GetTemporalTables returns the tables with valid-time periods (PERIOD FOR,
// Oracle 12c and later), keyed by common.TableKey. Oracle keeps a period as a
// hidden virtual column with the period's name, and a check constraint on the
// period's start and end columns. A table can have several periods. Spanner
// has no periods, so they are reported, not migrated. The query uses only
// columns that Oracle 11g also has, so it runs (and finds nothing) there.
func (isi InfoSchemaImpl) GetTemporalTables() (map[string]schema.TemporalTable, error) {
	q := `SELECT c.table_name, c.column_name, k.constraint_name, k.search_condition
		FROM all_tab_cols c
		INNER JOIN all_constraints k
		ON (k.owner = c.owner AND k.table_name = c.table_name AND k.constraint_type = 'C')
		WHERE c.owner = :1 AND c.hidden_column = 'YES' AND c.virtual_column = 'YES'
			AND c.column_id IS NULL
		ORDER BY c.table_name, c.internal_column_id, k.constraint_name`
	rows, err := isi.Db.Query(q, strings.ToUpper(isi.DbName))
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	unquote := func(s string) string { return strings.Trim(s, `"`) }
	res := make(map[string]schema.TemporalTable)
	for rows.Next() {
		var tableName, colName, constraintName string
		var condition sql.NullString
		if err := rows.Scan(&tableName, &colName, &constraintName, &condition); err != nil {
			return nil, err
		}
		cond := strings.TrimSpace(condition.String)
		var start, end string
		if m := periodCheckReg.FindStringSubmatch(cond); m != nil && unquote(m[3]) == colName {
			start, end = unquote(m[1]), unquote(m[2])
		} else if m := hiddenPeriodCheckReg.FindStringSubmatch(cond); m != nil {
			// The condition is either parenthesized (groups 1, 2) or not (3, 4).
			s, e := unquote(m[1]+m[3]), unquote(m[2]+m[4])
			if s != colName+"_START" || e != colName+"_END" {
				continue
			}
			start, end = s, e
		} else {
			continue
		}
		key := common.TableKey(isi.DbName, tableName)
		t := res[key]
		t.Periods = append(t.Periods, schema.TemporalPeriod{
			Name:            colName,
			StartColumn:     start,
			EndColumn:       end,
			CheckConstraint: constraintName,
		})
		res[key] = t
	}
	return res, rows.Err()
}

// isNotNullConstraint reports whether a check constraint is the one Oracle creates for a
// NOT NULL column: the condition is exactly `"COL" IS NOT NULL` on that column and the
// column is NOT NULL. Such constraints are skipped because the column's NOT NULL already
// carries them. User-written checks are kept, e.g. `EMAIL IS NOT NULL OR PHONE IS NOT NULL`,
// or `EMAIL IS NOT NULL` on a nullable column.
func isNotNullConstraint(condition, col, nullable string) bool {
	return nullable == "N" && strings.TrimSpace(condition) == `"`+col+`" IS NOT NULL`
}

// GetForeignKeysBatch specifically pulls referential constraints by mapping R_CONSTRAINT_NAMEs
// between referencing and referenced columns using ALL_CONS_COLUMNS joined structurally,
// including delete_rule, deferrable, and enabled/disabled status from ALL_CONSTRAINTS.
// It uniquely captures cross-table multi-column foreign constraints by aggregating based on constraint name.
func (isi InfoSchemaImpl) GetForeignKeysBatch(conv *internal.Conv, tables []common.SchemaAndName) (map[string]common.TableForeignKeys, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	tableNames := make([]string, len(tables))
	for i, t := range tables {
		tableNames[i] = t.Name
	}

	owner := strings.ToUpper(isi.DbName)
	placeholders := make([]string, len(tables))
	args := make([]interface{}, len(tables)+1)
	args[0] = owner
	for i, name := range tableNames {
		placeholders[i] = fmt.Sprintf(":%d", i+2)
		args[i+1] = name
	}

	// The n-th referencing column (A) is paired with the n-th referenced column (B) by
	// matching positions, so that composite foreign keys keep one pair per column.
	q := fmt.Sprintf(`SELECT 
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
		WHERE A.owner = :1 AND A.table_name IN (%s)
		ORDER BY A.table_name, A.constraint_name, A.position`, strings.Join(placeholders, ","))

	rows, err := isi.Db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var tableName, col, refCol, refTable, fKeyName string
	var deleteRule, deferrable, status sql.NullString
	fKeys := make(map[string]map[string]common.FkConstraint)
	fkOrder := make(map[string][]string)
	disabledFks := make(map[string][]string)
	disabledFkSeen := make(map[string]map[string]bool)

	for rows.Next() {
		err := rows.Scan(&tableName, &refTable, &col, &refCol, &fKeyName, &deleteRule, &deferrable, &status)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}
		if status.String == "DISABLED" {
			if _, ok := disabledFkSeen[tableName]; !ok {
				disabledFkSeen[tableName] = make(map[string]bool)
			}
			if !disabledFkSeen[tableName][fKeyName] {
				disabledFkSeen[tableName][fKeyName] = true
				disabledFks[tableName] = append(disabledFks[tableName], fKeyName)
			}
			continue
		}
		if _, ok := fKeys[tableName]; !ok {
			fKeys[tableName] = make(map[string]common.FkConstraint)
		}
		if _, found := fKeys[tableName][fKeyName]; found {
			fk := fKeys[tableName][fKeyName]
			fk.Cols = append(fk.Cols, col)
			fk.Refcols = append(fk.Refcols, refCol)
			fKeys[tableName][fKeyName] = fk
			continue
		}
		onDelete := deleteRule.String
		if onDelete == "" {
			onDelete = constants.FK_NO_ACTION
		}
		fkOrder[tableName] = append(fkOrder[tableName], fKeyName)
		fKeys[tableName][fKeyName] = common.FkConstraint{
			Name:         fKeyName,
			Table:        refTable,
			Refcols:      []string{refCol},
			Cols:         []string{col},
			OnDelete:     onDelete,
			OnUpdate:     constants.FK_NO_ACTION,
			IsDeferrable: deferrable.String == "DEFERRABLE",
		}
	}

	result := make(map[string]common.TableForeignKeys)
	for _, t := range tables {
		var fks []schema.ForeignKey
		if tableFkeys, ok := fKeys[t.Name]; ok {
			for _, fkName := range fkOrder[t.Name] {
				fkData := tableFkeys[fkName]
				fks = append(fks, schema.ForeignKey{
					Id:               internal.GenerateForeignkeyId(),
					Name:             fkName,
					ColumnNames:      fkData.Cols,
					ReferTableName:   fkData.Table,
					ReferColumnNames: fkData.Refcols,
					OnDelete:         fkData.OnDelete,
					OnUpdate:         fkData.OnUpdate,
					IsDeferrable:     fkData.IsDeferrable,
				})
			}
		}
		result[t.Name] = common.TableForeignKeys{
			ForeignKeys:         fks,
			DisabledForeignKeys: disabledFks[t.Name],
		}
	}
	return result, nil
}

// GetIndexesBatch extracts database indices and configuration boundaries from Oracle ALL_INDEXES.
//
// WHAT IT FETCHES:
// - NORMAL: Standard B-Tree indices mapping dynamically down to Spanner B-Tree indices.
// - UNIQUE: Unique constraint-backed indices.
// - COMPOSITE: Multi-column indices (automatically handles maintaining the column ORDER/Position).
// - BITMAP: Standard Bitmap indices are fetched and converted into standard Spanner B-Tree indices.
// - REVERSE: Reverse key indices are fetched and migrated as standard indices in Spanner.
//
// WHAT IT IGNORES / OMITS:
//   - FUNCTION-BASED INDICES: Automatically bypassed. If the index relies on an expression (e.g. UPPER(name)
//     which introduces parenthesis parsing '(' and ')'), it skips generation because Spanner native
//     indices do not support them functionally without explicit generated columns or search indices.
func (isi InfoSchemaImpl) GetIndexesBatch(conv *internal.Conv, tables []common.SchemaAndName, colDefs map[string]common.TableColumns) (map[string]common.TableIndexes, error) {
	if len(tables) == 0 {
		return nil, nil
	}
	tableNames := make([]string, len(tables))
	for i, t := range tables {
		tableNames[i] = t.Name
	}

	owner := strings.ToUpper(isi.DbName)
	placeholders := make([]string, len(tables))
	args := make([]interface{}, len(tables)+1)
	args[0] = owner
	for i, name := range tableNames {
		placeholders[i] = fmt.Sprintf(":%d", i+2)
		args[i+1] = name
	}

	// Oracle enforces a primary key with an index that is listed in ALL_INDEXES like any
	// other index. Spanner already indexes the primary key, so the index enforcing the
	// primary key is skipped when it has exactly the primary key columns (same columns in
	// the same order). An existing wider index reused by Oracle to enforce the primary key
	// (e.g. index on (ID, NAME) for PRIMARY KEY (ID)) is still migrated.
	//
	// Oracle also creates a system-generated unique index on the hidden set-ID column of
	// each NESTED TABLE column, but ALL_IND_COLUMNS reports the parent nested-table column
	// name as its key column. Those internal indexes are excluded via ALL_NESTED_TABLES.
	//
	// ALL_INDEXES.STATUS is 'N/A' for partitioned indexes, whose usability is tracked per
	// partition (ALL_IND_PARTITIONS) or subpartition (ALL_IND_SUBPARTITIONS). A partitioned
	// index with no USABLE partition or subpartition is reported as UNUSABLE so it is
	// skipped like a non-partitioned unusable index.
	//
	// Only indexes on the user's own tables are read (IC.table_owner = IC.index_owner), so an
	// index the user owns on another schema's table with the same name is not attached here.
	q := fmt.Sprintf(`SELECT 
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
		WHERE IC.index_owner = :1 AND IC.table_owner = IC.index_owner AND IC.table_name IN (%s)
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
		ORDER BY IC.table_name, IC.index_name, IC.column_position`, strings.Join(placeholders, ","))

	rows, err := isi.Db.Query(q, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	colNameIdMap := make(map[string]map[string]string)
	for tableName, tableCols := range colDefs {
		colNameIdMap[tableName] = make(map[string]string)
		for colId, col := range tableCols.ColDefs {
			colNameIdMap[tableName][col.Name] = colId
		}
	}

	indexMap := make(map[string]map[string]schema.Index)
	indexOrder := make(map[string][]string)
	ignoredIndexes := make(map[string]map[string]bool)
	disabledIndexes := make(map[string][]string)
	disabledIndexSeen := make(map[string]map[string]bool)

	var tableName, name, column, unique, indexType string
	var collation, colexpression, indexStatus, funcIdxStatus sql.NullString

	for rows.Next() {
		if err := rows.Scan(&tableName, &name, &column, &collation, &unique, &colexpression, &indexType, &indexStatus, &funcIdxStatus); err != nil {
			conv.Unexpected(fmt.Sprintf("Can't scan: %v", err))
			continue
		}

		if _, ok := indexMap[tableName]; !ok {
			indexMap[tableName] = make(map[string]schema.Index)
			ignoredIndexes[tableName] = make(map[string]bool)
		}

		if isUnsupportedOracleIndexType(indexType) {
			if !ignoredIndexes[tableName][name] {
				conv.Unexpected(fmt.Sprintf("Skipping index %s on table %s: index type %s has no Spanner equivalent", name, tableName, strings.ToUpper(strings.TrimSpace(indexType))))
				ignoredIndexes[tableName][name] = true
			}
			continue
		}

		if indexStatus.String == "UNUSABLE" || funcIdxStatus.String == "DISABLED" {
			if _, ok := disabledIndexSeen[tableName]; !ok {
				disabledIndexSeen[tableName] = make(map[string]bool)
			}
			if !disabledIndexSeen[tableName][name] {
				disabledIndexSeen[tableName][name] = true
				disabledIndexes[tableName] = append(disabledIndexes[tableName], name)
			}
			continue
		}

		// Resolve the index key column:
		// 1. Regular ASC column: IE.column_expression is NULL and IC.column_name is the column.
		// 2. DESC on a regular column: IC.column_name is a hidden SYS_NC...$ column and
		//    IE.column_expression is the quoted column name ("COL").
		// 3. Index on a user-defined virtual column: IC.column_name is the virtual column
		//    name (not SYS_...) and IE.column_expression is its generation expression.
		// 4. Function-based index (e.g. LOWER("NAME") or "PRICE"+"QTY"): IC.column_name is
		//    SYS_NC...$ and IE.column_expression is an expression; skip the index.
		var colId string
		if !colexpression.Valid {
			colId = colNameIdMap[tableName][column]
		} else {
			expr := strings.TrimSpace(colexpression.String)
			if len(expr) >= 2 && expr[0] == '"' && expr[len(expr)-1] == '"' {
				colId = colNameIdMap[tableName][expr[1:len(expr)-1]]
			}
			if colId == "" && !strings.HasPrefix(column, "SYS_") {
				colId = colNameIdMap[tableName][column]
			}
		}
		if colId == "" {
			if !ignoredIndexes[tableName][name] {
				conv.Unexpected(fmt.Sprintf("Skipping function-based index %s on table %s", name, tableName))
				ignoredIndexes[tableName][name] = true
			}
			continue
		}

		if _, found := indexMap[tableName][name]; !found {
			indexOrder[tableName] = append(indexOrder[tableName], name)
			indexMap[tableName][name] = schema.Index{
				Id:     internal.GenerateIndexesId(),
				Name:   name,
				Unique: (unique == "UNIQUE"),
			}
		}

		idx := indexMap[tableName][name]
		idx.Keys = append(idx.Keys, schema.Key{
			ColId: colId,
			Desc:  (collation.Valid && collation.String == "DESC"),
		})
		indexMap[tableName][name] = idx
	}

	result := make(map[string]common.TableIndexes)
	for _, t := range tables {
		var indexes []schema.Index
		if tableIdxs, ok := indexMap[t.Name]; ok {
			for _, idxName := range indexOrder[t.Name] {
				if !ignoredIndexes[t.Name][idxName] {
					indexes = append(indexes, tableIdxs[idxName])
				}
			}
		}
		result[t.Name] = common.TableIndexes{
			Indexes:         indexes,
			DisabledIndexes: disabledIndexes[t.Name],
		}
	}
	return result, nil
}

// isUnsupportedOracleIndexType reports whether an Oracle ALL_INDEXES.INDEX_TYPE
// value represents a specialized index (such as Oracle Text, Spatial, or XML
// domain indexes) that has no equivalent in Spanner and should be skipped
// rather than migrated as an ordinary B-tree index.
func isUnsupportedOracleIndexType(indexType string) bool {
	switch strings.ToUpper(strings.TrimSpace(indexType)) {
	case "DOMAIN", "FUNCTION-BASED DOMAIN", "CLUSTER", "LOB", "IOT - TOP", "VECTOR":
		return true
	default:
		return false
	}
}

// buildVals constructs []sql.RawBytes value containers to scan row
// results into.  Returns both the underlying containers (as a slice)
// as well as an interface{} of pointers to containers to pass to
// rows.Scan.
func buildVals(n int) (v []sql.RawBytes, iv []interface{}) {
	v = make([]sql.RawBytes, n)
	// rows.Scan wants '[]interface{}' as an argument, so we must copy the
	// references into such a slice.
	iv = make([]interface{}, len(v))
	for i := range v {
		iv[i] = &v[i]
	}
	return v, iv
}

func valsToStrings(vals []sql.RawBytes) []string {
	toString := func(val sql.RawBytes) string {
		if val == nil {
			return "NULL"
		}
		return string(val)
	}
	var s []string
	for _, v := range vals {
		s = append(s, toString(v))
	}
	return s
}

var TimestampReg = regexp.MustCompile(`^TIMESTAMP(\(\d+\))?(\s+WITH(\s+LOCAL)?\s+TIME\s+ZONE)?$`)
var IntervalReg = regexp.MustCompile(`^INTERVAL\s+(YEAR(\(\d+\))?\s+TO\s+MONTH|DAY(\(\d+\))?\s+TO\s+SECOND(\(\d+\))?)$`)
var currentTimeDefaultReg = regexp.MustCompile(`(?i)^(sysdate|current_date|systimestamp(\(\s*\d*\s*\))?|current_timestamp(\(\s*\d*\s*\))?|localtimestamp(\(\s*\d*\s*\))?)$`)
var sequenceNextvalReg = regexp.MustCompile(`(?i)\.\s*"?nextval"?$`)
var dateLiteralDefaultReg = regexp.MustCompile(`(?i)^date\s+'(\d{4}-\d{2}-\d{2})'$`)
var toDateDefaultReg = regexp.MustCompile(`(?i)^to_date\s*\(`)

// toSpannerDefault translates an Oracle DATA_DEFAULT expression into a Spanner
// default expression. It returns ("", true) when the expression represents no
// default (empty, NULL, or '' which is NULL in Oracle), ("", false) when the
// default cannot be migrated and should be marked Ignored.Default (e.g. a
// sequence .NEXTVAL reference or an Oracle DATE expression whose Spanner type
// does not match TIMESTAMP), and (stmt, true) for candidate expressions that
// Spanner's DDLVerifier will validate against the staging database.
func toSpannerDefault(raw string, dataType string, dialect string) (string, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", true
	}
	unwrapped := stripOuterParens(s)
	if strings.EqualFold(unwrapped, "NULL") || unwrapped == "''" {
		return "", true
	}
	if sequenceNextvalReg.MatchString(unwrapped) {
		return "", false
	}
	if currentTimeDefaultReg.MatchString(unwrapped) {
		if dialect == constants.DIALECT_POSTGRESQL {
			return "CURRENT_TIMESTAMP", true
		}
		return "CURRENT_TIMESTAMP()", true
	}
	// Oracle DATE maps to Spanner TIMESTAMP/TIMESTAMPTZ by default.
	// - DATE 'YYYY-MM-DD' has type DATE in GoogleSQL (which passes SELECT CAST(DATE '...' AS TIMESTAMP)
	//   in the verifier yet is rejected by Spanner DDL on a TIMESTAMP column), so rewrite it to a
	//   TIMESTAMP/timestamptz literal.
	// - TO_DATE(...) returns DATE in Spanner PostgreSQL (which passes SELECT CAST(to_date(...) AS TIMESTAMPTZ)
	//   in the verifier yet is rejected by Spanner DDL on a TIMESTAMPTZ column) and uses Oracle format
	//   masks, so mark it unsupported.
	if m := dateLiteralDefaultReg.FindStringSubmatch(unwrapped); m != nil && dataType == "DATE" {
		if dialect == constants.DIALECT_POSTGRESQL {
			return fmt.Sprintf("'%s 00:00:00'::timestamptz", m[1]), true
		}
		return fmt.Sprintf("TIMESTAMP '%s 00:00:00'", m[1]), true
	}
	if toDateDefaultReg.MatchString(unwrapped) {
		return "", false
	}
	if dialect != constants.DIALECT_POSTGRESQL {
		s = normalizeGSQLStringLiterals(s)
	}
	return s, true
}

func stripOuterParens(s string) string {
	for len(s) >= 2 && s[0] == '(' && s[len(s)-1] == ')' {
		depth := 0
		inSingle := false
		balanced := true
		for i := 0; i < len(s)-1; i++ {
			ch := s[i]
			if ch == '\'' {
				inSingle = !inSingle
				continue
			}
			if inSingle {
				continue
			}
			if ch == '(' {
				depth++
			} else if ch == ')' {
				depth--
				if depth == 0 {
					balanced = false
					break
				}
			}
		}
		if !balanced {
			break
		}
		s = strings.TrimSpace(s[1 : len(s)-1])
	}
	return s
}

// normalizeGSQLStringLiterals rewrites SQL doubled single quotes ('') and raw
// backslashes inside single-quoted string literals to GoogleSQL escapes (\' and \\).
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

// toSpannerGeneratedExpr normalizes an Oracle virtual column expression from
// ALL_TAB_COLS.DATA_DEFAULT for the target Spanner dialect. Oracle canonicalizes
// column references in virtual column expressions as double-quoted identifiers
// (e.g. "PRICE"*"QTY"), which GoogleSQL would parse as STRING literals.
func toSpannerGeneratedExpr(raw string, colDefs map[string]schema.Column, dialect string) string {
	s := stripOuterParens(strings.TrimSpace(raw))
	if s == "" {
		return ""
	}
	fixedColNames := make(map[string]string, len(colDefs))
	for _, col := range colDefs {
		fixed, _ := internal.FixName(col.Name)
		fixedColNames[col.Name] = fixed
	}
	var b strings.Builder
	b.Grow(len(s))
	inSingle := false
	for i := 0; i < len(s); i++ {
		ch := s[i]
		if inSingle {
			if ch == '\'' {
				if i+1 < len(s) && s[i+1] == '\'' {
					if dialect == constants.DIALECT_POSTGRESQL {
						b.WriteString("''")
					} else {
						b.WriteString(`\'`)
					}
					i++
					continue
				}
				inSingle = false
				b.WriteByte(ch)
				continue
			}
			if ch == '\\' && dialect != constants.DIALECT_POSTGRESQL {
				b.WriteString(`\\`)
				continue
			}
			b.WriteByte(ch)
			continue
		}
		if ch == '\'' {
			inSingle = true
			b.WriteByte(ch)
			continue
		}
		if ch == '"' {
			end := strings.IndexByte(s[i+1:], '"')
			if end >= 0 {
				ident := s[i+1 : i+1+end]
				colName, ok := fixedColNames[ident]
				if !ok {
					colName, _ = internal.FixName(ident)
				}
				if dialect == constants.DIALECT_POSTGRESQL {
					b.WriteByte('"')
					b.WriteString(colName)
					b.WriteByte('"')
				} else {
					b.WriteString(colName)
				}
				i += end + 1
				continue
			}
		}
		b.WriteByte(ch)
	}
	return b.String()
}

var (
	// sequenceNextvalPartsReg parses "[schema.]seq.NEXTVAL" with optional double
	// quotes around each identifier.
	sequenceNextvalPartsReg = regexp.MustCompile(`(?i)^(?:("[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)\s*\.\s*)?("[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)\s*\.\s*"?nextval"?$`)
	referencingNewAliasReg  = regexp.MustCompile(`(?i)\bNEW\s+AS\s+("[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)`)
	nextvalInExprReg        = regexp.MustCompile(`(?i)\.\s*"?nextval"?\b`)
)

// parseOracleIdentifier unquotes a double-quoted Oracle identifier (preserving
// exact case) or uppercases an unquoted identifier to match Oracle's dictionary.
func parseOracleIdentifier(raw string) string {
	s := strings.TrimSpace(raw)
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return strings.ToUpper(s)
}

// parseSequenceNextval extracts the (schema, sequence) name from an Oracle
// column DATA_DEFAULT expression of the form [schema.]seq.NEXTVAL.
func parseSequenceNextval(raw string) (string, string, bool) {
	unwrapped := stripOuterParens(strings.TrimSpace(raw))
	m := sequenceNextvalPartsReg.FindStringSubmatch(unwrapped)
	if m == nil {
		return "", "", false
	}
	var seqSchema string
	if m[1] != "" {
		seqSchema = parseOracleIdentifier(m[1])
	}
	seqName := parseOracleIdentifier(m[2])
	return seqSchema, seqName, seqName != ""
}

// oracleFitsInt64 reports whether an Oracle column type maps to Spanner INT64,
// which is required to attach a Spanner SEQUENCE default.
func oracleFitsInt64(srcType schema.Type) bool {
	re := regexp.MustCompile(`\(\d+(,\s*\d+)?\)`)
	baseType := strings.TrimSpace(strings.ToUpper(re.ReplaceAllString(srcType.Name, "")))
	switch baseType {
	case "INTEGER", "INT", "SMALLINT":
		return true
	case "NUMBER", "NUMERIC", "DECIMAL", "DEC":
		return classifyNumber(srcType.Mods) == numberFitsInt64
	default:
		return false
	}
}

type oracleSequenceNamer struct {
	mu        sync.Mutex
	byKey     map[string]string // "SCHEMA.SEQ" -> Spanner sequence name
	usedLower map[string]bool
}

var (
	oracleSeqNamersMu sync.Mutex
	oracleSeqNamers   = map[weak.Pointer[internal.Conv]]*oracleSequenceNamer{}
)

func getOracleSequenceNamer(conv *internal.Conv) *oracleSequenceNamer {
	key := weak.Make(conv)
	oracleSeqNamersMu.Lock()
	defer oracleSeqNamersMu.Unlock()
	if n, ok := oracleSeqNamers[key]; ok {
		return n
	}
	n := &oracleSequenceNamer{
		byKey:     map[string]string{},
		usedLower: map[string]bool{},
	}
	oracleSeqNamers[key] = n
	runtime.AddCleanup(conv, func(k weak.Pointer[internal.Conv]) {
		oracleSeqNamersMu.Lock()
		defer oracleSeqNamersMu.Unlock()
		delete(oracleSeqNamers, k)
	}, key)
	return n
}

// registerSequence assigns a deterministic Spanner name for an Oracle sequence
// referenced by a column DEFAULT and records it once in conv.SrcSequences.
func (isi InfoSchemaImpl) registerSequence(conv *internal.Conv, seqSchema, seqName string) string {
	n := getOracleSequenceNamer(conv)
	owner := strings.ToUpper(isi.DbName)
	if seqSchema == "" {
		seqSchema = owner
	}
	seqKey := seqSchema + "." + seqName

	n.mu.Lock()
	defer n.mu.Unlock()
	if existing, ok := n.byKey[seqKey]; ok {
		return existing
	}

	base, _ := internal.FixName(seqName)
	if n.usedLower[strings.ToLower(base)] && !strings.EqualFold(seqSchema, owner) {
		base, _ = internal.FixName(seqSchema + "_" + seqName)
	}
	candidate := base
	for i := 2; n.usedLower[strings.ToLower(candidate)]; i++ {
		candidate = fmt.Sprintf("%s_%d", base, i)
	}
	n.byKey[seqKey] = candidate
	n.usedLower[strings.ToLower(candidate)] = true

	conv.ConvLock.Lock()
	if conv.SrcSequences == nil {
		conv.SrcSequences = make(map[string]ddl.Sequence)
	}
	id := internal.GenerateSequenceId()
	conv.SrcSequences[id] = ddl.Sequence{Id: id, Name: candidate}
	conv.ConvLock.Unlock()
	return candidate
}

// GetSequenceTriggers inspects enabled BEFORE INSERT triggers on migrated
// tables in ALL_TRIGGERS and returns tableName -> colName -> triggerName for
// columns populated from an Oracle sequence (.NEXTVAL).
func (isi InfoSchemaImpl) GetSequenceTriggers(conv *internal.Conv) (map[string]map[string]string, error) {
	q := `SELECT TABLE_NAME, TRIGGER_NAME, REFERENCING_NAMES, TRIGGER_BODY
		FROM ALL_TRIGGERS
		WHERE TABLE_OWNER = UPPER(:1)
		AND STATUS = 'ENABLED'
		AND TRIGGER_TYPE IN ('BEFORE EACH ROW', 'COMPOUND')
		AND TRIGGERING_EVENT LIKE '%INSERT%'
		ORDER BY TABLE_NAME, TRIGGER_NAME`
	rows, err := isi.Db.Query(q, isi.DbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string]map[string]string)
	for rows.Next() {
		var tableName, triggerName string
		var refNames, body sql.NullString
		if err := rows.Scan(&tableName, &triggerName, &refNames, &body); err != nil {
			continue
		}
		if !body.Valid || strings.TrimSpace(body.String) == "" {
			continue
		}
		cols := extractSequenceTriggerColumns(body.String, refNames.String)
		for _, colName := range cols {
			if result[tableName] == nil {
				result[tableName] = make(map[string]string)
			}
			if _, exists := result[tableName][colName]; !exists {
				result[tableName][colName] = triggerName
			}
		}
	}
	return result, nil
}

// extractSequenceTriggerColumns parses an Oracle trigger body and returns the
// column names assigned from a sequence .NEXTVAL via :NEW.<col> := ... or
// SELECT ...NEXTVAL INTO :NEW.<col> FROM ...
func extractSequenceTriggerColumns(body string, referencingNames string) []string {
	newAlias := "NEW"
	if m := referencingNewAliasReg.FindStringSubmatch(referencingNames); m != nil {
		newAlias = parseOracleIdentifier(m[1])
	}
	cleaned := stripOracleCommentsAndStrings(body)
	quotedAlias := regexp.QuoteMeta(newAlias)

	seen := map[string]bool{}
	var cols []string
	addCol := func(rawCol string) {
		col := parseOracleIdentifier(rawCol)
		if col != "" && !seen[col] {
			seen[col] = true
			cols = append(cols, col)
		}
	}

	// Pattern 1: :NEW.<col> := <expr containing .NEXTVAL>;
	assignRe := regexp.MustCompile(`(?is):\s*"?` + quotedAlias + `"?\s*\.\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)\s*:=\s*([^;]+)`)
	for _, m := range assignRe.FindAllStringSubmatch(cleaned, -1) {
		if nextvalInExprReg.MatchString(m[2]) {
			addCol(m[1])
		}
	}

	// Pattern 2: SELECT <expr containing .NEXTVAL> INTO :NEW.<col> FROM ...
	// Single INTO target (no comma between INTO and FROM) avoids misattributing
	// multi-column SELECT INTO statements.
	selectIntoRe := regexp.MustCompile(`(?is)\bselect\s+([^;]+?)\s+into\s+:\s*"?` + quotedAlias + `"?\s*\.\s*("[^"]+"|[A-Za-z_][A-Za-z0-9_$#]*)\s+from\b`)
	for _, m := range selectIntoRe.FindAllStringSubmatch(cleaned, -1) {
		if nextvalInExprReg.MatchString(m[1]) {
			addCol(m[2])
		}
	}
	return cols
}

// stripOracleCommentsAndStrings removes -- line comments, /* */ block comments,
// and single-quoted string literal contents so regexes cannot match commented
// code or string literals containing ".nextval".
func stripOracleCommentsAndStrings(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); {
		// Single-quoted string literal (handles '' escapes).
		if s[i] == '\'' {
			b.WriteString("''")
			i++
			for i < len(s) {
				if s[i] == '\'' {
					if i+1 < len(s) && s[i+1] == '\'' {
						i += 2
						continue
					}
					i++
					break
				}
				i++
			}
			continue
		}
		// Double-quoted identifier: keep verbatim so quoted column names survive.
		if s[i] == '"' {
			b.WriteByte(s[i])
			i++
			for i < len(s) {
				b.WriteByte(s[i])
				if s[i] == '"' {
					i++
					break
				}
				i++
			}
			continue
		}
		// Line comment -- ...
		if s[i] == '-' && i+1 < len(s) && s[i+1] == '-' {
			i += 2
			for i < len(s) && s[i] != '\n' {
				i++
			}
			continue
		}
		// Block comment /* ... */
		if s[i] == '/' && i+1 < len(s) && s[i+1] == '*' {
			i += 2
			for i+1 < len(s) && !(s[i] == '*' && s[i+1] == '/') {
				i++
			}
			if i+1 < len(s) {
				i += 2
			} else {
				i = len(s)
			}
			b.WriteByte(' ')
			continue
		}
		b.WriteByte(s[i])
		i++
	}
	return b.String()
}

// GetRangePartitionKeyColumns queries ALL_PART_TABLES and ALL_PART_KEY_COLUMNS
// for RANGE-partitioned tables (which includes Oracle INTERVAL partitioning)
// and returns tableName -> ordered list of partition key column names.
func (isi InfoSchemaImpl) GetRangePartitionKeyColumns(conv *internal.Conv) (map[string][]string, error) {
	q := `SELECT PT.TABLE_NAME, PKC.COLUMN_NAME
		FROM ALL_PART_TABLES PT
		JOIN ALL_PART_KEY_COLUMNS PKC
		  ON PKC.OWNER = PT.OWNER
		 AND PKC.NAME = PT.TABLE_NAME
		 AND PKC.OBJECT_TYPE = 'TABLE'
		WHERE PT.OWNER = UPPER(:1)
		  AND PT.PARTITIONING_TYPE = 'RANGE'
		ORDER BY PT.TABLE_NAME, PKC.COLUMN_POSITION`
	rows, err := isi.Db.Query(q, isi.DbName)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	result := make(map[string][]string)
	for rows.Next() {
		var tableName, colName string
		if err := rows.Scan(&tableName, &colName); err != nil {
			continue
		}
		result[tableName] = append(result[tableName], colName)
	}
	return result, nil
}
