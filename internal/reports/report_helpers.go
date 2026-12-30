// Copyright 2023 Google LLC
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

package reports

import (
	"fmt"
	"slices"
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/proto/migration"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

// AnalyzeTables generates table reports for all processed tables.
func AnalyzeTables(conv *internal.Conv, badWrites map[string]int64) (r []tableReport) {
	// Process tables in alphabetical order. This ensures that tables
	// appear in alphabetical order in report.txt.
	var tableNames []string
	for _, srcTable := range conv.SrcSchema {
		tableNames = append(tableNames, srcTable.Name)
	}
	sort.Strings(tableNames)
	for _, tableName := range tableNames {
		tableId, err := internal.GetTableIdFromSrcName(conv.SrcSchema, tableName)
		if err != nil {
			continue
		}
		if _, isPresent := conv.SpSchema[tableId]; isPresent {
			r = append(r, buildTableReport(conv, tableId, badWrites))
		}
	}
	return r
}

// PartitionNoticesByParent returns one notice per partitioned table whose child
// partitions were skipped, keyed by the parent's table id.
func PartitionNoticesByParent(conv *internal.Conv) map[string]Issue {
	notices := make(map[string]Issue)
	tableNameToIdMap := srcTableNameToIdMap(conv)
	issue := IssueDB[internal.PartitionedTable]
	for tableId, srcTable := range conv.SrcSchema {
		if _, converted := conv.SpSchema[tableId]; converted || srcTable.PartitionParent == "" {
			continue
		}
		// The issue is cleared on restore, so its presence means we skipped the
		// table rather than the user deleting it.
		if !slices.Contains(conv.SchemaIssues[tableId].TableLevelIssues, internal.PartitionedTable) {
			continue
		}
		rootId, rootName, ok := partitionRoot(conv, tableNameToIdMap, srcTable)
		if !ok {
			continue
		}
		notices[rootId] = Issue{
			Category:    issue.Category,
			Description: fmt.Sprintf("Table '%s': %s", rootName, issue.Brief),
		}
	}
	return notices
}

// NonPublicTableNotice lists the skipped non-public schema tables.
func NonPublicTableNotice(conv *internal.Conv) (Issue, bool) {
	if len(conv.NonPublicTables) == 0 {
		return Issue{}, false
	}
	var tables []string
	for _, name := range slices.Sorted(slices.Values(conv.NonPublicTables)) {
		tables = append(tables, fmt.Sprintf("'%s'", name))
	}
	issue := IssueDB[internal.NonPublicTable]
	return Issue{
		Category:    issue.Category,
		Description: fmt.Sprintf("Table(s) outside the '%s' schema (%s) are ignored", constants.PG_DEFAULT_SCHEMA, strings.Join(tables, ", ")),
	}, true
}

// srcTableNameToIdMap indexes SrcSchema by table name
func srcTableNameToIdMap(conv *internal.Conv) map[string]string {
	m := make(map[string]string, len(conv.SrcSchema))
	for tableId, srcTable := range conv.SrcSchema {
		m[srcTable.Name] = tableId
	}
	return m
}

// partitionRoot returns the id and name of the top-most table in srcTable's
// partition chain. Partitions can be nested (a partition may itself be
// partitioned), and only the root is migrated
func partitionRoot(conv *internal.Conv, tableNameToIdMap map[string]string, srcTable schema.Table) (string, string, bool) {
	for i := 0; i <= len(conv.SrcSchema); i++ {
		parentId, ok := tableNameToIdMap[srcTable.PartitionParent]
		if !ok {
			return "", "", false
		}
		parent := conv.SrcSchema[parentId]
		if parent.PartitionParent == "" {
			return parentId, parent.Name, true
		}
		srcTable = parent
	}
	return "", "", false
}

func buildTableReport(conv *internal.Conv, tableId string, badWrites map[string]int64) tableReport {
	srcSchema, ok1 := conv.SrcSchema[tableId]
	spSchema, ok2 := conv.SpSchema[tableId]
	tr := tableReport{SrcTable: tableId, SpTable: tableId}
	if !ok1 || !ok2 {
		m := "bad source-DB-to-Spanner table mapping or Spanner schema"
		conv.Unexpected("report: " + m)
		tr.Body = []tableReportBody{{Heading: "Internal error: " + m}}
		return tr
	}
	if *conv.Audit.MigrationType != migration.MigrationData_DATA_ONLY {
		issues, cols, warnings := AnalyzeCols(conv, tableId)
		tr.Cols = cols
		tr.Warnings = warnings
		schemaIssues := conv.SchemaIssues[tableId].TableLevelIssues
		tr.Errors = countActionableIssues(schemaIssues)
		if slices.Contains(schemaIssues, internal.PrimaryKeyTruncated) {
			tr.Warnings++
		}
		if slices.Contains(schemaIssues, internal.IndexKeyTruncated) {
			tr.Warnings += int64(len(conv.TruncatedIndexes[tableId]))
		}
		if slices.Contains(schemaIssues, internal.ForeignKeyKeyLimitExceeded) {
			tr.Warnings += int64(len(conv.SkippedWideForeignKeys[tableId]))
		}
		if pk, ok := conv.SyntheticPKeys[tableId]; ok {
			tr.SyntheticPKey = pk.ColId
			synthColName := conv.SpSchema[tableId].ColDefs[pk.ColId].Name
			tr.Body = buildTableReportBody(conv, tableId, issues, spSchema, srcSchema, &synthColName, nil, schemaIssues)
		} else if pk, ok := conv.UniquePKey[tableId]; ok {
			uniquePkCols := make([]string, 0, len(pk))
			for _, colId := range pk {
				if colDef, exists := spSchema.ColDefs[colId]; exists && colDef.Name != "" {
					uniquePkCols = append(uniquePkCols, colDef.Name)
				} else if srcColDef, exists := srcSchema.ColDefs[colId]; exists && srcColDef.Name != "" {
					uniquePkCols = append(uniquePkCols, srcColDef.Name)
				} else {
					uniquePkCols = append(uniquePkCols, colId)
				}
			}
			tr.Body = buildTableReportBody(conv, tableId, issues, spSchema, srcSchema, nil, uniquePkCols, schemaIssues)
		} else {
			tr.Body = buildTableReportBody(conv, tableId, issues, spSchema, srcSchema, nil, nil, schemaIssues)
		}

	}
	if !conv.SchemaMode() {
		fillRowStats(conv, tableId, badWrites, &tr)
	}
	return tr
}

// batchedCol is one column that has a batched issue.
type batchedCol struct {
	name    string
	srcType string
	spType  string
	// detail is shown after the column name when set, e.g. its collation.
	detail string
}

// maxBatchedCols caps how many columns a batched issue message lists.
const maxBatchedCols = 10

// describeBatchedCols lists the columns of a batched issue, e.g.
// "columns 'a', 'b' of type int are mapped to int64", or
// "columns 'a' (int mapped to int64), 'b' (smallint mapped to int64)" when the
// types differ.
// Without types it lists names only: "columns 'a', 'b'".
// Only the first maxBatchedCols columns are listed, followed by "and N more".
func describeBatchedCols(cols []batchedCol, withTypes bool) string {
	sameTypes := true
	for _, c := range cols {
		if c.srcType != cols[0].srcType || c.spType != cols[0].spType {
			sameTypes = false
		}
	}
	var names []string
	for idx, c := range cols {
		if idx == maxBatchedCols {
			break
		}
		name := fmt.Sprintf("'%s'", c.name)
		if c.detail != "" {
			name = fmt.Sprintf("%s (%s)", name, c.detail)
		}
		if withTypes && !sameTypes {
			name = fmt.Sprintf("%s (%s mapped to %s)", name, c.srcType, c.spType)
		}
		names = append(names, name)
	}
	list := strings.Join(names, ", ")
	if len(cols) > maxBatchedCols {
		list = fmt.Sprintf("%s and %d more", list, len(cols)-maxBatchedCols)
	}
	noun := "column"
	if len(cols) > 1 {
		noun = "columns"
	}
	if !withTypes || !sameTypes {
		return fmt.Sprintf("%s %s", noun, list)
	}
	verb := "is"
	if len(cols) > 1 {
		verb = "are"
	}
	return fmt.Sprintf("%s %s of type %s %s mapped to %s", noun, list, cols[0].srcType, verb, cols[0].spType)
}

func buildTableReportBody(conv *internal.Conv, tableId string, issues map[string][]internal.SchemaIssue, spSchema ddl.CreateTable, srcSchema schema.Table, syntheticPK *string, uniquePK []string, tableLevelIssues []internal.SchemaIssue) []tableReportBody {
	var body []tableReportBody
	for _, p := range []struct {
		heading  string
		severity Severity
	}{
		{"Warning", warning},
		{"Note", note},
		{"Suggestion", suggestion},
		{"Error", Errors},
	} {
		// Print out issues is alphabetical column order.
		var colNames []string
		for colId := range issues {
			colNames = append(colNames, conv.SpSchema[tableId].ColDefs[colId].Name)
		}
		sort.Strings(colNames)
		l := []Issue{}
		if p.severity == Errors && len(tableLevelIssues) != 0 {
			for _, issue := range tableLevelIssues {
				if issue == internal.RowLimitExceeded {
					toAppend := Issue{
						Category:    IssueDB[internal.RowLimitExceeded].Category,
						Description: IssueDB[internal.RowLimitExceeded].Brief,
					}
					l = append(l, toAppend)
				}
			}

		}

		if p.severity == note {
			l = append(l, buildTableLevelIssues(conv, tableId, tableLevelIssues, note)...)
		}

		// added if condition to add table level warnings
		if p.severity == warning && len(conv.InvalidCheckExp[tableId]) != 0 {
			for _, invalidExp := range conv.InvalidCheckExp[tableId] {
				var backtickMsg string = ""
				var dialectMsg string = "with the constraint logic"
				if conv.SpDialect == constants.DIALECT_POSTGRESQL && strings.ContainsAny(invalidExp.Expression, "`") {
					backtickMsg = "caused by backticks"
					dialectMsg = "with the PostgreSQL dialect"
				}
				switch invalidExp.IssueType {
				case internal.TypeMismatch:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s could not be applied. Please ensure the column type aligns with the constraint logic. As a result, the check constraint has not been applied and has been dropped", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				case internal.InvalidCondition:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s contains an invalid condition %s that is incompatible %s. As a result, the check constraint has not been applied and has been dropped", conv.SpSchema[tableId].Name, invalidExp.Expression, backtickMsg, dialectMsg),
					}
					l = append(l, toAppend)
				case internal.ColumnNotFound:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s references a column that was not found. Please verify that all referenced columns exist. As a result, the check constraint has not been applied and has been dropped", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)

				case internal.CheckConstraintFunctionNotFound:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s could not be applied due to the use of an unsupported function. As a result, the check constraint has not been applied and has been dropped", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				case internal.GenericWarning:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': An error occurred in the check constraint %s. Please verify the conditions and ensure the constraint logic is valid. As a result, the check constraint has not been applied and has been dropped", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				}
			}
		}

		if p.severity == warning {
			l = append(l, buildDroppedDependentIssues(conv, tableId)...)
			if slices.Contains(tableLevelIssues, internal.PrimaryKeyTruncated) {
				l = append(l, buildTableLevelIssues(conv, tableId, []internal.SchemaIssue{internal.PrimaryKeyTruncated}, warning)...)
			}
			if slices.Contains(tableLevelIssues, internal.IndexKeyTruncated) {
				l = append(l, truncatedIndexIssues(conv, tableId)...)
			}
			if slices.Contains(tableLevelIssues, internal.ForeignKeyKeyLimitExceeded) {
				l = append(l, skippedWideForeignKeyIssues(conv, tableId)...)
			}
		}

		// added if condition to add table level Errors
		if p.severity == Errors && len(conv.InvalidCheckExp[tableId]) != 0 {

			for _, invalidExp := range conv.InvalidCheckExp[tableId] {
				var backtickMsg string = ""
				var dialectMsg string = "with the constraint logic"
				if conv.SpDialect == constants.DIALECT_POSTGRESQL && strings.ContainsAny(invalidExp.Expression, "`") {
					backtickMsg = "caused by backticks"
					dialectMsg = "with the PostgreSQL dialect"
				}

				switch invalidExp.IssueType {
				case internal.TypeMismatchError:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s could not be applied. Please ensure the column type aligns with the constraint logic. Kindly address the errors related to the check constraint", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				case internal.InvalidConditionError:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s contains an invalid condition %s that is incompatible %s. Kindly address the errors related to the check constraint", conv.SpSchema[tableId].Name, invalidExp.Expression, backtickMsg, dialectMsg),
					}
					l = append(l, toAppend)
				case internal.ColumnNotFoundError:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s references a column that was not found. Please verify that all referenced columns exist. Kindly address the errors related to the check constraint", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)

				case internal.CheckConstraintFunctionNotFoundError:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': The check constraint %s could not be applied due to the use of an unsupported function. Kindly address the errors related to the check constraint", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				case internal.GenericError:
					toAppend := Issue{
						Category:    IssueDB[invalidExp.IssueType].Category,
						Description: fmt.Sprintf("Table '%s': An error occurred in the check constraint %s. Please verify the conditions and ensure the constraint logic is valid. Kindly address the errors related to the check constraint", conv.SpSchema[tableId].Name, invalidExp.Expression),
					}
					l = append(l, toAppend)
				}
			}

		}

		if p.severity == warning {
			flag := false
			for _, spFk := range conv.SpSchema[tableId].ForeignKeys {
				srcFk, err := internal.GetSrcFkFromId(conv.SrcSchema[tableId].ForeignKeys, spFk.Id)
				if err != nil {
					continue
				}
				if srcFk.OnDelete == "" && srcFk.OnUpdate == "" && !flag {
					flag = true
					issue := internal.ForeignKeyActionNotSupported
					toAppend := Issue{
						Category:    IssueDB[issue].Category,
						Description: fmt.Sprintf("Table '%s': %s", conv.SpSchema[tableId].Name, IssueDB[issue].Brief),
					}
					l = append(l, toAppend)
				}

				if srcFk.OnDelete != spFk.OnDelete {
					issue := internal.ForeignKeyOnDelete
					toAppend := Issue{
						Category:    IssueDB[issue].Category,
						Description: fmt.Sprintf("Table '%s': ON DELETE action of Foreign Key '%s' mapped from %s to %s - %s", conv.SpSchema[tableId].Name, srcFk.Name, srcFk.OnDelete, spFk.OnDelete, IssueDB[issue].Brief),
					}
					l = append(l, toAppend)
				}

				if srcFk.OnUpdate != spFk.OnUpdate {
					issue := internal.ForeignKeyOnUpdate
					toAppend := Issue{
						Category:    IssueDB[issue].Category,
						Description: fmt.Sprintf("Table '%s': ON UPDATE action of Foreign Key '%s' mapped from %s to %s - %s", conv.SpSchema[tableId].Name, srcFk.Name, srcFk.OnUpdate, spFk.OnUpdate, IssueDB[issue].Brief),
					}
					l = append(l, toAppend)
				}

				if srcFk.IsDeferrable {
					issue := internal.ForeignKeyDeferrableNotSupported
					toAppend := Issue{
						Category:    IssueDB[issue].Category,
						Description: fmt.Sprintf("Table '%s': Foreign Key '%s' is deferrable in the source database - %s", conv.SpSchema[tableId].Name, srcFk.Name, IssueDB[issue].Brief),
					}
					l = append(l, toAppend)
				}

				_, isChanged := internal.FixName(srcFk.Name)
				if isChanged && srcFk.Name != spFk.Name {
					toAppend := Issue{
						Category:    IssueDB[internal.IllegalName].Category,
						Description: fmt.Sprintf("%s, Foreign Key '%s' is mapped to '%s' for table '%s'", IssueDB[internal.IllegalName].Brief, srcFk.Name, spFk.Name, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				} else if !isChanged && srcFk.Name != spFk.Name {
					if clashKind, clashName, ok := findGlobalNameCollision(conv, srcFk.Name, spFk.Name); ok {
						l = append(l, nameCollisionIssue("Foreign Key", srcFk.Name, spFk.Name, conv.SpSchema[tableId].Name, clashKind, clashName))
					}
				}
			}
			for _, fkName := range conv.SrcSchema[tableId].DisabledForeignKeys {
				issue := internal.DisabledObjectSkipped
				toAppend := Issue{
					Category:    IssueDB[issue].Category,
					Description: fmt.Sprintf("Table '%s': Foreign Key '%s' %s", conv.SpSchema[tableId].Name, fkName, IssueDB[issue].Brief),
				}
				l = append(l, toAppend)
			}
			for _, ckName := range conv.SrcSchema[tableId].DisabledCheckConstraints {
				issue := internal.DisabledObjectSkipped
				toAppend := Issue{
					Category:    IssueDB[issue].Category,
					Description: fmt.Sprintf("Table '%s': Check constraint '%s' %s", conv.SpSchema[tableId].Name, ckName, IssueDB[issue].Brief),
				}
				l = append(l, toAppend)
			}
			for _, idxName := range conv.SrcSchema[tableId].DisabledIndexes {
				issue := internal.DisabledObjectSkipped
				toAppend := Issue{
					Category:    IssueDB[issue].Category,
					Description: fmt.Sprintf("Table '%s': Index '%s' %s", conv.SpSchema[tableId].Name, idxName, IssueDB[issue].Brief),
				}
				l = append(l, toAppend)
			}
			if hasSchemaIssue(tableLevelIssues, internal.TemporalTableNotMigrated) {
				if description, ok := describeTemporalTable(conv, tableId); ok {
					l = append(l, Issue{
						Category:    IssueDB[internal.TemporalTableNotMigrated].Category,
						Description: fmt.Sprintf("Table '%s': %s", conv.SpSchema[tableId].Name, description),
					})
				}
			}
			if conv.SpDialect == constants.DIALECT_POSTGRESQL && hasSchemaIssue(tableLevelIssues, internal.NumericIndexNotSupported) {
				l = append(l, skippedPGNumericIndexIssues(conv, tableId)...)
			}
			if hasSchemaIssue(tableLevelIssues, internal.ForeignKeyTypeMismatch) {
				l = append(l, skippedIncompatibleFKIssues(conv, tableId)...)
			}
			for _, spIdx := range conv.SpSchema[tableId].Indexes {
				srcIdx, err := internal.GetSrcIndexFromId(conv.SrcSchema[tableId].Indexes, spIdx.Id)
				if err != nil {
					continue
				}
				_, isChanged := internal.FixName(srcIdx.Name)
				if isChanged && srcIdx.Name != spIdx.Name {
					toAppend := Issue{
						Category:    IssueDB[internal.IllegalName].Category,
						Description: fmt.Sprintf("%s, Index '%s' is mapped to '%s' for table '%s'", IssueDB[internal.IllegalName].Brief, srcIdx.Name, spIdx.Name, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				} else if internal.IsReservedIndexName(srcIdx.Name) && srcIdx.Name != spIdx.Name {
					toAppend := Issue{
						Category:    IssueDB[internal.ReservedIndexName].Category,
						Description: fmt.Sprintf("%s, Index '%s' is mapped to '%s' for table '%s'", IssueDB[internal.ReservedIndexName].Brief, srcIdx.Name, spIdx.Name, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				} else if !isChanged && srcIdx.Name != spIdx.Name {
					if clashKind, clashName, ok := findGlobalNameCollision(conv, srcIdx.Name, spIdx.Name); ok {
						l = append(l, nameCollisionIssue("Index", srcIdx.Name, spIdx.Name, conv.SpSchema[tableId].Name, clashKind, clashName))
					}
				}
			}
			for _, spCc := range conv.SpSchema[tableId].CheckConstraints {
				srcCc, err := internal.GetSrcCheckConstraintFromId(conv.SrcSchema[tableId].CheckConstraints, spCc.Id, spCc.ExprId)
				if err != nil || srcCc.Name == "" || spCc.Name == "" {
					continue
				}
				_, isChanged := internal.FixName(srcCc.Name)
				if isChanged && srcCc.Name != spCc.Name {
					toAppend := Issue{
						Category:    IssueDB[internal.IllegalName].Category,
						Description: fmt.Sprintf("%s, Check Constraint '%s' is mapped to '%s' for table '%s'", IssueDB[internal.IllegalName].Brief, srcCc.Name, spCc.Name, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				} else if !isChanged && srcCc.Name != spCc.Name {
					if clashKind, clashName, ok := findGlobalNameCollision(conv, srcCc.Name, spCc.Name); ok {
						l = append(l, nameCollisionIssue("Check Constraint", srcCc.Name, spCc.Name, conv.SpSchema[tableId].Name, clashKind, clashName))
					}
				}
			}

			_, isChanged := internal.FixName(srcSchema.Name)
			if isChanged && (spSchema.Name != srcSchema.Name) {
				toAppend := Issue{
					Category:    IssueDB[internal.IllegalName].Category,
					Description: fmt.Sprintf("%s, Table '%s' is mapped to '%s'", IssueDB[internal.IllegalName].Brief, srcSchema.Name, spSchema.Name),
				}
				l = append(l, toAppend)
			} else if !isChanged && (spSchema.Name != srcSchema.Name) {
				if clashKind, clashName, ok := findGlobalNameCollision(conv, srcSchema.Name, spSchema.Name); ok {
					l = append(l, nameCollisionIssue("Table", srcSchema.Name, spSchema.Name, "", clashKind, clashName))
				}
			}
		}

		colTypes := func(colId string) (string, string) {
			srcColType := srcSchema.ColDefs[colId].Type.Print()
			spColType := spSchema.ColDefs[colId].T.PrintColumnDefType(spSchema.ColDefs[colId].GeneratedColumn.IsVirtual())
			if conv.SpDialect == constants.DIALECT_POSTGRESQL {
				spColType = spSchema.ColDefs[colId].T.PGPrintColumnDefType(spSchema.ColDefs[colId].GeneratedColumn.IsVirtual())
			}
			// A note on case: Spanner types are case insensitive, but
			// default to upper case. In particular, the Spanner AST uses
			// upper case, so spType is upper case. Many source DBs
			// default to lower case. When printing source DB and
			// Spanner types for comparison purposes, this can be distracting.
			// Hence we switch to lower-case for Spanner types here.
			// TODO: add logic to choose case for Spanner types based
			// on case of srcType.
			return srcColType, strings.ToLower(spColType)
		}
		// Batched issues are reported once per table, listing every affected column.
		batchedCols := make(map[internal.SchemaIssue][]batchedCol)
		for _, colName := range colNames {
			colId, _ := internal.GetColIdFromSpName(conv.SpSchema[tableId].ColDefs, colName)
			for _, i := range issues[colId] {
				if IssueDB[i].Severity == p.severity && IssueDB[i].batch {
					srcColType, spColType := colTypes(colId)
					col := batchedCol{name: colName, srcType: srcColType, spType: spColType}
					switch i {
					case internal.CollationNotMigrated:
						col.detail = srcSchema.ColDefs[colId].Collation
					case internal.MaskingNotMigrated:
						col.detail = srcSchema.ColDefs[colId].MaskingFunction
					}
					batchedCols[i] = append(batchedCols[i], col)
				}
			}
		}
		issueBatcher := make(map[internal.SchemaIssue]bool)
		for _, colName := range colNames {
			colId, _ := internal.GetColIdFromSpName(conv.SpSchema[tableId].ColDefs, colName)
			for _, i := range issues[colId] {
				if IssueDB[i].Severity != p.severity {
					continue
				}
				if IssueDB[i].batch {
					if issueBatcher[i] {
						// Have already reported this (batched) issue for
						// all its columns, so skip this one.
						continue
					}
					issueBatcher[i] = true
				}
				srcColType, spColType := colTypes(colId)
				srcColName := srcSchema.ColDefs[colId].Name
				spColName := spSchema.ColDefs[colId].Name

				switch i {
				case internal.DefaultValue:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("%s for table '%s': %s", IssueDB[i].Brief, conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], false)),
					}
					l = append(l, toAppend)
				case internal.GeneratedColumnValueError:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("%s for table '%s' e.g. column '%s'", IssueDB[i].Brief, conv.SpSchema[tableId].Name, spColName),
					}
					l = append(l, toAppend)
				case internal.ForeignKey:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Column '%s' in table '%s' uses foreign keys which Spanner migration tool does not support yet", conv.SpSchema[tableId].Name, spColName),
					}
					l = append(l, toAppend)
				case internal.AutoIncrement:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Column '%s' is an autoincrement column in table '%s'. %s", spColName, conv.SpSchema[tableId].Name, IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.IdentitySkipRange:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Column '%s' has been converted to an identity column in table '%s'. %s", spColName, conv.SpSchema[tableId].Name, IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.IdentityOptionsNotMigrated:
					srcCol := conv.SrcSchema[tableId].ColDefs[colId]
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': Column '%s' is %s with %s in the source. %s", conv.SpSchema[tableId].Name, spColName, identityColumnKind(conv.Source), identityOptionsText(srcCol), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.IdentityTypeNotSupported:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': Column '%s' is an identity column of type %s, which is mapped to %s. %s", conv.SpSchema[tableId].Name, spColName, srcColType, spColType, IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.IdentityPrimaryKeyAdded:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': Column '%s' is an identity primary key of type %s (mapped to %s), while Spanner identity columns must be INT64. An INT64 identity column was added as the primary key, and the source primary key columns are kept with a unique index. To use '%s' as the identity primary key instead, change its type to INT64, set Auto-Generation to IDENTITY, make it the primary key and drop the added primary key column", conv.SpSchema[tableId].Name, spColName, srcColType, spColType, spColName),
					}
					l = append(l, toAppend)
				case internal.CollationNotMigrated:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': The source collation of %s is not migrated. %s", conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], false), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.MaskingNotMigrated:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': The dynamic data masking of %s is not migrated. %s", conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], false), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.SequenceCreated:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': Column '%s' takes its default from the Spanner sequence '%s'. %s", conv.SpSchema[tableId].Name, spColName, conv.SpSchema[tableId].ColDefs[colId].AutoGen.Name, IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.Timestamp:
					// Avoid the confusing "timestamp is mapped to timestamp" message.
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Some columns have source DB type 'timestamp without timezone' which is mapped to Spanner type timestamp in table '%s': %s. %s", conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], false), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.Datetime:
					// Shared by sources whose date/time types have no time zone (e.g. MySQL
					// DATETIME, Oracle DATE/TIMESTAMP). Batched: reported once per table
					// with all affected columns.
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Some columns have a source DB type without a time zone in table '%s': %s. %s", conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], true), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.TimestampOffsetDropped:
					// Sources whose time zone aware types store an offset with
					// each value (Oracle TIMESTAMP WITH TIME ZONE, SQL Server
					// datetimeoffset). Batched like Datetime.
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Some columns have a source DB type with a time zone offset in table '%s': %s. %s", conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], true), IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.Widened:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': %s: %s", conv.SpSchema[tableId].Name, IssueDB[i].Brief, describeBatchedCols(batchedCols[i], true)),
					}
					l = append(l, toAppend)
				case internal.HotspotTimestamp:
					str := fmt.Sprintf(" %s for Table '%s' and Column  '%s'", IssueDB[i].Brief, spSchema.Name, spColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.HotspotAutoIncrement:
					str := fmt.Sprintf(" %s for Table '%s' and Column '%s'", IssueDB[i].Brief, spSchema.Name, spColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.InterleavedNotInOrder:
					parent, _, _ := getInterleaveDetail(conv, tableId, colId, i)
					str := fmt.Sprintf(" Table '%s' can be interleaved with table '%s' %s '%s' and Column '%s'", spSchema.Name, parent, IssueDB[i].Brief, spSchema.Name, spColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.InterleavedOrder:
					parent, _, _ := getInterleaveDetail(conv, tableId, colId, i)
					str := fmt.Sprintf("Table '%s' %s '%s' go to Interleave Table Tab", spSchema.Name, IssueDB[i].Brief, parent)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.InterleavedAddColumn:
					parent, _, _ := getInterleaveDetail(conv, tableId, colId, i)
					str := fmt.Sprintf("Table '%s' is %s '%s' add '%s' as a primary key in table '%s'", conv.SpSchema[tableId].Name, IssueDB[i].Brief, parent, spColName, spSchema.Name)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.InterleavedRenameColumn:
					parent, fkName, referColName := getInterleaveDetail(conv, tableId, colId, i)
					str := fmt.Sprintf(" %s '%s' rename '%s' primary key in table '%s' to match the foreign key '%s' refer column '%s'", IssueDB[i].Brief, parent, spColName, spSchema.Name, fkName, referColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.InterleavedChangeColumnSize:
					parent, fkName, referColName := getInterleaveDetail(conv, tableId, colId, i)
					str := fmt.Sprintf(" %s '%s' change column size of column '%s' primary key in table '%s' to match the foreign key '%s' refer column '%s'", IssueDB[i].Brief, parent, spColName, spSchema.Name, fkName, referColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.RedundantIndex:
					str := fmt.Sprintf(" %s for Table '%s' and Column  '%s'", IssueDB[i].Brief, spSchema.Name, spColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}

				case internal.AutoIncrementIndex:
					str := fmt.Sprintf(" %s for Table '%s' and Column '%s'", IssueDB[i].Brief, spSchema.Name, spColName)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}

				case internal.InterleaveIndex:
					str := fmt.Sprintf("Column '%s' of Table '%s' %s", spColName, spSchema.Name, IssueDB[i].Brief)

					if !Contains(l, str) {
						toAppend := Issue{
							Category:    IssueDB[i].Category,
							Description: str,
						}
						l = append(l, toAppend)
					}
				case internal.ShardIdColumnAdded:
					str := fmt.Sprintf("Table '%s': '%s' %s", conv.SpSchema[tableId].Name, conv.SpSchema[tableId].ColDefs[conv.SpSchema[tableId].ShardIdColumn].Name, IssueDB[i].Brief)
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: str,
					}
					l = append(l, toAppend)

				case internal.ShardIdColumnPrimaryKey:
					str := fmt.Sprintf("Table '%s': '%s' %s", conv.SpSchema[tableId].Name, conv.SpSchema[tableId].ColDefs[conv.SpSchema[tableId].ShardIdColumn].Name, IssueDB[i].Brief)
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: str,
					}
					l = append(l, toAppend)

				case internal.IllegalName:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("%s, Column '%s' is mapped to '%s' for table '%s'", IssueDB[i].Brief, srcColName, spColName, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				case internal.NameCollision:
					desc := fmt.Sprintf("%s, Column '%s' is mapped to '%s' for table '%s'", IssueDB[i].Brief, srcColName, spColName, conv.SpSchema[tableId].Name)
					if clash := findCollidingColName(spSchema.ColDefs, colId, srcColName); clash != "" {
						reason := "name collision"
						if clash != srcColName {
							reason = "case-insensitive name collision"
						}
						desc = fmt.Sprintf("Column '%s' is mapped to '%s' for table '%s' due to a %s with column '%s'. %s", srcColName, spColName, conv.SpSchema[tableId].Name, reason, clash, IssueDB[i].Brief)
					}
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: desc,
					}
					l = append(l, toAppend)
				case internal.ArrayTypeNotSupported:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Table '%s': Column '%s', %s", conv.SpSchema[tableId].Name, spColName, IssueDB[i].Brief),
					}
					l = append(l, toAppend)
				case internal.MissingPrimaryKey:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("Column '%s' was added because table '%s' didn't have a primary key. Spanner requires a primary key for every table", *syntheticPK, conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				case internal.UniqueIndexPrimaryKey:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("UNIQUE constraint on column(s) '%s' replaced with primary key since table '%s' didn't have one. Spanner requires a primary key for every table", strings.Join(uniquePK, ", "), conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)
				case internal.UniqueIndexPrimaryKeyNullable:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("UNIQUE constraint on column(s) '%s' replaced with primary key since table '%s' didn't have one. Spanner requires a primary key for every table. Note: a Spanner primary key allows at most one NULL value per key column combination, whereas source UNIQUE constraints on nullable columns may allow multiple NULLs", strings.Join(uniquePK, ", "), conv.SpSchema[tableId].Name),
					}
					l = append(l, toAppend)

				case internal.DefaultValueError:
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: fmt.Sprintf("%s for table '%s': %s", IssueDB[i].Brief, conv.SpSchema[tableId].Name, describeBatchedCols(batchedCols[i], false)),
					}
					l = append(l, toAppend)
				default:
					description := fmt.Sprintf("Table '%s': Column '%s', type %s is mapped to %s. %s", conv.SpSchema[tableId].Name, spColName, srcColType, spColType, IssueDB[i].Brief)
					if IssueDB[i].batch {
						cols := describeBatchedCols(batchedCols[i], true)
						description = fmt.Sprintf("Table '%s': %s. %s", conv.SpSchema[tableId].Name, strings.ToUpper(cols[:1])+cols[1:], IssueDB[i].Brief)
					}
					toAppend := Issue{
						Category:    IssueDB[i].Category,
						Description: description,
					}
					l = append(l, toAppend)
				}
			}
		}
		if len(l) == 0 {
			continue
		}

		heading := p.heading
		if len(l) > 1 {
			heading = heading + "s"
		}
		body = append(body, tableReportBody{Heading: heading, IssueBody: l})
	}
	return body
}

// Contains check string present in list.
func Contains(l []Issue, str string) bool {
	for _, s := range l {
		if s.Description == str {
			return true
		}
	}
	return false
}

func getInterleaveDetail(conv *internal.Conv, tableId string, colId string, issueType internal.SchemaIssue) (parent, fkName, referColName string) {
	table := conv.SpSchema[tableId]
	for _, fk := range table.ForeignKeys {
		for i, columnId := range fk.ColIds {
			if columnId != colId {
				continue
			}
			colPkOrder, err1 := getPkOrderForReport(table.PrimaryKeys, columnId)
			refColPkOrder, err2 := getPkOrderForReport(conv.SpSchema[fk.ReferTableId].PrimaryKeys, fk.ReferColumnIds[i])

			if err2 != nil || refColPkOrder != 1 {
				continue
			}

			switch issueType {
			case internal.InterleavedOrder:
				if colPkOrder == 1 && err1 == nil {
					return conv.SpSchema[fk.ReferTableId].Name, "", ""
				}
			case internal.InterleavedNotInOrder:
				if err1 == nil && colPkOrder != 1 {
					return conv.SpSchema[fk.ReferTableId].Name, "", ""
				}
			case internal.InterleavedRenameColumn, internal.InterleavedChangeColumnSize:
				if err1 == nil {
					parentTable := conv.SpSchema[fk.ReferTableId]
					return conv.SpSchema[fk.ReferTableId].Name, fk.Name, parentTable.ColDefs[fk.ReferColumnIds[i]].Name
				}
			case internal.InterleavedAddColumn:
				if err1 != nil {
					return conv.SpSchema[fk.ReferTableId].Name, "", ""
				}
			}
		}
	}
	return "", "", ""
}

func getPkOrderForReport(pks []ddl.IndexKey, colId string) (int, error) {
	for _, pk := range pks {
		if pk.ColId == colId {
			return pk.Order, nil
		}
	}
	return 0, fmt.Errorf("column is not a part of primary key")
}

func fillRowStats(conv *internal.Conv, srcTable string, badWrites map[string]int64, tr *tableReport) {
	rows := conv.Stats.Rows[srcTable]
	goodConvRows := conv.Stats.GoodRows[srcTable]
	badConvRows := conv.Stats.BadRows[srcTable]
	badRowWrites := badWrites[srcTable]
	// Note on rows:
	// rows: all rows we encountered during processing.
	// goodConvRows: rows we successfully converted.
	// badConvRows: rows we failed to convert.
	// badRowWrites: rows we converted, but could not write to Spanner.
	if rows != goodConvRows+badConvRows || badRowWrites > goodConvRows {
		conv.Unexpected(fmt.Sprintf("Inconsistent row counts for table %s: %d %d %d %d\n", srcTable, rows, goodConvRows, badConvRows, badRowWrites))
	}
	tr.rows = rows
	tr.badRows = badConvRows + badRowWrites
}

// IssueDB provides a description and severity for each schema issue.
// Note on batch: for some issues, we'd like to report just the first instance
// in a table and suppress other instances i.e. adding more instances
// of the issue in the same table has little value and could be very noisy.
// This is controlled via 'batch': if true, we count only the first instance
// for assessing warnings, and we give only the first instance in the report.
// TODO: add links in these descriptions to further documentation
// e.g. for timestamp description.
var IssueDB = map[internal.SchemaIssue]struct {
	Brief               string // Short description of issue.
	Severity            Severity
	batch               bool   // Whether multiple instances of this issue are combined.
	Category            string // Standarized issue type
	CategoryDescription string
}{
	internal.DefaultValue:                         {Brief: "Some columns have default values which Spanner migration tool does not migrate. Please add the default constraints manually after the migration is complete", Severity: note, batch: true, Category: "MISSING_DEFAULT_VALUE_CONSTRAINTS"},
	internal.GeneratedColumnValueError:            {Brief: "Some columns have generated expression which Spanner migration tool cannot not fix. Please add the expressions manually", Severity: warning, batch: false, Category: "MISSING_GENERATED_COL_VALUE_CONSTRAINTS"},
	internal.PartitionedTable:                     {Brief: "Its partitioned tables are ignored", Severity: warning, batch: true, Category: "PARTITIONED_TABLE_IGNORED"},
	internal.TypeMismatch:                         {Brief: "Type mismatch in check constraint mention in table", Severity: warning, Category: "TYPE_MISMATCH"},
	internal.TypeMismatchError:                    {Brief: "Type mismatch in check constraint mention in table", Severity: Errors, Category: "TYPE_MISMATCH_ERROR"},
	internal.InvalidCondition:                     {Brief: "Invalid condition in check constraint mention in table", Severity: warning, Category: "INVALID_CONDITION"},
	internal.InvalidConditionError:                {Brief: "Invalid condition in check constraint mention in table", Severity: Errors, Category: "INVALID_CONDITION_ERROR"},
	internal.ColumnNotFound:                       {Brief: "Column not found in check constraint mention in the table", Severity: warning, Category: "COLUMN_NOT_FOUND"},
	internal.ColumnNotFoundError:                  {Brief: "Column not found in check constraint mention in the table", Severity: Errors, Category: "COLUMN_NOT_FOUND_ERROR"},
	internal.CheckConstraintFunctionNotFound:      {Brief: "Function not found in check constraint mention in the table", Severity: warning, Category: "FUNCTION_NOT_FOUND"},
	internal.CheckConstraintFunctionNotFoundError: {Brief: "Function not found in check constraint mention in the table", Severity: warning, Category: "FUNCTION_NOT_FOUND_ERROR"},
	internal.GenericError:                         {Brief: "Something went wrong", Severity: Errors, Category: "UNHANDLE_ERROR"},
	internal.GenericWarning:                       {Brief: "Something went wrong", Severity: warning, Category: "UNHANDLE_ERROR"},
	internal.ForeignKey:                           {Brief: "Spanner does not support foreign keys", Severity: warning, Category: "FOREIGN_KEY_USES"},
	internal.MultiDimensionalArray:                {Brief: "Spanner doesn't support multi-dimensional arrays", Severity: warning, Category: "MULTI_DIMENSIONAL_ARRAY_USES"},
	internal.NoGoodType: {Brief: "No appropriate Spanner type. The column will be made nullable in Spanner", Severity: warning, Category: "INAPPROPRIATE_TYPE",
		CategoryDescription: "No appropriate Spanner type"},
	internal.Numeric:              {Brief: "Spanner does not support arbitrary precision numeric types. This type mapping could lose precision and is not recommended for production use", Severity: warning, Category: "NUMERIC_USES"},
	internal.NumericThatFits:      {Brief: "Spanner does not support arbitrary precision numeric types, but this type mapping preserves the numeric's specified precision", Severity: suggestion, Category: "NUMERIC_THAT_FITS"},
	internal.Decimal:              {Brief: "Spanner does not support arbitrary precision decimal types. This type mapping could lose precision and is not recommended for production use", Severity: warning, Category: "DECIMAL_USES"},
	internal.DecimalThatFits:      {Brief: "Spanner does not support arbitrary precision decimal types, but this type mapping preserves the decimal's specified precision", Severity: suggestion, Category: "DECIMAL_THAT_FITS"},
	internal.Serial:               {Brief: "Spanner does not support autoincrementing types", Severity: warning, Category: "AUTOINCREMENTING_TYPE_USES"},
	internal.AutoIncrement:        {Brief: "Spanner does not support auto_increment attribute", Severity: warning, Category: "AUTO_INCREMENT_ATTRIBUTE_USES"},
	internal.IdentitySkipRange:    {Brief: "Set Skip Range or Start Counter With values to avoid duplicate value errors.", Severity: note, Category: "IDENTITY_SKIP_RANGE_SUGGESTION"},
	internal.Timestamp:            {Brief: "Spanner timestamp is closer to PostgreSQL timestamptz", Severity: suggestion, batch: true, Category: "TIMESTAMP_SUGGESTION"},
	internal.Datetime:             {Brief: "The source type has no time zone, while Spanner timestamp is an absolute point in time. Please check how the values should be interpreted", Severity: warning, batch: true, Category: "TIMESTAMP_WARNING"},
	internal.Time:                 {Brief: "Spanner does not support time/year types", Severity: warning, batch: true, Category: "TIME_YEAR_TYPE_USES"},
	internal.Widened:              {Brief: "Some columns will consume more storage in Spanner", Severity: warning, batch: true, Category: "STORAGE_WARNING"},
	internal.StringOverflow:       {Brief: "String overflow issue might occur as maximum supported length in Spanner is 2621440", Severity: warning, Category: "STRING_OVERFLOW_WARNING"},
	internal.HotspotTimestamp:     {Brief: "Timestamp Hotspot Occured", Severity: warning, Category: "TIMESTAMP_HOTSPOT"},
	internal.HotspotAutoIncrement: {Brief: "Autoincrement Hotspot Occured", Severity: warning, Category: "AUTOINCREMENT_HOTSPOT"},
	internal.InterleavedOrder: {Brief: "can be converted as Interleaved with Table", Severity: suggestion, Category: "INTERLEAVE_TABLE_SUGGESTION",
		CategoryDescription: "Some tables can be interleaved"},
	internal.RedundantIndex:     {Brief: "Redundant Index", Severity: warning, Category: "REDUNDANT_INDEX"},
	internal.AutoIncrementIndex: {Brief: "Auto increment column in Index can create a Hotspot", Severity: warning, Category: "AUTO-INCREMENT_INDEX"},
	internal.InterleaveIndex: {Brief: "can be converted to an Interleave Index", Severity: suggestion, Category: "INTERLEAVE_INDEX_SUGGESTION",
		CategoryDescription: "Some columns can be converted to interleave index"},
	internal.InterleavedNotInOrder: {Brief: "if primary key order parameter is changed for the table", Severity: suggestion, Category: "INTERLEAVED_NOT_IN_ORDER",
		CategoryDescription: "Some tables can be interleaved with parent table if primary key order parameter is changed to 1"},
	internal.InterleavedAddColumn: {Brief: "Candidate for Interleaved Table", Severity: suggestion, Category: "ADD_INTERLEAVED_COLUMN",
		CategoryDescription: "If there is some primary key added in table, it can be interleaved"},
	internal.IllegalName: {Brief: "Names must adhere to the spanner regular expression {a-z|A-Z}[{a-z|A-Z|0-9|_}+]", Severity: warning, Category: "ILLEGAL_NAME"},
	internal.InterleavedRenameColumn: {Brief: "Candidate for Interleaved Table", Severity: suggestion, Category: "RENAME_INTERLEAVED_COLUMN_PRIMARY_KEY",
		CategoryDescription: "If primary key is renamed in table to match the foreign key, the table can be interleaved"},
	internal.InterleavedChangeColumnSize: {Brief: "Candidate for Interleaved Table", Severity: suggestion, Category: "CHANGE_INTERLEAVED_COLUMN_SIZE",
		CategoryDescription: "If column size of this table's primary key is changed to match the foreign key, the table can be interleaved"},
	internal.RowLimitExceeded: {Brief: "Non key columns exceed the spanner limit of 1600 MB. Please modify the column sizes", Severity: Errors, Category: "ROW_LIMIT_EXCEEDED"},
	internal.ShardIdColumnAdded: {Brief: "column was added because this is a sharded migration and this column cannot be dropped", Severity: note, Category: "SHARD_ID_COLUMN_ADDED",
		CategoryDescription: "Shard id column was added because this is a sharded migration and that column couldn't be dropped"},
	internal.ShardIdColumnPrimaryKey: {Brief: "column is not a part of primary key. You may go to the Primary Key tab and add this column as a part of Primary Key", Severity: suggestion, Category: "SHARD_ID_ADD_COLUMN_PRIMARY_KEY",
		CategoryDescription: "Shard id column is not a part of primary key. Please add it to primary key"},
	internal.MissingPrimaryKey: {Category: "MISSING_PRIMARY_KEY",
		CategoryDescription: "Primary Key is missing, synthetic column created as a primary key"},
	internal.UniqueIndexPrimaryKey: {Severity: note, batch: true, Category: "UNIQUE_INDEX_PRIMARY_KEY",
		CategoryDescription: "Primary Key is missing, unique NOT NULL column(s) used as primary key"},
	internal.UniqueIndexPrimaryKeyNullable: {Severity: warning, batch: true, Category: "UNIQUE_INDEX_PRIMARY_KEY_NULLABLE",
		CategoryDescription: "Primary Key is missing, nullable unique column(s) used as primary key (Spanner primary key allows at most one NULL)"},
	internal.ArrayTypeNotSupported:        {Brief: "Array datatype migration is not fully supported. Please validate data after data migration", Severity: warning, Category: "ARRAY_TYPE_NOT_SUPPORTED"},
	internal.SequenceCreated:              {Brief: "Spanner sequences are bit-reversed, so the source sequence's start value and increment are not kept. Set Skipped Range or Start with Counter to avoid duplicate value errors", Severity: warning, Category: "SEQUENCE_CREATED"},
	internal.ForeignKeyOnDelete:           {Brief: "Spanner supports only ON DELETE CASCADE/NO ACTION", Severity: warning, Category: "FOREIGN_KEY_ACTIONS"},
	internal.ForeignKeyOnUpdate:           {Brief: "Spanner supports only ON UPDATE NO ACTION", Severity: warning, Category: "FOREIGN_KEY_ACTIONS"},
	internal.ForeignKeyActionNotSupported: {Brief: "Spanner Migration Tool supports foreign key action migration only for MySQL, PostgreSQL, Oracle, and SQL Server sources", Severity: warning, Category: "FOREIGN_KEY_ACTIONS"},
	internal.NumericPKNotSupported:        {Brief: "Spanner PostgreSQL does not support numeric primary keys / unique indices", Severity: warning, Category: "NUMERIC_PK_NOT_SUPPORTED"},
	internal.DefaultValueError:            {Brief: "Some columns have default value expressions not supported by Spanner. Please fix them to continue migration.", Severity: Errors, batch: true, Category: "INCOMPATIBLE_DEFAULT_VALUE_CONSTRAINTS"},
	internal.PrecisionLoss:                {Brief: "Numeric only supports (38,9) precision. Be aware of potential precision loss due to type mapping.", Severity: warning, Category: "PRECISION_LOSS"},
	internal.CassandraUUID:                {Brief: "Cassandra UUIDs map to Spanner's BYTES(16). This generic type doesn't validate UUID versions.", Severity: warning, Category: "CASSANDRA_UUID_USES"},
	internal.CassandraTIMEUUID:            {Brief: "Cassandra TimeUUIDs map to Spanner's BYTES(16). This generic type doesn't validate embedded timestamps.", Severity: warning, Category: "CASSANDRA_TIMEUUID_USES"},
	internal.CassandraMAP:                 {Brief: "Cassandra MAP type maps to Spanner's JSON. Spanner does not validate internal JSON structure or types, unlike Cassandra's MAP.", Severity: warning, Category: "CASSANDRA_MAP_USES"},
	internal.PossibleOverflow:             {Brief: "Possible overflow in Spanner. Source type does not entirely fit inside Spanner's type. Please check if the data fits within the target type's limits.", Severity: warning, Category: "POSSIBLE_OVERFLOW"},
	internal.InheritedTable:               {Brief: "Inherited table automatically flattened into a standalone table", Severity: note, Category: "INHERITED_TABLE"},
	internal.NonPublicTable:               {Brief: "Tables outside the 'public' schema are ignored", Severity: warning, Category: "NON_PUBLIC_TABLE_IGNORED"},
	internal.NonPublicSchemaRef:           {Brief: "References to tables outside the 'public' schema are ignored", Severity: note, Category: "NON_PUBLIC_SCHEMA_REFERENCE"},
	internal.IdentityOptionsNotMigrated: {Brief: "Spanner identity columns generate bit-reversed values and have no increment, so these values were not migrated, and values generated in Spanner don't continue the source's sequence", Severity: warning, Category: "IDENTITY_OPTIONS_NOT_MIGRATED",
		CategoryDescription: "Identity start value and increment were not migrated"},
	internal.IdentityTypeNotSupported: {Brief: "Spanner identity columns must be INT64, so the identity was not migrated. To keep it, change the column type to INT64 and set Auto-Generation to IDENTITY", Severity: warning, Category: "IDENTITY_TYPE_NOT_SUPPORTED",
		CategoryDescription: "Identity column type is not INT64, identity was not migrated"},
	internal.IdentityPrimaryKeyAdded: {Brief: "column was added as the INT64 identity primary key because the source identity primary key column is not INT64. The source primary key columns are kept, with a unique index", Severity: warning, Category: "IDENTITY_PRIMARY_KEY_ADDED",
		CategoryDescription: "Identity primary key column type is not INT64, INT64 identity column added as primary key"},
	internal.ForeignKeyDeferrableNotSupported: {Brief: "Spanner does not support deferrable foreign keys, so it will be enforced immediately", Severity: warning, Category: "FOREIGN_KEY_DEFERRABLE_NOT_SUPPORTED"},
	internal.DisabledObjectSkipped: {Brief: "is disabled, not validated or unusable in the source database and has been skipped", Severity: warning, Category: "DISABLED_OBJECT_SKIPPED",
		CategoryDescription: "Disabled, not validated or unusable source database objects were skipped"},
	internal.CollationNotMigrated: {Brief: "Spanner has no column collation and compares and sorts strings by their bytes, so comparisons, sorting and case or accent matching can differ from the source", Severity: warning, batch: true, Category: "COLLATION_NOT_MIGRATED",
		CategoryDescription: "Source column collation was not migrated"},
	internal.MaskingNotMigrated: {Brief: "Spanner has no column masking, so users who saw only masked values in the source can read the stored values. Protect masked columns another way, e.g. with fine-grained access control", Severity: warning, batch: true, Category: "MASKING_NOT_MIGRATED",
		CategoryDescription: "Source dynamic data masking was not migrated"},
	internal.TemporalTableNotMigrated: {Brief: "Spanner has no temporal tables", Severity: warning, Category: "TEMPORAL_TABLE_NOT_MIGRATED",
		CategoryDescription: "Source temporal table period and system versioning were not migrated"},
	internal.PGBytesLengthNotSupported: {Brief: "Spanner PostgreSQL bytea has no length, so the source length limit is not enforced", Severity: warning, Category: "PG_BYTES_LENGTH_NOT_SUPPORTED"},
	internal.NameCollision:             {Brief: "Names must be unique case-insensitively in Spanner", Severity: warning, Category: "NAME_COLLISION"},
	internal.DependentObjectDropped: {Brief: "An index or foreign key was dropped because a column it used was deleted", Severity: warning, Category: "DEPENDENT_OBJECT_DROPPED",
		CategoryDescription: "Indexes or foreign keys were dropped because a column they used was deleted"},
	internal.ReservedIndexName:           {Brief: "Spanner reserves the index name PRIMARY_KEY for the primary key of every table", Severity: warning, Category: "RESERVED_INDEX_NAME"},
	internal.TimestampOffsetDropped:      {Brief: "The source type stores a time zone offset or region with each value, while Spanner timestamp is an absolute point in time without one, so the offset or region is not kept. Add a column for it if the original offset or region is needed", Severity: warning, batch: true, Category: "TIMESTAMP_OFFSET_WARNING"},
	internal.ForeignKeyColumnTypeAligned: {Brief: "Column type was changed to match the referenced foreign key column", Severity: warning, Category: "FOREIGN_KEY_COLUMN_TYPE_ALIGNED"},
	internal.NumericIndexNotSupported:    {Brief: "Spanner PostgreSQL does not support indexes on NUMERIC columns", Severity: warning, Category: "NUMERIC_INDEX_NOT_SUPPORTED"},
	internal.ForeignKeyTypeMismatch:      {Brief: "Foreign key was skipped because its column types are incompatible with Spanner", Severity: warning, Category: "FOREIGN_KEY_TYPE_MISMATCH"},
	internal.PrimaryKeyTruncated: {Brief: fmt.Sprintf("Spanner allows at most %d primary key columns, so only the first %d columns of the primary key are used. Rows that differ only in the other columns will collide on the key", ddl.MaxKeyColumns, ddl.MaxKeyColumns), Severity: warning, Category: "PRIMARY_KEY_TRUNCATED",
		CategoryDescription: fmt.Sprintf("Primary key had more than %d columns and was cut to its first %d", ddl.MaxKeyColumns, ddl.MaxKeyColumns)},
	internal.IndexKeyTruncated: {Brief: fmt.Sprintf("Spanner allows at most %d columns in an index key, counting the primary key columns of the table that are not in the index, so the index key was cut to fit", ddl.MaxKeyColumns), Severity: warning, Category: "INDEX_KEY_TRUNCATED",
		CategoryDescription: fmt.Sprintf("Index key had more than %d columns, counting the primary key columns, and was cut to fit", ddl.MaxKeyColumns)},
	internal.ForeignKeyKeyLimitExceeded: {Brief: fmt.Sprintf("Spanner allows at most %d key columns in the indexes it creates to back a foreign key, counting the primary key columns of the table", ddl.MaxKeyColumns), Severity: warning, Category: "FOREIGN_KEY_KEY_LIMIT_EXCEEDED",
		CategoryDescription: fmt.Sprintf("Foreign key needed an index with more than %d key columns and was skipped", ddl.MaxKeyColumns)},
}

type Severity int

const (
	warning Severity = iota
	note
	suggestion
	Errors
)

// countActionableIssues counts the table level issues that require user
// attention.
func countActionableIssues(issues []internal.SchemaIssue) int64 {
	var count int64
	for _, issue := range issues {
		// Notes and warnings about skipped disabled/unusable source objects are
		// informational and do not leave broken Spanner schema state.
		// Primary keys and indexes cut, and indexes and foreign keys skipped,
		// for the key column limit are counted as warnings instead.
		if IssueDB[issue].Severity == note || issue == internal.DisabledObjectSkipped || issue == internal.TemporalTableNotMigrated || issue == internal.PrimaryKeyTruncated || issue == internal.IndexKeyTruncated || issue == internal.ForeignKeyKeyLimitExceeded {
			continue
		}
		count++
	}
	return count
}

// tableIssueDescriber builds a table specific description for an issue. It
// returns false to fall back to the issue's Brief.
type tableIssueDescriber func(conv *internal.Conv, tableId string) (string, bool)

// tableIssueDescribers holds the table level issues whose description needs
// details of the table, e.g. its parent tables.
var tableIssueDescribers = map[internal.SchemaIssue]tableIssueDescriber{
	internal.InheritedTable:      describeInheritedTable,
	internal.NonPublicSchemaRef:  describeNonPublicSchemaRef,
	internal.PrimaryKeyTruncated: describePrimaryKeyTruncated,
}

// describeTemporalTable describes the temporal behavior of the table that is
// not migrated: its period and, for a SQL Server system-versioned table, the
// link to its history table, or for a history table, the table it belongs to.
func describeTemporalTable(conv *internal.Conv, tableId string) (string, bool) {
	t := conv.SrcSchema[tableId].Temporal
	if t == nil {
		return "", false
	}
	srcCols := map[string]bool{}
	for _, c := range conv.SrcSchema[tableId].ColDefs {
		srcCols[c.Name] = true
	}
	var parts []string
	for _, p := range t.Periods {
		period := fmt.Sprintf("The temporal period '%s'", p.Name)
		if p.StartColumn != "" && p.EndColumn != "" {
			period = fmt.Sprintf("%s ('%s', '%s')", period, p.StartColumn, p.EndColumn)
		}
		if t.HistoryTable != "" {
			period = fmt.Sprintf("%s and system versioning with history table '%s' are not migrated: ", period, t.HistoryTable)
		} else {
			period += " is not migrated: "
		}
		// Period columns can be hidden in the source (SQL Server HIDDEN,
		// Oracle PERIOD FOR without a column list). Hidden columns are not
		// read, so they are not migrated.
		if !srcCols[p.StartColumn] || !srcCols[p.EndColumn] {
			period += "its start and end columns are hidden columns of the source table, so they and their values are not migrated"
		} else {
			period += "the period columns are plain columns that Spanner does not maintain"
		}
		if t.HistoryTable != "" {
			period += ", and old rows are not copied to the history table"
		} else {
			period += ", and queries by period are not supported"
		}
		parts = append(parts, period)
	}
	if t.HistoryOf != "" {
		parts = append(parts, fmt.Sprintf("This is the history table of system-versioned table '%s'. It is migrated as a plain table with no link to that table, and Spanner does not add old rows to it", t.HistoryOf))
	}
	if len(parts) == 0 {
		return "", false
	}
	return strings.Join(parts, ". ") + ". " + IssueDB[internal.TemporalTableNotMigrated].Brief, true
}

// buildDroppedDependentIssues renders one warning per index or foreign key of
// the table that was dropped because a column it used was deleted.
func buildDroppedDependentIssues(conv *internal.Conv, tableId string) []Issue {
	var l []Issue
	for _, d := range conv.DroppedDependents[tableId] {
		column := fmt.Sprintf("its column '%s'", d.ColumnName)
		if d.ReferTableName != "" {
			column = fmt.Sprintf("its referenced column '%s' of table '%s'", d.ColumnName, d.ReferTableName)
		}
		l = append(l, Issue{
			Category:    IssueDB[internal.DependentObjectDropped].Category,
			Description: fmt.Sprintf("Table '%s': %s '%s' was dropped because %s was deleted", conv.SpSchema[tableId].Name, d.Kind, d.Name, column),
		})
	}
	return l
}

// buildTableLevelIssues renders the table level issues matching severity.
func buildTableLevelIssues(conv *internal.Conv, tableId string, issues []internal.SchemaIssue, severity Severity) []Issue {
	var l []Issue
	for _, issue := range issues {
		if IssueDB[issue].Severity != severity {
			continue
		}
		l = append(l, Issue{
			Category:    IssueDB[issue].Category,
			Description: fmt.Sprintf("Table '%s': %s", conv.SpSchema[tableId].Name, tableIssueDescription(conv, tableId, issue)),
		})
	}
	return l
}

// tableIssueDescription returns the issue's table specific description if it
// has one, and its Brief otherwise.
func tableIssueDescription(conv *internal.Conv, tableId string, issue internal.SchemaIssue) string {
	if describe, ok := tableIssueDescribers[issue]; ok {
		if description, ok := describe(conv, tableId); ok {
			return description
		}
	}
	return IssueDB[issue].Brief
}

// describeInheritedTable names the direct parents of an inherited table.
// Parents are shown by their Spanner name, falling back to the source name
// when the parent isn't migrated.
func describeInheritedTable(conv *internal.Conv, tableId string) (string, bool) {
	var parents []string
	for _, name := range conv.SrcSchema[tableId].InheritedFrom {
		label := name
		if parent, ok := internal.GetSrcTableByName(conv.SrcSchema, name); ok && parent != nil {
			if spTable, ok := conv.SpSchema[parent.Id]; ok {
				label = spTable.Name
			}
		}
		parents = append(parents, fmt.Sprintf("'%s'", label))
	}
	if len(parents) == 0 {
		return "", false
	}
	return fmt.Sprintf("Inherited table (from %s) automatically flattened into a standalone table", strings.Join(parents, ", ")), true
}

// describeNonPublicSchemaRef names the skipped non-public tables tableId references.
func describeNonPublicSchemaRef(conv *internal.Conv, tableId string) (string, bool) {
	var refs []string
	for _, name := range conv.NonPublicRefs[conv.SrcSchema[tableId].Name] {
		refs = append(refs, fmt.Sprintf("'%s'", name))
	}
	if len(refs) == 0 {
		return "", false
	}
	return fmt.Sprintf("Reference(s) to table(s) outside the '%s' schema (%s) are ignored", constants.PG_DEFAULT_SCHEMA, strings.Join(refs, ", ")), true
}

// describePrimaryKeyTruncated names the columns removed from the table's
// primary key and explains the risk of rows colliding on the shorter key.
func describePrimaryKeyTruncated(conv *internal.Conv, tableId string) (string, bool) {
	var cols []batchedCol
	for _, colId := range conv.TruncatedPrimaryKeys[tableId] {
		name := colId
		if colDef, ok := conv.SpSchema[tableId].ColDefs[colId]; ok {
			name = colDef.Name
		} else if srcCol, ok := conv.SrcSchema[tableId].ColDefs[colId]; ok {
			name = srcCol.Name
		}
		cols = append(cols, batchedCol{name: name})
	}
	if len(cols) == 0 {
		return "", false
	}
	removed, these := "was removed from the key and kept as a regular column", "this column"
	if len(cols) > 1 {
		removed, these = "were removed from the key and kept as regular columns", "these columns"
	}
	return fmt.Sprintf("Spanner allows at most %d primary key columns, so the primary key was cut to its first %d columns: %s %s. "+
		"Rows that differ only in %s will have the same key and collide in Spanner. "+
		"Please review the primary key, e.g. use a synthetic key, or a composite or hashed key that keeps rows unique",
		ddl.MaxKeyColumns, ddl.MaxKeyColumns, describeBatchedCols(cols, false), removed, these), true
}

// AnalyzeCols returns information about the quality of schema mappings
// for table 'srcTable'. It assumes 'srcTable' is in the conv.SrcSchema map.
func AnalyzeCols(conv *internal.Conv, tableId string) (map[string][]internal.SchemaIssue, int64, int64) {
	srcSchema := conv.SrcSchema[tableId]
	m := make(map[string][]internal.SchemaIssue)
	warnings := int64(0)
	warningBatcher := make(map[internal.SchemaIssue]bool)
	// Note on how we count warnings when there are multiple warnings
	// per column and/or multiple warnings per table.
	// non-batched warnings: count at most one warning per column.
	// batched warnings: count at most one warning per table.
	for c, l := range conv.SchemaIssues[tableId].ColumnLevelIssues {
		colWarning := false
		m[c] = l
		for _, i := range l {
			switch {
			case IssueDB[i].Severity == warning && IssueDB[i].batch:
				warningBatcher[i] = true
			case IssueDB[i].Severity == warning && !IssueDB[i].batch:
				colWarning = true
			}
		}
		if colWarning {
			warnings++
		}
	}
	warnings += int64(len(warningBatcher))
	// A temporal table warning is about the table, not a column; count it
	// once so that the table is not rated as mapped cleanly.
	cols := int64(len(srcSchema.ColDefs))
	if hasSchemaIssue(conv.SchemaIssues[tableId].TableLevelIssues, internal.TemporalTableNotMigrated) && warnings < cols {
		warnings++
	}
	return m, cols, warnings
}

// rateSchema returns an string summarizing the quality of source DB
// to Spanner schema conversion. 'cols' and 'warnings' are respectively
// the number of columns converted and the warnings encountered
// (both weighted by number of data rows).
// 'missingPKey' indicates whether the source DB schema had a primary key.
// 'summary' indicates whether this is a per-table rating or an overall
// summary rating.

func RateSchema(cols, warnings, errors int64, missingPKey, summary bool) (string, string) {
	pkMsg := "missing primary key"
	s := fmt.Sprintf(" (%s%% of %d columns mapped cleanly)", pct(cols, warnings), cols)
	if summary {
		pkMsg = "some missing primary keys"
	}
	switch {
	case cols == 0:
		return "NONE", "NONE (no schema found)"
	case errors != 0:
		return "POOR", "POOR" + s
	case warnings == 0 && !missingPKey:
		return "EXCELLENT", fmt.Sprintf("EXCELLENT (all %d columns mapped cleanly)", cols)
	case warnings == 0 && missingPKey:
		return "GOOD", fmt.Sprintf("GOOD (all columns mapped cleanly, but %s)", pkMsg)
	case good(cols, warnings) && !missingPKey:
		return "GOOD", "GOOD" + s
	case good(cols, warnings) && missingPKey:
		return "GOOD", "GOOD" + s + fmt.Sprintf(" + %s", pkMsg)
	case ok(cols, warnings) && !missingPKey:
		return "OK", "OK" + s
	case ok(cols, warnings) && missingPKey:
		return "OK", "OK" + s + fmt.Sprintf(" + %s", pkMsg)
	case !missingPKey:
		return "POOR", "POOR" + s
	default:
		return "POOR", "POOR" + s + fmt.Sprintf(" + %s", pkMsg)
	}
}

func rateData(rows int64, badRows int64, dryRun bool) (string, string) {
	reportText := ""
	if dryRun {
		reportText = "successfully converted"
	} else {
		reportText = "written"
	}
	s := fmt.Sprintf(" (%s%% of %d rows %s to Spanner)", pct(rows, badRows), rows, reportText)
	switch {
	case rows == 0:
		return "NONE", "NONE (no data rows found)"
	case badRows == 0:
		return "EXCELLENT", fmt.Sprintf("EXCELLENT (all %d rows %s to Spanner)", rows, reportText)
	case good(rows, badRows):
		return "GOOD", "GOOD" + s
	case ok(rows, badRows):
		return "OK", "OK" + s
	default:
		return "POOR", "POOR" + s
	}
}

func good(total, badCount int64) bool {
	return float64(badCount) < float64(total)/20
}

func ok(total, badCount int64) bool {
	return float64(badCount) < (float64(total))/3
}

func rateConversion(rows, badRows, cols, warnings, errors int64, missingPKey, summary bool, schemaOnly bool, migrationType migration.MigrationData_MigrationType, dryRun bool) (string, string) {
	rate := ""
	var rating string
	if migrationType != migration.MigrationData_DATA_ONLY {
		var rateSchemaReport string
		rating, rateSchemaReport = RateSchema(cols, warnings, errors, missingPKey, summary)
		rate = rate + fmt.Sprintf("Schema conversion: %s.\n", rateSchemaReport)
	}
	if !schemaOnly {
		var rateDataReport string
		rating, rateDataReport = rateData(rows, badRows, dryRun)
		rate = rate + fmt.Sprintf("Data conversion: %s.\n", rateDataReport)
	}
	return rating, rate
}

// GenerateSummary creates a summarized version of a tableReport.
func GenerateSummary(conv *internal.Conv, r []tableReport, badWrites map[string]int64) (string, string) {
	cols := int64(0)
	warnings := int64(0)
	errors := int64(0)
	missingPKey := false
	for _, t := range r {
		weight := t.rows // Weight col data by how many rows in table.
		if weight == 0 { // Tables without data count as if they had one row.
			weight = 1
		}
		cols += t.Cols * weight
		warnings += t.Warnings * weight
		if t.SyntheticPKey != "" {
			missingPKey = true
		}
	}
	// Don't use tableReport for rows/badRows stats because tableReport
	// provides per-table stats for each table in the schema i.e. it omits
	// rows for tables not in the schema. To handle this corner-case, use
	// the source of truth for row stats: conv.Stats.
	rows := conv.Rows()
	badRows := conv.BadRows() // Bad rows encountered during data conversion.
	// Add in bad rows while writing to Spanner.
	for _, n := range badWrites {
		badRows += n
	}
	rating, text := rateConversion(rows, badRows, cols, warnings, errors, missingPKey, true, conv.SchemaMode(), *conv.Audit.MigrationType, conv.Audit.DryRun)
	if notice, ok := NonPublicTableNotice(conv); ok {
		text += fmt.Sprintf("Warning: %s.\n", notice.Description)
	}
	return rating, text
}

// findCollidingColName returns the name of another column in colDefs that
// matches srcColName case-insensitively, in deterministic column-id order.
func findCollidingColName(colDefs map[string]ddl.ColumnDef, selfColId, srcColName string) string {
	ids := make([]string, 0, len(colDefs))
	for id := range colDefs {
		if id != selfColId {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	for _, id := range ids {
		if strings.EqualFold(colDefs[id].Name, srcColName) {
			return colDefs[id].Name
		}
	}
	return ""
}

// isCollisionSuffix reports whether spName equals srcName + "_" + <digits>,
// which is the suffix GetSpannerValidName adds to resolve a name collision.
func isCollisionSuffix(srcName, spName string) bool {
	if srcName == "" || len(spName) <= len(srcName)+1 || !strings.HasPrefix(spName, srcName+"_") {
		return false
	}
	for i := len(srcName) + 1; i < len(spName); i++ {
		if spName[i] < '0' || spName[i] > '9' {
			return false
		}
	}
	return true
}

// findGlobalNameCollision reports whether spName is an automatic collision
// rename of legal name srcName against another Spanner object (table, foreign
// key, index, or check constraint) in conv. Checking both the collision suffix
// and an existing object with a case-insensitively matching name avoids
// misreporting manual user renames made in the web UI.
func findGlobalNameCollision(conv *internal.Conv, srcName, spName string) (string, string, bool) {
	if !isCollisionSuffix(srcName, spName) {
		return "", "", false
	}
	tableIds := make([]string, 0, len(conv.SpSchema))
	for id := range conv.SpSchema {
		tableIds = append(tableIds, id)
	}
	sort.Strings(tableIds)
	for _, tid := range tableIds {
		t := conv.SpSchema[tid]
		if strings.EqualFold(t.Name, srcName) {
			return "table", t.Name, true
		}
		for _, fk := range t.ForeignKeys {
			if strings.EqualFold(fk.Name, srcName) {
				return "foreign key", fk.Name, true
			}
		}
		for _, idx := range t.Indexes {
			if strings.EqualFold(idx.Name, srcName) {
				return "index", idx.Name, true
			}
		}
		for _, cc := range t.CheckConstraints {
			if strings.EqualFold(cc.Name, srcName) {
				return "check constraint", cc.Name, true
			}
		}
		// A unique index promoted to primary key is removed from SpSchema.Indexes
		// by AddPrimaryKeys(), but its fixed name still occupied conv.UsedNames
		// during conversion. Check only the promoted index itself so remaining
		// unique indexes on the same table do not match themselves.
		if pkColIds := conv.UniquePKey[tid]; len(pkColIds) > 0 {
			spIdxIds := make(map[string]bool, len(t.Indexes))
			for _, idx := range t.Indexes {
				spIdxIds[idx.Id] = true
			}
			for _, srcIdx := range conv.SrcSchema[tid].Indexes {
				if !srcIdx.Unique || spIdxIds[srcIdx.Id] || !sameKeyColIds(srcIdx.Keys, pkColIds) {
					continue
				}
				fixedName, _ := internal.FixName(srcIdx.Name)
				if strings.EqualFold(fixedName, srcName) {
					return "index", fixedName, true
				}
			}
		}
	}
	return "", "", false
}

func sameKeyColIds(keys []schema.Key, colIds []string) bool {
	if len(keys) != len(colIds) {
		return false
	}
	for i := range keys {
		if keys[i].ColId != colIds[i] {
			return false
		}
	}
	return true
}

func nameCollisionIssue(objectLabel, srcName, spName, tableName, clashKind, clashName string) Issue {
	reason := "name collision"
	if clashName != srcName {
		reason = "case-insensitive name collision"
	}
	var desc string
	if tableName == "" {
		desc = fmt.Sprintf("%s '%s' is mapped to '%s' due to a %s with %s '%s'. %s",
			objectLabel, srcName, spName, reason, clashKind, clashName, IssueDB[internal.NameCollision].Brief)
	} else {
		desc = fmt.Sprintf("%s '%s' is mapped to '%s' for table '%s' due to a %s with %s '%s'. %s",
			objectLabel, srcName, spName, tableName, reason, clashKind, clashName, IssueDB[internal.NameCollision].Brief)
	}
	return Issue{
		Category:    IssueDB[internal.NameCollision].Category,
		Description: desc,
	}
}

func hasSchemaIssue(issues []internal.SchemaIssue, target internal.SchemaIssue) bool {
	for _, iss := range issues {
		if iss == target {
			return true
		}
	}
	return false
}

// truncatedIndexIssues renders one warning per index on tableId recorded in
// conv.TruncatedIndexes as cut, or skipped, because its key had too many
// columns.
func truncatedIndexIssues(conv *internal.Conv, tableId string) []Issue {
	sp := conv.SpSchema[tableId]
	var out []Issue
	for _, truncated := range conv.TruncatedIndexes[tableId] {
		var description string
		if truncated.Skipped {
			description = fmt.Sprintf("Table '%s': Index '%s' was skipped because its key has %d columns, counting the primary key columns that Spanner adds to the index key, but Spanner allows at most %d",
				sp.Name, truncated.Name, truncated.KeyColumns, ddl.MaxKeyColumns)
		} else {
			var cols []string
			for _, colId := range truncated.RemovedColIds {
				name := colId
				if col, ok := sp.ColDefs[colId]; ok {
					name = col.Name
				}
				cols = append(cols, fmt.Sprintf("'%s'", name))
			}
			description = fmt.Sprintf("Table '%s': Index '%s' was cut to fit Spanner's %d key-column limit (counting the table's primary key columns): column(s) %s were removed from the index key",
				sp.Name, truncated.Name, ddl.MaxKeyColumns, strings.Join(cols, ", "))
			if truncated.Unique {
				description += ". The unique constraint now covers fewer columns, so rows that are unique only through the removed columns will collide"
			}
		}
		out = append(out, Issue{Category: IssueDB[internal.IndexKeyTruncated].Category, Description: description})
	}
	return out
}

// skippedWideForeignKeyIssues renders one warning per foreign key on tableId
// recorded in conv.SkippedWideForeignKeys as skipped because an index backing
// it would have too many key columns.
func skippedWideForeignKeyIssues(conv *internal.Conv, tableId string) []Issue {
	var out []Issue
	for _, skipped := range conv.SkippedWideForeignKeys[tableId] {
		out = append(out, Issue{
			Category: IssueDB[internal.ForeignKeyKeyLimitExceeded].Category,
			Description: fmt.Sprintf("Table '%s': Foreign key '%s' was skipped because the index Spanner creates to back it would have %d key columns, counting the primary key columns of its table, but Spanner allows at most %d",
				conv.SpSchema[tableId].Name, skipped.Name, skipped.KeyColumns, ddl.MaxKeyColumns),
		})
	}
	return out
}

// skippedPGNumericIndexIssues renders one warning per source index on tableId
// recorded in conv.SkippedNumericIndexes as skipped in PostgreSQL dialect
// because a key column is NUMERIC.
func skippedPGNumericIndexIssues(conv *internal.Conv, tableId string) []Issue {
	sp := conv.SpSchema[tableId]
	var out []Issue
	for _, skipped := range conv.SkippedNumericIndexes[tableId] {
		var numCols []string
		for _, cid := range skipped.ColumnIds {
			if col, ok := sp.ColDefs[cid]; ok {
				numCols = append(numCols, col.Name)
			}
		}
		if len(numCols) == 0 {
			numCols = skipped.Columns
		}
		if len(numCols) == 0 {
			continue
		}
		kind := "Index"
		if skipped.Unique {
			kind = "UNIQUE index"
		}
		out = append(out, Issue{
			Category: IssueDB[internal.NumericIndexNotSupported].Category,
			Description: fmt.Sprintf("Table '%s': %s '%s' on column(s) '%s' was skipped because %s",
				sp.Name, kind, skipped.Name, strings.Join(numCols, ", "), IssueDB[internal.NumericIndexNotSupported].Brief),
		})
	}
	return out
}

// skippedIncompatibleFKIssues renders one warning per source foreign key on
// tableId recorded in conv.SkippedForeignKeys as skipped because its column
// types are incompatible with Spanner.
func skippedIncompatibleFKIssues(conv *internal.Conv, tableId string) []Issue {
	sp := conv.SpSchema[tableId]
	var out []Issue
	for _, skipped := range conv.SkippedForeignKeys[tableId] {
		if len(skipped.Reasons) == 0 {
			continue
		}
		out = append(out, Issue{
			Category: IssueDB[internal.ForeignKeyTypeMismatch].Category,
			Description: fmt.Sprintf("Table '%s': Foreign Key '%s' was skipped because %s",
				sp.Name, skipped.Name, strings.Join(skipped.Reasons, "; ")),
		})
	}
	return out
}

// identityColumnKind names a source identity column in the report.
func identityColumnKind(source string) string {
	if source == constants.MYSQL {
		return "an AUTO_INCREMENT column"
	}
	return "an identity column"
}

// identityOptionsText describes the start value, next value and increment that
// the source reports for an identity column. A value the source doesn't report
// is left out, except the increment, whose default is 1 in every source.
func identityOptionsText(srcCol schema.Column) string {
	var parts []string
	if srcCol.IdentitySeed != "" {
		parts = append(parts, "start value "+srcCol.IdentitySeed)
	}
	if srcCol.IdentityNextValue != "" {
		parts = append(parts, "next value "+srcCol.IdentityNextValue)
	}
	increment := srcCol.IdentityIncrement
	if increment == "" {
		increment = "1"
	}
	parts = append(parts, "increment "+increment)
	return strings.Join(parts, " and ")
}
