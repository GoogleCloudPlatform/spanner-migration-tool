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

/*
Package common creates an outline for common functionality across the multiple
source databases we support.
While adding new methods or code here
 1. Ensure that the changes do not adversely impact any source that uses the
    common code
 2. Test cases might not sufficiently cover all cases, so integration and
    manual testing should be done ensure no functionality is breaking. Most of
    the test cases that cover the code in this package will lie in the
    implementing source databases, so it might not be required to have unit
    tests for each method here.
 3. Any functions added here should be used by two or more databases
 4. If it looks like the code is getting more complex due to refactoring,
    it is probably better off leaving the functionality out of common
*/
package common

import (
	"context"
	"fmt"
	"golang.org/x/exp/maps"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strconv"
	"strings"
	"unicode"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/logger"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

// ToDdl interface is meant to be implemented by all sources. When support for a
// new target database is added, please add a new method here with the output
// type expected. In case a particular source to target transoformation is not
// supported, an error is to be returned by the corresponding method.
type ToDdl interface {
	ToSpannerType(conv *internal.Conv, spType string, srcType schema.Type, isPk bool) (ddl.Type, []internal.SchemaIssue)
	GetColumnAutoGen(conv *internal.Conv, autoGenCol ddl.AutoGenCol, colId string, tableId string) (*ddl.AutoGenCol, error)
}

// CassandraOptionProvider is an interface that can be implemented by ToDdl
// implementations for sources that provide specific type options, like Cassandra.
type OptionProvider interface {
	GetTypeOption(srcTypeName string, spType ddl.Type) string
}

type SchemaToSpannerInterface interface {
	SchemaToSpannerDDL(conv *internal.Conv, toddl ToDdl, attributes internal.AdditionalSchemaAttributes) error
	SchemaToSpannerDDLHelper(conv *internal.Conv, toddl ToDdl, srcTable schema.Table, isRestore bool) error
	SchemaToSpannerSequenceHelper(conv *internal.Conv, srcSequence ddl.Sequence) error
}

type SchemaToSpannerImpl struct {
	ExpressionVerificationAccessor expressions_api.ExpressionVerificationAccessor
	DdlV                           expressions_api.DDLVerifier
}

var ErrorTypeMapping = map[string]internal.SchemaIssue{
	"No matching signature for operator":  internal.TypeMismatchError,
	"Syntax error":                        internal.InvalidConditionError,
	"Unrecognized name":                   internal.ColumnNotFoundError,
	"Function not found":                  internal.CheckConstraintFunctionNotFoundError,
	"unhandled error":                     internal.GenericError,
	"Generated Column function not found": internal.GeneratedColumnValueError,
}

// SchemaToSpannerDDL performs schema conversion from the source DB schema to
// Spanner. It uses the source schema in conv.SrcSchema, and writes
// the Spanner schema to conv.SpSchema.
func (ss *SchemaToSpannerImpl) SchemaToSpannerDDL(conv *internal.Conv, toddl ToDdl, attributes internal.AdditionalSchemaAttributes) error {
	srcSequences := conv.SrcSequences
	for _, srcSequence := range srcSequences {
		ss.SchemaToSpannerSequenceHelper(conv, srcSequence)
	}
	tableIds := GetSortedTableIdsBySrcName(conv.SrcSchema)

	// Pass 1: Convert columns, primary keys, and raw check constraints across all
	// tables without reserving table or check constraint names in conv.UsedNames.
	var convertedTableIds []string
	for _, tableId := range tableIds {
		srcTable := conv.SrcSchema[tableId]
		ok, err := convertTableColumnsAndPKs(conv, toddl, srcTable, false)
		if err != nil {
			continue
		}
		if ok {
			convertedTableIds = append(convertedTableIds, tableId)
		}
	}

	// Pass 2: Align compatible numeric (and PG NUMERIC->VARCHAR) FK column types
	// across tables before AutoGen/identity PK finalization, indexes, and FKs.
	dropUnverifiedChecks := ss.ExpressionVerificationAccessor == nil || conv.SpProjectId == "" || conv.SpInstanceId == ""
	unregisteredChecks := make(map[string]bool, len(convertedTableIds))
	for _, tid := range convertedTableIds {
		unregisteredChecks[tid] = true
	}
	alignForeignKeyColumnTypes(conv, convertedTableIds, buildSourceFKSpecs(conv, convertedTableIds), dropUnverifiedChecks, unregisteredChecks)

	// Pass 3: Finalize each table in sorted order (table name -> AutoGen/indexes
	// -> FKs -> check constraints) so conv.UsedNames preserves exact per-table
	// registration order and collision suffixes, then refresh any skipped FK reasons
	// that referenced a later-named table, and add missing/shard primary keys.
	var pendingReasons []pendingSkippedFK
	for _, tableId := range convertedTableIds {
		srcTable := conv.SrcSchema[tableId]
		assignTableName(conv, srcTable)
		finalizeTableAutoGenAndIndexes(conv, toddl, srcTable)
		pendingReasons = append(pendingReasons, convertTableForeignKeys(conv, srcTable, false, true)...)
		finalizeTableCheckConstraints(conv, srcTable.Id)
	}
	for _, p := range pendingReasons {
		if p.skippedIdx < len(conv.SkippedForeignKeys[p.tableId]) {
			conv.SkippedForeignKeys[p.tableId][p.skippedIdx].Reasons = incompatibleFKReasons(conv, p.tableId, p.srcFk)
		}
	}
	conv.AddPrimaryKeys()
	if attributes.IsSharded {
		conv.AddShardIdColumn()
	}
	TruncatePrimaryKeys(conv, tableIds)
	TruncateIndexesOverKeyLimit(conv, tableIds)
	SkipForeignKeysOverKeyLimit(conv, tableIds)

	if ss.DdlV != nil && conv.SpProjectId != "" && conv.SpInstanceId != "" {
		// Process and verify Spanner DDL expressions
		expressionDetails := ss.DdlV.GetSourceExpressionDetails(conv, tableIds)
		expressions, err := ss.DdlV.VerifySpannerDDL(conv, expressionDetails)
		if err != nil && !strings.Contains(err.Error(), "expressions either failed verification") {
			return err
		}
		spannerSchemaApplyExpressions(conv, expressions)
		expressionDetails = createPrimaryKeyExpressionVerifyInput(expressions)
		expressions, err = ss.DdlV.VerifyPrimaryKeysExpressionsUsingCreateTable(conv, expressionDetails)
		if err != nil && !strings.Contains(err.Error(), "expressions either failed verification") {
			return err
		}
		applyExpressionGeneratedColumnPKErrors(conv, expressions)
	}

	if conv.SpProjectId != "" && conv.SpInstanceId != "" {
		if ss.ExpressionVerificationAccessor != nil {
			// Process and verify Check constraints
			err := ss.VerifyExpressions(conv)
			if err != nil {
				return err
			}
		}
	}

	internal.ResolveRefs(conv)
	return nil
}

// Returns list of valid primary key expressions. If multiple primary key within a table has valid expressions,
// then only single instance is added.
func createPrimaryKeyExpressionVerifyInput(expressions internal.VerifyExpressionsOutput) []internal.ExpressionDetail {
	// tableId to expressionDetail map
	expressionDetailMap := make(map[string]internal.ExpressionDetail)
	for _, expression := range expressions.ExpressionVerificationOutputList {
		if expression.Result {
			if isPrimaryKey, _ := strconv.ParseBool(expression.ExpressionDetail.Metadata["IsPrimaryKey"]); isPrimaryKey {
				tableId := expression.ExpressionDetail.Metadata["TableId"]
				expressionDetailMap[tableId] = expression.ExpressionDetail
			}
		}

	}
	return maps.Values(expressionDetailMap)
}

// GenerateExpressionDetailList it will generate the expression detail list which is used in verify expression method as a input
func GenerateExpressionDetailList(spschema ddl.Schema) []internal.ExpressionDetail {
	expressionDetailList := []internal.ExpressionDetail{}
	for _, sp := range spschema {
		for _, cc := range sp.CheckConstraints {

			expressionDetail := internal.ExpressionDetail{
				Expression:       cc.Expr,
				Type:             "CHECK",
				ReferenceElement: internal.ReferenceElement{Name: sp.Name},
				ExpressionId:     cc.ExprId,
				Metadata:         map[string]string{"tableId": sp.Id},
			}
			expressionDetailList = append(expressionDetailList, expressionDetail)
		}
	}

	return expressionDetailList
}

// RemoveError it will reset the table issue before re-populating
func RemoveError(tableIssues map[string]internal.TableIssues) map[string]internal.TableIssues {

	for tableId, TableIssues := range tableIssues {
		for _, issue := range ErrorTypeMapping {
			removedIssue := removeSchemaIssue(TableIssues.TableLevelIssues, issue)
			TableIssues.TableLevelIssues = removedIssue
			tableIssues[tableId] = TableIssues
		}

	}
	return tableIssues

}

// GetIssue it will collect all the error and return it
func GetIssue(result internal.VerifyExpressionsOutput) (map[string][]internal.InvalidCheckExp, map[string][]string) {
	exprOutputsByTable := make(map[string][]internal.ExpressionVerificationOutput)
	issues := make(map[string][]internal.InvalidCheckExp)
	invalidExpIds := make(map[string][]string)
	for _, ev := range result.ExpressionVerificationOutputList {
		if !ev.Result {
			tableId := ev.ExpressionDetail.Metadata["tableId"]
			exprOutputsByTable[tableId] = append(exprOutputsByTable[tableId], ev)
		}
	}

	for tableId, exprOutputs := range exprOutputsByTable {

		for _, ev := range exprOutputs {
			var issue internal.SchemaIssue

			switch {
			case strings.Contains(ev.Err.Error(), "No matching signature for operator"):
				issue = internal.TypeMismatch
			case strings.Contains(ev.Err.Error(), "Syntax error") || strings.Contains(ev.Err.Error(), "syntax error at or near"):
				issue = internal.InvalidCondition
			case strings.Contains(ev.Err.Error(), "Unrecognized name"):
				issue = internal.ColumnNotFound
			case strings.Contains(ev.Err.Error(), "Function not found"):
				issue = internal.CheckConstraintFunctionNotFound
			default:
				issue = internal.GenericWarning
			}
			issues[tableId] = append(issues[tableId], internal.InvalidCheckExp{
				IssueType:  issue,
				Expression: ev.ExpressionDetail.Expression,
			})
			invalidExpIds[tableId] = append(invalidExpIds[tableId], ev.ExpressionDetail.ExpressionId)

		}

	}

	return issues, invalidExpIds

}

// GetErroredIssue it will collect all the error and return it
func GetErroredIssue(result internal.VerifyExpressionsOutput) map[string][]internal.InvalidCheckExp {
	exprOutputsByTable := make(map[string][]internal.ExpressionVerificationOutput)
	issues := make(map[string][]internal.InvalidCheckExp)
	for _, ev := range result.ExpressionVerificationOutputList {
		if !ev.Result {
			tableId := ev.ExpressionDetail.Metadata["tableId"]
			exprOutputsByTable[tableId] = append(exprOutputsByTable[tableId], ev)
		}
	}

	for tableId, exprOutputs := range exprOutputsByTable {

		for _, ev := range exprOutputs {
			var issue internal.SchemaIssue

			switch {
			case strings.Contains(ev.Err.Error(), "No matching signature for operator"):
				issue = internal.TypeMismatchError
			case strings.Contains(ev.Err.Error(), "Syntax error") || strings.Contains(ev.Err.Error(), "syntax error at or near"):
				issue = internal.InvalidConditionError
			case strings.Contains(ev.Err.Error(), "Unrecognized name"):
				issue = internal.ColumnNotFoundError
			case strings.Contains(ev.Err.Error(), "Function not found"):
				issue = internal.CheckConstraintFunctionNotFoundError
			default:
				issue = internal.GenericError
			}
			issues[tableId] = append(issues[tableId], internal.InvalidCheckExp{
				IssueType:  issue,
				Expression: ev.ExpressionDetail.Expression,
			})

		}

	}

	return issues

}

// RemoveCheckConstraint this method will remove the constraint which has error
func RemoveCheckConstraint(checkConstraints []ddl.CheckConstraint, expId string) []ddl.CheckConstraint {
	var filteredConstraints []ddl.CheckConstraint

	for _, checkConstraint := range checkConstraints {
		if checkConstraint.ExprId != expId {
			filteredConstraints = append(filteredConstraints, checkConstraint)
		}
	}
	return filteredConstraints
}

// VerifyExpression this function will use expression_api to validate check constraint expressions and add the relevant error
// to suggestion tab and remove the check constraint which has error
func (ss *SchemaToSpannerImpl) VerifyExpressions(conv *internal.Conv) error {
	if ss.ExpressionVerificationAccessor == nil {
		// If accessor is nil, we can't verify expressions, but we should not block the conversion.
		// This case should ideally be caught earlier by the outer nil check in SchemaToSpannerDDL.
		// However, adding this for robustness within the function itself.
		return nil
	}
	ctx := context.Background()

	spschema := conv.SpSchema

	verifyExpressionsInput := internal.VerifyExpressionsInput{
		Conv:                 conv,
		Source:               conv.Source,
		ExpressionDetailList: GenerateExpressionDetailList(spschema),
	}
	err := ss.ExpressionVerificationAccessor.RefreshSpannerClient(ctx, conv.SpProjectId, conv.SpInstanceId)
	if err != nil {
		return err
	}
	if len(verifyExpressionsInput.ExpressionDetailList) != 0 {
		result := ss.ExpressionVerificationAccessor.VerifyExpressions(ctx, verifyExpressionsInput)
		if result.ExpressionVerificationOutputList == nil {
			return result.Err
		}
		issueTypes, invalidExpIds := GetIssue(result)
		if len(issueTypes) > 0 {
			for tableId, issues := range issueTypes {

				if conv.InvalidCheckExp == nil {
					conv.InvalidCheckExp = map[string][]internal.InvalidCheckExp{}
					conv.InvalidCheckExp[tableId] = []internal.InvalidCheckExp{}
				}

				invalidCheckExp := conv.InvalidCheckExp[tableId]
				invalidCheckExp = append(invalidCheckExp, issues...)
				conv.InvalidCheckExp[tableId] = invalidCheckExp

				for _, issue := range issues {
					if _, exists := conv.SchemaIssues[tableId]; !exists {
						conv.SchemaIssues[tableId] = internal.TableIssues{
							TableLevelIssues: []internal.SchemaIssue{},
						}
					}

					tableIssue := conv.SchemaIssues[tableId]

					if !IsSchemaIssuePresent(tableIssue.TableLevelIssues, issue.IssueType) {
						tableIssue.TableLevelIssues = append(tableIssue.TableLevelIssues, issue.IssueType)
					}
					conv.SchemaIssues[tableId] = tableIssue
				}
			}
		}

		if len(invalidExpIds) > 0 {
			for tableId, expressionIdList := range invalidExpIds {
				for _, expId := range expressionIdList {
					spschema := conv.SpSchema[tableId]
					spschema.CheckConstraints = RemoveCheckConstraint(spschema.CheckConstraints, expId)
					conv.SpSchema[tableId] = spschema
				}
			}
		}
	}

	return nil
}

// IsSchemaIssuePresent checks if issue is present in the given schemaissue list.
func IsSchemaIssuePresent(schemaissue []internal.SchemaIssue, issue internal.SchemaIssue) bool {

	for _, s := range schemaissue {
		if s == issue {
			return true
		}
	}
	return false
}

func (ss *SchemaToSpannerImpl) SchemaToSpannerDDLHelper(conv *internal.Conv, toddl ToDdl, srcTable schema.Table, isRestore bool) error {
	ok, err := convertTableColumnsAndPKs(conv, toddl, srcTable, isRestore)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}
	assignTableName(conv, srcTable)
	finalizeTableAutoGenAndIndexes(conv, toddl, srcTable)
	convertTableForeignKeys(conv, srcTable, isRestore, false)
	finalizeTableCheckConstraints(conv, srcTable.Id)
	return nil
}

// convertTableColumnsAndPKs executes Pass 1 for a single table: maps column
// names/types, primary keys, and raw check constraints into conv.SpSchema
// without reserving table/index/FK/check names in conv.UsedNames yet.
func convertTableColumnsAndPKs(conv *internal.Conv, toddl ToDdl, srcTable schema.Table, isRestore bool) (bool, error) {
	// Skip child partitions: the parent already yields all of their rows, so
	// converting them too would migrate the same rows twice. Restore re-enables
	// an individual partition by calling this with isRestore set.
	if srcTable.PartitionParent != "" && !isRestore {
		conv.SchemaIssues[srcTable.Id] = internal.TableIssues{
			TableLevelIssues:  []internal.SchemaIssue{internal.PartitionedTable},
			ColumnLevelIssues: map[string][]internal.SchemaIssue{},
		}
		return false, nil
	}

	if srcTable.Id == "" {
		err := fmt.Errorf("bad parameter: table-id string is empty")
		conv.Unexpected(fmt.Sprintf("Couldn't map source table %s to Spanner: %s", srcTable.Name, err))
		return false, err
	}
	existingName := ""
	if existingSp, found := conv.SpSchema[srcTable.Id]; found {
		existingName = existingSp.Name
	}
	var spColIds []string
	spColDef := make(map[string]ddl.ColumnDef)
	var tableLevelIssues []internal.SchemaIssue
	columnLevelIssues := make(map[string][]internal.SchemaIssue)
	primaryKeys := cvtPrimaryKeys(srcTable.PrimaryKeys)

	// Initialize ToSpanner mapping for this table (Name is finalized in assignTableName).
	if conv.ToSpanner == nil {
		conv.ToSpanner = make(map[string]internal.NameAndCols)
	}
	conv.ToSpanner[srcTable.Name] = internal.NameAndCols{
		Name: existingName,
		Cols: make(map[string]string),
	}

	// Iterate over columns using ColNames order.
	for _, srcColId := range srcTable.ColIds {
		srcCol := srcTable.ColDefs[srcColId]
		colName, err := internal.GetSpannerCol(conv, srcTable.Id, srcCol.Id, spColDef)
		if err != nil {
			conv.Unexpected(fmt.Sprintf("Couldn't map source column %s of table %s to Spanner: %s", srcTable.Name, srcCol.Name, err))
			continue
		}
		spColIds = append(spColIds, srcColId)

		// Add column mapping to ToSpanner
		conv.ToSpanner[srcTable.Name].Cols[srcCol.Name] = colName

		isPk := isKeptPrimaryKey(srcColId, srcTable)
		ty, issues := toddl.ToSpannerType(conv, "", srcCol.Type, isPk)
		// Spanner PostgreSQL does not support NUMERIC in unique indexes either;
		// convert UNIQUE NUMERIC columns to VARCHAR just like primary keys so
		// the unique constraint (and any FKs referencing it) can migrate.
		ty, issues = ApplyPGUniqueNumericType(conv, ty, issues, IsUniqueIndexKey(srcColId, srcTable))

		// TODO(hengfeng): add issues for all elements of srcCol.Ignored.
		if srcCol.Ignored.ForeignKey {
			issues = append(issues, internal.ForeignKey)
		}
		if srcCol.Name != colName {
			if _, isChanged := internal.FixName(srcCol.Name); isChanged {
				issues = append(issues, internal.IllegalName)
			} else {
				issues = append(issues, internal.NameCollision)
			}
		}
		if srcCol.Ignored.Default {
			issues = append(issues, internal.DefaultValue)
		}
		if srcCol.Collation != "" {
			issues = append(issues, internal.CollationNotMigrated)
		}
		if srcCol.MaskingFunction != "" {
			issues = append(issues, internal.MaskingNotMigrated)
		}
		if srcCol.Ignored.AutoIncrement { // TODO(adibh) - check why this is not there in postgres
			issues = append(issues, internal.AutoIncrement)
		}
		// Set the not null constraint to false for unsupported source datatypes
		isNotNull := srcCol.NotNull
		if findSchemaIssue(issues, internal.NoGoodType) != -1 {
			isNotNull = false
		}
		// Set the not null constraint to false for array datatype and add a warning.
		if ty.IsArray {
			issues = append(issues, internal.ArrayTypeNotSupported)
			isNotNull = false
		}
		if len(issues) > 0 {
			columnLevelIssues[srcColId] = issues
		}
		spColDef[srcColId] = ddl.ColumnDef{
			Name:    colName,
			T:       ty,
			NotNull: isNotNull,
			Comment: "From: " + quoteIfNeeded(srcCol.Name) + " " + srcCol.Type.Print(),
			Id:      srcColId,
		}
		// Initialise Opts only for Cassandra source
		if conv.Source == constants.CASSANDRA {
			colDef := spColDef[srcColId]
			if optionProvider, ok := toddl.(OptionProvider); ok {
				option := optionProvider.GetTypeOption(srcCol.Type.Name, ty)
				if colDef.Opts == nil {
					colDef.Opts = make(map[string]string)
				}
				colDef.Opts["cassandra_type"] = option
			}
			spColDef[srcColId] = colDef
		}
	}
	if len(srcTable.InheritedFrom) > 0 {
		tableLevelIssues = append(tableLevelIssues, internal.InheritedTable)
	}
	if len(conv.NonPublicRefs[srcTable.Name]) > 0 {
		tableLevelIssues = append(tableLevelIssues, internal.NonPublicSchemaRef)
	}
	for range srcTable.DisabledForeignKeys {
		tableLevelIssues = append(tableLevelIssues, internal.DisabledObjectSkipped)
	}
	for range srcTable.DisabledCheckConstraints {
		tableLevelIssues = append(tableLevelIssues, internal.DisabledObjectSkipped)
	}
	for range srcTable.DisabledIndexes {
		tableLevelIssues = append(tableLevelIssues, internal.DisabledObjectSkipped)
	}
	if srcTable.Temporal != nil {
		tableLevelIssues = append(tableLevelIssues, internal.TemporalTableNotMigrated)
	}
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	conv.SchemaIssues[srcTable.Id] = internal.TableIssues{
		TableLevelIssues:  tableLevelIssues,
		ColumnLevelIssues: columnLevelIssues,
	}
	delete(conv.SkippedNumericIndexes, srcTable.Id)
	delete(conv.SkippedForeignKeys, srcTable.Id)
	delete(conv.TruncatedPrimaryKeys, srcTable.Id)
	delete(conv.TruncatedIndexes, srcTable.Id)
	delete(conv.SkippedWideForeignKeys, srcTable.Id)

	var rawCheckConstraints []ddl.CheckConstraint
	for _, cc := range srcTable.CheckConstraints {
		rawCheckConstraints = append(rawCheckConstraints, ddl.CheckConstraint{
			Id:     cc.Id,
			Name:   cc.Name,
			Expr:   cc.Expr,
			ExprId: cc.ExprId,
		})
	}

	comment := "Spanner schema for source table " + quoteIfNeeded(srcTable.Name)
	conv.SpSchema[srcTable.Id] = ddl.CreateTable{
		Name:             existingName,
		ColIds:           spColIds,
		ColDefs:          spColDef,
		PrimaryKeys:      primaryKeys,
		CheckConstraints: rawCheckConstraints,
		Comment:          comment,
		Id:               srcTable.Id,
	}
	return true, nil
}

// assignTableName reserves and assigns the Spanner table name in conv.UsedNames
// (matching internal.GetSpannerTable) if not already set on conv.SpSchema.
func assignTableName(conv *internal.Conv, srcTable schema.Table) {
	sp, ok := conv.SpSchema[srcTable.Id]
	if !ok {
		return
	}
	spTableName := sp.Name
	if spTableName == "" {
		spTableName = internal.GetSpannerValidName(conv, srcTable.Name)
		if spTableName != srcTable.Name {
			internal.VerbosePrintf("Mapping source DB table %s to Spanner table %s\n", srcTable.Name, spTableName)
			if logger.Log != nil {
				logger.Log.Debug(fmt.Sprintf("Mapping source DB table %s to Spanner table %s\n", srcTable.Name, spTableName))
			}
		}
		sp.Name = spTableName
		conv.SpSchema[srcTable.Id] = sp
	}
	if conv.ToSpanner != nil {
		if mapping, exists := conv.ToSpanner[srcTable.Name]; exists {
			mapping.Name = spTableName
			conv.ToSpanner[srcTable.Name] = mapping
		}
	}
}

// finalizeTableCheckConstraints assigns unique Spanner check constraint names
// in conv.UsedNames for the surviving check constraints of tableId.
func finalizeTableCheckConstraints(conv *internal.Conv, tableId string) {
	sp, ok := conv.SpSchema[tableId]
	if !ok || len(sp.CheckConstraints) == 0 {
		return
	}
	for i := range sp.CheckConstraints {
		sp.CheckConstraints[i].Name = internal.ToSpannerCheckConstraintName(conv, sp.CheckConstraints[i].Name)
	}
	conv.SpSchema[tableId] = sp
}

// finalizeTableAutoGenAndIndexes executes Pass 3a for a single table using its
// final Spanner column types: applies AutoGen / addIdentityPrimaryKey, converts
// indexes (recording any skipped PG NUMERIC indexes on conv), and checks row size.
func finalizeTableAutoGenAndIndexes(conv *internal.Conv, toddl ToDdl, srcTable schema.Table) {
	sp, ok := conv.SpSchema[srcTable.Id]
	if !ok {
		return
	}
	ti := conv.SchemaIssues[srcTable.Id]
	if ti.ColumnLevelIssues == nil {
		ti.ColumnLevelIssues = make(map[string][]internal.SchemaIssue)
	}
	spColIds := sp.ColIds
	spColDef := sp.ColDefs
	primaryKeys := sp.PrimaryKeys
	var identityPkIndexes []ddl.CreateIndex

	// Snapshot original column IDs because addIdentityPrimaryKey appends a synthetic column.
	origColIds := append([]string(nil), spColIds...)
	for _, srcColId := range origColIds {
		srcCol, exists := srcTable.ColDefs[srcColId]
		if !exists || srcCol.AutoGen.Name == "" {
			continue
		}
		colDef, exists := spColDef[srcColId]
		if !exists {
			continue
		}
		isPk := isKeptPrimaryKey(srcColId, srcTable)
		autoGenCol, err := toddl.GetColumnAutoGen(conv, srcCol.AutoGen, srcColId, srcTable.Id)
		issues := ti.ColumnLevelIssues[srcColId]
		if autoGenCol == nil {
			// The source returned no auto generation (e.g. an unsupported type):
			// migrate the column without it instead of dereferencing nil.
			autoGenCol = &ddl.AutoGenCol{}
		} else if err != nil {
			issues = append(issues, internal.AutoIncrement)
		} else if autoGenCol.GenerationType == constants.SEQUENCE {
			issues = append(issues, internal.SequenceCreated)
		} else if autoGenCol.GenerationType == constants.IDENTITY {
			if colDef.T.Name != ddl.Int64 {
				// Spanner identity columns must be INT64, while some sources allow
				// identity columns of other types (e.g. Oracle NUMBER maps to NUMERIC).
				// The column keeps its type (narrowing it to INT64 could overflow) and
				// loses the identity. An identity primary key column is replaced in the
				// primary key by a new INT64 identity column (see addIdentityPrimaryKey).
				autoGenCol = &ddl.AutoGenCol{}
				if isPk {
					var uniqueIndex ddl.CreateIndex
					spColIds, primaryKeys, uniqueIndex = addIdentityPrimaryKey(conv, srcTable, sp.Name, srcColId, spColIds, spColDef, ti.ColumnLevelIssues, primaryKeys)
					identityPkIndexes = append(identityPkIndexes, uniqueIndex)
					issues = append(issues, internal.IdentityPrimaryKeyAdded)
				} else {
					issues = append(issues, internal.IdentityTypeNotSupported)
				}
			} else {
				issues = append(issues, internal.IdentitySkipRange)
				if hasNonDefaultIdentityOptions(srcCol) {
					issues = append(issues, internal.IdentityOptionsNotMigrated)
				}
			}
		}
		if len(issues) > 0 {
			ti.ColumnLevelIssues[srcColId] = issues
		}
		colDef.AutoGen = *autoGenCol
		spColDef[srcColId] = colDef
	}

	var spIndexes []ddl.CreateIndex
	var skippedNumeric []internal.SkippedNumericIndex
	for _, srcIndex := range srcTable.Indexes {
		if conv.SpDialect == constants.DIALECT_POSTGRESQL {
			numColIds, numColNames := pgNumericIndexColumns(srcIndex, spColIds, spColDef)
			if len(numColIds) > 0 {
				skippedNumeric = append(skippedNumeric, internal.SkippedNumericIndex{
					Id:        srcIndex.Id,
					Name:      srcIndex.Name,
					Unique:    srcIndex.Unique,
					ColumnIds: numColIds,
					Columns:   numColNames,
				})
				continue
			}
		}
		spIndex := CvtIndexHelper(conv, srcTable.Id, srcIndex, spColIds, spColDef)
		if !reflect.DeepEqual(spIndex, ddl.CreateIndex{}) {
			spIndexes = append(spIndexes, spIndex)
		}
	}
	spIndexes = append(spIndexes, identityPkIndexes...)

	totalNonKeyColumnSize := 0
	for _, cid := range spColIds {
		if !checkIfColumnIsPartOfSpSchemaPK(cid, primaryKeys) {
			col := spColDef[cid]
			totalNonKeyColumnSize += getColumnSize(col.T.Name, col.T.Len)
		}
	}
	if totalNonKeyColumnSize > ddl.MaxNonKeyColumnLength && !IsSchemaIssuePresent(ti.TableLevelIssues, internal.RowLimitExceeded) {
		ti.TableLevelIssues = append(ti.TableLevelIssues, internal.RowLimitExceeded)
	}

	sp.ColIds = spColIds
	sp.ColDefs = spColDef
	sp.PrimaryKeys = primaryKeys
	sp.Indexes = spIndexes
	conv.SpSchema[srcTable.Id] = sp
	conv.SchemaIssues[srcTable.Id] = ti

	if len(skippedNumeric) > 0 {
		if conv.SkippedNumericIndexes == nil {
			conv.SkippedNumericIndexes = make(map[string][]internal.SkippedNumericIndex)
		}
		conv.SkippedNumericIndexes[srcTable.Id] = skippedNumeric
		appendTableLevelIssueIfAbsent(conv, srcTable.Id, internal.NumericIndexNotSupported)
	} else {
		delete(conv.SkippedNumericIndexes, srcTable.Id)
		removeAllTableLevelIssue(conv, srcTable.Id, internal.NumericIndexNotSupported)
	}
}

type pendingSkippedFK struct {
	tableId    string
	skippedIdx int
	srcFk      schema.ForeignKey
}

// convertTableForeignKeys executes Pass 3b for a single table using final
// Spanner column types. When filterIncompatible is true, type-incompatible FKs
// are skipped before CvtForeignKeysHelper runs (so conv.UsedNames and FK
// table-level warnings are never polluted) and recorded on conv.SkippedForeignKeys.
// It returns any skipped FKs whose referenced table did not yet have its final
// Spanner name assigned so their reason strings can be refreshed after Pass 3.
func convertTableForeignKeys(conv *internal.Conv, srcTable schema.Table, isRestore, filterIncompatible bool) []pendingSkippedFK {
	sp, ok := conv.SpSchema[srcTable.Id]
	if !ok {
		return nil
	}
	var spKeys []ddl.Foreignkey
	var skipped []internal.SkippedForeignKey
	var pending []pendingSkippedFK
	for _, key := range srcTable.ForeignKeys {
		if filterIncompatible {
			if isRestore {
				if _, ok := conv.SpSchema[key.ReferTableId]; !ok {
					continue
				}
			}
			if reasons := incompatibleFKReasons(conv, srcTable.Id, key); len(reasons) > 0 {
				skippedIdx := len(skipped)
				skipped = append(skipped, internal.SkippedForeignKey{
					Id:      key.Id,
					Name:    key.Name,
					Reasons: reasons,
				})
				if parentSp, exists := conv.SpSchema[key.ReferTableId]; exists && parentSp.Name == "" {
					pending = append(pending, pendingSkippedFK{
						tableId:    srcTable.Id,
						skippedIdx: skippedIdx,
						srcFk:      key,
					})
				}
				continue
			}
		}
		spKey, err := CvtForeignKeysHelper(conv, sp.Name, srcTable.Id, key, isRestore)
		if err != nil {
			continue
		}
		spKeys = append(spKeys, spKey)
	}
	sp.ForeignKeys = spKeys
	conv.SpSchema[srcTable.Id] = sp

	if !filterIncompatible {
		return nil
	}
	if len(skipped) > 0 {
		if conv.SkippedForeignKeys == nil {
			conv.SkippedForeignKeys = make(map[string][]internal.SkippedForeignKey)
		}
		conv.SkippedForeignKeys[srcTable.Id] = skipped
		appendTableLevelIssueIfAbsent(conv, srcTable.Id, internal.ForeignKeyTypeMismatch)
	} else {
		delete(conv.SkippedForeignKeys, srcTable.Id)
		removeAllTableLevelIssue(conv, srcTable.Id, internal.ForeignKeyTypeMismatch)
	}
	return pending
}

// hasNonDefaultIdentityOptions reports whether the source identity column has a
// start value, next value or increment other than 1, which Spanner identity
// columns don't keep.
func hasNonDefaultIdentityOptions(srcCol schema.Column) bool {
	isDefault := func(v string) bool { return v == "" || v == "1" }
	return !isDefault(srcCol.IdentitySeed) || !isDefault(srcCol.IdentityNextValue) || !isDefault(srcCol.IdentityIncrement)
}

// addIdentityPrimaryKey handles an identity column that is part of the primary key
// but whose Spanner type is not INT64 (Spanner identity columns must be INT64). The
// column keeps its type and values, and a new INT64 identity column replaces it in
// the primary key. A unique index on the source primary key columns keeps their
// uniqueness, so that foreign keys referencing them still work. It returns the
// updated column ids and primary key, and the unique index.
func addIdentityPrimaryKey(conv *internal.Conv, srcTable schema.Table, spTableName, identityColId string, spColIds []string, spColDef map[string]ddl.ColumnDef, columnLevelIssues map[string][]internal.SchemaIssue, primaryKeys []ddl.IndexKey) ([]string, []ddl.IndexKey, ddl.CreateIndex) {
	existingCols := make(map[string]ddl.ColumnDef, len(srcTable.ColDefs)+len(spColDef))
	for id, col := range srcTable.ColDefs {
		fixedName, _ := internal.FixName(col.Name)
		existingCols[id] = ddl.ColumnDef{Name: fixedName}
	}
	for id, col := range spColDef {
		existingCols[id] = col
	}
	colId := internal.GenerateColumnId()
	spColDef[colId] = ddl.ColumnDef{
		Name:    internal.UniqueColumnName(existingCols, internal.SyntheticPrimaryKey),
		Id:      colId,
		T:       ddl.Type{Name: ddl.Int64},
		NotNull: true,
		AutoGen: ddl.AutoGenCol{
			Name:            constants.IDENTITY,
			GenerationType:  constants.IDENTITY,
			IdentityOptions: conv.DefaultIdentityOptions,
		},
	}
	insertAt := len(spColIds)
	for i, id := range spColIds {
		if id == identityColId {
			insertAt = i + 1
			break
		}
	}
	spColIds = append(spColIds[:insertAt], append([]string{colId}, spColIds[insertAt:]...)...)
	columnLevelIssues[colId] = []internal.SchemaIssue{internal.IdentitySkipRange}

	var uniqueKeys, newPrimaryKeys []ddl.IndexKey
	for _, pk := range primaryKeys {
		uniqueKeys = append(uniqueKeys, ddl.IndexKey{ColId: pk.ColId, Desc: pk.Desc, Order: pk.Order})
		if pk.ColId == identityColId {
			pk.ColId = colId
		}
		newPrimaryKeys = append(newPrimaryKeys, pk)
	}
	uniqueIndex := ddl.CreateIndex{
		Name:    internal.ToSpannerIndexName(conv, spTableName+"_original_pk"),
		TableId: srcTable.Id,
		Unique:  true,
		Keys:    uniqueKeys,
		Id:      internal.GenerateIndexesId(),
	}
	return spColIds, newPrimaryKeys, uniqueIndex
}

func (ss *SchemaToSpannerImpl) SchemaToSpannerSequenceHelper(conv *internal.Conv, srcSequence ddl.Sequence) error {
	// Sequences are converted before tables: reserve the name so that a table,
	// index or foreign key converted later does not take it.
	if conv.UsedNames == nil {
		conv.UsedNames = make(map[string]bool)
	}
	conv.UsedNames[strings.ToLower(srcSequence.Name)] = true
	switch srcSequence.SequenceKind {
	case constants.AUTO_INCREMENT:
		spSequence := ddl.Sequence{
			Name:             srcSequence.Name,
			Id:               srcSequence.Id,
			SequenceKind:     "BIT REVERSED POSITIVE",
			SkipRangeMin:     srcSequence.SkipRangeMin,
			SkipRangeMax:     srcSequence.SkipRangeMax,
			StartWithCounter: srcSequence.StartWithCounter,
		}
		conv.SpSequences[srcSequence.Id] = spSequence
	default:
		spSequence := ddl.Sequence{
			Name:             srcSequence.Name,
			Id:               srcSequence.Id,
			SequenceKind:     "BIT REVERSED POSITIVE",
			SkipRangeMin:     srcSequence.SkipRangeMin,
			SkipRangeMax:     srcSequence.SkipRangeMax,
			StartWithCounter: srcSequence.StartWithCounter,
		}
		conv.SpSequences[srcSequence.Id] = spSequence
	}
	return nil
}

func quoteIfNeeded(s string) string {
	for _, r := range s {
		if unicode.IsLetter(r) || unicode.IsDigit(r) || unicode.IsPunct(r) {
			continue
		}
		return strconv.Quote(s)
	}
	return s
}

func cvtPrimaryKeys(srcKeys []schema.Key) []ddl.IndexKey {
	var spKeys []ddl.IndexKey
	for _, k := range srcKeys {
		spKeys = append(spKeys, ddl.IndexKey{ColId: k.ColId, Desc: k.Desc, Order: k.Order})
	}
	return spKeys
}

// TruncatePrimaryKeys applies TruncatePrimaryKey to each of the tables.
func TruncatePrimaryKeys(conv *internal.Conv, tableIds []string) {
	for _, tableId := range tableIds {
		TruncatePrimaryKey(conv, tableId)
	}
}

// TruncatePrimaryKey cuts a primary key with more than ddl.MaxKeyColumns
// columns down to its first ddl.MaxKeyColumns columns by key order, so that
// Spanner accepts the table. The shard id column is always kept, since it
// keeps the rows of different shards apart. The removed columns stay on the
// table as non-key columns, and the table gets a PrimaryKeyTruncated warning.
func TruncatePrimaryKey(conv *internal.Conv, tableId string) {
	spTable, ok := conv.SpSchema[tableId]
	if !ok || len(spTable.PrimaryKeys) <= ddl.MaxKeyColumns {
		return
	}
	// A table's primary key columns are ddl.IndexKey values (column id, key
	// order and sort direction), the same type as index key columns. Sort a
	// copy of them by key order.
	pkCols := slices.Clone(spTable.PrimaryKeys)
	sort.SliceStable(pkCols, func(i, j int) bool { return pkCols[i].Order < pkCols[j].Order })

	// The shard id column takes one of the places wherever it is in the key.
	limit := ddl.MaxKeyColumns
	if spTable.ShardIdColumn != "" && IsSpannerPrimaryKey(spTable.ShardIdColumn, spTable) {
		limit--
	}
	var kept []ddl.IndexKey
	var dropped []string
	numKept := 0 // Kept columns other than the shard id column.
	for _, pkCol := range pkCols {
		if pkCol.ColId != spTable.ShardIdColumn {
			if numKept == limit {
				dropped = append(dropped, pkCol.ColId)
				continue
			}
			numKept++
		}
		pkCol.Order = len(kept) + 1
		kept = append(kept, pkCol)
	}
	spTable.PrimaryKeys = kept
	conv.SpSchema[tableId] = spTable

	// A table without a primary key gets one from a unique index in
	// AddPrimaryKeys. Its columns are recorded in conv.UniquePKey and marked
	// with UniqueIndexPrimaryKey issues, and the report names them as the
	// primary key, so the removed columns are taken out of both.
	if uniqueCols, ok := conv.UniquePKey[tableId]; ok {
		var keptUniqueCols []string
		for _, colId := range uniqueCols {
			if !slices.Contains(dropped, colId) {
				keptUniqueCols = append(keptUniqueCols, colId)
			}
		}
		conv.UniquePKey[tableId] = keptUniqueCols
	}
	tableIssues := conv.SchemaIssues[tableId]
	for _, colId := range dropped {
		issues := removeSchemaIssue(tableIssues.ColumnLevelIssues[colId], internal.UniqueIndexPrimaryKey)
		issues = removeSchemaIssue(issues, internal.UniqueIndexPrimaryKeyNullable)
		if len(issues) == 0 {
			delete(tableIssues.ColumnLevelIssues, colId)
		} else {
			tableIssues.ColumnLevelIssues[colId] = issues
		}
	}
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	conv.SchemaIssues[tableId] = tableIssues
	appendTableLevelIssueIfAbsent(conv, tableId, internal.PrimaryKeyTruncated)

	if conv.TruncatedPrimaryKeys == nil {
		conv.TruncatedPrimaryKeys = make(map[string][]string)
	}
	for _, colId := range dropped {
		if !slices.Contains(conv.TruncatedPrimaryKeys[tableId], colId) {
			conv.TruncatedPrimaryKeys[tableId] = append(conv.TruncatedPrimaryKeys[tableId], colId)
		}
	}
	// The removed columns now count towards the non-key column size.
	ComputeNonKeyColumnSize(conv, tableId)
	logger.Log.Warn(fmt.Sprintf("Table %s: the primary key has %d columns, but Spanner allows at most %d, so only its first %d columns are used as the primary key", spTable.Name, len(pkCols), ddl.MaxKeyColumns, ddl.MaxKeyColumns))
}

// ClearPrimaryKeyTruncated removes the PrimaryKeyTruncated warning and the
// recorded removed key columns of the table, e.g. once the user has set its
// primary key.
func ClearPrimaryKeyTruncated(conv *internal.Conv, tableId string) {
	delete(conv.TruncatedPrimaryKeys, tableId)
	removeAllTableLevelIssue(conv, tableId, internal.PrimaryKeyTruncated)
}

// RestorePrimaryKeyTruncated records colIds, removed earlier from the table's
// primary key, ahead of any columns recorded since, with the
// PrimaryKeyTruncated warning.
func RestorePrimaryKeyTruncated(conv *internal.Conv, tableId string, colIds []string) {
	merged := slices.Clone(colIds)
	for _, colId := range conv.TruncatedPrimaryKeys[tableId] {
		if !slices.Contains(merged, colId) {
			merged = append(merged, colId)
		}
	}
	if conv.TruncatedPrimaryKeys == nil {
		conv.TruncatedPrimaryKeys = make(map[string][]string)
	}
	conv.TruncatedPrimaryKeys[tableId] = merged
	appendTableLevelIssueIfAbsent(conv, tableId, internal.PrimaryKeyTruncated)
}

// ClearTruncatedIndex removes the record of the index named indexName as cut
// or skipped for its key column count, e.g. before it's restored, and the
// IndexKeyTruncated warning if no such index remains on the table.
func ClearTruncatedIndex(conv *internal.Conv, tableId, indexName string) {
	var remaining []internal.TruncatedIndex
	for _, truncated := range conv.TruncatedIndexes[tableId] {
		if truncated.Name != indexName {
			remaining = append(remaining, truncated)
		}
	}
	if len(remaining) > 0 {
		conv.TruncatedIndexes[tableId] = remaining
		return
	}
	delete(conv.TruncatedIndexes, tableId)
	removeAllTableLevelIssue(conv, tableId, internal.IndexKeyTruncated)
}

// isKeptPrimaryKey reports whether colId is one of the first
// ddl.MaxKeyColumns primary key columns of srcTable by key order, i.e. a
// column that stays in the primary key after TruncatePrimaryKey. The other
// primary key columns are mapped as regular columns.
func isKeptPrimaryKey(colId string, srcTable schema.Table) bool {
	keys := slices.Clone(srcTable.PrimaryKeys)
	sort.SliceStable(keys, func(i, j int) bool { return keys[i].Order < keys[j].Order })
	for i, key := range keys {
		if key.ColId == colId {
			return i < ddl.MaxKeyColumns
		}
	}
	return false
}

// IndexKeyColumnCount returns the number of key columns Spanner counts for
// index on table: the index key columns plus the table's primary key columns
// that are not already in the index key.
func IndexKeyColumnCount(table ddl.CreateTable, index ddl.CreateIndex) int {
	var colIds []string
	for _, key := range index.Keys {
		colIds = append(colIds, key.ColId)
	}
	return keyColumnCount(colIds, table.PrimaryKeys)
}

// keyColumnCount returns the number of distinct columns in colIds and pk.
func keyColumnCount(colIds []string, pk []ddl.IndexKey) int {
	keyCols := make(map[string]bool)
	for _, colId := range colIds {
		keyCols[colId] = true
	}
	for _, key := range pk {
		keyCols[key.ColId] = true
	}
	return len(keyCols)
}

// ForeignKeyKeyColumnCount returns the largest number of key columns of the
// indexes Spanner creates to back fk on table: one on the foreign key columns
// of table and one on the referenced columns, each counting the primary key
// columns of its table. If the columns are already a primary key, the count
// is that primary key's.
func ForeignKeyKeyColumnCount(conv *internal.Conv, table ddl.CreateTable, fk ddl.Foreignkey) int {
	numKeys := keyColumnCount(fk.ColIds, table.PrimaryKeys)
	if parent, ok := conv.SpSchema[fk.ReferTableId]; ok {
		numKeys = max(numKeys, keyColumnCount(fk.ReferColumnIds, parent.PrimaryKeys))
	}
	return numKeys
}

// SkipForeignKeysOverKeyLimit removes the foreign keys whose backing indexes
// would have more than ddl.MaxKeyColumns key columns (see
// ForeignKeyKeyColumnCount) from the tables, and records each of them with a
// ForeignKeyKeyLimitExceeded warning. It must run once the primary keys are
// final.
func SkipForeignKeysOverKeyLimit(conv *internal.Conv, tableIds []string) {
	for _, tableId := range tableIds {
		spTable, ok := conv.SpSchema[tableId]
		if !ok {
			continue
		}
		var kept, dropped []ddl.Foreignkey
		for _, fk := range spTable.ForeignKeys {
			numKeys := ForeignKeyKeyColumnCount(conv, spTable, fk)
			if numKeys <= ddl.MaxKeyColumns {
				kept = append(kept, fk)
				continue
			}
			dropped = append(dropped, fk)
			if conv.SkippedWideForeignKeys == nil {
				conv.SkippedWideForeignKeys = make(map[string][]internal.SkippedWideKey)
			}
			recordSkippedOverKeyLimit(conv, conv.SkippedWideForeignKeys, tableId, fk.Name, numKeys, internal.ForeignKeyKeyLimitExceeded)
			logger.Log.Warn(fmt.Sprintf("Table %s: skipping foreign key %s, the index Spanner creates for it would have %d key columns counting the primary key columns, but Spanner allows at most %d", spTable.Name, fk.Name, numKeys, ddl.MaxKeyColumns))
		}
		if len(dropped) > 0 {
			spTable.ForeignKeys = kept
			conv.SpSchema[tableId] = spTable
			// Remove the warnings recorded for the actions and deferrability
			// of the dropped foreign keys.
			cleanupDroppedRestoreFKIssues(conv, tableId, dropped, kept)
			if ti, ok := conv.SchemaIssues[tableId]; ok && len(ti.TableLevelIssues) == 0 {
				ti.TableLevelIssues = nil
				conv.SchemaIssues[tableId] = ti
			}
		}
	}
}

// CutIndexKey returns the longest start of index's key (by key order) whose
// key column count, counting the primary key columns of table (see
// IndexKeyColumnCount), is at most ddl.MaxKeyColumns, renumbered from 1, and
// the ids of the index key columns after it. The kept key is empty if not even
// the first index key column fits.
func CutIndexKey(table ddl.CreateTable, index ddl.CreateIndex) ([]ddl.IndexKey, []string) {
	idxCols := slices.Clone(index.Keys)
	sort.SliceStable(idxCols, func(i, j int) bool { return idxCols[i].Order < idxCols[j].Order })
	keyCols := make(map[string]bool)
	for _, pkCol := range table.PrimaryKeys {
		keyCols[pkCol.ColId] = true
	}
	var kept []ddl.IndexKey
	var removed []string
	for _, idxCol := range idxCols {
		if len(removed) == 0 && (keyCols[idxCol.ColId] || len(keyCols) < ddl.MaxKeyColumns) {
			keyCols[idxCol.ColId] = true
			idxCol.Order = len(kept) + 1
			kept = append(kept, idxCol)
			continue
		}
		removed = append(removed, idxCol.ColId)
	}
	return kept, removed
}

// TruncateIndexesOverKeyLimit cuts the key of each index whose key has more
// than ddl.MaxKeyColumns columns (see IndexKeyColumnCount) to fit, by
// removing index key columns from its end (see CutIndexKey), and records it
// with an IndexKeyTruncated warning. An index of which not even one key
// column fits is left out, and its name freed. It must run once the primary
// keys are final.
func TruncateIndexesOverKeyLimit(conv *internal.Conv, tableIds []string) {
	for _, tableId := range tableIds {
		spTable, ok := conv.SpSchema[tableId]
		if !ok {
			continue
		}
		var indexes []ddl.CreateIndex
		changed := false
		for _, index := range spTable.Indexes {
			numKeys := IndexKeyColumnCount(spTable, index)
			if numKeys <= ddl.MaxKeyColumns {
				indexes = append(indexes, index)
				continue
			}
			changed = true
			kept, removed := CutIndexKey(spTable, index)
			truncated := internal.TruncatedIndex{Name: index.Name, Unique: index.Unique, KeyColumns: numKeys}
			if len(kept) == 0 {
				truncated.Skipped = true
				delete(conv.UsedNames, strings.ToLower(index.Name))
				logger.Log.Warn(fmt.Sprintf("Table %s: skipping index %s, its key has %d columns counting the primary key columns, but Spanner allows at most %d", spTable.Name, index.Name, numKeys, ddl.MaxKeyColumns))
			} else {
				truncated.RemovedColIds = removed
				index.Keys = kept
				indexes = append(indexes, index)
				logger.Log.Warn(fmt.Sprintf("Table %s: index %s has %d key columns counting the primary key columns, but Spanner allows at most %d, so %d columns were removed from the end of its key", spTable.Name, index.Name, numKeys, ddl.MaxKeyColumns, len(removed)))
			}
			if conv.TruncatedIndexes == nil {
				conv.TruncatedIndexes = make(map[string][]internal.TruncatedIndex)
			}
			// Replace an earlier record of the same index.
			var records []internal.TruncatedIndex
			for _, record := range conv.TruncatedIndexes[tableId] {
				if record.Name != index.Name {
					records = append(records, record)
				}
			}
			conv.TruncatedIndexes[tableId] = append(records, truncated)
			appendTableLevelIssueIfAbsent(conv, tableId, internal.IndexKeyTruncated)
		}
		if changed {
			spTable.Indexes = indexes
			conv.SpSchema[tableId] = spTable
		}
	}
}

// recordSkippedOverKeyLimit records the foreign key named name, whose backing
// index key has numKeys columns, as skipped on the table in skipped (once),
// adds issue to the table, and frees the name in conv.UsedNames.
func recordSkippedOverKeyLimit(conv *internal.Conv, skipped map[string][]internal.SkippedWideKey, tableId, name string, numKeys int, issue internal.SchemaIssue) {
	entry := internal.SkippedWideKey{Name: name, KeyColumns: numKeys}
	if !slices.Contains(skipped[tableId], entry) {
		skipped[tableId] = append(skipped[tableId], entry)
	}
	appendTableLevelIssueIfAbsent(conv, tableId, issue)
	delete(conv.UsedNames, strings.ToLower(name))
}

func appendTableLevelIssue(conv *internal.Conv, tableId string, issue internal.SchemaIssue) {
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	tableIssues := conv.SchemaIssues[tableId]
	conv.SchemaIssues[tableId] = internal.TableIssues{
		TableLevelIssues:  append(tableIssues.TableLevelIssues, issue),
		ColumnLevelIssues: tableIssues.ColumnLevelIssues,
	}
}

func cvtForeignKeys(conv *internal.Conv, spTableName string, srcTableId string, srcKeys []schema.ForeignKey, isRestore bool) []ddl.Foreignkey {
	var spKeys []ddl.Foreignkey
	for _, key := range srcKeys {
		spKey, err := CvtForeignKeysHelper(conv, spTableName, srcTableId, key, isRestore)
		if err != nil {
			continue
		}
		spKeys = append(spKeys, spKey)
	}
	return spKeys
}

// cvtCheckConstraint converts check constraints from source to Spanner.
func cvtCheckConstraint(conv *internal.Conv, srcKeys []schema.CheckConstraint) []ddl.CheckConstraint {
	var spcc []ddl.CheckConstraint

	for _, cc := range srcKeys {
		spcc = append(spcc, ddl.CheckConstraint{
			Id:     cc.Id,
			Name:   internal.ToSpannerCheckConstraintName(conv, cc.Name),
			Expr:   cc.Expr,
			ExprId: cc.ExprId,
		})
	}
	return spcc
}

func CvtForeignKeysHelper(conv *internal.Conv, spTableName string, srcTableId string, srcKey schema.ForeignKey, isRestore bool) (ddl.Foreignkey, error) {
	if len(srcKey.ColIds) != len(srcKey.ReferColumnIds) {
		conv.Unexpected(fmt.Sprintf("ConvertForeignKeys: ColIds and referColumns don't have the same lengths: len(columns)=%d, len(referColumns)=%d for source tableId: %s, referenced table: %s", len(srcKey.ColIds), len(srcKey.ReferColumnIds), srcTableId, srcKey.ReferTableId))
		return ddl.Foreignkey{}, fmt.Errorf("ConvertForeignKeys: columns and referColumns don't have the same lengths")
	}

	// check whether spanner refer table exist or not.
	_, isPresent := conv.SpSchema[srcKey.ReferTableId]
	if !isPresent && isRestore {
		return ddl.Foreignkey{}, nil
	}

	// check whether source refer table exist or not.
	_, isPresent = conv.SrcSchema[srcKey.ReferTableId]
	if !isPresent {
		conv.Unexpected(fmt.Sprintf("Can't map foreign key for source tableId: %s, referenced tableId: %s", srcTableId, srcKey.ReferTableId))
		return ddl.Foreignkey{}, fmt.Errorf("reference table not found")
	}
	var spColIds, spReferColIds []string
	for i, colId := range srcKey.ColIds {
		spColIds = append(spColIds, colId)
		spReferColIds = append(spReferColIds, srcKey.ReferColumnIds[i])
	}
	spKeyName := internal.ToSpannerForeignKey(conv, srcKey.Name)
	spDeleteRule := internal.ToSpannerOnDelete(conv, srcTableId, srcKey.OnDelete)
	spUpdateRule := internal.ToSpannerOnUpdate(conv, srcTableId, srcKey.OnUpdate)
	if srcKey.IsDeferrable {
		appendTableLevelIssue(conv, srcTableId, internal.ForeignKeyDeferrableNotSupported)
	}

	spKey := ddl.Foreignkey{
		Name:           spKeyName,
		ColIds:         spColIds,
		ReferTableId:   srcKey.ReferTableId,
		ReferColumnIds: spReferColIds,
		Id:             srcKey.Id,
		OnDelete:       spDeleteRule,
		OnUpdate:       spUpdateRule,
	}
	return spKey, nil
}

func cvtIndexes(conv *internal.Conv, tableId string, srcIndexes []schema.Index, spColIds []string, spColDef map[string]ddl.ColumnDef) []ddl.CreateIndex {
	var spIndexes []ddl.CreateIndex
	for _, srcIndex := range srcIndexes {
		spIndex := CvtIndexHelper(conv, tableId, srcIndex, spColIds, spColDef)
		if !reflect.DeepEqual(spIndex, ddl.CreateIndex{}) {
			spIndexes = append(spIndexes, spIndex)
		}
	}
	return spIndexes
}

func SrcTableToSpannerDDL(conv *internal.Conv, toddl ToDdl, srcTable schema.Table, ddlVerifier expressions_api.DDLVerifier) error {
	ok, err := convertTableColumnsAndPKs(conv, toddl, srcTable, true)
	if err != nil {
		return err
	}
	if !ok {
		return nil
	}

	depTableIds := collectDependentTableIds(conv, srcTable.Id)
	restoreFKSources := buildRestoreFKSpecs(conv, srcTable, depTableIds)
	unregisteredChecks := map[string]bool{srcTable.Id: true}
	alignedTables, alignedFromNumeric := alignForeignKeyColumnTypes(conv, depTableIds, restoreFKSources, true, unregisteredChecks)

	assignTableName(conv, srcTable)
	finalizeTableAutoGenAndIndexes(conv, toddl, srcTable)
	convertTableForeignKeys(conv, srcTable, true, true)
	finalizeTableCheckConstraints(conv, srcTable.Id)

	for _, tid := range depTableIds {
		if tid == srcTable.Id {
			continue
		}
		if alignedTables[tid] {
			ComputeNonKeyColumnSize(conv, tid)
		}
		if conv.SpDialect == constants.DIALECT_POSTGRESQL && len(conv.SkippedNumericIndexes[tid]) > 0 {
			restoreUnblockedPGNumericIndexes(conv, tid, alignedFromNumeric)
		}
		restoreForeignKeysForReferenceTable(conv, tid, srcTable.Id)
	}

	internal.ResolveRefs(conv)
	return nil
}

// collectDependentTableIds returns rootTableId plus any Spanner tables that
// transitively reference it via active Spanner foreign keys or source foreign
// keys targeting rootTableId, in deterministic sorted order. Scoping
// single-table restore reconciliation to this set avoids mutating unrelated
// tables that the user may have manually edited in the web UI.
func collectDependentTableIds(conv *internal.Conv, rootTableId string) []string {
	included := map[string]bool{rootTableId: true}
	changed := true
	for changed {
		changed = false
		for tid, sp := range conv.SpSchema {
			if included[tid] {
				continue
			}
			for _, fk := range sp.ForeignKeys {
				if included[fk.ReferTableId] {
					included[tid] = true
					changed = true
					break
				}
			}
			if included[tid] {
				continue
			}
			if srcTable, ok := conv.SrcSchema[tid]; ok {
				for _, fk := range srcTable.ForeignKeys {
					if fk.ReferTableId == rootTableId {
						included[tid] = true
						changed = true
						break
					}
				}
			}
		}
	}
	allSorted := GetSortedTableIdsBySrcName(conv.SrcSchema)
	var out []string
	for _, tid := range allSorted {
		if included[tid] {
			out = append(out, tid)
		}
	}
	return out
}

// IsUniqueIndexKey reports whether colId is a key column of any UNIQUE index
// on a source table.
func IsUniqueIndexKey(colId string, table schema.Table) bool {
	for _, idx := range table.Indexes {
		if !idx.Unique {
			continue
		}
		for _, k := range idx.Keys {
			if k.ColId == colId {
				return true
			}
		}
	}
	return false
}

// IsSpannerUniqueIndexKey reports whether colId is a key column of any UNIQUE
// index on a Spanner table.
func IsSpannerUniqueIndexKey(colId string, table ddl.CreateTable) bool {
	for _, idx := range table.Indexes {
		if !idx.Unique {
			continue
		}
		for _, k := range idx.Keys {
			if k.ColId == colId {
				return true
			}
		}
	}
	return false
}

// IsSpannerPrimaryKey reports whether colId is part of a Spanner table's primary key.
func IsSpannerPrimaryKey(colId string, table ddl.CreateTable) bool {
	for _, pk := range table.PrimaryKeys {
		if pk.ColId == colId {
			return true
		}
	}
	return false
}

// ApplyPGUniqueNumericType converts a scalar NUMERIC column participating in a
// Spanner PostgreSQL UNIQUE index to VARCHAR (STRING(MAX)) with
// NumericPKNotSupported, matching primary key handling.
func ApplyPGUniqueNumericType(conv *internal.Conv, ty ddl.Type, issues []internal.SchemaIssue, isUniqueKey bool) (ddl.Type, []internal.SchemaIssue) {
	if conv.SpDialect == constants.DIALECT_POSTGRESQL && ty.Name == ddl.Numeric && !ty.IsArray && isUniqueKey {
		ty = ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: false}
		if findSchemaIssue(issues, internal.NumericPKNotSupported) == -1 {
			issues = append(issues, internal.NumericPKNotSupported)
		}
	}
	return ty, issues
}

func pgNumericIndexColumns(srcIndex schema.Index, spColIds []string, spColDef map[string]ddl.ColumnDef) ([]string, []string) {
	spColSet := make(map[string]bool, len(spColIds))
	for _, id := range spColIds {
		spColSet[id] = true
	}
	var colIds, colNames []string
	for _, k := range srcIndex.Keys {
		if !spColSet[k.ColId] {
			continue
		}
		if col, ok := spColDef[k.ColId]; ok && col.T.Name == ddl.Numeric {
			colIds = append(colIds, k.ColId)
			colNames = append(colNames, col.Name)
		}
	}
	return colIds, colNames
}

// fkTypesCompatible reports whether child and parent Spanner column types are
// valid for a Cloud Spanner foreign key. Spanner forbids ARRAY columns in FKs,
// forbids NUMERIC columns in PostgreSQL dialect FKs, and validates base type
// without requiring equal declared max lengths (e.g. STRING(10) -> STRING(50)
// and PG RAW(16) -> RAW(32) BYTEA are valid).
func fkTypesCompatible(child, parent ddl.Type, isPg bool) bool {
	if child.IsArray || parent.IsArray {
		return false
	}
	if child.Name != parent.Name {
		return false
	}
	if isPg && child.Name == ddl.Numeric {
		return false
	}
	return true
}

func incompatibleFKReasons(conv *internal.Conv, tableId string, srcFk schema.ForeignKey) []string {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return nil
	}
	parentSp, ok := conv.SpSchema[srcFk.ReferTableId]
	if !ok || len(srcFk.ColIds) != len(srcFk.ReferColumnIds) {
		return nil
	}
	isPg := conv.SpDialect == constants.DIALECT_POSTGRESQL
	parentName := parentSp.Name
	if parentName == "" {
		parentName = conv.SrcSchema[srcFk.ReferTableId].Name
	}
	printType := func(t ddl.Type) string {
		if isPg {
			return t.PGPrintColumnDefType(false)
		}
		return t.PrintColumnDefType(false)
	}
	var reasons []string
	for i, colId := range srcFk.ColIds {
		refColId := srcFk.ReferColumnIds[i]
		childCol, ok1 := sp.ColDefs[colId]
		parentCol, ok2 := parentSp.ColDefs[refColId]
		if !ok1 || !ok2 {
			continue
		}
		if fkTypesCompatible(childCol.T, parentCol.T, isPg) {
			continue
		}
		if childCol.T.Name != parentCol.T.Name || childCol.T.IsArray != parentCol.T.IsArray {
			reasons = append(reasons, fmt.Sprintf("column '%s' (%s) does not match referenced column '%s.%s' (%s)",
				childCol.Name, printType(childCol.T), parentName, parentCol.Name, printType(parentCol.T)))
		} else if childCol.T.IsArray {
			reasons = append(reasons, fmt.Sprintf("Spanner does not support foreign keys on ARRAY column '%s' (%s) referencing '%s.%s'",
				childCol.Name, printType(childCol.T), parentName, parentCol.Name))
		} else if isPg && childCol.T.Name == ddl.Numeric {
			reasons = append(reasons, fmt.Sprintf("Spanner PostgreSQL does not support foreign keys on NUMERIC column '%s' referencing '%s.%s'",
				childCol.Name, parentName, parentCol.Name))
		}
	}
	return reasons
}

type tableColKey struct {
	tableId string
	colId   string
}

type fkSpec struct {
	id             string
	colIds         []string
	referTableId   string
	referColumnIds []string
}

func buildSourceFKSpecs(conv *internal.Conv, tableIds []string) map[string][]fkSpec {
	out := make(map[string][]fkSpec, len(tableIds))
	for _, tid := range tableIds {
		srcTable := conv.SrcSchema[tid]
		for _, fk := range srcTable.ForeignKeys {
			if len(fk.ColIds) == 0 || len(fk.ColIds) != len(fk.ReferColumnIds) {
				continue
			}
			out[tid] = append(out[tid], fkSpec{
				id:             fk.Id,
				colIds:         fk.ColIds,
				referTableId:   fk.ReferTableId,
				referColumnIds: fk.ReferColumnIds,
			})
		}
	}
	return out
}

func buildRestoreFKSpecs(conv *internal.Conv, restoredTable schema.Table, depTableIds []string) map[string][]fkSpec {
	out := make(map[string][]fkSpec, len(depTableIds))
	for _, tid := range depTableIds {
		sp, ok := conv.SpSchema[tid]
		if !ok {
			continue
		}
		if tid == restoredTable.Id {
			for _, fk := range restoredTable.ForeignKeys {
				if _, ok := conv.SpSchema[fk.ReferTableId]; !ok || len(fk.ColIds) == 0 || len(fk.ColIds) != len(fk.ReferColumnIds) {
					continue
				}
				out[tid] = append(out[tid], fkSpec{
					id:             fk.Id,
					colIds:         fk.ColIds,
					referTableId:   fk.ReferTableId,
					referColumnIds: fk.ReferColumnIds,
				})
			}
			continue
		}
		seenIds := make(map[string]bool, len(sp.ForeignKeys))
		for _, fk := range sp.ForeignKeys {
			if fk.Id != "" {
				seenIds[fk.Id] = true
			}
			if len(fk.ColIds) == 0 || len(fk.ColIds) != len(fk.ReferColumnIds) {
				continue
			}
			out[tid] = append(out[tid], fkSpec{
				id:             fk.Id,
				colIds:         fk.ColIds,
				referTableId:   fk.ReferTableId,
				referColumnIds: fk.ReferColumnIds,
			})
		}
		if srcTable, ok := conv.SrcSchema[tid]; ok {
			for _, fk := range srcTable.ForeignKeys {
				if fk.ReferTableId != restoredTable.Id || (fk.Id != "" && seenIds[fk.Id]) {
					continue
				}
				if len(fk.ColIds) == 0 || len(fk.ColIds) != len(fk.ReferColumnIds) || !fkColumnsExist(sp, conv.SpSchema[fk.ReferTableId], fk.ColIds, fk.ReferColumnIds) {
					continue
				}
				out[tid] = append(out[tid], fkSpec{
					id:             fk.Id,
					colIds:         fk.ColIds,
					referTableId:   fk.ReferTableId,
					referColumnIds: fk.ReferColumnIds,
				})
			}
		}
	}
	return out
}

func fkColumnsExist(sp, parentSp ddl.CreateTable, colIds, referColIds []string) bool {
	if len(colIds) == 0 || len(colIds) != len(referColIds) {
		return false
	}
	for i, colId := range colIds {
		if _, ok := sp.ColDefs[colId]; !ok {
			return false
		}
		if _, ok := parentSp.ColDefs[referColIds[i]]; !ok {
			return false
		}
	}
	return true
}

func isFKSatisfied(conv *internal.Conv, tableId string, fk fkSpec, isPg bool) bool {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return false
	}
	parentSp, ok := conv.SpSchema[fk.referTableId]
	if !ok || len(fk.colIds) == 0 || len(fk.colIds) != len(fk.referColumnIds) {
		return false
	}
	for i, colId := range fk.colIds {
		childCol, ok1 := sp.ColDefs[colId]
		parentCol, ok2 := parentSp.ColDefs[fk.referColumnIds[i]]
		if !ok1 || !ok2 || !fkTypesCompatible(childCol.T, parentCol.T, isPg) {
			return false
		}
	}
	return true
}

func isChildOfOtherSatisfiedFK(conv *internal.Conv, tableId, colId string, excludeIdx int, fks []fkSpec, isPg bool) bool {
	for idx, other := range fks {
		if idx == excludeIdx || !isFKSatisfied(conv, tableId, other, isPg) {
			continue
		}
		for _, cid := range other.colIds {
			if cid == colId {
				return true
			}
		}
	}
	return false
}

// alignForeignKeyColumnTypes propagates compatible numeric (and PG NUMERIC->VARCHAR)
// types from parent FK columns to referencing child columns in a two-phase
// fixed-point loop with cycle protection:
//   - Phase 0 prefers widening (GoogleSQL INT64->NUMERIC, PG ->STRING(MAX)) so
//     cycles converge monotonically.
//   - Phase 1 allows narrowing (NUMERIC/VARCHAR -> INT64) without overwriting
//     columns belonging to an already-satisfied FK.
//   - A final rollback pass reverts any mutated columns that are not needed by
//     any surviving FK, so dropped FKs never leave half-mutated columns behind.
func alignForeignKeyColumnTypes(conv *internal.Conv, tableIds []string, fkSources map[string][]fkSpec, dropUnverifiedChecks bool, unregisteredChecks map[string]bool) (map[string]bool, map[tableColKey]bool) {
	isPg := conv.SpDialect == constants.DIALECT_POSTGRESQL
	origTypes := make(map[tableColKey]ddl.Type)
	convertedFromNumeric := make(map[tableColKey]bool)

	for _, tid := range tableIds {
		sp, ok := conv.SpSchema[tid]
		if !ok {
			continue
		}
		for cid, col := range sp.ColDefs {
			k := tableColKey{tid, cid}
			origTypes[k] = col.T
			if isPGNumericDerivedVarchar(conv, tid, cid, make(map[tableColKey]bool)) {
				convertedFromNumeric[k] = true
			}
		}
	}

	isConvertedFromNumeric := func(tableId, colId string) bool {
		k := tableColKey{tableId, colId}
		if v, exists := convertedFromNumeric[k]; exists {
			return v
		}
		return isPGNumericDerivedVarchar(conv, tableId, colId, make(map[tableColKey]bool))
	}

	maxIters := len(origTypes) + 1
	for _, wideningOnly := range []bool{true, false} {
		visitedTypes := make(map[tableColKey]map[ddl.Type]bool)
		recordType := func(k tableColKey, t ddl.Type) {
			if visitedTypes[k] == nil {
				visitedTypes[k] = make(map[ddl.Type]bool)
			}
			visitedTypes[k][t] = true
		}
		for _, tid := range tableIds {
			sp, ok := conv.SpSchema[tid]
			if !ok {
				continue
			}
			for cid, col := range sp.ColDefs {
				recordType(tableColKey{tid, cid}, col.T)
			}
		}

		for iter := 0; iter < maxIters; iter++ {
			changed := false
			for _, tid := range tableIds {
				sp, ok := conv.SpSchema[tid]
				if !ok {
					continue
				}
				fks := fkSources[tid]
				for fkIdx, fk := range fks {
					parentSp, ok := conv.SpSchema[fk.referTableId]
					if !ok || len(fk.colIds) == 0 || len(fk.colIds) != len(fk.referColumnIds) {
						continue
					}
					// Snapshot validated target types before mutating so self-referencing
					// composite FKs (where sp.ColDefs and parentSp.ColDefs alias the same
					// map) never corrupt later columns in the same FK.
					targetTypes := make([]ddl.Type, len(fk.colIds))
					targetFromNumeric := make([]bool, len(fk.colIds))
					needsAlign := make([]bool, len(fk.colIds))
					plannedByCol := make(map[string]ddl.Type)
					anyMismatch := false
					allAlignable := true
					for i, colId := range fk.colIds {
						refColId := fk.referColumnIds[i]
						childCol, ok1 := sp.ColDefs[colId]
						parentCol, ok2 := parentSp.ColDefs[refColId]
						if !ok1 || !ok2 {
							allAlignable = false
							break
						}
						if fkTypesCompatible(childCol.T, parentCol.T, isPg) {
							if prev, seen := plannedByCol[colId]; seen && !fkTypesCompatible(prev, parentCol.T, isPg) {
								allAlignable = false
								break
							}
							plannedByCol[colId] = childCol.T
							continue
						}
						anyMismatch = true
						k := tableColKey{tid, colId}
						if !wideningOnly && isChildOfOtherSatisfiedFK(conv, tid, colId, fkIdx, fks, isPg) {
							allAlignable = false
							break
						}
						if visitedTypes[k][parentCol.T] || !canAlignFKColumn(conv, tid, colId, childCol, fk.referTableId, refColId, parentCol, wideningOnly, isConvertedFromNumeric) {
							allAlignable = false
							break
						}
						if prev, seen := plannedByCol[colId]; seen && !fkTypesCompatible(prev, parentCol.T, isPg) {
							allAlignable = false
							break
						}
						plannedByCol[colId] = parentCol.T
						needsAlign[i] = true
						targetTypes[i] = parentCol.T
						if isPg {
							targetFromNumeric[i] = parentCol.T.Name == ddl.String && parentCol.T.Len == ddl.MaxLength &&
								isConvertedFromNumeric(fk.referTableId, refColId)
						}
					}
					if !anyMismatch || !allAlignable {
						continue
					}
					for i, colId := range fk.colIds {
						if !needsAlign[i] {
							continue
						}
						childCol := sp.ColDefs[colId]
						childCol.T = targetTypes[i]
						sp.ColDefs[colId] = childCol
						k := tableColKey{tid, colId}
						recordType(k, targetTypes[i])
						if isPg {
							convertedFromNumeric[k] = targetFromNumeric[i]
						}
						changed = true
					}
					conv.SpSchema[tid] = sp
				}
			}
			if !changed {
				break
			}
		}
	}

	// Roll back any column mutations that are not required by any surviving FK
	// (e.g., if a composite FK did not converge and will be skipped).
	rollbackUnusedFKMutations(conv, tableIds, fkSources, origTypes, isPg)

	alignedTables := make(map[string]bool)
	alignedFromNumeric := make(map[tableColKey]bool)
	for _, tid := range tableIds {
		sp, ok := conv.SpSchema[tid]
		if !ok {
			continue
		}
		for _, cid := range sp.ColIds {
			col, exists := sp.ColDefs[cid]
			if !exists {
				continue
			}
			k := tableColKey{tid, cid}
			origT, hadOrig := origTypes[k]
			if !hadOrig || col.T == origT {
				continue
			}
			updateAlignedFKColumnIssues(conv, tid, cid, origT, col.T)
			if isNumericType(origT) != isNumericType(col.T) {
				// Always clear already-populated DefaultValue when changing between
				// numeric and STRING, but only drop unverified CHECK constraints when
				// transitioning from numeric to non-numeric (narrowing a PG NUMERIC PK
				// from STRING(MAX) -> INT64 restores numeric compatibility for source CHECKs).
				handleCrossCategoryAlignmentSideEffects(conv, tid, cid, dropUnverifiedChecks && isNumericType(origT) && !isNumericType(col.T), !unregisteredChecks[tid])
			}
			alignedTables[tid] = true
			if origT.Name == ddl.Numeric && col.T.Name != ddl.Numeric {
				alignedFromNumeric[k] = true
			}
		}
	}
	return alignedTables, alignedFromNumeric
}

func rollbackUnusedFKMutations(conv *internal.Conv, tableIds []string, fkSources map[string][]fkSpec, origTypes map[tableColKey]ddl.Type, isPg bool) {
	type survivingFK struct {
		tableId string
		fk      fkSpec
	}
	var surviving []survivingFK
	for _, tid := range tableIds {
		for _, fk := range fkSources[tid] {
			if isFKSatisfied(conv, tid, fk, isPg) {
				surviving = append(surviving, survivingFK{tableId: tid, fk: fk})
			}
		}
	}

	for {
		reverted := false
		for _, tid := range tableIds {
			sp, ok := conv.SpSchema[tid]
			if !ok {
				continue
			}
			for _, cid := range sp.ColIds {
				col, exists := sp.ColDefs[cid]
				if !exists {
					continue
				}
				k := tableColKey{tid, cid}
				origT, hadOrig := origTypes[k]
				if !hadOrig || col.T == origT {
					continue
				}
				// Temporarily revert and verify no surviving FK is broken.
				curT := col.T
				col.T = origT
				sp.ColDefs[cid] = col
				conv.SpSchema[tid] = sp

				breaksSurviving := false
				for _, sfk := range surviving {
					if !isFKSatisfied(conv, sfk.tableId, sfk.fk, isPg) {
						breaksSurviving = true
						break
					}
				}
				if breaksSurviving {
					col.T = curT
					sp.ColDefs[cid] = col
					conv.SpSchema[tid] = sp
				} else {
					reverted = true
				}
			}
		}
		if !reverted {
			break
		}
	}
}

func isNumericType(t ddl.Type) bool {
	return t.Name == ddl.Int64 || t.Name == ddl.Numeric
}

// handleCrossCategoryAlignmentSideEffects clears stale DefaultValue expressions
// (and, when check-constraint verification will not run afterwards, drops check
// constraints referencing the column) when FK alignment changes a column between
// numeric (INT64/NUMERIC) and STRING.
func handleCrossCategoryAlignmentSideEffects(conv *internal.Conv, tableId, colId string, dropUnverifiedChecks, checksInUsedNames bool) {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return
	}
	if col, exists := sp.ColDefs[colId]; exists && col.DefaultValue.IsPresent {
		col.DefaultValue = ddl.DefaultValue{}
		sp.ColDefs[colId] = col
		conv.SpSchema[tableId] = sp
		if conv.SchemaIssues != nil {
			ti := conv.SchemaIssues[tableId]
			if ti.ColumnLevelIssues == nil {
				ti.ColumnLevelIssues = make(map[string][]internal.SchemaIssue)
			}
			if findSchemaIssue(ti.ColumnLevelIssues[colId], internal.DefaultValue) == -1 {
				ti.ColumnLevelIssues[colId] = append(ti.ColumnLevelIssues[colId], internal.DefaultValue)
			}
			conv.SchemaIssues[tableId] = ti
		}
	}
	if dropUnverifiedChecks {
		dropCheckConstraintsForTypeChangedColumn(conv, tableId, colId, checksInUsedNames)
	}
}

var (
	gsqlCheckStringLiteralRe = regexp.MustCompile(`'(?:\\.|[^'\\])*'|"(?:\\.|[^"\\])*"`)
	pgCheckStringLiteralRe   = regexp.MustCompile(`[Ee]'(?:\\.|''|[^'\\])*'|'(?:''|[^'])*'`)
)

func dropCheckConstraintsForTypeChangedColumn(conv *internal.Conv, tableId, colId string, checksInUsedNames bool) {
	sp, ok := conv.SpSchema[tableId]
	if !ok || len(sp.CheckConstraints) == 0 {
		return
	}
	var names []string
	if col, exists := sp.ColDefs[colId]; exists && col.Name != "" {
		names = append(names, col.Name)
	}
	if srcCol, exists := conv.SrcSchema[tableId].ColDefs[colId]; exists && srcCol.Name != "" {
		if len(names) == 0 || srcCol.Name != names[0] {
			ownedByOther := false
			for otherId, otherCol := range sp.ColDefs {
				if otherId != colId && strings.EqualFold(otherCol.Name, srcCol.Name) {
					ownedByOther = true
					break
				}
			}
			if !ownedByOther {
				names = append(names, srcCol.Name)
			}
		}
	}
	if len(names) == 0 {
		return
	}
	sort.Slice(names, func(i, j int) bool { return len(names[i]) > len(names[j]) })
	quoted := make([]string, len(names))
	for i, n := range names {
		quoted[i] = regexp.QuoteMeta(n)
	}
	nameRe := regexp.MustCompile(`(?i)(?:` + strings.Join(quoted, "|") + `)`)
	literalRe := gsqlCheckStringLiteralRe
	if conv.SpDialect == constants.DIALECT_POSTGRESQL {
		literalRe = pgCheckStringLiteralRe
	}

	var kept []ddl.CheckConstraint
	var dropped []internal.InvalidCheckExp
	for _, cc := range sp.CheckConstraints {
		if checkExprContainsColumnName(cc.Expr, nameRe, literalRe) {
			if checksInUsedNames && cc.Name != "" {
				delete(conv.UsedNames, strings.ToLower(cc.Name))
			}
			dropped = append(dropped, internal.InvalidCheckExp{IssueType: internal.TypeMismatch, Expression: cc.Expr})
			continue
		}
		kept = append(kept, cc)
	}
	if len(dropped) == 0 {
		return
	}
	sp.CheckConstraints = kept
	conv.SpSchema[tableId] = sp
	if conv.InvalidCheckExp == nil {
		conv.InvalidCheckExp = make(map[string][]internal.InvalidCheckExp)
	}
	conv.InvalidCheckExp[tableId] = append(conv.InvalidCheckExp[tableId], dropped...)
	appendTableLevelIssueIfAbsent(conv, tableId, internal.TypeMismatch)
}

func checkExprContainsColumnName(expr string, nameRe, literalRe *regexp.Regexp) bool {
	segmentHasMatch := func(seg string) bool {
		for _, loc := range nameRe.FindAllStringIndex(seg, -1) {
			if (loc[0] > 0 && isCheckIdentByte(seg[loc[0]-1])) || (loc[1] < len(seg) && isCheckIdentByte(seg[loc[1]])) {
				continue
			}
			if strings.HasPrefix(strings.TrimLeft(seg[loc[1]:], " \t\r\n"), "(") {
				continue
			}
			return true
		}
		return false
	}
	last := 0
	for _, loc := range literalRe.FindAllStringIndex(expr, -1) {
		if segmentHasMatch(expr[last:loc[0]]) {
			return true
		}
		last = loc[1]
	}
	return segmentHasMatch(expr[last:])
}

func isCheckIdentByte(c byte) bool {
	return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') ||
		c == '_' || c == '$' || c == '#' || c >= 0x80
}

// canAlignFKColumn reports whether childCol can be safely aligned to parentCol's
// Spanner type for a foreign key.
func canAlignFKColumn(conv *internal.Conv, childTableId, childColId string, childCol ddl.ColumnDef, parentTableId, parentColId string, parentCol ddl.ColumnDef, wideningOnly bool, isConvertedFromNumeric func(tableId, colId string) bool) bool {
	if childCol.T.IsArray || parentCol.T.IsArray {
		return false
	}
	srcCol := conv.SrcSchema[childTableId].ColDefs[childColId]
	if childCol.AutoGen.Name != "" || childCol.AutoGen.GenerationType != "" ||
		srcCol.AutoGen.Name != "" || srcCol.AutoGen.GenerationType != "" ||
		childCol.GeneratedColumn.IsPresent || srcCol.GeneratedColumn.IsPresent {
		return false
	}
	if conv.SpDialect == constants.DIALECT_POSTGRESQL {
		if parentCol.T.Name == ddl.Numeric {
			return false
		}
		if (childCol.T.Name == ddl.Numeric || childCol.T.Name == ddl.Int64) &&
			parentCol.T.Name == ddl.String && parentCol.T.Len == ddl.MaxLength &&
			isConvertedFromNumeric(parentTableId, parentColId) {
			return true
		}
		if wideningOnly {
			return false
		}
		if childCol.T.Name == ddl.Numeric && parentCol.T.Name == ddl.Int64 {
			return true
		}
		// Child PK/UNIQUE NUMERIC column was already converted to STRING(MAX),
		// while the referenced parent is INT64 (valid PK/UNIQUE type in PG).
		if childCol.T.Name == ddl.String && childCol.T.Len == ddl.MaxLength &&
			isConvertedFromNumeric(childTableId, childColId) &&
			parentCol.T.Name == ddl.Int64 {
			return true
		}
		return false
	}
	if childCol.T.Name == ddl.Int64 && parentCol.T.Name == ddl.Numeric {
		return true
	}
	if wideningOnly {
		return false
	}
	return childCol.T.Name == ddl.Numeric && parentCol.T.Name == ddl.Int64
}

// isPGNumericDerivedVarchar reports whether (tableId, colId) is currently a
// Spanner PostgreSQL STRING(MAX) column derived from a source NUMERIC PK/UNIQUE
// key (or transitively referencing one via an active FK), without relying on
// ForeignKeyColumnTypeAligned in SchemaIssues.
func isPGNumericDerivedVarchar(conv *internal.Conv, tableId, colId string, visiting map[tableColKey]bool) bool {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return false
	}
	col, ok := sp.ColDefs[colId]
	if !ok || col.T.Name != ddl.String || col.T.Len != ddl.MaxLength || col.T.IsArray {
		return false
	}
	k := tableColKey{tableId, colId}
	if visiting[k] {
		return false
	}
	visiting[k] = true

	srcTable, hasSrc := conv.SrcSchema[tableId]
	isKey := (hasSrc && (IsPrimaryKey(colId, srcTable) || IsUniqueIndexKey(colId, srcTable))) ||
		IsSpannerPrimaryKey(colId, sp) || IsSpannerUniqueIndexKey(colId, sp)
	if isKey && findSchemaIssue(conv.SchemaIssues[tableId].ColumnLevelIssues[colId], internal.NumericPKNotSupported) != -1 {
		return true
	}
	for _, fk := range sp.ForeignKeys {
		if len(fk.ColIds) != len(fk.ReferColumnIds) {
			continue
		}
		for i, cid := range fk.ColIds {
			if cid == colId && isPGNumericDerivedVarchar(conv, fk.ReferTableId, fk.ReferColumnIds[i], visiting) {
				return true
			}
		}
	}
	return false
}

func updateAlignedFKColumnIssues(conv *internal.Conv, tableId, colId string, oldType, newType ddl.Type) {
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	ti := conv.SchemaIssues[tableId]
	if ti.ColumnLevelIssues == nil {
		ti.ColumnLevelIssues = make(map[string][]internal.SchemaIssue)
	}
	colIssues := ti.ColumnLevelIssues[colId]
	if (oldType.Name == ddl.Numeric && newType.Name != ddl.Numeric) ||
		(oldType.Name == ddl.String && newType.Name == ddl.Int64) {
		var filtered []internal.SchemaIssue
		for _, iss := range colIssues {
			if oldType.Name == ddl.Numeric && (iss == internal.Numeric || iss == internal.PrecisionLoss) {
				continue
			}
			if oldType.Name == ddl.String && newType.Name == ddl.Int64 && iss == internal.NumericPKNotSupported {
				continue
			}
			filtered = append(filtered, iss)
		}
		colIssues = filtered
	}
	if findSchemaIssue(colIssues, internal.ForeignKeyColumnTypeAligned) == -1 {
		colIssues = append(colIssues, internal.ForeignKeyColumnTypeAligned)
	}
	ti.ColumnLevelIssues[colId] = colIssues
	conv.SchemaIssues[tableId] = ti
}

// restoreUnblockedPGNumericIndexes re-checks only indexes previously recorded
// in conv.SkippedNumericIndexes[tableId] and converts any whose key columns
// were aligned away from NUMERIC during single-table restore.
func restoreUnblockedPGNumericIndexes(conv *internal.Conv, tableId string, alignedFromNumeric map[tableColKey]bool) {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return
	}
	srcTable := conv.SrcSchema[tableId]
	srcById := make(map[string]schema.Index, len(srcTable.Indexes))
	for _, idx := range srcTable.Indexes {
		srcById[idx.Id] = idx
	}
	existingIdxIds := make(map[string]bool, len(sp.Indexes))
	for _, idx := range sp.Indexes {
		if idx.Id != "" {
			existingIdxIds[idx.Id] = true
		}
	}
	var remaining []internal.SkippedNumericIndex
	for _, skipped := range conv.SkippedNumericIndexes[tableId] {
		if skipped.Id != "" && existingIdxIds[skipped.Id] {
			continue
		}
		srcIdx, exists := srcById[skipped.Id]
		if !exists {
			continue
		}
		allKeysPresent := len(srcIdx.Keys) > 0
		hasAlignedKey := false
		for _, k := range srcIdx.Keys {
			if _, ok := sp.ColDefs[k.ColId]; !ok {
				allKeysPresent = false
				break
			}
			if alignedFromNumeric[tableColKey{tableId, k.ColId}] {
				hasAlignedKey = true
			}
		}
		if !allKeysPresent {
			continue
		}
		numColIds, numColNames := pgNumericIndexColumns(srcIdx, sp.ColIds, sp.ColDefs)
		if len(numColIds) > 0 {
			skipped.ColumnIds = numColIds
			skipped.Columns = numColNames
			remaining = append(remaining, skipped)
			continue
		}
		if hasAlignedKey {
			spIndex := CvtIndexHelper(conv, tableId, srcIdx, sp.ColIds, sp.ColDefs)
			if !reflect.DeepEqual(spIndex, ddl.CreateIndex{}) {
				sp.Indexes = append(sp.Indexes, spIndex)
				conv.SpSchema[tableId] = sp
			}
		}
	}
	if len(remaining) > 0 {
		conv.SkippedNumericIndexes[tableId] = remaining
		appendTableLevelIssueIfAbsent(conv, tableId, internal.NumericIndexNotSupported)
	} else {
		delete(conv.SkippedNumericIndexes, tableId)
		removeAllTableLevelIssue(conv, tableId, internal.NumericIndexNotSupported)
	}
}

func removeAllTableLevelIssue(conv *internal.Conv, tableId string, target internal.SchemaIssue) {
	if conv.SchemaIssues == nil {
		return
	}
	ti, ok := conv.SchemaIssues[tableId]
	if !ok || !IsSchemaIssuePresent(ti.TableLevelIssues, target) {
		return
	}
	var filtered []internal.SchemaIssue
	for _, iss := range ti.TableLevelIssues {
		if iss != target {
			filtered = append(filtered, iss)
		}
	}
	ti.TableLevelIssues = filtered
	conv.SchemaIssues[tableId] = ti
}

func appendTableLevelIssueIfAbsent(conv *internal.Conv, tableId string, issue internal.SchemaIssue) {
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	ti := conv.SchemaIssues[tableId]
	if !IsSchemaIssuePresent(ti.TableLevelIssues, issue) {
		ti.TableLevelIssues = append(ti.TableLevelIssues, issue)
		conv.SchemaIssues[tableId] = ti
	}
}

func cvtForeignKeysForAReferenceTable(conv *internal.Conv, tableId string, referTableId string, srcKeys []schema.ForeignKey, spKeys []ddl.Foreignkey) []ddl.Foreignkey {
	existingIds := make(map[string]bool, len(spKeys))
	for _, spKey := range spKeys {
		if spKey.Id != "" {
			existingIds[spKey.Id] = true
		}
	}
	for _, key := range srcKeys {
		if key.ReferTableId == referTableId && (key.Id == "" || !existingIds[key.Id]) {
			spKey, err := CvtForeignKeysHelper(conv, conv.SpSchema[tableId].Name, tableId, key, true)
			if err != nil {
				continue
			}

			spKey.Id = key.Id
			spKeys = append(spKeys, spKey)
			if key.Id != "" {
				existingIds[key.Id] = true
			}
		}
	}
	return spKeys
}

func restoreForeignKeysForReferenceTable(conv *internal.Conv, tableId string, referTableId string) {
	sp, ok := conv.SpSchema[tableId]
	if !ok {
		return
	}
	srcTable, ok := conv.SrcSchema[tableId]
	if !ok {
		return
	}

	// First re-check any active Spanner FKs on this dependent table in case
	// alignment on a parent or child column made an existing FK incompatible.
	var keptFks []ddl.Foreignkey
	var droppedFks []ddl.Foreignkey
	newlySkippedById := make(map[string]internal.SkippedForeignKey)
	for _, fk := range sp.ForeignKeys {
		checkFk := schema.ForeignKey{
			Id:             fk.Id,
			Name:           fk.Name,
			ColIds:         fk.ColIds,
			ReferTableId:   fk.ReferTableId,
			ReferColumnIds: fk.ReferColumnIds,
		}
		if reasons := incompatibleFKReasons(conv, tableId, checkFk); len(reasons) > 0 {
			droppedFks = append(droppedFks, fk)
			if fk.Name != "" {
				delete(conv.UsedNames, strings.ToLower(fk.Name))
			}
			srcName := fk.Name
			if srcFk, err := internal.GetSrcFkFromId(srcTable.ForeignKeys, fk.Id); err == nil && srcFk.Name != "" {
				srcName = srcFk.Name
			}
			newlySkippedById[fk.Id] = internal.SkippedForeignKey{
				Id:      fk.Id,
				Name:    srcName,
				Reasons: reasons,
			}
			continue
		}
		keptFks = append(keptFks, fk)
	}
	if len(droppedFks) > 0 {
		sp.ForeignKeys = keptFks
		conv.SpSchema[tableId] = sp
		cleanupDroppedRestoreFKIssues(conv, tableId, droppedFks, keptFks)
	}

	existingIds := make(map[string]bool, len(sp.ForeignKeys))
	for _, spKey := range sp.ForeignKeys {
		if spKey.Id != "" {
			existingIds[spKey.Id] = true
		}
	}
	var skipped []internal.SkippedForeignKey
	skippedIds := make(map[string]bool)
	for _, s := range conv.SkippedForeignKeys[tableId] {
		// Drop stale skipped entries targeting referTableId (re-evaluated below)
		// or replaced by newlySkippedById.
		if s.Id != "" {
			if _, replaced := newlySkippedById[s.Id]; replaced {
				continue
			}
		}
		srcFk, err := internal.GetSrcFkFromId(srcTable.ForeignKeys, s.Id)
		if err == nil && srcFk.ReferTableId == referTableId {
			continue
		}
		skipped = append(skipped, s)
		if s.Id != "" {
			skippedIds[s.Id] = true
		}
	}
	for _, fk := range droppedFks {
		s := newlySkippedById[fk.Id]
		if fk.ReferTableId == referTableId {
			// Will be re-evaluated in the referTableId loop below.
			continue
		}
		if s.Id == "" || !skippedIds[s.Id] {
			skipped = append(skipped, s)
			if s.Id != "" {
				skippedIds[s.Id] = true
			}
		}
	}
	for _, key := range srcTable.ForeignKeys {
		if key.ReferTableId != referTableId || (key.Id != "" && existingIds[key.Id]) {
			continue
		}
		parentSp, parentOk := conv.SpSchema[referTableId]
		if !parentOk || !fkColumnsExist(sp, parentSp, key.ColIds, key.ReferColumnIds) {
			continue
		}
		if reasons := incompatibleFKReasons(conv, tableId, key); len(reasons) > 0 {
			if key.Id == "" || !skippedIds[key.Id] {
				skipped = append(skipped, internal.SkippedForeignKey{
					Id:      key.Id,
					Name:    key.Name,
					Reasons: reasons,
				})
				if key.Id != "" {
					skippedIds[key.Id] = true
				}
			}
			continue
		}
		spKey, err := CvtForeignKeysHelper(conv, sp.Name, tableId, key, true)
		if err != nil {
			continue
		}
		spKey.Id = key.Id
		sp.ForeignKeys = append(sp.ForeignKeys, spKey)
		if key.Id != "" {
			existingIds[key.Id] = true
		}
	}
	conv.SpSchema[tableId] = sp
	if len(skipped) > 0 {
		if conv.SkippedForeignKeys == nil {
			conv.SkippedForeignKeys = make(map[string][]internal.SkippedForeignKey)
		}
		conv.SkippedForeignKeys[tableId] = skipped
		appendTableLevelIssueIfAbsent(conv, tableId, internal.ForeignKeyTypeMismatch)
	} else {
		delete(conv.SkippedForeignKeys, tableId)
		removeAllTableLevelIssue(conv, tableId, internal.ForeignKeyTypeMismatch)
	}
}

func cleanupDroppedRestoreFKIssues(conv *internal.Conv, tableId string, dropped, kept []ddl.Foreignkey) {
	if conv.SchemaIssues == nil {
		return
	}
	ti, ok := conv.SchemaIssues[tableId]
	if !ok {
		return
	}
	srcFks := conv.SrcSchema[tableId].ForeignKeys
	tableIssues := ti.TableLevelIssues
	removeOnce := func(issues []internal.SchemaIssue, target internal.SchemaIssue) []internal.SchemaIssue {
		for i, iss := range issues {
			if iss == target {
				out := append(issues[:i], issues[i+1:]...)
				if len(out) == 0 {
					return nil
				}
				return out
			}
		}
		return issues
	}
	for _, fk := range dropped {
		srcFk, err := internal.GetSrcFkFromId(srcFks, fk.Id)
		if err != nil {
			continue
		}
		if srcFk.OnDelete != "" && !strings.EqualFold(srcFk.OnDelete, fk.OnDelete) {
			tableIssues = removeOnce(tableIssues, internal.ForeignKeyOnDelete)
		}
		if srcFk.OnUpdate != "" && !strings.EqualFold(srcFk.OnUpdate, fk.OnUpdate) {
			tableIssues = removeOnce(tableIssues, internal.ForeignKeyOnUpdate)
		}
		if srcFk.IsDeferrable {
			tableIssues = removeOnce(tableIssues, internal.ForeignKeyDeferrableNotSupported)
		}
	}
	hasKeptEmptyAction := false
	for _, fk := range kept {
		srcFk, err := internal.GetSrcFkFromId(srcFks, fk.Id)
		if err == nil && (srcFk.OnDelete == "" || srcFk.OnUpdate == "") {
			hasKeptEmptyAction = true
			break
		}
	}
	if !hasKeptEmptyAction {
		tableIssues = removeSchemaIssue(tableIssues, internal.ForeignKeyActionNotSupported)
	}
	ti.TableLevelIssues = tableIssues
	conv.SchemaIssues[tableId] = ti
}

func CvtIndexHelper(conv *internal.Conv, tableId string, srcIndex schema.Index, spColIds []string, spColDef map[string]ddl.ColumnDef) ddl.CreateIndex {
	var spKeys []ddl.IndexKey
	var spStoredColIds []string

	for _, k := range srcIndex.Keys {
		isPresent := false
		for _, v := range spColIds {
			if v == k.ColId {
				isPresent = true
				if conv.SpDialect == constants.DIALECT_POSTGRESQL {
					if spColDef[v].T.Name == ddl.Numeric {
						// index on NUMERIC is not supported in PGSQL Dialect currently.
						// Indexes which contains a NUMERIC column in it will need to be skipped.
						return ddl.CreateIndex{}
					}
				}
				break
			}
		}
		if !isPresent {
			conv.Unexpected(fmt.Sprintf("Can't map index key column for tableId %s columnId %s", tableId, k.ColId))
			continue
		}
		spKeys = append(spKeys, ddl.IndexKey{ColId: k.ColId, Desc: k.Desc, Order: k.Order})
	}
	for _, colId := range srcIndex.StoredColumnIds {
		isPresent := false
		for _, v := range spColIds {
			if v == colId {
				isPresent = true
				break
			}
		}
		if !isPresent {
			conv.Unexpected(fmt.Sprintf("Can't map index column for tableId %s columnId %s", tableId, colId))
			continue
		}
		spStoredColIds = append(spStoredColIds, colId)
	}
	if srcIndex.Name == "" {
		// Generate a name if index name is empty in MySQL.
		// Collision of index name will be handled by ToSpannerIndexName.
		srcIndex.Name = fmt.Sprintf("Index_%s", conv.SrcSchema[tableId].Name)
	}
	spIndexName := internal.ToSpannerIndexName(conv, srcIndex.Name)
	spIndex := ddl.CreateIndex{
		Name:            spIndexName,
		TableId:         tableId,
		Unique:          srcIndex.Unique,
		Keys:            spKeys,
		StoredColumnIds: spStoredColIds,
		Id:              srcIndex.Id,
	}
	return spIndex
}

// For primary key with Generated expression, we remove the expression and add column error.
// This happens when the expression itself is correct but the expression is not allowed by Spanner.
// For eg, multi-column dependencies.
func removeGeneratedColumnExpressionFromPrimaryKey(conv *internal.Conv, tableId string) {
	table := conv.SpSchema[tableId]
	for _, primaryKey := range table.PrimaryKeys {
		col := table.ColDefs[primaryKey.ColId]
		if col.GeneratedColumn.IsPresent {
			col.GeneratedColumn = ddl.GeneratedColumn{
				IsPresent: false,
			}
			colIssues := conv.SchemaIssues[tableId].ColumnLevelIssues[primaryKey.ColId]
			colIssues = append(colIssues, internal.GeneratedColumnValueError)
			conv.SchemaIssues[tableId].ColumnLevelIssues[primaryKey.ColId] = colIssues
			conv.SpSchema[tableId].ColDefs[primaryKey.ColId] = col
		}
	}
}

func applyExpressionGeneratedColumnPKErrors(conv *internal.Conv, expressions internal.VerifyExpressionsOutput) {
	for _, expression := range expressions.ExpressionVerificationOutputList {
		if !expression.Result {
			tableId := expression.ExpressionDetail.Metadata["TableId"]
			removeGeneratedColumnExpressionFromPrimaryKey(conv, tableId)
		}
	}
}

// Applies all valid expressions which can be migrated to spanner conv object
func spannerSchemaApplyExpressions(conv *internal.Conv, expressions internal.VerifyExpressionsOutput) {
	for _, expression := range expressions.ExpressionVerificationOutputList {
		switch expression.ExpressionDetail.Type {
		case "DEFAULT":
			{
				tableId := expression.ExpressionDetail.Metadata["TableId"]
				columnId := expression.ExpressionDetail.Metadata["ColId"]

				if expression.Result {
					col := conv.SpSchema[tableId].ColDefs[columnId]
					col.DefaultValue = ddl.DefaultValue{
						IsPresent: true,
						Value: ddl.Expression{
							ExpressionId: expression.ExpressionDetail.ExpressionId,
							Statement:    expression.ExpressionDetail.Expression,
						},
					}
					conv.SpSchema[tableId].ColDefs[columnId] = col
				} else {
					colIssues := conv.SchemaIssues[tableId].ColumnLevelIssues[columnId]
					colIssues = append(colIssues, internal.DefaultValue)
					conv.SchemaIssues[tableId].ColumnLevelIssues[columnId] = colIssues
				}
			}
		case constants.VIRTUAL_GENERATED, constants.STORED_GENERATED:
			{
				tableId := expression.ExpressionDetail.Metadata["TableId"]
				columnId := expression.ExpressionDetail.Metadata["ColId"]

				if expression.Result {
					col := conv.SpSchema[tableId].ColDefs[columnId]
					col.GeneratedColumn = ddl.GeneratedColumn{
						IsPresent: true,
						Value: ddl.Expression{
							ExpressionId: expression.ExpressionDetail.ExpressionId,
							Statement:    fmt.Sprintf("(%s)", expression.ExpressionDetail.Expression),
						},
						Type: ddl.GeneratedColType(expression.ExpressionDetail.Type),
					}
					conv.SpSchema[tableId].ColDefs[columnId] = col
				} else {
					colIssues := conv.SchemaIssues[tableId].ColumnLevelIssues[columnId]
					colIssues = append(colIssues, internal.GeneratedColumnValueError)
					conv.SchemaIssues[tableId].ColumnLevelIssues[columnId] = colIssues
				}
			}
		}
	}
}
