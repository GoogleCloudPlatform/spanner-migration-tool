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
	"strconv"
	"strings"
	"unicode"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/expressions_api"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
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
	for _, tableId := range tableIds {
		srcTable := conv.SrcSchema[tableId]
		ss.SchemaToSpannerDDLHelper(conv, toddl, srcTable, false)
	}
	alignForeignKeyColumnTypes(conv, tableIds)

	conv.AddPrimaryKeys()
	if attributes.IsSharded {
		conv.AddShardIdColumn()
	}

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

// alignForeignKeyColumnTypes makes foreign keys acceptable to Spanner, which
// requires the referencing and referenced columns to have the same type, when
// type mapping gave them different types (e.g. Oracle NUMBER(18) is mapped to
// INT64 and NUMBER(19) to NUMERIC). An INT64 or NUMERIC referencing column gets
// the type of the column it references if that is INT64, NUMERIC (except in the
// PostgreSQL dialect, which does not support NUMERIC in foreign keys) or the
// STRING a numeric primary key is mapped to in the PostgreSQL dialect. The
// values of a referencing column are values of the referenced column, so they
// fit its type. Passes repeat so that a change also reaches the columns that
// reference the changed column. Foreign keys that Spanner would still reject
// are left as they are and reported.
func alignForeignKeyColumnTypes(conv *internal.Conv, tableIds []string) {
	type colKey struct{ tableId, colId string }
	originalTypes := make(map[colKey]ddl.Type)
	// forEachPair calls f for each column of each foreign key, with the column
	// it references.
	forEachPair := func(f func(tableId, colId string, col, referCol ddl.ColumnDef, referTableId string)) {
		for _, tableId := range tableIds {
			spTable, ok := conv.SpSchema[tableId]
			if !ok {
				continue
			}
			for _, fk := range spTable.ForeignKeys {
				referTable, ok := conv.SpSchema[fk.ReferTableId]
				if !ok || len(fk.ColIds) != len(fk.ReferColumnIds) {
					continue
				}
				for i, colId := range fk.ColIds {
					col, ok1 := spTable.ColDefs[colId]
					referCol, ok2 := referTable.ColDefs[fk.ReferColumnIds[i]]
					if ok1 && ok2 {
						f(tableId, colId, col, referCol, fk.ReferTableId)
					}
				}
			}
		}
	}
	// A chain of n foreign keys takes at most n passes. The limit stops a column
	// referencing columns of different types from changing back and forth.
	pairs := 0
	forEachPair(func(string, string, ddl.ColumnDef, ddl.ColumnDef, string) { pairs++ })
	for pass, changed := 0, true; changed && pass <= pairs; pass++ {
		changed = false
		forEachPair(func(tableId, colId string, col, referCol ddl.ColumnDef, referTableId string) {
			if internal.ForeignKeyTypesMatch(conv.SpDialect, col.T, referCol.T) || !canAlignForeignKeyType(conv, col.T, referCol.T, referTableId, referCol.Id) {
				return
			}
			if _, ok := originalTypes[colKey{tableId, colId}]; !ok {
				originalTypes[colKey{tableId, colId}] = col.T
			}
			col.T = referCol.T
			conv.SpSchema[tableId].ColDefs[colId] = col
			changed = true
		})
	}
	for key, ty := range originalTypes {
		if conv.SpSchema[key.tableId].ColDefs[key.colId].T != ty {
			addColumnIssue(conv, key.tableId, key.colId, internal.ForeignKeyTypeAligned)
		}
	}
	forEachPair(func(tableId, colId string, col, referCol ddl.ColumnDef, referTableId string) {
		if !internal.ForeignKeyTypesMatch(conv.SpDialect, col.T, referCol.T) {
			addColumnIssue(conv, tableId, colId, internal.ForeignKeyTypeMismatch)
		}
	})
}

// canAlignForeignKeyType reports whether a foreign key column of type child
// can take the type parent of the column it references (see
// alignForeignKeyColumnTypes).
func canAlignForeignKeyType(conv *internal.Conv, child, parent ddl.Type, parentTableId, parentColId string) bool {
	if child.IsArray || parent.IsArray || (child.Name != ddl.Int64 && child.Name != ddl.Numeric) {
		return false
	}
	switch parent.Name {
	case ddl.Int64:
		return true
	case ddl.Numeric:
		return conv.SpDialect != constants.DIALECT_POSTGRESQL
	case ddl.String:
		return findSchemaIssue(conv.SchemaIssues[parentTableId].ColumnLevelIssues[parentColId], internal.NumericPKNotSupported) != -1
	}
	return false
}

// addColumnIssue adds issue to the column's issues, unless it is already there.
func addColumnIssue(conv *internal.Conv, tableId, colId string, issue internal.SchemaIssue) {
	tableIssues := conv.SchemaIssues[tableId]
	if tableIssues.ColumnLevelIssues == nil {
		tableIssues.ColumnLevelIssues = make(map[string][]internal.SchemaIssue)
	}
	if findSchemaIssue(tableIssues.ColumnLevelIssues[colId], issue) == -1 {
		tableIssues.ColumnLevelIssues[colId] = append(tableIssues.ColumnLevelIssues[colId], issue)
	}
	conv.SchemaIssues[tableId] = tableIssues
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
	// Skip child partitions: the parent already yields all of their rows, so
	// converting them too would migrate the same rows twice. Restore re-enables
	// an individual partition by calling this with isRestore set.
	if srcTable.PartitionParent != "" && !isRestore {
		conv.SchemaIssues[srcTable.Id] = internal.TableIssues{
			TableLevelIssues:  []internal.SchemaIssue{internal.PartitionedTable},
			ColumnLevelIssues: map[string][]internal.SchemaIssue{},
		}
		return nil
	}

	spTableName, err := internal.GetSpannerTable(conv, srcTable.Id)
	if err != nil {
		conv.Unexpected(fmt.Sprintf("Couldn't map source table %s to Spanner: %s", srcTable.Name, err))
		return err
	}
	var spColIds []string
	spColDef := make(map[string]ddl.ColumnDef)

	var (
		totalNonKeyColumnSize int
		tableLevelIssues      []internal.SchemaIssue
	)

	columnLevelIssues := make(map[string][]internal.SchemaIssue)
	primaryKeys := cvtPrimaryKeys(srcTable.PrimaryKeys)
	var identityPkIndexes []ddl.CreateIndex

	// Initialize ToSpanner mapping for this table
	if conv.ToSpanner == nil {
		conv.ToSpanner = make(map[string]internal.NameAndCols)
	}
	conv.ToSpanner[srcTable.Name] = internal.NameAndCols{
		Name: spTableName,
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

		isPk := IsPrimaryKey(srcColId, srcTable)
		ty, issues := toddl.ToSpannerType(conv, "", srcCol.Type, isPk)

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
		// Set auto generation for column
		srcAutoGen := srcCol.AutoGen
		var autoGenCol *ddl.AutoGenCol = &ddl.AutoGenCol{}
		if srcAutoGen.Name != "" {
			autoGenCol, err = toddl.GetColumnAutoGen(conv, srcAutoGen, srcColId, srcTable.Id)
			if autoGenCol == nil {
				// The source returned no auto generation (e.g. an unsupported type):
				// migrate the column without it instead of dereferencing nil.
				autoGenCol = &ddl.AutoGenCol{}
			} else if err != nil {
				srcCol.Ignored.AutoIncrement = true
				issues = append(issues, internal.AutoIncrement)
			} else if autoGenCol.GenerationType == constants.SEQUENCE {
				issues = append(issues, internal.SequenceCreated)
			} else if autoGenCol.GenerationType == constants.IDENTITY {
				if ty.Name != ddl.Int64 {
					// Spanner identity columns must be INT64, while some sources allow
					// identity columns of other types (e.g. Oracle NUMBER maps to NUMERIC).
					// The column keeps its type (narrowing it to INT64 could overflow) and
					// loses the identity. An identity primary key column is replaced in the
					// primary key by a new INT64 identity column (see addIdentityPrimaryKey).
					autoGenCol = &ddl.AutoGenCol{}
					if isPk {
						var uniqueIndex ddl.CreateIndex
						spColIds, primaryKeys, uniqueIndex = addIdentityPrimaryKey(conv, srcTable, spTableName, srcColId, spColIds, spColDef, columnLevelIssues, primaryKeys)
						identityPkIndexes = append(identityPkIndexes, uniqueIndex)
						issues = append(issues, internal.IdentityPrimaryKeyAdded)
					} else {
						issues = append(issues, internal.IdentityTypeNotSupported)
					}
				} else {
					issues = append(issues, internal.IdentitySkipRange)
				}
			}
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
			AutoGen: *autoGenCol,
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
		if !checkIfColumnIsPartOfSpSchemaPK(srcColId, primaryKeys) {
			totalNonKeyColumnSize += getColumnSize(ty.Name, ty.Len)
		}
	}
	indexes := append(cvtIndexes(conv, srcTable.Id, srcTable.Indexes, spColIds, spColDef), identityPkIndexes...)
	if totalNonKeyColumnSize > ddl.MaxNonKeyColumnLength {
		tableLevelIssues = append(tableLevelIssues, internal.RowLimitExceeded)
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
	conv.SchemaIssues[srcTable.Id] = internal.TableIssues{
		TableLevelIssues:  tableLevelIssues,
		ColumnLevelIssues: columnLevelIssues,
	}
	comment := "Spanner schema for source table " + quoteIfNeeded(srcTable.Name)
	conv.SpSchema[srcTable.Id] = ddl.CreateTable{
		Name:             spTableName,
		ColIds:           spColIds,
		ColDefs:          spColDef,
		PrimaryKeys:      primaryKeys,
		ForeignKeys:      cvtForeignKeys(conv, spTableName, srcTable.Id, srcTable.ForeignKeys, isRestore),
		CheckConstraints: cvtCheckConstraint(conv, srcTable.CheckConstraints),
		Indexes:          indexes,
		Comment:          comment,
		Id:               srcTable.Id,
	}
	return nil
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
	spColIds = append(spColIds, colId)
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
		if (!reflect.DeepEqual(spIndex, ddl.CreateIndex{})) {
			spIndexes = append(spIndexes, spIndex)
		}
	}
	return spIndexes
}

func SrcTableToSpannerDDL(conv *internal.Conv, toddl ToDdl, srcTable schema.Table, ddlVerifier expressions_api.DDLVerifier) error {
	schemaToSpanner := SchemaToSpannerImpl{
		DdlV: ddlVerifier,
	}
	err := schemaToSpanner.SchemaToSpannerDDLHelper(conv, toddl, srcTable, true)
	if err != nil {
		return err
	}
	for tableId, sourceTable := range conv.SrcSchema {
		if _, isPresent := conv.SpSchema[tableId]; !isPresent {
			continue
		}
		spTable := conv.SpSchema[tableId]
		if tableId != srcTable.Id {
			spTable.ForeignKeys = cvtForeignKeysForAReferenceTable(conv, tableId, srcTable.Id, sourceTable.ForeignKeys, spTable.ForeignKeys)
			conv.SpSchema[tableId] = spTable
		}
	}

	internal.ResolveRefs(conv)
	return nil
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
