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
	"sort"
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

	conv.AddPrimaryKeys()
	if attributes.IsSharded {
		conv.AddShardIdColumn()
	}
	// Primary keys, including unique indexes promoted to primary keys, are
	// final here.
	alignForeignKeyColumnTypes(conv, toddl, tableIds, "")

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

	alignForeignKeyColumnTypes(conv, toddl, GetSortedTableIdsBySrcName(conv.SrcSchema), srcTable.Id)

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

// fkCol identifies a column of a Spanner table.
type fkCol struct{ tableId, colId string }

// fkTypeChange is a planned change of a column's type, with the column issue
// that explains it: ForeignKeyTypeAligned for a referencing column that gets
// the type of the column it references, or NumericPKNotSupported for a
// referenced PostgreSQL NUMERIC unique key column that is mapped to varchar.
type fkTypeChange struct {
	t      ddl.Type
	reason internal.SchemaIssue
}

// fkTypeAligner holds the state of alignForeignKeyColumnTypes.
type fkTypeAligner struct {
	conv     *internal.Conv
	toddl    ToDdl
	tableIds []string
	// restoredTableId is the table being restored (SrcTableToSpannerDDL), or
	// "" for a full schema conversion.
	restoredTableId string
	// initial holds the type, before alignment, of each column whose type was
	// changed at some point.
	initial map[fkCol]ddl.Type
	// reason holds the reason for the last change of each changed column.
	reason map[fkCol]internal.SchemaIssue
}

// alignForeignKeyColumnTypes makes the foreign keys of the Spanner schema
// acceptable to Spanner, which requires the referencing and referenced columns
// of a foreign key to have the same type, when type mapping gave them different
// types (e.g. Oracle NUMBER(18) is mapped to INT64 and NUMBER(19) to NUMERIC).
//
// A referencing column that holds numbers (INT64, NUMERIC, or the varchar a
// NUMERIC primary key or unique key column is mapped to in the PostgreSQL
// dialect) gets the type of the column it references when that is INT64,
// NUMERIC (GoogleSQL only, as the PostgreSQL dialect does not support NUMERIC
// in foreign keys) or such a varchar. In the PostgreSQL dialect, a referenced
// NUMERIC column that is a key of a unique index is mapped to varchar, as a
// NUMERIC primary key column is. Auto-generated (IDENTITY, SEQUENCE) and
// generated columns are not changed, a foreign key is fixed only if all of its
// columns can be, and a column is not changed if that breaks another foreign
// key on it that is satisfied.
//
// Changes are made in two phases, so that they converge on cycles and chains:
// the first only widens types (INT64 to NUMERIC in GoogleSQL, INT64 or NUMERIC
// to varchar in PostgreSQL), so types only move one way. The second also
// narrows them (e.g. NUMERIC to INT64), and does not give a column a type it
// already had in that phase.
//
// Foreign keys that are still invalid are dropped, with one
// ForeignKeyTypeMismatch table issue each. Then the issues of the columns whose
// final type differs from their original one are updated, PostgreSQL indexes
// skipped because of a NUMERIC key column that is no longer NUMERIC are
// restored and the row size is checked again.
//
// For a full conversion, restoredTableId is "" and all foreign keys are
// considered. When a table is restored, only the foreign keys from or to that
// table, and the foreign keys on columns changed here, are considered.
func alignForeignKeyColumnTypes(conv *internal.Conv, toddl ToDdl, tableIds []string, restoredTableId string) {
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	a := &fkTypeAligner{
		conv:            conv,
		toddl:           toddl,
		tableIds:        tableIds,
		restoredTableId: restoredTableId,
		initial:         make(map[fkCol]ddl.Type),
		reason:          make(map[fkCol]internal.SchemaIssue),
	}
	a.align(false)
	a.align(true)
	a.dropInvalidForeignKeys()
	a.updateColumnIssues()
	a.restoreIndexes()
	for _, tableId := range a.changedTables() {
		ComputeNonKeyColumnSize(conv, tableId)
	}
}

// forEachForeignKey calls f for each foreign key in scope (see
// alignForeignKeyColumnTypes), in a stable order.
func (a *fkTypeAligner) forEachForeignKey(f func(tableId string, fk ddl.Foreignkey)) {
	for _, tableId := range a.tableIds {
		spTable, ok := a.conv.SpSchema[tableId]
		if !ok {
			continue
		}
		for _, fk := range spTable.ForeignKeys {
			if a.inScope(tableId, fk) {
				f(tableId, fk)
			}
		}
	}
}

func (a *fkTypeAligner) inScope(tableId string, fk ddl.Foreignkey) bool {
	if a.restoredTableId == "" || tableId == a.restoredTableId || fk.ReferTableId == a.restoredTableId {
		return true
	}
	for i, colId := range fk.ColIds {
		if _, ok := a.initial[fkCol{tableId, colId}]; ok {
			return true
		}
		if i < len(fk.ReferColumnIds) {
			if _, ok := a.initial[fkCol{fk.ReferTableId, fk.ReferColumnIds[i]}]; ok {
				return true
			}
		}
	}
	return false
}

// fkPairs returns the referencing and referenced columns of a foreign key, or
// false if a table or column is missing (such foreign keys are left to
// ResolveRefs).
func fkPairs(conv *internal.Conv, tableId string, colIds []string, referTableId string, referColIds []string) ([][2]fkCol, bool) {
	if len(colIds) == 0 || len(colIds) != len(referColIds) {
		return nil, false
	}
	var pairs [][2]fkCol
	for i, colId := range colIds {
		child, parent := fkCol{tableId, colId}, fkCol{referTableId, referColIds[i]}
		if _, ok := conv.SpSchema[child.tableId].ColDefs[child.colId]; !ok {
			return nil, false
		}
		if _, ok := conv.SpSchema[parent.tableId].ColDefs[parent.colId]; !ok {
			return nil, false
		}
		pairs = append(pairs, [2]fkCol{child, parent})
	}
	return pairs, true
}

func (a *fkTypeAligner) pairs(tableId string, fk ddl.Foreignkey) ([][2]fkCol, bool) {
	return fkPairs(a.conv, tableId, fk.ColIds, fk.ReferTableId, fk.ReferColumnIds)
}

func (a *fkTypeAligner) exists(c fkCol) bool {
	_, ok := a.conv.SpSchema[c.tableId].ColDefs[c.colId]
	return ok
}

func (a *fkTypeAligner) typeOf(c fkCol) ddl.Type {
	return a.conv.SpSchema[c.tableId].ColDefs[c.colId].T
}

func (a *fkTypeAligner) setType(c fkCol, t ddl.Type) {
	col := a.conv.SpSchema[c.tableId].ColDefs[c.colId]
	col.T = t
	a.conv.SpSchema[c.tableId].ColDefs[c.colId] = col
}

func (a *fkTypeAligner) initialType(c fkCol) ddl.Type {
	if t, ok := a.initial[c]; ok {
		return t
	}
	return a.typeOf(c)
}

func (a *fkTypeAligner) match(child, parent ddl.Type) bool {
	return internal.ForeignKeyTypesMatch(a.conv.SpDialect, child, parent)
}

// pairsMatch reports whether all pairs of columns have matching types, typeOf
// giving the type of each column.
func (a *fkTypeAligner) pairsMatch(pairs [][2]fkCol, typeOf func(fkCol) ddl.Type) bool {
	for _, p := range pairs {
		if !a.match(typeOf(p[0]), typeOf(p[1])) {
			return false
		}
	}
	return true
}

// valid reports whether Spanner accepts fk with the current column types. A
// foreign key with a missing table or column is reported as valid: it is not
// a type problem.
func (a *fkTypeAligner) valid(tableId string, fk ddl.Foreignkey) bool {
	pairs, ok := a.pairs(tableId, fk)
	return !ok || a.pairsMatch(pairs, a.typeOf)
}

// holdsNumbers reports whether column c held numbers before alignment: it was
// INT64 or NUMERIC, or the varchar a NUMERIC primary key or unique key column
// is mapped to in the PostgreSQL dialect (NumericPKNotSupported).
func (a *fkTypeAligner) holdsNumbers(c fkCol) bool {
	t := a.initialType(c)
	if t.IsArray {
		return false
	}
	switch t.Name {
	case ddl.Int64, ddl.Numeric:
		return true
	case ddl.String:
		return findSchemaIssue(a.conv.SchemaIssues[c.tableId].ColumnLevelIssues[c.colId], internal.NumericPKNotSupported) != -1
	}
	return false
}

// changeable reports whether the type of column c may be changed: it holds
// numbers and is neither auto-generated (IDENTITY, SEQUENCE) nor generated.
// GeneratedColumn is only set on the source schema at this stage.
func (a *fkTypeAligner) changeable(c fkCol) bool {
	if !a.holdsNumbers(c) {
		return false
	}
	spCol := a.conv.SpSchema[c.tableId].ColDefs[c.colId]
	srcCol := a.conv.SrcSchema[c.tableId].ColDefs[c.colId]
	return spCol.AutoGen.Name == "" && spCol.AutoGen.GenerationType == "" &&
		srcCol.AutoGen.Name == "" && srcCol.AutoGen.GenerationType == "" &&
		!spCol.GeneratedColumn.IsPresent && !srcCol.GeneratedColumn.IsPresent
}

// isSrcUniqueKeyColumn reports whether column c is a key column of a unique
// source index of its table.
func (a *fkTypeAligner) isSrcUniqueKeyColumn(c fkCol) bool {
	for _, index := range a.conv.SrcSchema[c.tableId].Indexes {
		if !index.Unique {
			continue
		}
		for _, k := range index.Keys {
			if k.ColId == c.colId {
				return true
			}
		}
	}
	return false
}

// widens reports whether changing a column from type from to type to widens
// it: INT64 to NUMERIC in GoogleSQL, INT64 or NUMERIC to varchar in
// PostgreSQL.
func (a *fkTypeAligner) widens(from, to ddl.Type) bool {
	if a.conv.SpDialect == constants.DIALECT_POSTGRESQL {
		return (from.Name == ddl.Int64 || from.Name == ddl.Numeric) && to.Name == ddl.String
	}
	return from.Name == ddl.Int64 && to.Name == ddl.Numeric
}

// target returns the type a referencing column gets to match parent, the
// column it references, whose type is t. convertParent is set when parent is a
// PostgreSQL NUMERIC unique key column that is mapped to varchar first.
func (a *fkTypeAligner) target(parent fkCol, t ddl.Type) (target ddl.Type, convertParent bool, ok bool) {
	if t.IsArray {
		return ddl.Type{}, false, false
	}
	switch t.Name {
	case ddl.Int64:
		return t, false, true
	case ddl.Numeric:
		if a.conv.SpDialect != constants.DIALECT_POSTGRESQL {
			return t, false, true
		}
		if a.isSrcUniqueKeyColumn(parent) && a.changeable(parent) {
			return ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, true, true
		}
	case ddl.String:
		if a.holdsNumbers(parent) {
			return t, false, true
		}
	}
	return ddl.Type{}, false, false
}

// breaksSatisfiedForeignKey reports whether giving column c the type t breaks
// another foreign key (other than fk of table tableId) on c whose columns
// currently match: such a column references columns of different types, and
// changing it would only move the mismatch.
func (a *fkTypeAligner) breaksSatisfiedForeignKey(c fkCol, t ddl.Type, tableId string, fk ddl.Foreignkey) bool {
	breaks := false
	a.forEachForeignKey(func(otherTableId string, other ddl.Foreignkey) {
		if breaks || (otherTableId == tableId && other.Id == fk.Id && other.Name == fk.Name) {
			return
		}
		pairs, ok := a.pairs(otherTableId, other)
		if !ok {
			return
		}
		for _, p := range pairs {
			if p[0] != c || p[1] == c {
				continue
			}
			parentType := a.typeOf(p[1])
			if a.match(a.typeOf(c), parentType) && !a.match(t, parentType) {
				breaks = true
				return
			}
		}
	})
	return breaks
}

// plan returns the column type changes that make fk valid, or false if there
// are none: a foreign key is fixed only if all of its columns can be. Unless
// narrowing is set, only widening changes are allowed. visited holds the types
// each column already had in the current phase, which it may not get again.
func (a *fkTypeAligner) plan(tableId string, fk ddl.Foreignkey, narrowing bool, visited map[fkCol]map[ddl.Type]bool) (map[fkCol]fkTypeChange, bool) {
	pairs, ok := a.pairs(tableId, fk)
	if !ok {
		return nil, false
	}
	plan := make(map[fkCol]fkTypeChange)
	typeOf := func(c fkCol) ddl.Type {
		if ch, ok := plan[c]; ok {
			return ch.t
		}
		return a.typeOf(c)
	}
	set := func(c fkCol, t ddl.Type, reason internal.SchemaIssue) bool {
		if ch, ok := plan[c]; ok {
			return ch.t == t
		}
		current := a.typeOf(c)
		if current == t {
			return true
		}
		if (!narrowing && !a.widens(current, t)) || visited[c][t] || a.breaksSatisfiedForeignKey(c, t, tableId, fk) {
			return false
		}
		plan[c] = fkTypeChange{t, reason}
		return true
	}
	for _, p := range pairs {
		child, parent := p[0], p[1]
		if a.match(typeOf(child), typeOf(parent)) {
			continue
		}
		t, convertParent, ok := a.target(parent, typeOf(parent))
		if !ok || !a.changeable(child) {
			return nil, false
		}
		if convertParent && !set(parent, t, internal.NumericPKNotSupported) {
			return nil, false
		}
		if !set(child, t, internal.ForeignKeyTypeAligned) {
			return nil, false
		}
	}
	if len(plan) == 0 || !a.pairsMatch(pairs, typeOf) {
		return nil, false
	}
	return plan, true
}

// align changes column types until no more foreign keys can be fixed. Each
// pass fixes the foreign keys it can given the current types, so a change
// reaches the foreign keys that reference the changed column in a later pass.
// Without narrowing, types only widen, so this ends; with narrowing, a column
// never gets a type it already had in this phase, so this ends too.
func (a *fkTypeAligner) align(narrowing bool) {
	visited := make(map[fkCol]map[ddl.Type]bool)
	for changed := true; changed; {
		changed = false
		a.forEachForeignKey(func(tableId string, fk ddl.Foreignkey) {
			if a.valid(tableId, fk) {
				return
			}
			plan, ok := a.plan(tableId, fk, narrowing, visited)
			if !ok {
				return
			}
			for c, ch := range plan {
				if _, ok := a.initial[c]; !ok {
					a.initial[c] = a.typeOf(c)
				}
				if visited[c] == nil {
					visited[c] = make(map[ddl.Type]bool)
				}
				visited[c][a.typeOf(c)] = true
				visited[c][ch.t] = true
				a.setType(c, ch.t)
				a.reason[c] = ch.reason
			}
			changed = true
		})
	}
}

// dropInvalidForeignKeys drops the foreign keys in scope that Spanner would
// still reject, removes their table-level foreign key issues and frees their
// names. Then it sets the ForeignKeyTypeMismatch issues of each table it looked
// at to one per foreign key that is not migrated because of its types, which
// also clears a stale issue, e.g. when a table is restored.
func (a *fkTypeAligner) dropInvalidForeignKeys() {
	for _, tableId := range a.tableIds {
		spTable, ok := a.conv.SpSchema[tableId]
		if !ok {
			continue
		}
		var kept []ddl.Foreignkey
		dropped, inScope := false, a.restoredTableId == "" || tableId == a.restoredTableId
		for _, fk := range spTable.ForeignKeys {
			if !a.inScope(tableId, fk) {
				kept = append(kept, fk)
				continue
			}
			inScope = true
			if a.valid(tableId, fk) {
				kept = append(kept, fk)
				continue
			}
			a.removeForeignKeyIssues(tableId, fk)
			if fk.Name != "" {
				delete(a.conv.UsedNames, strings.ToLower(fk.Name))
			}
			dropped = true
		}
		if dropped {
			spTable.ForeignKeys = kept
			a.conv.SpSchema[tableId] = spTable
			a.removeForeignKeyActionIssue(tableId)
		}
		for _, srcFk := range a.conv.SrcSchema[tableId].ForeignKeys {
			if srcFk.ReferTableId == a.restoredTableId {
				inScope = true
			}
		}
		if inScope || dropped {
			a.setForeignKeyTypeMismatchIssues(tableId)
		}
	}
}

// setForeignKeyTypeMismatchIssues sets the ForeignKeyTypeMismatch issues of a
// table to one per source foreign key that is not in the Spanner schema while
// its tables and columns are, and whose column types do not match.
func (a *fkTypeAligner) setForeignKeyTypeMismatchIssues(tableId string) {
	want := len(internal.ForeignKeysWithTypeMismatch(a.conv, tableId))
	issues := a.conv.SchemaIssues[tableId].TableLevelIssues
	have := 0
	for _, issue := range issues {
		if issue == internal.ForeignKeyTypeMismatch {
			have++
		}
	}
	if have == want {
		return
	}
	var updated []internal.SchemaIssue
	for _, issue := range issues {
		if issue != internal.ForeignKeyTypeMismatch {
			updated = append(updated, issue)
		}
	}
	for i := 0; i < want; i++ {
		updated = append(updated, internal.ForeignKeyTypeMismatch)
	}
	setTableLevelIssues(a.conv, tableId, updated)
}

// setTableLevelIssues sets the table-level issues of a table, as nil when
// there are none.
func setTableLevelIssues(conv *internal.Conv, tableId string, issues []internal.SchemaIssue) {
	if conv.SchemaIssues == nil {
		conv.SchemaIssues = make(map[string]internal.TableIssues)
	}
	if len(issues) == 0 {
		issues = nil
	}
	tableIssues := conv.SchemaIssues[tableId]
	tableIssues.TableLevelIssues = issues
	conv.SchemaIssues[tableId] = tableIssues
}

// removeForeignKeyIssues removes one instance of each table-level issue that
// CvtForeignKeysHelper added for fk.
func (a *fkTypeAligner) removeForeignKeyIssues(tableId string, fk ddl.Foreignkey) {
	issues := a.conv.SchemaIssues[tableId].TableLevelIssues
	if len(issues) == 0 {
		return
	}
	srcFk, err := internal.GetSrcFkFromId(a.conv.SrcSchema[tableId].ForeignKeys, fk.Id)
	if err != nil {
		return
	}
	var remove []internal.SchemaIssue
	onDelete, onUpdate := strings.ToUpper(srcFk.OnDelete), strings.ToUpper(srcFk.OnUpdate)
	if onDelete != "" && onDelete != constants.FK_NO_ACTION && onDelete != constants.FK_CASCADE {
		remove = append(remove, internal.ForeignKeyOnDelete)
	}
	if onUpdate != "" && onUpdate != constants.FK_NO_ACTION {
		remove = append(remove, internal.ForeignKeyOnUpdate)
	}
	if srcFk.IsDeferrable {
		remove = append(remove, internal.ForeignKeyDeferrableNotSupported)
	}
	updated := append([]internal.SchemaIssue{}, issues...)
	changed := false
	for _, issue := range remove {
		if i := findSchemaIssue(updated, issue); i != -1 {
			updated = append(updated[:i], updated[i+1:]...)
			changed = true
		}
	}
	if changed {
		setTableLevelIssues(a.conv, tableId, updated)
	}
}

// removeForeignKeyActionIssue removes the ForeignKeyActionNotSupported issue
// of a table when none of its remaining foreign keys needs it.
func (a *fkTypeAligner) removeForeignKeyActionIssue(tableId string) {
	issues := a.conv.SchemaIssues[tableId].TableLevelIssues
	if findSchemaIssue(issues, internal.ForeignKeyActionNotSupported) == -1 {
		return
	}
	for _, fk := range a.conv.SpSchema[tableId].ForeignKeys {
		srcFk, err := internal.GetSrcFkFromId(a.conv.SrcSchema[tableId].ForeignKeys, fk.Id)
		if err != nil || srcFk.OnDelete == "" || srcFk.OnUpdate == "" {
			return
		}
	}
	var updated []internal.SchemaIssue
	for _, issue := range issues {
		if issue != internal.ForeignKeyActionNotSupported {
			updated = append(updated, issue)
		}
	}
	setTableLevelIssues(a.conv, tableId, updated)
}

// changedColumns returns the columns whose type differs from their type
// before alignment, in a stable order.
func (a *fkTypeAligner) changedColumns() []fkCol {
	var cols []fkCol
	for c, t := range a.initial {
		if a.exists(c) && a.typeOf(c) != t {
			cols = append(cols, c)
		}
	}
	sort.Slice(cols, func(i, j int) bool {
		if cols[i].tableId != cols[j].tableId {
			return cols[i].tableId < cols[j].tableId
		}
		return cols[i].colId < cols[j].colId
	})
	return cols
}

func (a *fkTypeAligner) changedTables() []string {
	var tableIds []string
	for _, c := range a.changedColumns() {
		if len(tableIds) == 0 || tableIds[len(tableIds)-1] != c.tableId {
			tableIds = append(tableIds, c.tableId)
		}
	}
	return tableIds
}

// updateColumnIssues updates the issues of each column whose final type
// differs from its original one: the issues of its original type mapping no
// longer apply, and an issue explains the change.
func (a *fkTypeAligner) updateColumnIssues() {
	for _, c := range a.changedColumns() {
		tableIssues := a.conv.SchemaIssues[c.tableId]
		if tableIssues.ColumnLevelIssues == nil {
			tableIssues.ColumnLevelIssues = make(map[string][]internal.SchemaIssue)
		}
		issues := append([]internal.SchemaIssue{}, tableIssues.ColumnLevelIssues[c.colId]...)
		srcTable := a.conv.SrcSchema[c.tableId]
		if srcCol, ok := srcTable.ColDefs[c.colId]; ok && a.toddl != nil {
			_, typeIssues := a.toddl.ToSpannerType(a.conv, "", srcCol.Type, IsPrimaryKey(c.colId, srcTable))
			for _, issue := range typeIssues {
				issues = removeSchemaIssue(issues, issue)
			}
		}
		newType := a.typeOf(c)
		if newType.Name != ddl.String {
			for findSchemaIssue(issues, internal.NumericPKNotSupported) != -1 {
				issues = removeSchemaIssue(issues, internal.NumericPKNotSupported)
			}
		}
		reason := a.reason[c]
		if reason == internal.NumericPKNotSupported && newType.Name != ddl.String {
			reason = internal.ForeignKeyTypeAligned
		}
		if findSchemaIssue(issues, reason) == -1 {
			issues = append(issues, reason)
		}
		tableIssues.ColumnLevelIssues[c.colId] = issues
		a.conv.SchemaIssues[c.tableId] = tableIssues
	}
}

// isPromotedToPrimaryKey reports whether srcIndex is the unique index that
// AddPrimaryKeys promoted to the primary key of the table.
func (a *fkTypeAligner) isPromotedToPrimaryKey(tableId string, srcIndex schema.Index) bool {
	pk := a.conv.UniquePKey[tableId]
	if !srcIndex.Unique || len(pk) == 0 || len(pk) != len(srcIndex.Keys) {
		return false
	}
	for i, k := range srcIndex.Keys {
		if k.ColId != pk[i] {
			return false
		}
	}
	return true
}

// restoreIndexes adds the PostgreSQL-dialect source indexes that cvtIndexes
// skipped because of a NUMERIC key column that is no longer NUMERIC.
func (a *fkTypeAligner) restoreIndexes() {
	if a.conv.SpDialect != constants.DIALECT_POSTGRESQL {
		return
	}
	wasNumeric := make(map[fkCol]bool)
	for _, c := range a.changedColumns() {
		if a.initial[c].Name == ddl.Numeric {
			wasNumeric[c] = true
		}
	}
	for _, tableId := range a.changedTables() {
		spTable := a.conv.SpSchema[tableId]
		migrated := make(map[string]bool)
		for _, index := range spTable.Indexes {
			migrated[index.Id] = true
		}
		for _, srcIndex := range a.conv.SrcSchema[tableId].Indexes {
			if migrated[srcIndex.Id] || a.isPromotedToPrimaryKey(tableId, srcIndex) {
				continue
			}
			restore, unsupported := false, false
			for _, k := range srcIndex.Keys {
				col, ok := spTable.ColDefs[k.ColId]
				if !ok || col.T.Name == ddl.Numeric {
					unsupported = true
					break
				}
				if wasNumeric[fkCol{tableId, k.ColId}] {
					restore = true
				}
			}
			if !restore || unsupported {
				continue
			}
			spIndex := CvtIndexHelper(a.conv, tableId, srcIndex, spTable.ColIds, spTable.ColDefs)
			if !reflect.DeepEqual(spIndex, ddl.CreateIndex{}) {
				spTable.Indexes = append(spTable.Indexes, spIndex)
				migrated[srcIndex.Id] = true
			}
		}
		a.conv.SpSchema[tableId] = spTable
	}
}
