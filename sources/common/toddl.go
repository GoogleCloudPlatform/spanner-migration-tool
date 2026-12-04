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

	conv.AddPrimaryKeys()
	if attributes.IsSharded {
		conv.AddShardIdColumn()
	}

	reconcileForeignKeysAndPGIndexes(conv, GetSortedTableIdsBySrcName(conv.SrcSchema))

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
		// Spanner PostgreSQL does not support NUMERIC in unique indexes either;
		// convert UNIQUE NUMERIC columns to VARCHAR just like primary keys so
		// the unique constraint (and any FKs referencing it) can migrate.
		if conv.SpDialect == constants.DIALECT_POSTGRESQL && ty.Name == ddl.Numeric && IsUniqueIndexKey(srcColId, srcTable) {
			ty = ddl.Type{Name: ddl.String, Len: ddl.MaxLength, IsArray: false}
			if findSchemaIssue(issues, internal.NumericPKNotSupported) == -1 {
				issues = append(issues, internal.NumericPKNotSupported)
			}
		}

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

	reconcileForeignKeysAndPGIndexes(conv, collectDependentTableIds(conv, srcTable.Id))
	internal.ResolveRefs(conv)
	return nil
}

// collectDependentTableIds returns rootTableId plus any Spanner tables that
// transitively reference it via foreign keys, in deterministic sorted order.
// Scoping single-table restore reconciliation to this set avoids mutating
// unrelated tables that the user may have manually edited in the web UI.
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
// on table.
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

// fkTypesEqual reports whether two Spanner column types are compatible for a
// foreign key. Cloud Spanner validates base type and array-ness, not declared
// max length (so e.g. STRING(10) -> STRING(50) and PG RAW(16) -> RAW(32) BYTEA
// are valid).
func fkTypesEqual(a, b ddl.Type) bool {
	return a.Name == b.Name && a.IsArray == b.IsArray
}

// reconcileForeignKeysAndPGIndexes aligns child FK column types to match their
// referenced parent columns (for numeric and PG-converted-numeric pairs),
// restores PG indexes on columns aligned away from NUMERIC, records warnings
// for any remaining PG NUMERIC indexes that must be skipped, and skips any
// foreign keys whose column types are still incompatible with Spanner.
func reconcileForeignKeysAndPGIndexes(conv *internal.Conv, tableIds []string) {
	alignedFromNumeric := alignForeignKeyColumnTypes(conv, tableIds)
	if conv.SpDialect == constants.DIALECT_POSTGRESQL {
		reconcilePGNumericIndexes(conv, tableIds, alignedFromNumeric)
	}
	filterIncompatibleForeignKeys(conv, tableIds)
}

type tableColKey struct {
	tableId string
	colId   string
}

// alignForeignKeyColumnTypes propagates compatible numeric (and PG NUMERIC->VARCHAR)
// types from parent FK columns to referencing child columns in a fixed-point loop
// with cycle protection. It prefers monotonic widening / PG-VARCHAR alignment in
// phase 0 before narrowing (NUMERIC/VARCHAR -> INT64) in phase 1, resetting
// visitedTypes per phase and applying column-issue updates only to net changes
// so multi-hop narrowing chains (e.g. INT64 -> NUMERIC -> INT64) and mixed-type
// cycles both converge cleanly without spurious warnings. Returns the set of
// (tableId, colId) keys whose final Spanner type changed away from ddl.Numeric.
func alignForeignKeyColumnTypes(conv *internal.Conv, tableIds []string) map[tableColKey]bool {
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
			if colConvertedFromNumeric(conv, tid, cid) {
				convertedFromNumeric[k] = true
			}
		}
	}

	// Seed provenance for referenced parent tables outside tableIds as well
	// (e.g. during scoped single-table restore).
	isConvertedFromNumeric := func(tableId, colId string) bool {
		k := tableColKey{tableId, colId}
		if v, exists := convertedFromNumeric[k]; exists {
			return v
		}
		return colConvertedFromNumeric(conv, tableId, colId)
	}

	maxIters := len(origTypes) + 1
	// Phase 0: prefer widening (GoogleSQL INT64->NUMERIC, PG ->STRING(MAX)) so
	// cycles converge monotonically without flip-flopping.
	// Phase 1: allow remaining narrowing alignments (NUMERIC/VARCHAR -> INT64).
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
				for _, fk := range sp.ForeignKeys {
					parentSp, ok := conv.SpSchema[fk.ReferTableId]
					if !ok || len(fk.ColIds) != len(fk.ReferColumnIds) {
						continue
					}
					// Verify every mismatched column in this FK can be safely aligned
					// before mutating any column of a composite FK.
					anyMismatch := false
					allAlignable := true
					for i, colId := range fk.ColIds {
						refColId := fk.ReferColumnIds[i]
						childCol, ok1 := sp.ColDefs[colId]
						parentCol, ok2 := parentSp.ColDefs[refColId]
						if !ok1 || !ok2 {
							allAlignable = false
							break
						}
						if fkTypesEqual(childCol.T, parentCol.T) {
							continue
						}
						anyMismatch = true
						k := tableColKey{tid, colId}
						if visitedTypes[k][parentCol.T] || !canAlignFKColumn(conv, tid, colId, childCol, fk.ReferTableId, refColId, parentCol, wideningOnly, isConvertedFromNumeric) {
							allAlignable = false
							break
						}
					}
					if !anyMismatch || !allAlignable {
						continue
					}
					for i, colId := range fk.ColIds {
						refColId := fk.ReferColumnIds[i]
						childCol := sp.ColDefs[colId]
						parentCol := parentSp.ColDefs[refColId]
						if fkTypesEqual(childCol.T, parentCol.T) {
							continue
						}
						childCol.T = parentCol.T
						sp.ColDefs[colId] = childCol
						k := tableColKey{tid, colId}
						recordType(k, parentCol.T)
						if conv.SpDialect == constants.DIALECT_POSTGRESQL {
							convertedFromNumeric[k] = parentCol.T.Name == ddl.String && parentCol.T.Len == ddl.MaxLength &&
								isConvertedFromNumeric(fk.ReferTableId, refColId)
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
			alignedTables[tid] = true
			if origT.Name == ddl.Numeric && col.T.Name != ddl.Numeric {
				alignedFromNumeric[k] = true
			}
		}
	}

	for tid := range alignedTables {
		ComputeNonKeyColumnSize(conv, tid)
	}
	return alignedFromNumeric
}

// canAlignFKColumn reports whether childCol can be safely aligned to parentCol's
// Spanner type for a foreign key.
func canAlignFKColumn(conv *internal.Conv, childTableId, childColId string, childCol ddl.ColumnDef, parentTableId, parentColId string, parentCol ddl.ColumnDef, wideningOnly bool, isConvertedFromNumeric func(tableId, colId string) bool) bool {
	if childCol.T.IsArray || parentCol.T.IsArray {
		return false
	}
	if childCol.AutoGen.Name != "" || childCol.AutoGen.GenerationType != "" ||
		childCol.GeneratedColumn.IsPresent || conv.SrcSchema[childTableId].ColDefs[childColId].GeneratedColumn.IsPresent {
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

func colConvertedFromNumeric(conv *internal.Conv, tableId, colId string) bool {
	issues := conv.SchemaIssues[tableId].ColumnLevelIssues[colId]
	return findSchemaIssue(issues, internal.NumericPKNotSupported) != -1 ||
		findSchemaIssue(issues, internal.ForeignKeyColumnTypeAligned) != -1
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

// reconcilePGNumericIndexes restores PG indexes whose key column was aligned
// away from NUMERIC during FK reconciliation, records a table-level warning
// for any remaining source indexes skipped due to NUMERIC key columns, and
// clears NumericIndexNotSupported when none remain skipped.
func reconcilePGNumericIndexes(conv *internal.Conv, tableIds []string, alignedFromNumeric map[tableColKey]bool) {
	for _, tid := range tableIds {
		sp, ok := conv.SpSchema[tid]
		if !ok {
			continue
		}
		srcTable := conv.SrcSchema[tid]
		spIdxIds := make(map[string]bool, len(sp.Indexes))
		for _, idx := range sp.Indexes {
			spIdxIds[idx.Id] = true
		}
		disabledIdx := make(map[string]bool, len(srcTable.DisabledIndexes))
		for _, name := range srcTable.DisabledIndexes {
			disabledIdx[name] = true
		}
		hasSkippedNumericIdx := false
		for _, srcIdx := range srcTable.Indexes {
			if spIdxIds[srcIdx.Id] || disabledIdx[srcIdx.Name] || isPromotedUniqueIndex(conv, tid, srcIdx) {
				continue
			}
			hasNumericKey := false
			hasAlignedKey := false
			allKeysPresent := len(srcIdx.Keys) > 0
			for _, k := range srcIdx.Keys {
				col, exists := sp.ColDefs[k.ColId]
				if !exists {
					allKeysPresent = false
					continue
				}
				if col.T.Name == ddl.Numeric {
					hasNumericKey = true
				}
				if alignedFromNumeric[tableColKey{tid, k.ColId}] {
					hasAlignedKey = true
				}
			}
			if !hasNumericKey {
				if hasAlignedKey && allKeysPresent {
					spIndex := CvtIndexHelper(conv, tid, srcIdx, sp.ColIds, sp.ColDefs)
					if !reflect.DeepEqual(spIndex, ddl.CreateIndex{}) {
						sp.Indexes = append(sp.Indexes, spIndex)
						spIdxIds[srcIdx.Id] = true
						conv.SpSchema[tid] = sp
					}
				}
				continue
			}
			hasSkippedNumericIdx = true
		}
		if hasSkippedNumericIdx {
			appendTableLevelIssueIfAbsent(conv, tid, internal.NumericIndexNotSupported)
		} else {
			removeAllTableLevelIssue(conv, tid, internal.NumericIndexNotSupported)
		}
	}
}

func isPromotedUniqueIndex(conv *internal.Conv, tableId string, srcIdx schema.Index) bool {
	if !srcIdx.Unique {
		return false
	}
	pkCols := conv.UniquePKey[tableId]
	if len(pkCols) == 0 || len(srcIdx.Keys) != len(pkCols) {
		return false
	}
	for i, k := range srcIdx.Keys {
		if k.ColId != pkCols[i] {
			return false
		}
	}
	return true
}

// filterIncompatibleForeignKeys removes foreign keys whose Spanner column types
// still mismatch (or use NUMERIC in PostgreSQL dialect) after alignment, cleans
// up any per-FK table-level issues recorded for dropped FKs, and maintains
// ForeignKeyTypeMismatch on TableLevelIssues.
func filterIncompatibleForeignKeys(conv *internal.Conv, tableIds []string) {
	isPg := conv.SpDialect == constants.DIALECT_POSTGRESQL
	for _, tid := range tableIds {
		sp, ok := conv.SpSchema[tid]
		if !ok {
			continue
		}
		var kept []ddl.Foreignkey
		var dropped []ddl.Foreignkey
		for _, fk := range sp.ForeignKeys {
			parentSp, ok := conv.SpSchema[fk.ReferTableId]
			if !ok || len(fk.ColIds) != len(fk.ReferColumnIds) {
				kept = append(kept, fk)
				continue
			}
			incompatible := false
			for i, colId := range fk.ColIds {
				refColId := fk.ReferColumnIds[i]
				childCol, ok1 := sp.ColDefs[colId]
				parentCol, ok2 := parentSp.ColDefs[refColId]
				if !ok1 || !ok2 {
					continue
				}
				if !fkTypesEqual(childCol.T, parentCol.T) || (isPg && (childCol.T.Name == ddl.Numeric || parentCol.T.Name == ddl.Numeric)) {
					incompatible = true
					break
				}
			}
			if incompatible {
				dropped = append(dropped, fk)
				if fk.Name != "" {
					delete(conv.UsedNames, strings.ToLower(fk.Name))
				}
				continue
			}
			kept = append(kept, fk)
		}
		if len(dropped) > 0 {
			sp.ForeignKeys = kept
			conv.SpSchema[tid] = sp
			removeDroppedFKTableIssues(conv, tid, dropped, kept)
			appendTableLevelIssueIfAbsent(conv, tid, internal.ForeignKeyTypeMismatch)
		} else if !hasSkippedIncompatibleSourceFK(conv, tid) {
			removeAllTableLevelIssue(conv, tid, internal.ForeignKeyTypeMismatch)
		}
	}
}

func hasSkippedIncompatibleSourceFK(conv *internal.Conv, tableId string) bool {
	sp := conv.SpSchema[tableId]
	src := conv.SrcSchema[tableId]
	spFkIds := make(map[string]bool, len(sp.ForeignKeys))
	for _, fk := range sp.ForeignKeys {
		spFkIds[fk.Id] = true
	}
	disabled := make(map[string]bool, len(src.DisabledForeignKeys))
	for _, name := range src.DisabledForeignKeys {
		disabled[name] = true
	}
	isPg := conv.SpDialect == constants.DIALECT_POSTGRESQL
	for _, srcFk := range src.ForeignKeys {
		if spFkIds[srcFk.Id] || disabled[srcFk.Name] {
			continue
		}
		parentSp, ok := conv.SpSchema[srcFk.ReferTableId]
		if !ok || len(srcFk.ColIds) != len(srcFk.ReferColumnIds) {
			continue
		}
		for i, colId := range srcFk.ColIds {
			refColId := srcFk.ReferColumnIds[i]
			childCol, ok1 := sp.ColDefs[colId]
			parentCol, ok2 := parentSp.ColDefs[refColId]
			if !ok1 || !ok2 {
				continue
			}
			if !fkTypesEqual(childCol.T, parentCol.T) || (isPg && (childCol.T.Name == ddl.Numeric || parentCol.T.Name == ddl.Numeric)) {
				return true
			}
		}
	}
	return false
}

func removeDroppedFKTableIssues(conv *internal.Conv, tableId string, dropped, kept []ddl.Foreignkey) {
	if conv.SchemaIssues == nil {
		return
	}
	ti, ok := conv.SchemaIssues[tableId]
	if !ok {
		return
	}
	srcFks := conv.SrcSchema[tableId].ForeignKeys
	tableIssues := ti.TableLevelIssues
	for _, fk := range dropped {
		srcFk, err := internal.GetSrcFkFromId(srcFks, fk.Id)
		if err != nil {
			continue
		}
		if srcFk.OnDelete != "" && !strings.EqualFold(srcFk.OnDelete, fk.OnDelete) {
			tableIssues = removeTableIssueOnce(tableIssues, internal.ForeignKeyOnDelete)
		}
		if srcFk.OnUpdate != "" && !strings.EqualFold(srcFk.OnUpdate, fk.OnUpdate) {
			tableIssues = removeTableIssueOnce(tableIssues, internal.ForeignKeyOnUpdate)
		}
		if srcFk.IsDeferrable {
			tableIssues = removeTableIssueOnce(tableIssues, internal.ForeignKeyDeferrableNotSupported)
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

func removeTableIssueOnce(issues []internal.SchemaIssue, target internal.SchemaIssue) []internal.SchemaIssue {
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
