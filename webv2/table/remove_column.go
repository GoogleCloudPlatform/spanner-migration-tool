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

package table

import (
	"slices"
	"strings"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	utilities "github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/utilities"
)

// removeColumn remove given column from schema.
func RemoveColumn(tableId string, colId string, conv *internal.Conv) {
	// remove foreign keys from refer tables.
	for id, sp := range conv.SpSchema {
		var updatedFks []ddl.Foreignkey
		for j := 0; j < len(sp.ForeignKeys); j++ {
			if sp.ForeignKeys[j].ReferTableId == tableId {
				fkColPosition := getFkColumnPosition(sp.ForeignKeys[j].ReferColumnIds, colId)
				if fkColPosition == -1 {
					updatedFks = append(updatedFks, sp.ForeignKeys[j])
				} else {
					delete(conv.UsedNames, strings.ToLower(sp.ForeignKeys[j].Name))
					recordDroppedDependent(conv, id, internal.DroppedDependent{
						Kind:           internal.DroppedForeignKey,
						Name:           sp.ForeignKeys[j].Name,
						ColumnName:     conv.SpSchema[tableId].ColDefs[colId].Name,
						ReferTableName: conv.SpSchema[tableId].Name,
					})
				}
			} else {
				updatedFks = append(updatedFks, sp.ForeignKeys[j])
			}
		}

		sp.ForeignKeys = updatedFks
		conv.SpSchema[id] = sp
	}

	// remove check constraints that name the column, while its name is still known.
	removeCheckConstraintsReferencingColumn(conv, tableId, colId)

	//remove column from the table.
	removeColumnFromTableSchema(conv, tableId, colId)

}

// removeColumnFromCurrentTableSchema remove given column from table schema.
func removeColumnFromTableSchema(conv *internal.Conv, tableId string, colId string) {
	sp := conv.SpSchema[tableId]
	colName := sp.ColDefs[colId].Name

	spSeq := removeColumnFromSequence(conv.SpSequences, colId, tableId, sp.ColDefs[colId].AutoGen)

	sp = removeColumnFromSpannerColDefs(sp, colId)

	sp = removeColumnFromSpannerPK(sp, colId)

	sp = removeColumnFromSpannerSecondaryIndex(conv, tableId, sp, colId, colName)

	sp = removeForeignKeysUsingColumn(conv, tableId, sp, colId, colName)

	sp = removeColumnFromSpannerColNames(sp, colId)

	removeSpannerSchemaIssue(tableId, colId, conv)

	conv.SpSchema[tableId] = sp
	conv.SpSequences = spSeq

	// Remove the column from the ToSpanner mapping, as it is no longer migrated to Spanner.
	// Columns without a source column (e.g. synthetic PK) have no entry to remove.
	if conv.ToSpanner != nil {
		srcTable := conv.SrcSchema[tableId]
		if srcCol, ok := srcTable.ColDefs[colId]; ok {
			if nameAndCols, ok := conv.ToSpanner[srcTable.Name]; ok && nameAndCols.Cols != nil {
				delete(nameAndCols.Cols, srcCol.Name)
			}
		}
	}
}

// removeColumnFromSpannerColNames remove given column from ColNames.
func removeColumnFromSpannerColNames(sp ddl.CreateTable, colId string) ddl.CreateTable {

	for i, col := range sp.ColIds {
		if col == colId {
			sp.ColIds = utilities.Remove(sp.ColIds, i)
			break
		}
	}
	delete(sp.ColDefs, colId)
	return sp
}

// removeColumnFromSpannerPK remove given column from Primary Key List.
func removeColumnFromSpannerPK(sp ddl.CreateTable, colId string) ddl.CreateTable {

	for i, pk := range sp.PrimaryKeys {
		if pk.ColId == colId {
			sp.PrimaryKeys = utilities.RemovePk(sp.PrimaryKeys, i)
			break
		}
	}
	return sp
}

// removeColumnFromSpannerColDefs remove given column from Spanner ColDefs List.
func removeColumnFromSpannerColDefs(sp ddl.CreateTable, colId string) ddl.CreateTable {
	delete(sp.ColDefs, colId)
	return sp
}

// removeColumnFromSpannerSecondaryIndex drops every secondary index that has
// the column as a key column, frees its name and records it for the report. An
// index is not narrowed to its remaining keys, which would change what a
// UNIQUE index enforces or leave an index without keys. If the column is only
// a stored column of an index, it is removed from the stored columns and the
// index is kept.
func removeColumnFromSpannerSecondaryIndex(conv *internal.Conv, tableId string, sp ddl.CreateTable, colId, colName string) ddl.CreateTable {
	var kept []ddl.CreateIndex
	for _, index := range sp.Indexes {
		if slices.ContainsFunc(index.Keys, func(key ddl.IndexKey) bool { return key.ColId == colId }) {
			delete(conv.UsedNames, strings.ToLower(index.Name))
			recordDroppedDependent(conv, tableId, internal.DroppedDependent{Kind: internal.DroppedIndex, Name: index.Name, ColumnName: colName})
			continue
		}
		if i := slices.Index(index.StoredColumnIds, colId); i != -1 {
			index.StoredColumnIds = slices.Delete(slices.Clone(index.StoredColumnIds), i, i+1)
			if len(index.StoredColumnIds) == 0 {
				// An empty, non-nil list gives an empty STORING clause.
				index.StoredColumnIds = nil
			}
		}
		kept = append(kept, index)
	}
	sp.Indexes = kept
	return sp
}

// removeColumnFromSecondaryIndexKey remove given column from Spanner Secondary Schema Issue List.
func removeSpannerSchemaIssue(tableId string, colId string, conv *internal.Conv) {
	if conv.SchemaIssues != nil {
		if conv.SchemaIssues[tableId].ColumnLevelIssues != nil && conv.SchemaIssues[tableId].ColumnLevelIssues[colId] != nil {
			delete(conv.SchemaIssues[tableId].ColumnLevelIssues, colId)
		}
	}
}

// removeForeignKeysUsingColumn drops every foreign key of the table that has
// the column among its columns, frees its name and records it for the report.
// A foreign key constrains its columns together, so it is not narrowed to the
// remaining columns. Foreign keys that reference the column are dropped by
// RemoveColumn.
func removeForeignKeysUsingColumn(conv *internal.Conv, tableId string, sp ddl.CreateTable, colId, colName string) ddl.CreateTable {
	var kept []ddl.Foreignkey
	for _, fk := range sp.ForeignKeys {
		if slices.Contains(fk.ColIds, colId) {
			delete(conv.UsedNames, strings.ToLower(fk.Name))
			recordDroppedDependent(conv, tableId, internal.DroppedDependent{Kind: internal.DroppedForeignKey, Name: fk.Name, ColumnName: colName})
			continue
		}
		kept = append(kept, fk)
	}
	sp.ForeignKeys = kept
	return sp
}

// removeCheckConstraintsReferencingColumn drops the check constraints of the
// table that name the column, frees their names, and records them for the
// report with the same warning that schema creation gives for a check
// constraint whose column is not found.
func removeCheckConstraintsReferencingColumn(conv *internal.Conv, tableId, colId string) {
	sp := conv.SpSchema[tableId]
	if len(sp.CheckConstraints) == 0 {
		return
	}
	names, caseInsensitive := checkConstraintColumnNames(conv, tableId, colId)
	if len(names) == 0 {
		return
	}
	isPg := conv.SpDialect == constants.DIALECT_POSTGRESQL
	var kept []ddl.CheckConstraint
	var dropped []internal.InvalidCheckExp
	for _, cc := range sp.CheckConstraints {
		if checkExprReferencesNames(cc.Expr, names, caseInsensitive, isPg) {
			if cc.Name != "" {
				delete(conv.UsedNames, strings.ToLower(cc.Name))
			}
			dropped = append(dropped, internal.InvalidCheckExp{IssueType: internal.ColumnNotFound, Expression: cc.Expr})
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
		conv.InvalidCheckExp = map[string][]internal.InvalidCheckExp{}
	}
	conv.InvalidCheckExp[tableId] = append(conv.InvalidCheckExp[tableId], dropped...)
	if conv.SchemaIssues != nil {
		tableIssues := conv.SchemaIssues[tableId]
		if !utilities.IsSchemaIssuePresent(tableIssues.TableLevelIssues, internal.ColumnNotFound) {
			tableIssues.TableLevelIssues = append(tableIssues.TableLevelIssues, internal.ColumnNotFound)
		}
		conv.SchemaIssues[tableId] = tableIssues
	}
}

// recordDroppedDependent records an index or foreign key of the table that was
// dropped with a deleted column, so the report can show it, and adds the table
// level issue so it is counted.
func recordDroppedDependent(conv *internal.Conv, tableId string, d internal.DroppedDependent) {
	if conv.DroppedDependents == nil {
		conv.DroppedDependents = map[string][]internal.DroppedDependent{}
	}
	conv.DroppedDependents[tableId] = append(conv.DroppedDependents[tableId], d)
	if conv.SchemaIssues != nil {
		tableIssues := conv.SchemaIssues[tableId]
		if !utilities.IsSchemaIssuePresent(tableIssues.TableLevelIssues, internal.DependentObjectDropped) {
			tableIssues.TableLevelIssues = append(tableIssues.TableLevelIssues, internal.DependentObjectDropped)
		}
		conv.SchemaIssues[tableId] = tableIssues
	}
}

func removeColumnFromSequence(spSeq map[string]ddl.Sequence, colId string, tableId string, autoGen ddl.AutoGenCol) map[string]ddl.Sequence {
	if autoGen.GenerationType == constants.SEQUENCE {
		seqName := getSequenceId(autoGen.Name, spSeq)
		columns := spSeq[seqName].ColumnsUsingSeq[tableId]
		for i, col := range columns {
			if col == colId {
				columns = append(columns[:i], columns[i+1:]...)
				break
			}
		}
		spSeq[seqName].ColumnsUsingSeq[tableId] = columns
	}
	return spSeq
}
