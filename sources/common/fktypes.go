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

package common

import (
	"sort"
	"strings"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
)

// fkCol identifies a column of a Spanner table.
type fkCol struct{ tableId, colId string }

// fkTypeChange is a planned change of a column's type, with the column issue
// that explains it: ForeignKeyTypeAligned for a referencing column that gets
// the type of the column it references, or NumericPKNotSupported for a
// referenced NUMERIC unique key column that is mapped to varchar.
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
// in foreign keys) or such a varchar. The values of a referencing column are
// values of the referenced column, so they fit its type. In the PostgreSQL
// dialect, a referenced NUMERIC column that is a key of a unique index is
// mapped to varchar, as a NUMERIC primary key column is, so that the foreign
// key can reference it. Changes are repeated until no foreign key can be
// fixed, so they reach multi-hop chains. Auto-generated (IDENTITY, SEQUENCE)
// and generated columns are not changed, and a foreign key is fixed only if all
// of its columns can be.
//
// Foreign keys that are still invalid are dropped, with a
// ForeignKeyTypeMismatch issue on their referencing columns. Then column
// changes that no remaining foreign key needs are reverted, stale column issues
// are updated, PostgreSQL indexes skipped because of a NUMERIC key column that
// is no longer NUMERIC are restored and the row size is checked again.
//
// For a full conversion, restoredTableId is "" and all foreign keys are
// considered. When a table is restored, only the foreign keys from or to that
// table, and the foreign keys on columns changed here, are considered.
func alignForeignKeyColumnTypes(conv *internal.Conv, toddl ToDdl, tableIds []string, restoredTableId string) {
	a := &fkTypeAligner{
		conv:            conv,
		toddl:           toddl,
		tableIds:        tableIds,
		restoredTableId: restoredTableId,
		initial:         make(map[fkCol]ddl.Type),
		reason:          make(map[fkCol]internal.SchemaIssue),
	}
	a.align()
	a.dropInvalidForeignKeys()
	a.revertUnneededChanges()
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

// pairs returns the referencing and referenced columns of fk, or false if a
// table or column is missing (such foreign keys are left to ResolveRefs).
func (a *fkTypeAligner) pairs(tableId string, fk ddl.Foreignkey) ([][2]fkCol, bool) {
	if len(fk.ColIds) == 0 || len(fk.ColIds) != len(fk.ReferColumnIds) {
		return nil, false
	}
	var pairs [][2]fkCol
	for i, colId := range fk.ColIds {
		child, parent := fkCol{tableId, colId}, fkCol{fk.ReferTableId, fk.ReferColumnIds[i]}
		if !a.exists(child) || !a.exists(parent) {
			return nil, false
		}
		pairs = append(pairs, [2]fkCol{child, parent})
	}
	return pairs, true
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

// valid reports whether Spanner accepts fk with the current column types. A
// foreign key with a missing table or column is reported as valid: it is not
// a type problem.
func (a *fkTypeAligner) valid(tableId string, fk ddl.Foreignkey) bool {
	pairs, ok := a.pairs(tableId, fk)
	if !ok {
		return true
	}
	for _, p := range pairs {
		if !a.match(a.typeOf(p[0]), a.typeOf(p[1])) {
			return false
		}
	}
	return true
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

// isUniqueIndexKey reports whether column c is a key column of a unique
// source index of its table.
func (a *fkTypeAligner) isUniqueIndexKey(c fkCol) bool {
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
		if a.isUniqueIndexKey(parent) && a.changeable(parent) {
			return ddl.Type{Name: ddl.String, Len: ddl.MaxLength}, true, true
		}
	case ddl.String:
		if a.holdsNumbers(parent) {
			return t, false, true
		}
	}
	return ddl.Type{}, false, false
}

// plan returns the column type changes that make fk valid, or false if there
// are none: a foreign key is fixed only if all of its columns can be.
func (a *fkTypeAligner) plan(tableId string, fk ddl.Foreignkey) (map[fkCol]fkTypeChange, bool) {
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
		if a.typeOf(c) != t {
			plan[c] = fkTypeChange{t, reason}
		}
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
	for _, p := range pairs {
		if !a.match(typeOf(p[0]), typeOf(p[1])) {
			return nil, false
		}
	}
	return plan, true
}

// conflicts reports whether plan gives a referencing column a type other than
// the one another foreign key on that column needs: such a column references
// columns of different types, and changing it would only move the mismatch
// (or change it back and forth).
func (a *fkTypeAligner) conflicts(plan map[fkCol]fkTypeChange) bool {
	conflict := false
	a.forEachForeignKey(func(tableId string, fk ddl.Foreignkey) {
		pairs, ok := a.pairs(tableId, fk)
		if !ok {
			return
		}
		for _, p := range pairs {
			ch, planned := plan[p[0]]
			if !planned || ch.reason != internal.ForeignKeyTypeAligned || p[1] == p[0] {
				continue
			}
			parentType := a.typeOf(p[1])
			if pch, ok := plan[p[1]]; ok {
				parentType = pch.t
			}
			if a.match(ch.t, parentType) {
				continue
			}
			if t, _, ok := a.target(p[1], parentType); ok && t.Name != ch.t.Name {
				conflict = true
			}
		}
	})
	return conflict
}

// align changes column types until no more foreign keys can be fixed. Each
// pass fixes the foreign keys it can given the current types, so a change
// reaches the foreign keys that reference the changed column in a later pass.
// The number of passes is bounded, so cycles cannot make it loop.
func (a *fkTypeAligner) align() {
	maxPasses := 1
	a.forEachForeignKey(func(_ string, fk ddl.Foreignkey) { maxPasses += len(fk.ColIds) })
	for pass := 0; pass < maxPasses; pass++ {
		changed := false
		a.forEachForeignKey(func(tableId string, fk ddl.Foreignkey) {
			if a.valid(tableId, fk) {
				return
			}
			plan, ok := a.plan(tableId, fk)
			if !ok || len(plan) == 0 || a.conflicts(plan) {
				return
			}
			for c, ch := range plan {
				if _, ok := a.initial[c]; !ok {
					a.initial[c] = a.typeOf(c)
				}
				a.setType(c, ch.t)
				a.reason[c] = ch.reason
			}
			changed = true
		})
		if !changed {
			return
		}
	}
}

// dropInvalidForeignKeys drops the foreign keys in scope that Spanner would
// still reject, adds a ForeignKeyTypeMismatch issue to their mismatched
// referencing columns, removes their table-level foreign key issues and frees
// their names.
func (a *fkTypeAligner) dropInvalidForeignKeys() {
	for _, tableId := range a.tableIds {
		spTable, ok := a.conv.SpSchema[tableId]
		if !ok {
			continue
		}
		var kept []ddl.Foreignkey
		dropped := false
		for _, fk := range spTable.ForeignKeys {
			if !a.inScope(tableId, fk) || a.valid(tableId, fk) {
				kept = append(kept, fk)
				continue
			}
			pairs, _ := a.pairs(tableId, fk)
			for _, p := range pairs {
				if !a.match(a.typeOf(p[0]), a.typeOf(p[1])) {
					addColumnIssue(a.conv, tableId, p[0].colId, internal.ForeignKeyTypeMismatch)
				}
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
	}
}

// removeForeignKeyIssues removes one instance of each table-level issue that
// CvtForeignKeysHelper added for fk.
func (a *fkTypeAligner) removeForeignKeyIssues(tableId string, fk ddl.Foreignkey) {
	srcFk, err := internal.GetSrcFkFromId(a.conv.SrcSchema[tableId].ForeignKeys, fk.Id)
	if err != nil {
		return
	}
	tableIssues := a.conv.SchemaIssues[tableId]
	issues := tableIssues.TableLevelIssues
	onDelete, onUpdate := strings.ToUpper(srcFk.OnDelete), strings.ToUpper(srcFk.OnUpdate)
	if onDelete != "" && onDelete != constants.FK_NO_ACTION && onDelete != constants.FK_CASCADE {
		issues = removeSchemaIssue(issues, internal.ForeignKeyOnDelete)
	}
	if onUpdate != "" && onUpdate != constants.FK_NO_ACTION {
		issues = removeSchemaIssue(issues, internal.ForeignKeyOnUpdate)
	}
	if srcFk.IsDeferrable {
		issues = removeSchemaIssue(issues, internal.ForeignKeyDeferrableNotSupported)
	}
	tableIssues.TableLevelIssues = issues
	a.conv.SchemaIssues[tableId] = tableIssues
}

// removeForeignKeyActionIssue removes the ForeignKeyActionNotSupported issue
// of a table when none of its remaining foreign keys needs it.
func (a *fkTypeAligner) removeForeignKeyActionIssue(tableId string) {
	for _, fk := range a.conv.SpSchema[tableId].ForeignKeys {
		srcFk, err := internal.GetSrcFkFromId(a.conv.SrcSchema[tableId].ForeignKeys, fk.Id)
		if err != nil || srcFk.OnDelete == "" || srcFk.OnUpdate == "" {
			return
		}
	}
	tableIssues := a.conv.SchemaIssues[tableId]
	for findSchemaIssue(tableIssues.TableLevelIssues, internal.ForeignKeyActionNotSupported) != -1 {
		tableIssues.TableLevelIssues = removeSchemaIssue(tableIssues.TableLevelIssues, internal.ForeignKeyActionNotSupported)
	}
	a.conv.SchemaIssues[tableId] = tableIssues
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

// revertUnneededChanges gives back their original type to changed columns
// that no remaining foreign key needs, e.g. a column changed for a foreign key
// that was dropped.
func (a *fkTypeAligner) revertUnneededChanges() {
	for reverted := true; reverted; {
		reverted = false
		for _, c := range a.changedColumns() {
			current := a.typeOf(c)
			a.setType(c, a.initial[c])
			stillValid := true
			a.forEachForeignKey(func(tableId string, fk ddl.Foreignkey) {
				if stillValid && !a.valid(tableId, fk) {
					stillValid = false
				}
			})
			if stillValid {
				reverted = true
			} else {
				a.setType(c, current)
			}
		}
	}
}

// updateColumnIssues updates the issues of each changed column: the issues of
// its original type mapping no longer apply, and an issue explains the change.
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
			if migrated[srcIndex.Id] {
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
			if restore && !unsupported {
				spTable.Indexes = append(spTable.Indexes, CvtIndexHelper(a.conv, tableId, srcIndex, spTable.ColIds, spTable.ColDefs))
				migrated[srcIndex.Id] = true
			}
		}
		a.conv.SpSchema[tableId] = spTable
	}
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
