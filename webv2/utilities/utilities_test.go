// Copyright 2025 Google LLC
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

package utilities

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/session"
	"github.com/stretchr/testify/assert"
)

func TestUpdateDataType(t *testing.T) {
	tableId := "t1"
	colId := "c1"

	testCases := []struct {
		name     string
		driver   string
		source   string
		dialect  string
		srcCol   schema.Column
		spColDef ddl.ColumnDef
		newType  string
		wantType ddl.Type
		wantOpts map[string]string
		wantErr  bool
		errText  string
	}{
		{
			name:     "MySQL type update",
			driver:   constants.MYSQL,
			source:   constants.MYSQL,
			dialect:  constants.DIALECT_GOOGLESQL,
			srcCol:   schema.Column{Name: "col1", Type: schema.Type{Name: "int"}},
			spColDef: ddl.ColumnDef{Name: "col1", T: ddl.Type{Name: ddl.Int64}},
			newType:  "STRING",
			wantType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength},
			wantErr:  false,
		},
		{
			name:     "Cassandra type update with options",
			driver:   constants.CASSANDRA,
			source:   constants.CASSANDRA,
			dialect:  constants.DIALECT_GOOGLESQL,
			srcCol:   schema.Column{Name: "col1", Type: schema.Type{Name: "uuid"}},
			spColDef: ddl.ColumnDef{Name: "col1", T: ddl.Type{Name: ddl.String, Len: 36}},
			newType:  "TEXT",
			wantType: ddl.Type{Name: ddl.String, Len: ddl.MaxLength},
			wantOpts: map[string]string{"cassandra_type": "uuid"},
			wantErr:  false,
		},
		{
			name:     "Error from GetType",
			driver:   "unsupported",
			source:   "unsupported",
			dialect:  constants.DIALECT_GOOGLESQL,
			srcCol:   schema.Column{Name: "col1", Type: schema.Type{Name: "int"}},
			spColDef: ddl.ColumnDef{Name: "col1", T: ddl.Type{Name: ddl.Int64}},
			newType:  "STRING",
			wantErr:  true,
			errText:  "driver : 'unsupported' is not supported",
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			sessionState := session.GetSessionState()
			sessionState.Driver = tc.driver

			conv := &internal.Conv{
				SpSchema:  map[string]ddl.CreateTable{tableId: {Id: tableId, Name: "t1", ColDefs: map[string]ddl.ColumnDef{colId: tc.spColDef}}},
				SrcSchema: map[string]schema.Table{tableId: {Id: tableId, Name: "t1", ColDefs: map[string]schema.Column{colId: tc.srcCol}, ColIds: []string{colId}}},
				SchemaIssues: map[string]internal.TableIssues{
					tableId: {ColumnLevelIssues: make(map[string][]internal.SchemaIssue)},
				},
				SpDialect: tc.dialect,
				Source:    tc.source,
			}

			err := UpdateDataType(conv, tc.newType, tableId, colId)

			if tc.wantErr {
				assert.Error(t, err)
				assert.Contains(t, err.Error(), tc.errText)
			} else {
				assert.NoError(t, err)
				updatedColDef := conv.SpSchema[tableId].ColDefs[colId]
				assert.Equal(t, tc.wantType, updatedColDef.T)
				if tc.wantOpts != nil {
					assert.Equal(t, tc.wantOpts, updatedColDef.Opts)
				}
			}
		})
	}
}

func TestIsParent(t *testing.T) {
	testCases := []struct {
		name             string
		tableId          string
		spSchema         map[string]ddl.CreateTable
		expectedIsParent bool
		expectedChildIds []string
	}{
		{
			name:    "Table is a parent to one child",
			tableId: "t1",
			spSchema: map[string]ddl.CreateTable{
				"t1": {Id: "t1", Name: "parent"},
				"t2": {Id: "t2", Name: "child", ParentTable: ddl.InterleavedParent{Id: "t1"}},
			},
			expectedIsParent: true,
			expectedChildIds: []string{"t2"},
		},
		{
			name:    "Table is a parent to multiple children",
			tableId: "t1",
			spSchema: map[string]ddl.CreateTable{
				"t1": {Id: "t1", Name: "parent"},
				"t2": {Id: "t2", Name: "child1", ParentTable: ddl.InterleavedParent{Id: "t1"}},
				"t3": {Id: "t3", Name: "child2", ParentTable: ddl.InterleavedParent{Id: "t1"}},
			},
			expectedIsParent: true,
			expectedChildIds: []string{"t2", "t3"},
		},
		{
			name:    "Table is not a parent",
			tableId: "t2",
			spSchema: map[string]ddl.CreateTable{
				"t1": {Id: "t1", Name: "parent"},
				"t2": {Id: "t2", Name: "not_a_parent", ParentTable: ddl.InterleavedParent{Id: "t1"}},
			},
			expectedIsParent: false,
			expectedChildIds: nil,
		},
	}

	for _, tc := range testCases {
		t.Run(tc.name, func(t *testing.T) {
			session.GetSessionState().Conv = &internal.Conv{SpSchema: tc.spSchema}
			isParent, childIds := IsParent(tc.tableId)
			assert.Equal(t, tc.expectedIsParent, isParent)
			assert.ElementsMatch(t, tc.expectedChildIds, childIds)
		})
	}
}

func TestRemoveFk_ClearsDeferrableAndActionIssuesOnce(t *testing.T) {
	srcTable := schema.Table{
		Id:   "t2",
		Name: "child",
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_DEF_1", OnDelete: constants.FK_SET_NULL, OnUpdate: constants.FK_NO_ACTION, IsDeferrable: true},
			{Id: "fk2", Name: "FK_DEF_2", OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION, IsDeferrable: true},
		},
	}
	spFks := []ddl.Foreignkey{
		{Id: "fk1", Name: "FK_DEF_1", OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
		{Id: "fk2", Name: "FK_DEF_2", OnDelete: constants.FK_NO_ACTION, OnUpdate: constants.FK_NO_ACTION},
	}

	sessionState := session.GetSessionState()
	sessionState.Conv = &internal.Conv{
		SrcSchema: map[string]schema.Table{"t2": srcTable},
		SchemaIssues: map[string]internal.TableIssues{
			"t2": {
				TableLevelIssues: []internal.SchemaIssue{
					internal.ForeignKeyOnDelete,
					internal.ForeignKeyDeferrableNotSupported,
					internal.ForeignKeyDeferrableNotSupported,
				},
			},
		},
	}

	updatedFks, err := RemoveFk(spFks, "fk1", srcTable, "t2")
	assert.NoError(t, err)
	assert.Equal(t, 1, len(updatedFks))
	assert.Equal(t, "fk2", updatedFks[0].Id)
	assert.Equal(t, []internal.SchemaIssue{internal.ForeignKeyDeferrableNotSupported}, sessionState.Conv.SchemaIssues["t2"].TableLevelIssues)
}

func TestRemoveFk_DoesNotMutateInputSlice(t *testing.T) {
	srcTable := schema.Table{
		Id: "t1",
		ForeignKeys: []schema.ForeignKey{
			{Id: "fk1", Name: "FK_1"},
			{Id: "fk2", Name: "FK_2"},
			{Id: "fk3", Name: "FK_3"},
		},
	}
	spFks := []ddl.Foreignkey{{Id: "fk1", Name: "FK_1"}, {Id: "fk2", Name: "FK_2"}, {Id: "fk3", Name: "FK_3"}}
	session.GetSessionState().Conv = &internal.Conv{
		SrcSchema:    map[string]schema.Table{"t1": srcTable},
		SchemaIssues: map[string]internal.TableIssues{"t1": {}},
	}

	updatedFks, err := RemoveFk(spFks, "fk1", srcTable, "t1")
	assert.NoError(t, err)
	assert.Equal(t, []ddl.Foreignkey{{Id: "fk2", Name: "FK_2"}, {Id: "fk3", Name: "FK_3"}}, updatedFks)
	// The caller's slice (which may still be ranged over) must be left unchanged.
	assert.Equal(t, []ddl.Foreignkey{{Id: "fk1", Name: "FK_1"}, {Id: "fk2", Name: "FK_2"}, {Id: "fk3", Name: "FK_3"}}, spFks)
}

func TestRemoveSchemaIssues_RemovesUniqueIndexPrimaryKeyVariants(t *testing.T) {
	assert.Equal(t, []internal.SchemaIssue{internal.Widened},
		RemoveSchemaIssues([]internal.SchemaIssue{internal.Widened, internal.UniqueIndexPrimaryKey}))
	assert.Equal(t, []internal.SchemaIssue{internal.Widened},
		RemoveSchemaIssues([]internal.SchemaIssue{internal.Widened, internal.UniqueIndexPrimaryKeyNullable}))
	assert.Equal(t, []internal.SchemaIssue{internal.Widened},
		RemoveSchemaIssues([]internal.SchemaIssue{internal.Widened, internal.UniqueIndexPrimaryKeyNullable, internal.InterleavedNotInOrder}))
}
