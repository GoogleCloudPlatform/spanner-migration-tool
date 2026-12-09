// Copyright 2024 Google LLC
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

package internal

import (
	"sync"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

func TestGenerateIdSuffix(t *testing.T) {
	var wg sync.WaitGroup
	tests := []struct {
		number     int
		expected string
	}{
		{10000, "10000"},
		{20000, "30000"},
		{10000, "40000"},
	}
	counter := Counter{}
	for _, tc := range tests {
		// Call GenerateIdSuffix n number of times parallely. 
		for i := 0; i < tc.number; i++ {
			// Increment the WaitGroup counter.
			wg.Add(1)
			go func() {
				counter.GenerateIdSuffix()
				// Decrement the counter when the goroutine completes.
				defer wg.Done()
			}()
		}
		// Wait for all Go routines in the tc to complete
        wg.Wait()
		// Assert that the counter is actually incremented to n.
		assert.Equal(t, tc.expected, counter.ObjectId)
	}
}

// PGNumericSkippedIndexes returns only the indexes that were skipped because a
// key column is NUMERIC on a PostgreSQL-dialect database, not indexes missing
// from the Spanner schema for another reason.
func TestPGNumericSkippedIndexes(t *testing.T) {
	makeConv := func(dialect string, amountType ddl.Type) *Conv {
		conv := MakeConv()
		conv.SpDialect = dialect
		conv.SrcSchema["t1"] = schema.Table{
			Name:   "items",
			Id:     "t1",
			ColIds: []string{"c1", "c2", "c3", "c4"},
			ColDefs: map[string]schema.Column{
				"c1": {Name: "id", Id: "c1", Type: schema.Type{Name: "int"}},
				"c2": {Name: "amount", Id: "c2", Type: schema.Type{Name: "decimal"}},
				"c3": {Name: "dropped", Id: "c3", Type: schema.Type{Name: "int"}},
				"c4": {Name: "tax", Id: "c4", Type: schema.Type{Name: "decimal"}},
			},
			Indexes: []schema.Index{
				// Skipped because amount (and tax) is NUMERIC.
				{Id: "i1", Name: "amount_ix", Keys: []schema.Key{{ColId: "c2"}}},
				{Id: "i2", Name: "amount_tax_ix", Keys: []schema.Key{{ColId: "c2"}, {ColId: "c4"}}},
				// Missing because its other key column was dropped.
				{Id: "i3", Name: "amount_dropped_ix", Keys: []schema.Key{{ColId: "c2"}, {ColId: "c3"}}},
				// Migrated.
				{Id: "i4", Name: "id_ix", Keys: []schema.Key{{ColId: "c1"}}},
				// Missing, without a NUMERIC key column.
				{Id: "i5", Name: "id_dropped_ix", Keys: []schema.Key{{ColId: "c1"}, {ColId: "c3"}}},
				// Disabled in the source database.
				{Id: "i6", Name: "amount_disabled_ix", Keys: []schema.Key{{ColId: "c2"}}},
				// Promoted to the primary key.
				{Id: "i7", Name: "id_amount_uk", Unique: true, Keys: []schema.Key{{ColId: "c1"}, {ColId: "c2"}}},
			},
			DisabledIndexes: []string{"amount_disabled_ix"},
		}
		conv.SpSchema["t1"] = ddl.CreateTable{
			Name:   "items",
			Id:     "t1",
			ColIds: []string{"c1", "c2", "c4"},
			ColDefs: map[string]ddl.ColumnDef{
				"c1": {Name: "id", Id: "c1", T: ddl.Type{Name: ddl.Int64}},
				"c2": {Name: "amount", Id: "c2", T: amountType},
				"c4": {Name: "tax", Id: "c4", T: amountType},
			},
			PrimaryKeys: []ddl.IndexKey{{ColId: "c1"}, {ColId: "c2"}},
			Indexes:     []ddl.CreateIndex{{Id: "i4", Name: "id_ix", TableId: "t1", Keys: []ddl.IndexKey{{ColId: "c1"}}}},
		}
		conv.UniquePKey["t1"] = []string{"c1", "c2"}
		return conv
	}
	names := func(indexes []schema.Index) []string {
		var l []string
		for _, index := range indexes {
			l = append(l, index.Name)
		}
		return l
	}

	conv := makeConv(constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.Numeric})
	assert.Equal(t, []string{"amount_ix", "amount_tax_ix"}, names(PGNumericSkippedIndexes(conv, "t1")))

	// The columns are no longer NUMERIC, e.g. their type was changed later.
	conv = makeConv(constants.DIALECT_POSTGRESQL, ddl.Type{Name: ddl.String, Len: ddl.MaxLength})
	assert.Empty(t, PGNumericSkippedIndexes(conv, "t1"))

	// Indexes on NUMERIC columns are supported in the GoogleSQL dialect.
	conv = makeConv(constants.DIALECT_GOOGLESQL, ddl.Type{Name: ddl.Numeric})
	assert.Empty(t, PGNumericSkippedIndexes(conv, "t1"))

	// An unknown table has no skipped indexes.
	assert.Empty(t, PGNumericSkippedIndexes(conv, "t2"))
}
