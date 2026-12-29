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
	"errors"
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/schema"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/spanner/ddl"
	"github.com/stretchr/testify/assert"
)

type stubSeqPartInfoSchema struct {
	InfoSchema
	triggers    map[string]map[string]string
	triggersErr error
	partCols    map[string][]string
	partErr     error
}

func (s stubSeqPartInfoSchema) GetSequenceTriggers(conv *internal.Conv) (map[string]map[string]string, error) {
	return s.triggers, s.triggersErr
}

func (s stubSeqPartInfoSchema) GetRangePartitionKeyColumns(conv *internal.Conv) (map[string][]string, error) {
	return s.partCols, s.partErr
}

func TestResolveSequenceTableCollisions(t *testing.T) {
	t.Run("no-op when no sequences or no collision", func(t *testing.T) {
		conv := internal.MakeConv()
		resolveSequenceTableCollisions(conv)

		conv.SrcSchema["t1"] = schema.Table{
			Id:     "t1",
			Name:   "ORDERS",
			ColIds: []string{"c1"},
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "ID", AutoGen: ddl.AutoGenCol{Name: "ORDERS_SEQ", GenerationType: constants.SEQUENCE}},
			},
		}
		conv.SrcSequences["s1"] = ddl.Sequence{Id: "s1", Name: "ORDERS_SEQ"}
		resolveSequenceTableCollisions(conv)
		assert.Equal(t, "ORDERS_SEQ", conv.SrcSequences["s1"].Name)
		assert.Equal(t, "ORDERS_SEQ", conv.SrcSchema["t1"].ColDefs["c1"].AutoGen.Name)
	})

	t.Run("renames colliding sequence via GetSpannerValidName without stealing non-colliding sequence names", func(t *testing.T) {
		conv := internal.MakeConv()
		conv.SrcSchema["t1"] = schema.Table{
			Id:     "t1",
			Name:   "ORDERS",
			ColIds: []string{"c1", "c2"},
			ColDefs: map[string]schema.Column{
				"c1": {Id: "c1", Name: "ID", AutoGen: ddl.AutoGenCol{Name: "ORDERS", GenerationType: constants.SEQUENCE}},
				"c2": {Id: "c2", Name: "ALT_ID", AutoGen: ddl.AutoGenCol{Name: "ORDERS_1", GenerationType: constants.SEQUENCE}},
			},
		}
		// Sequence "ORDERS" collides with table "ORDERS"; sequence "ORDERS_1" does not collide
		// and must keep its name rather than being stolen when "ORDERS" is renamed.
		conv.SrcSequences["s1"] = ddl.Sequence{Id: "s1", Name: "ORDERS"}
		conv.SrcSequences["s2"] = ddl.Sequence{Id: "s2", Name: "ORDERS_1"}

		resolveSequenceTableCollisions(conv)

		assert.Equal(t, "ORDERS_1", conv.SrcSequences["s2"].Name)
		assert.Equal(t, "ORDERS_2", conv.SrcSequences["s1"].Name)
		assert.Equal(t, "ORDERS_2", conv.SrcSchema["t1"].ColDefs["c1"].AutoGen.Name)
		assert.Equal(t, "ORDERS_1", conv.SrcSchema["t1"].ColDefs["c2"].AutoGen.Name)
	})
}

func TestAnnotateSequenceTriggersAndRangePartitions(t *testing.T) {
	conv := internal.MakeConv()
	conv.SrcSchema["t1"] = schema.Table{
		Id:           "t1",
		Name:         "EVENTS",
		ColIds:       []string{"c1", "c2"},
		ColNameIdMap: map[string]string{"ID": "c1", "EVENT_TS": "c2"},
		ColDefs: map[string]schema.Column{
			"c1": {Id: "c1", Name: "ID"},
			"c2": {Id: "c2", Name: "EVENT_TS"},
		},
	}

	stub := stubSeqPartInfoSchema{
		triggers: map[string]map[string]string{
			"EVENTS": {"id": "TRG_EVENTS_BI", "MISSING": "TRG_IGNORE"},
		},
		partCols: map[string][]string{
			"EVENTS": {"EVENT_TS", "MISSING"},
		},
	}

	annotateSequenceTriggers(conv, stub)
	annotateRangePartitions(conv, stub)

	assert.Equal(t, "TRG_EVENTS_BI", conv.SrcSchema["t1"].ColDefs["c1"].SequenceTrigger)
	assert.True(t, conv.SrcSchema["t1"].ColDefs["c2"].IsRangePartitionKey)

	// Errors from providers are logged and ignored without panicking or mutating existing annotations.
	errStub := stubSeqPartInfoSchema{
		triggersErr: errors.New("permission denied"),
		partErr:     errors.New("permission denied"),
	}
	annotateSequenceTriggers(conv, errStub)
	annotateRangePartitions(conv, errStub)
	assert.Equal(t, "TRG_EVENTS_BI", conv.SrcSchema["t1"].ColDefs["c1"].SequenceTrigger)
	assert.True(t, conv.SrcSchema["t1"].ColDefs["c2"].IsRangePartitionKey)
}
