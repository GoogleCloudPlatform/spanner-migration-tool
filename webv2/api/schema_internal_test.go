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

package api

import (
	"testing"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/common/constants"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/internal"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/session"
	"github.com/GoogleCloudPlatform/spanner-migration-tool/webv2/types"
	"github.com/stretchr/testify/assert"
)

func TestHasCycleCheckDfs(t *testing.T) {
	tests := []struct {
		name     string
		graph    map[string][]string
		start    string
		parent   string
		visited  map[string]bool
		expected bool
	}{
		{
			name: "No cycle in simple graph",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"A", "C"},
				"C": {"B"},
			},
			start:    "A",
			parent:   "",
			visited:  make(map[string]bool),
			expected: false,
		},
		{
			name: "Cycle in simple graph",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"A", "C"},
				"C": {"B", "A"},
			},
			start:    "A",
			parent:   "",
			visited:  make(map[string]bool),
			expected: true,
		},
		{
			name: "No cycle in disconnected graph",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"A"},
				"C": {"D"},
				"D": {"C"},
			},
			start:    "A",
			parent:   "",
			visited:  make(map[string]bool),
			expected: false,
		},
		{
			name: "Cycle in disconnected graph",
			graph: map[string][]string{
				"A": {"B"},
				"B": {"A"},
				"C": {"D", "E"},
				"E": {"D"},
			},
			start:    "C",
			parent:   "",
			visited:  make(map[string]bool),
			expected: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := hasCycleCheckDfs(tt.start, tt.parent, tt.graph, tt.visited)
			if result != tt.expected {
				t.Errorf("Expected %v, got %v", tt.expected, result)
			}
		})
	}
}

func TestHasShardIdPrimaryKeyRule(t *testing.T) {
	origState := *session.GetSessionState()
	defer func() {
		*session.GetSessionState() = origState
	}()

	trueVal := &types.ShardIdPrimaryKey{AddedAtTheStart: true}
	tests := []struct {
		name         string
		rules        []internal.Rule
		wantFound    bool
		wantAtStart  bool
	}{
		{
			name:        "typed ShardIdPrimaryKey struct",
			rules:       []internal.Rule{{Type: constants.AddShardIdPrimaryKey, Data: types.ShardIdPrimaryKey{AddedAtTheStart: true}}},
			wantFound:   true,
			wantAtStart: true,
		},
		{
			name:        "pointer to ShardIdPrimaryKey struct",
			rules:       []internal.Rule{{Type: constants.AddShardIdPrimaryKey, Data: trueVal}},
			wantFound:   true,
			wantAtStart: true,
		},
		{
			name:        "JSON-decoded map with AddedAtTheStart true",
			rules:       []internal.Rule{{Type: constants.AddShardIdPrimaryKey, Data: map[string]interface{}{"AddedAtTheStart": true}}},
			wantFound:   true,
			wantAtStart: true,
		},
		{
			name:        "JSON-decoded map with AddedAtTheStart false",
			rules:       []internal.Rule{{Type: constants.AddShardIdPrimaryKey, Data: map[string]interface{}{"AddedAtTheStart": false}}},
			wantFound:   true,
			wantAtStart: false,
		},
		{
			name:        "malformed rule skipped and subsequent valid rule decoded",
			rules:       []internal.Rule{{Type: constants.AddShardIdPrimaryKey, Data: (*types.ShardIdPrimaryKey)(nil)}, {Type: constants.AddShardIdPrimaryKey, Data: make(chan int)}, {Type: constants.AddShardIdPrimaryKey, Data: map[string]interface{}{"AddedAtTheStart": "not-a-bool"}}, {Type: constants.AddShardIdPrimaryKey, Data: map[string]interface{}{"AddedAtTheStart": true}}},
			wantFound:   true,
			wantAtStart: true,
		},
		{
			name:        "no shard id rule present",
			rules:       []internal.Rule{{Type: constants.GlobalDataTypeChange}},
			wantFound:   false,
			wantAtStart: false,
		},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			sessionState := session.GetSessionState()
			sessionState.Conv = internal.MakeConv()
			sessionState.Conv.Rules = tc.rules
			found, atStart := hasShardIdPrimaryKeyRule()
			assert.Equal(t, tc.wantFound, found)
			assert.Equal(t, tc.wantAtStart, atStart)
		})
	}
}
