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

package store

import (
	"context"
	"fmt"

	"cloud.google.com/go/spanner"
)

// Store saves and loads Migration Core's own state in its internal state database.
type Store struct {
	client *spanner.Client
}

// Open connects to the state database, which SetUpStateDatabase must have set up already.
// Call Close when done.
func Open(ctx context.Context, projectID, instanceID, databaseID string) (*Store, error) {
	dbPath := fmt.Sprintf("projects/%s/instances/%s/databases/%s", projectID, instanceID, databaseID)
	client, err := spanner.NewClient(ctx, dbPath)
	if err != nil {
		return nil, fmt.Errorf("open state database %s: %w", dbPath, err)
	}
	return &Store{client: client}, nil
}

// Close closes the connection to the state database.
func (s *Store) Close() {
	s.client.Close()
}
