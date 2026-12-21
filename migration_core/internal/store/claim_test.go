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
	"encoding/json"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func TestClaimSpecValidation(t *testing.T) {
	t.Parallel()
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	tests := []struct {
		name string
		spec ClaimSpec
		want string
	}{
		{"MissingMigrationID", ClaimSpec{RequestID: "r", Type: "t", RequestHash: "h", Now: t0, StepDeadline: t0.Add(time.Minute)}, "MISSING_MIGRATION_ID"},
		{"MissingRequestID", ClaimSpec{MigrationID: "m", Type: "t", RequestHash: "h", Now: t0, StepDeadline: t0.Add(time.Minute)}, "MISSING_REQUEST_ID"},
		{"MissingType", ClaimSpec{MigrationID: "m", RequestID: "r", RequestHash: "h", Now: t0, StepDeadline: t0.Add(time.Minute)}, "MISSING_OPERATION_TYPE"},
		{"MissingHash", ClaimSpec{MigrationID: "m", RequestID: "r", Type: "t", Now: t0, StepDeadline: t0.Add(time.Minute)}, "MISSING_REQUEST_HASH"},
		{"MissingNow", ClaimSpec{MigrationID: "m", RequestID: "r", Type: "t", RequestHash: "h", StepDeadline: t0.Add(time.Minute)}, "MISSING_NOW"},
		{"PastDeadline", ClaimSpec{MigrationID: "m", RequestID: "r", Type: "t", RequestHash: "h", Now: t0, StepDeadline: t0}, "INVALID_STEP_DEADLINE"},
	}

	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			if err := validateClaimSpec(tc.spec); appErrCode(err) != tc.want {
				t.Errorf("validateClaimSpec() code = %q (err=%v), want %q", appErrCode(err), err, tc.want)
			}
		})
	}
}

func TestSpannerStoreClaimContractOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)

	seed := func(t *testing.T, st *SpannerStore, id string) {
		t.Helper()
		if _, err := st.Create(t.Context(), sampleMigration(id, "10.0.0.1", t0)); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	t.Run("ClaimReplayConflictAndSucceededReplay", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_claim")
		seed(t, st, "mig-1")

		res, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-1", RequestID: "req-1", Type: "start_bulk", RequestHash: "hash-1",
			Step: "launch", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
		})
		if err != nil || res.Status != ClaimClaimed || res.OperationRec == nil || !strings.HasPrefix(res.OperationRec.OperationID, "op-") {
			t.Fatalf("ClaimOperation = (%+v, %v)", res, err)
		}
		opID := res.OperationRec.OperationID

		// Replay while in progress returns ClaimReplayInProgress.
		rep, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-1", RequestID: "req-1", Type: "start_bulk", RequestHash: "hash-1",
			Step: "launch", StepDeadline: t0.Add(5 * time.Minute), Now: t0.Add(time.Minute),
		})
		if err != nil || rep.Status != ClaimReplayInProgress || rep.OperationRec.OperationID != opID {
			t.Fatalf("in-progress replay = (%+v, %v)", rep, err)
		}

		// Same request_id with different hash returns 409 OPERATION_CONFLICT.
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-1", RequestID: "req-1", Type: "start_bulk", RequestHash: "hash-DIFF",
			Step: "launch", StepDeadline: t0.Add(5 * time.Minute), Now: t0.Add(time.Minute),
		}); appErrCode(err) != "OPERATION_CONFLICT" {
			t.Fatalf("different hash code = %q (err=%v), want OPERATION_CONFLICT", appErrCode(err), err)
		}

		// Different request_id while lease is active returns 409 OPERATION_IN_PROGRESS.
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-1", RequestID: "req-2", Type: "start_bulk", RequestHash: "hash-2",
			Step: "launch", StepDeadline: t0.Add(5 * time.Minute), Now: t0.Add(time.Minute),
		}); appErrCode(err) != "OPERATION_IN_PROGRESS" {
			t.Fatalf("active lease code = %q (err=%v), want OPERATION_IN_PROGRESS", appErrCode(err), err)
		}

		// Finish and verify replay returns ClaimReplaySucceeded with lossless ResultJSON.
		m, ver, err := st.Get(ctx, "mig-1")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m.ActiveOperation = nil
		m.UpdatedAt = t0.Add(2 * time.Minute)
		bigJSON := json.RawMessage(`{"count":9007199254740993}`)
		if _, err := st.FinishOperation(ctx, m, ver, model.OperationRecord{
			OperationID: opID, Status: opStatusSucceeded, Summary: "bulk launched", ResultJSON: bigJSON, UpdatedAt: t0.Add(2 * time.Minute),
		}); err != nil {
			t.Fatalf("FinishOperation: %v", err)
		}

		doneRep, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-1", RequestID: "req-1", Type: "start_bulk", RequestHash: "hash-1",
			Step: "launch", StepDeadline: t0.Add(10 * time.Minute), Now: t0.Add(3 * time.Minute),
		})
		if err != nil || doneRep.Status != ClaimReplaySucceeded || string(doneRep.OperationRec.ResultJSON) != string(bigJSON) {
			t.Fatalf("succeeded replay = (%+v, %v)", doneRep, err)
		}
	})

	t.Run("ExpiredLeaseReclaimedAndReplacedInOneTransaction", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_recl_rep")
		seed(t, st, "mig-rep")

		first, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-rep", RequestID: "req-old", Type: "start_capture", RequestHash: "h-old",
			Step: "deploy", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
		})
		if err != nil || first.Status != ClaimClaimed {
			t.Fatalf("first claim = (%+v, %v)", first, err)
		}

		// After deadline, a valid incoming claim reclaims the expired lease AND acquires the new lease in one txn.
		afterExp := t0.Add(6 * time.Minute)
		next, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-rep", RequestID: "req-new", Type: "start_bulk", RequestHash: "h-new",
			Step: "launch", StepDeadline: afterExp.Add(5 * time.Minute), Now: afterExp,
		})
		if err != nil || next.Status != ClaimClaimed || next.Version != first.Version+1 {
			t.Fatalf("replacement claim = (%+v, %v), want ClaimClaimed at version %d", next, err, first.Version+1)
		}
		loaded, ver, err := st.Get(ctx, "mig-rep")
		if err != nil || ver != first.Version+1 {
			t.Fatalf("Get = (%+v, %d, %v)", loaded, ver, err)
		}
		if loaded.ActiveOperation == nil || loaded.ActiveOperation.OperationID != next.OperationRec.OperationID {
			t.Errorf("ActiveOperation = %+v, want %s", loaded.ActiveOperation, next.OperationRec.OperationID)
		}
		if len(loaded.OperationHistory) != 2 ||
			loaded.OperationHistory[0].Status != opStatusFailed ||
			!strings.Contains(string(loaded.OperationHistory[0].ResultJSON), "OPERATION_DEADLINE_EXCEEDED") ||
			loaded.OperationHistory[1].OperationID != next.OperationRec.OperationID ||
			loaded.OperationHistory[1].Status != opStatusInProgress {
			t.Errorf("OperationHistory = %+v, want [FAILED(old), IN_PROGRESS(new)]", loaded.OperationHistory)
		}
		if len(loaded.Issues) != 2 || loaded.Issues[1].ID != "lease-expired-"+first.OperationRec.OperationID {
			t.Errorf("Issues = %+v, want lease-expired issue appended", loaded.Issues)
		}
	})

	t.Run("ExpiredLeaseReclaimedAndCommittedEvenWhenRefused", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_reclaim")
		seed(t, st, "mig-exp")

		first, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-exp", RequestID: "req-old", Type: "start_capture", RequestHash: "h-old",
			Step: "deploy", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
		})
		if err != nil || first.Status != ClaimClaimed {
			t.Fatalf("first claim = (%+v, %v)", first, err)
		}

		// After deadline, a new claim whose Precheck fails MUST still commit expired-lease reclamation.
		afterExp := t0.Add(6 * time.Minute)
		_, err = st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-exp", RequestID: "req-refused", Type: "start_bulk", RequestHash: "h-new",
			Step: "launch", StepDeadline: afterExp.Add(5 * time.Minute), Now: afterExp,
			Precheck: func(_ *model.Migration) error {
				return model.PreconditionFailed("NOT_READY", "capture not running", nil)
			},
		})
		if appErrCode(err) != "NOT_READY" {
			t.Fatalf("refused claim code = %q (err=%v), want NOT_READY", appErrCode(err), err)
		}

		loaded, ver, err := st.Get(ctx, "mig-exp")
		if err != nil {
			t.Fatalf("Get after refused claim: %v", err)
		}
		if loaded.ActiveOperation != nil || ver != first.Version+1 {
			t.Errorf("after refused reclaim: active=%+v ver=%d, want nil and %d", loaded.ActiveOperation, ver, first.Version+1)
		}
		if len(loaded.OperationHistory) != 1 || loaded.OperationHistory[0].Status != opStatusFailed || !strings.Contains(string(loaded.OperationHistory[0].ResultJSON), "OPERATION_DEADLINE_EXCEEDED") {
			t.Errorf("OperationHistory = %+v, want FAILED with OPERATION_DEADLINE_EXCEEDED", loaded.OperationHistory)
		}

		// Retrying the expired request_id converges to ClaimReplayFailed.
		rep, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-exp", RequestID: "req-old", Type: "start_capture", RequestHash: "h-old",
			Step: "deploy", StepDeadline: afterExp.Add(5 * time.Minute), Now: afterExp.Add(time.Second),
		})
		if err != nil || rep.Status != ClaimReplayFailed || rep.OperationRec.Status != opStatusFailed {
			t.Fatalf("expired retry = (%+v, %v), want ClaimReplayFailed", rep, err)
		}
	})

	t.Run("ExpiredLeaseReclaimedWhenExpiredRequestReplayedDirectly", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_recl_self")
		seed(t, st, "mig-self")

		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-self", RequestID: "req-self", Type: "start_capture", RequestHash: "h-self",
			Step: "deploy", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
		}); err != nil {
			t.Fatalf("first claim: %v", err)
		}

		afterExp := t0.Add(6 * time.Minute)
		rep, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-self", RequestID: "req-self", Type: "start_capture", RequestHash: "h-self",
			Step: "deploy", StepDeadline: afterExp.Add(5 * time.Minute), Now: afterExp,
		})
		if err != nil || rep.Status != ClaimReplayFailed || rep.OperationRec.Status != opStatusFailed {
			t.Fatalf("direct replay after expiry = (%+v, %v), want ClaimReplayFailed", rep, err)
		}
		loaded, _, err := st.Get(ctx, "mig-self")
		if err != nil || loaded.ActiveOperation != nil {
			t.Fatalf("Get after direct expired replay = (%+v, %v), want ActiveOperation nil", loaded, err)
		}
	})

	t.Run("PrecheckFailureWithoutExpiryWritesNothing", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_precheck")
		seed(t, st, "mig-pre")

		_, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-pre", RequestID: "req-pre", Type: "start_bulk", RequestHash: "h-pre",
			Step: "launch", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
			Precheck: func(_ *model.Migration) error {
				return model.PreconditionFailed("BLOCKED", "not ready", nil)
			},
		})
		if appErrCode(err) != "BLOCKED" {
			t.Fatalf("Precheck error code = %q, want BLOCKED", appErrCode(err))
		}
		loaded, ver, err := st.Get(ctx, "mig-pre")
		if err != nil || ver != 1 || loaded.ActiveOperation != nil || len(loaded.OperationHistory) != 0 {
			t.Fatalf("state changed after Precheck failure: m=%+v ver=%d err=%v", loaded, ver, err)
		}
	})

	t.Run("ConcurrentFiveWayClaimProducesOneWinner", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_race")
		seed(t, st, "mig-race")

		const workers = 5
		var (
			wg        sync.WaitGroup
			start     = make(chan struct{})
			winners   atomic.Int32
			conflicts atomic.Int32
			errs      = make(chan error, workers)
		)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				res, err := st.ClaimOperation(ctx, ClaimSpec{
					MigrationID:  "mig-race",
					RequestID:    "req-" + string(rune('a'+idx)),
					Type:         "start_bulk",
					RequestHash:  "hash-race",
					Step:         "launch",
					StepDeadline: t0.Add(5 * time.Minute),
					Now:          t0,
				})
				if err != nil {
					if appErrCode(err) == "OPERATION_IN_PROGRESS" {
						conflicts.Add(1)
						return
					}
					errs <- err
					return
				}
				if res.Status == ClaimClaimed {
					winners.Add(1)
				}
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("unexpected concurrent error: %v", err)
		}
		if winners.Load() != 1 || conflicts.Load() != workers-1 {
			t.Fatalf("winners=%d conflicts=%d, want 1 and %d", winners.Load(), conflicts.Load(), workers-1)
		}
	})
}
