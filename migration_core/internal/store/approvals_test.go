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
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

func newPendingApproval(migID, aprID, tok, reqID, hash string, expiresAt time.Time) *model.PendingApproval {
	return &model.PendingApproval{
		MigrationID: migID,
		ApprovalID:  aprID,
		Token:       tok,
		RequestID:   reqID,
		Action:      "approve_plan",
		RequestHash: hash,
		Summary:     "Lock plan",
		InitiatedBy: "alice@example.com",
		ExpiresAt:   expiresAt,
	}
}

func TestSpannerStoreApprovalsContractOmni(t *testing.T) {
	projectID, instanceID := spannerTestConfig(t)
	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	exp := t0.Add(15 * time.Minute)

	seed := func(t *testing.T, st *SpannerStore, id string) {
		t.Helper()
		if _, err := st.Create(t.Context(), sampleMigration(id, "10.0.0.1", t0)); err != nil {
			t.Fatalf("Create(%s): %v", id, err)
		}
	}

	t.Run("MintReuseApprovedOrPendingAndReMintAfterExpiry", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_mint")
		seed(t, st, "mig-apr")

		if _, err := st.GetOrCreatePendingApproval(ctx, nil, t0); appErrCode(err) != "INVALID_APPROVAL" {
			t.Fatalf("nil approval code = %q, want INVALID_APPROVAL", appErrCode(err))
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-apr", "a", "t", "r", "h", t0), t0); appErrCode(err) != "INVALID_APPROVAL" {
			t.Fatalf("non-future expires_at code = %q, want INVALID_APPROVAL", appErrCode(err))
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("missing", "apr-0", "tok-0", "req-0", "h0", exp), t0); appErrCode(err) != "NOT_FOUND" {
			t.Fatalf("missing parent code = %q, want NOT_FOUND", appErrCode(err))
		}

		// Caller-supplied decision fields on mint are ignored; CreatedAt is always now.
		cand := newPendingApproval("mig-apr", "apr-1", "tok-1", "req-1", "h1", exp)
		cand.ApprovedBy = "forged@example.com"
		cand.DecidedAt = t0.Add(-time.Hour)
		first, err := st.GetOrCreatePendingApproval(ctx, cand, t0)
		if err != nil || first.ApprovalID != "apr-1" || first.Status != model.ApprovalStatusPending || first.ApprovedBy != "" || !first.CreatedAt.Equal(t0) {
			t.Fatalf("first mint = (%+v, %v)", first, err)
		}

		// Reuses unexpired PENDING row.
		reused, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-apr", "apr-2", "tok-2", "req-1", "h1", exp.Add(time.Minute)), t0.Add(time.Minute))
		if err != nil || reused.ApprovalID != "apr-1" || reused.Token != "tok-1" {
			t.Fatalf("reused PENDING = (%+v, %v), want apr-1/tok-1", reused, err)
		}

		// Approving does NOT extend ExpiresAt; subsequent GetOrCreate returns the unexpired APPROVED row.
		approved, err := st.DecideApproval(ctx, "tok-1", model.ApprovalDecisionApprove, "bob@example.com", "looks good", true, t0.Add(2*time.Minute))
		if err != nil || approved.Status != model.ApprovalStatusApproved {
			t.Fatalf("DecideApproval(approve) = (%+v, %v)", approved, err)
		}
		if !approved.ExpiresAt.Equal(exp) {
			t.Errorf("DecideApproval extended ExpiresAt to %v, want unchanged %v", approved.ExpiresAt, exp)
		}
		reusedApproved, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-apr", "apr-2", "tok-2", "req-1", "h1", exp.Add(10*time.Minute)), t0.Add(3*time.Minute))
		if err != nil || reusedApproved.ApprovalID != "apr-1" || reusedApproved.Status != model.ApprovalStatusApproved {
			t.Fatalf("reused APPROVED = (%+v, %v), want apr-1 APPROVED", reusedApproved, err)
		}

		// After ExpiresAt elapses, a fresh PENDING row is minted.
		afterExp := exp.Add(time.Second)
		reminted, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-apr", "apr-2", "tok-2", "req-1", "h1", afterExp.Add(15*time.Minute)), afterExp)
		if err != nil || reminted.ApprovalID != "apr-2" || reminted.Token != "tok-2" || reminted.Status != model.ApprovalStatusPending {
			t.Fatalf("reminted = (%+v, %v), want apr-2/tok-2 PENDING", reminted, err)
		}

		gotByTok, err := st.GetApprovalByToken(ctx, "tok-2")
		if err != nil || gotByTok.ApprovalID != "apr-2" {
			t.Fatalf("GetApprovalByToken(tok-2) = (%+v, %v)", gotByTok, err)
		}
		if _, err := st.GetApprovalByToken(ctx, "tok-missing"); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("GetApprovalByToken(missing) code = %q, want NOT_FOUND", appErrCode(err))
		}
	})

	t.Run("ConcurrentMintProducesSingleRowAndToken", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_cmint")
		seed(t, st, "mig-cmint")

		const workers = 8
		var (
			wg     sync.WaitGroup
			start  = make(chan struct{})
			tokens = make([]string, workers)
			errs   = make(chan error, workers)
		)
		for i := range workers {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				<-start
				got, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval(
					"mig-cmint", fmt.Sprintf("apr-%d", idx), fmt.Sprintf("tok-%d", idx), "req-same", "h-same", exp,
				), t0)
				if err != nil {
					errs <- err
					return
				}
				tokens[idx] = got.Token
			}(i)
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent mint error: %v", err)
		}
		for i := 1; i < workers; i++ {
			if tokens[i] != tokens[0] || tokens[0] == "" {
				t.Fatalf("concurrent mints returned divergent tokens: %v", tokens)
			}
		}
		rows, err := queryApprovals(ctx, st.client.Single(), approvalsByRequestIDStmt("mig-cmint", "req-same"))
		if err != nil || len(rows) != 1 {
			t.Fatalf("persisted rows after %d concurrent mints = (%d, %v), want 1", workers, len(rows), err)
		}
	})

	t.Run("DecideExpiredTwoPersonAndPermanentRejectionAcrossHashes", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_dec")
		seed(t, st, "mig-dec")

		if _, err := st.DecideApproval(ctx, "tok-x", "maybe", "bob@example.com", "", false, t0); appErrCode(err) != "INVALID_DECISION" {
			t.Errorf("invalid decision code = %q, want INVALID_DECISION", appErrCode(err))
		}
		if _, err := st.DecideApproval(ctx, "tok-x", model.ApprovalDecisionApprove, "", "", false, t0); appErrCode(err) != "MISSING_APPROVER" {
			t.Errorf("empty email decide code = %q, want MISSING_APPROVER", appErrCode(err))
		}
		if _, err := st.DecideApproval(ctx, "tok-missing", model.ApprovalDecisionApprove, "bob@example.com", "", false, t0); appErrCode(err) != "NOT_FOUND" {
			t.Errorf("missing token decide code = %q, want NOT_FOUND", appErrCode(err))
		}

		// Expired decision returns 410 APPROVAL_EXPIRED repeatedly without mutating the row.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-dec", "apr-exp", "tok-exp", "req-exp", "h-exp", exp), t0); err != nil {
			t.Fatalf("mint expired: %v", err)
		}
		for attempt := range 2 {
			if _, err := st.DecideApproval(ctx, "tok-exp", model.ApprovalDecisionApprove, "bob@example.com", "ok", false, exp); appErrCode(err) != "APPROVAL_EXPIRED" {
				t.Fatalf("expired decide attempt %d code = %q, want APPROVAL_EXPIRED", attempt, appErrCode(err))
			}
		}

		// Two-person approval rejects same-user (case-insensitive) and unknown initiator.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-dec", "apr-2p", "tok-2p", "req-2p", "h-2p", exp), t0); err != nil {
			t.Fatalf("mint 2p: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-2p", model.ApprovalDecisionApprove, "ALICE@example.com", "self", true, t0.Add(time.Minute)); appErrCode(err) != "TWO_PERSON_APPROVAL_REQUIRED" {
			t.Errorf("same-user 2p code = %q, want TWO_PERSON_APPROVAL_REQUIRED", appErrCode(err))
		}
		noInit := newPendingApproval("mig-dec", "apr-noinit", "tok-noinit", "req-noinit", "h-noinit", exp)
		noInit.InitiatedBy = ""
		if _, err := st.GetOrCreatePendingApproval(ctx, noInit, t0); err != nil {
			t.Fatalf("mint noinit: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-noinit", model.ApprovalDecisionApprove, "bob@example.com", "ok", true, t0.Add(time.Minute)); appErrCode(err) != "TWO_PERSON_APPROVAL_REQUIRED" {
			t.Errorf("empty-initiator 2p code = %q, want TWO_PERSON_APPROVAL_REQUIRED", appErrCode(err))
		}

		// Permanent rejection blocks re-mint across both same and different request hashes.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-dec", "apr-rej", "tok-rej", "req-rej", "h-1", exp), t0); err != nil {
			t.Fatalf("mint rej: %v", err)
		}
		decided, err := st.DecideApproval(ctx, "tok-rej", model.ApprovalDecisionReject, "bob@example.com", "not ready", true, t0.Add(time.Minute))
		if err != nil || decided.Status != model.ApprovalStatusRejected || decided.DecisionReason != "not ready" {
			t.Fatalf("DecideApproval(reject) = (%+v, %v)", decided, err)
		}
		if _, err := st.DecideApproval(ctx, "tok-rej", model.ApprovalDecisionApprove, "bob@example.com", "retry", false, t0.Add(2*time.Minute)); appErrCode(err) != "APPROVAL_NOT_PENDING" {
			t.Errorf("re-decide code = %q, want APPROVAL_NOT_PENDING", appErrCode(err))
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-dec", "apr-rej-2", "tok-rej-2", "req-rej", "h-1", exp), t0.Add(2*time.Minute)); appErrCode(err) != "APPROVAL_REJECTED" {
			t.Errorf("re-mint same hash code = %q, want APPROVAL_REJECTED", appErrCode(err))
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-dec", "apr-rej-3", "tok-rej-3", "req-rej", "h-DIFFERENT", exp), t0.Add(2*time.Minute)); appErrCode(err) != "APPROVAL_REJECTED" {
			t.Errorf("re-mint different hash code = %q, want APPROVAL_REJECTED", appErrCode(err))
		}
	})

	t.Run("FGACApproverRoleLeastPrivilege", func(t *testing.T) {
		ctx := t.Context()
		dbID := uniqueTestDBID(t, "mc_fgac")
		registerDropDatabase(t, projectID, instanceID, dbID)
		if err := MigrateSchema(ctx, projectID, instanceID, dbID); err != nil {
			t.Fatalf("MigrateSchema: %v", err)
		}

		coreStore, err := NewSpannerStore(ctx, projectID, instanceID, dbID, "")
		if err != nil {
			t.Fatalf("NewSpannerStore(core): %v", err)
		}
		defer coreStore.Close()
		seed(t, coreStore, "mig-fgac")
		if _, err := coreStore.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-fgac", "apr-fgac", "tok-fgac", "req-fgac", "hash-fgac", exp), t0); err != nil {
			t.Fatalf("GetOrCreatePendingApproval: %v", err)
		}

		approverStore, err := NewSpannerStore(ctx, projectID, instanceID, dbID, ApproverDatabaseRole)
		if err != nil {
			t.Fatalf("NewSpannerStore(%s): %v", ApproverDatabaseRole, err)
		}
		defer approverStore.Close()

		// Allowed: read by token and decide via column-restricted DML UPDATE.
		got, err := approverStore.GetApprovalByToken(ctx, "tok-fgac")
		if err != nil || got.ApprovalID != "apr-fgac" {
			t.Fatalf("approver GetApprovalByToken = (%+v, %v)", got, err)
		}
		decided, err := approverStore.DecideApproval(ctx, "tok-fgac", model.ApprovalDecisionApprove, "bob@example.com", "approved via fgac", true, t0.Add(time.Minute))
		if err != nil || decided.Status != model.ApprovalStatusApproved {
			t.Fatalf("approver DecideApproval = (%+v, %v)", decided, err)
		}

		// Denied (must be codes.PermissionDenied): reading Migrations.
		if _, _, err := approverStore.Get(ctx, "mig-fgac"); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Get(Migrations) code = %v (err=%v), want PermissionDenied", spanner.ErrCode(err), err)
		}
		// Denied: writing Operations.
		if _, err := approverStore.client.Apply(ctx, []*spanner.Mutation{
			operationInsertMutation("mig-fgac", model.OperationRecord{
				OperationID: "op-forged", RequestID: "req-forged", Type: "t", RequestHash: "h",
				Status: opStatusInProgress, Summary: "forged", CreatedAt: t0, UpdatedAt: t0,
			}),
		}); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Insert(Operations) code = %v (err=%v), want PermissionDenied", spanner.ErrCode(err), err)
		}
		// Denied: inserting into PendingApprovals.
		if _, err := approverStore.client.Apply(ctx, []*spanner.Mutation{
			spanner.Insert(PendingApprovalsTable, pendingApprovalMintCols, []any{
				"mig-fgac", "apr-forged", "tok-forged", "req-forged", "approve_plan", "h", "forged",
				model.ApprovalStatusPending, nullStr("alice@example.com"), t0, exp,
			}),
		}); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Insert(PendingApprovals) code = %v (err=%v), want PermissionDenied", spanner.ErrCode(err), err)
		}
		// Denied: deleting from PendingApprovals.
		if _, err := approverStore.client.Apply(ctx, []*spanner.Mutation{
			spanner.Delete(PendingApprovalsTable, spanner.Key{"mig-fgac", "apr-fgac"}),
		}); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver Delete(PendingApprovals) code = %v (err=%v), want PermissionDenied", spanner.ErrCode(err), err)
		}
		// Denied: mutating non-decision columns (RequestHash) on PendingApprovals.
		if _, err := approverStore.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
			_, err := txn.Update(ctx, spanner.Statement{
				SQL: `UPDATE PendingApprovals SET RequestHash = 'tampered' WHERE MigrationId = 'mig-fgac' AND ApprovalId = 'apr-fgac'`,
			})
			return err
		}); spanner.ErrCode(err) != codes.PermissionDenied {
			t.Errorf("approver UPDATE(RequestHash) code = %v (err=%v), want PermissionDenied", spanner.ErrCode(err), err)
		}
	})

	t.Run("TransactionalConsumeTOCTOUExpiryTwoPersonAndDoubleConsume", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_claim")
		seed(t, st, "mig-consume")

		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-empty-apr", Type: "approve_plan", RequestHash: "h",
			Step: "lock", StepDeadline: t0.Add(2 * time.Minute), Now: t0,
			Approval: &ApprovalClaimSpec{},
		}); appErrCode(err) != "MISSING_APPROVAL_ID" {
			t.Fatalf("empty approval_id code = %q, want MISSING_APPROVAL_ID", appErrCode(err))
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-missing-apr", Type: "approve_plan", RequestHash: "h",
			Step: "lock", StepDeadline: t0.Add(2 * time.Minute), Now: t0,
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-missing"},
		}); appErrCode(err) != "NOT_FOUND" {
			t.Fatalf("missing approval code = %q, want NOT_FOUND", appErrCode(err))
		}

		// PENDING cannot be consumed and leaves state unchanged.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-consume", "apr-pend", "tok-pend", "req-pend", "h-pend", exp), t0); err != nil {
			t.Fatalf("mint pend: %v", err)
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-pend", Type: "approve_plan", RequestHash: "h-pend",
			Step: "lock", StepDeadline: t0.Add(2 * time.Minute), Now: t0.Add(time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-pend"},
		}); appErrCode(err) != "APPROVAL_NOT_APPROVED" {
			t.Fatalf("pending consume code = %q, want APPROVAL_NOT_APPROVED", appErrCode(err))
		}

		// REJECTED row cannot be consumed.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-consume", "apr-r", "tok-r", "req-r", "h-r", exp), t0); err != nil {
			t.Fatalf("mint rej: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-r", model.ApprovalDecisionReject, "bob@example.com", "no", true, t0.Add(time.Minute)); err != nil {
			t.Fatalf("reject: %v", err)
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-r", Type: "approve_plan", RequestHash: "h-r",
			Step: "lock", StepDeadline: t0.Add(3 * time.Minute), Now: t0.Add(2 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-r"},
		}); appErrCode(err) != "APPROVAL_REJECTED" {
			t.Fatalf("rejected consume code = %q, want APPROVAL_REJECTED", appErrCode(err))
		}

		// A rejected sibling hash for the same request_id blocks consuming an APPROVED row.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-consume", "apr-sib-a", "tok-sib-a", "req-sib", "h-sib-1", exp), t0); err != nil {
			t.Fatalf("mint sib-a: %v", err)
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-consume", "apr-sib-b", "tok-sib-b", "req-sib", "h-sib-2", exp), t0); err != nil {
			t.Fatalf("mint sib-b: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-sib-a", model.ApprovalDecisionApprove, "bob@example.com", "ok", true, t0.Add(time.Minute)); err != nil {
			t.Fatalf("approve sib-a: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-sib-b", model.ApprovalDecisionReject, "bob@example.com", "nope", true, t0.Add(time.Minute)); err != nil {
			t.Fatalf("reject sib-b: %v", err)
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-sib", Type: "approve_plan", RequestHash: "h-sib-1",
			Step: "lock", StepDeadline: t0.Add(3 * time.Minute), Now: t0.Add(2 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-sib-a"},
		}); appErrCode(err) != "APPROVAL_REJECTED" {
			t.Fatalf("rejected sibling consume code = %q, want APPROVAL_REJECTED", appErrCode(err))
		}

		// Self-approved row tests TOCTOU hash mismatch, expiry, and 2-person enforcement at consume time.
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-consume", "apr-ok", "tok-ok", "req-ok", "h-good", exp), t0); err != nil {
			t.Fatalf("mint ok: %v", err)
		}
		decided, err := st.DecideApproval(ctx, "tok-ok", model.ApprovalDecisionApprove, "alice@example.com", "self", false, t0.Add(time.Minute))
		if err != nil {
			t.Fatalf("self-approve: %v", err)
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-ok", Type: "approve_plan", RequestHash: "h-TAMPERED",
			Step: "lock", StepDeadline: t0.Add(3 * time.Minute), Now: t0.Add(2 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok"},
		}); appErrCode(err) != "APPROVAL_REQUEST_MISMATCH" {
			t.Fatalf("hash mismatch code = %q, want APPROVAL_REQUEST_MISMATCH", appErrCode(err))
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-ok", Type: "approve_plan", RequestHash: "h-good",
			Step: "lock", StepDeadline: decided.ExpiresAt.Add(time.Minute), Now: decided.ExpiresAt,
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok"},
		}); appErrCode(err) != "APPROVAL_NOT_APPROVED" {
			t.Fatalf("expired consume code = %q, want APPROVAL_NOT_APPROVED", appErrCode(err))
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-ok", Type: "approve_plan", RequestHash: "h-good",
			Step: "lock", StepDeadline: t0.Add(3 * time.Minute), Now: t0.Add(2 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok", RequireTwoPerson: true},
		}); appErrCode(err) != "TWO_PERSON_APPROVAL_REQUIRED" {
			t.Fatalf("2-person consume code = %q, want TWO_PERSON_APPROVAL_REQUIRED", appErrCode(err))
		}

		// Verify none of the refusals mutated Migration or consumed apr-ok.
		beforeOK, verBefore, err := st.Get(ctx, "mig-consume")
		if err != nil || verBefore != 1 || beforeOK.ActiveOperation != nil {
			t.Fatalf("refusals mutated state: m=%+v ver=%d err=%v", beforeOK, verBefore, err)
		}

		// Happy path consume + persisted CONSUMED/ConsumedAt check + idempotent replay + double-consume refusal.
		consumeTime := t0.Add(2 * time.Minute)
		res, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-ok", Type: "approve_plan", RequestHash: "h-good",
			Step: "lock", StepDeadline: t0.Add(5 * time.Minute), Now: consumeTime,
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok"},
		})
		if err != nil || res.Status != ClaimClaimed {
			t.Fatalf("happy ClaimOperation = (%+v, %v)", res, err)
		}
		gotApr, err := st.GetApprovalByToken(ctx, "tok-ok")
		if err != nil || gotApr.Status != model.ApprovalStatusConsumed || !gotApr.ConsumedAt.Equal(consumeTime) {
			t.Fatalf("GetApprovalByToken after consume = (%+v, %v), want CONSUMED at %v", gotApr, err, consumeTime)
		}
		replay, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-ok", Type: "approve_plan", RequestHash: "h-good",
			Step: "lock", StepDeadline: t0.Add(5 * time.Minute), Now: t0.Add(3 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok"},
		})
		if err != nil || replay.Status != ClaimReplayInProgress || replay.OperationRec.OperationID != res.OperationRec.OperationID {
			t.Fatalf("replay = (%+v, %v), want ClaimReplayInProgress", replay, err)
		}

		// Release lease and verify a new request_id cannot double-consume apr-ok.
		loaded, ver, err := st.Get(ctx, "mig-consume")
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		loaded.ActiveOperation = nil
		if _, err := st.FinishOperation(ctx, loaded, ver, model.OperationRecord{
			OperationID: res.OperationRec.OperationID, Status: opStatusSucceeded, Summary: "locked", UpdatedAt: t0.Add(3 * time.Minute),
		}); err != nil {
			t.Fatalf("FinishOperation: %v", err)
		}
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-consume", RequestID: "req-second", Type: "approve_plan", RequestHash: "h-good",
			Step: "lock", StepDeadline: t0.Add(6 * time.Minute), Now: t0.Add(3 * time.Minute),
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-ok"},
		}); appErrCode(err) != "APPROVAL_ALREADY_CONSUMED" {
			t.Fatalf("double-consume code = %q, want APPROVAL_ALREADY_CONSUMED", appErrCode(err))
		}
	})

	t.Run("ApprovalRefusalStillCommitsExpiredLeaseReclamation", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_recl")
		seed(t, st, "mig-apr-recl")

		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-apr-recl", RequestID: "req-exp", Type: "start_capture", RequestHash: "h-exp",
			Step: "deploy", StepDeadline: t0.Add(5 * time.Minute), Now: t0,
		}); err != nil {
			t.Fatalf("initial claim: %v", err)
		}
		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-apr-recl", "apr-unapp", "tok-unapp", "req-new", "h-new", exp), t0); err != nil {
			t.Fatalf("mint: %v", err)
		}

		afterExp := t0.Add(6 * time.Minute)
		if _, err := st.ClaimOperation(ctx, ClaimSpec{
			MigrationID: "mig-apr-recl", RequestID: "req-new", Type: "approve_plan", RequestHash: "h-new",
			Step: "lock", StepDeadline: afterExp.Add(5 * time.Minute), Now: afterExp,
			Approval: &ApprovalClaimSpec{ApprovalID: "apr-unapp"},
		}); appErrCode(err) != "APPROVAL_NOT_APPROVED" {
			t.Fatalf("code = %q, want APPROVAL_NOT_APPROVED", appErrCode(err))
		}
		loaded, _, err := st.Get(ctx, "mig-apr-recl")
		if err != nil || loaded.ActiveOperation != nil || len(loaded.OperationHistory) != 1 || loaded.OperationHistory[0].Status != opStatusFailed {
			t.Fatalf("expected expired lease reclaimed despite approval refusal: m=%+v err=%v", loaded, err)
		}
	})

	t.Run("ConcurrentClaimConsumesExactlyOnce", func(t *testing.T) {
		ctx := t.Context()
		st := newTestSpannerStore(t, projectID, instanceID, "mc_apr_race")
		seed(t, st, "mig-race")

		if _, err := st.GetOrCreatePendingApproval(ctx, newPendingApproval("mig-race", "apr-race", "tok-race", "req-race", "h-race", exp), t0); err != nil {
			t.Fatalf("mint race: %v", err)
		}
		if _, err := st.DecideApproval(ctx, "tok-race", model.ApprovalDecisionApprove, "bob@example.com", "lgtm", true, t0.Add(time.Minute)); err != nil {
			t.Fatalf("approve race: %v", err)
		}

		const workers = 4
		var (
			wg           sync.WaitGroup
			start        = make(chan struct{})
			claimedCount atomic.Int32
			replayCount  atomic.Int32
			errs         = make(chan error, workers)
		)
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				<-start
				res, err := st.ClaimOperation(ctx, ClaimSpec{
					MigrationID: "mig-race", RequestID: "req-race", Type: "approve_plan", RequestHash: "h-race",
					Step: "lock", StepDeadline: t0.Add(5 * time.Minute), Now: t0.Add(2 * time.Minute),
					Approval: &ApprovalClaimSpec{ApprovalID: "apr-race", RequireTwoPerson: true},
				})
				if err != nil {
					errs <- err
					return
				}
				switch res.Status {
				case ClaimClaimed:
					claimedCount.Add(1)
				case ClaimReplayInProgress:
					replayCount.Add(1)
				default:
					errs <- model.Conflict("UNEXPECTED_STATUS", "unexpected claim status", nil)
				}
			}()
		}
		close(start)
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatalf("concurrent claim error: %v", err)
		}
		if claimedCount.Load() != 1 || replayCount.Load() != workers-1 {
			t.Fatalf("claimed=%d replay=%d, want 1 and %d", claimedCount.Load(), replayCount.Load(), workers-1)
		}
		got, err := st.GetApprovalByToken(ctx, "tok-race")
		if err != nil || got.Status != model.ApprovalStatusConsumed {
			t.Fatalf("final approval = (%+v, %v), want CONSUMED", got, err)
		}
	})
}
