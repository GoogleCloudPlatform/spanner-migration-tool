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
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"
	"google.golang.org/api/iterator"
	"google.golang.org/grpc/codes"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

var pendingApprovalMintCols = []string{
	"MigrationId", "ApprovalId", "Token", "RequestId", "Action", "RequestHash",
	"Summary", "Status", "InitiatedBy", "CreatedAt", "ExpiresAt",
}

const pendingApprovalSelectSQL = `MigrationId, ApprovalId, Token, RequestId, Action, RequestHash, Summary, Status,
	InitiatedBy, ApprovedBy, DecisionReason, CreatedAt, ExpiresAt, DecidedAt, ConsumedAt`

func newestRejected(rows []*model.PendingApproval) *model.PendingApproval {
	var best *model.PendingApproval
	for _, r := range rows {
		if r.Status == model.ApprovalStatusRejected && (best == nil || r.CreatedAt.After(best.CreatedAt)) {
			best = r
		}
	}
	return best
}

func governingLiveApproval(rows []*model.PendingApproval, requestHash string, now time.Time) *model.PendingApproval {
	for _, r := range rows {
		if r.RequestHash != requestHash {
			continue
		}
		if st := r.EffectiveStatus(now); st == model.ApprovalStatusApproved || st == model.ApprovalStatusPending {
			return r
		}
	}
	return nil
}

func normalizeDecision(decision string) (string, error) {
	switch decision {
	case model.ApprovalDecisionApprove:
		return model.ApprovalStatusApproved, nil
	case model.ApprovalDecisionReject:
		return model.ApprovalStatusRejected, nil
	default:
		return "", model.BadRequest("INVALID_DECISION", "decision must be 'approve' or 'reject'", nil)
	}
}

func checkTwoPerson(initiatedBy, approvedBy string) error {
	init := strings.TrimSpace(initiatedBy)
	appr := strings.TrimSpace(approvedBy)
	if init == "" || strings.EqualFold(appr, init) {
		return model.Forbidden(
			"TWO_PERSON_APPROVAL_REQUIRED",
			"two-person approval requires a known initiator and a different approver",
			nil,
		)
	}
	return nil
}

// applyDecision validates and applies an approve or reject transition without extending ExpiresAt.
func applyDecision(a *model.PendingApproval, newStatus, email, reason string, requireTwoPerson bool, now time.Time) error {
	if a.Status != model.ApprovalStatusPending {
		st := a.EffectiveStatus(now)
		return model.Conflict(
			"APPROVAL_NOT_PENDING",
			fmt.Sprintf("approval %s is %s, not PENDING", a.ApprovalID, st),
			map[string]any{"approval_id": a.ApprovalID, "status": st, "approved_by": a.ApprovedBy},
		)
	}
	if !now.Before(a.ExpiresAt) {
		return model.Gone(
			"APPROVAL_EXPIRED",
			fmt.Sprintf("approval %s expired at %s; retry the operation to get a fresh link", a.ApprovalID, a.ExpiresAt.UTC().Format(time.RFC3339)),
			map[string]any{"approval_id": a.ApprovalID},
		)
	}
	if newStatus == model.ApprovalStatusApproved && requireTwoPerson {
		if err := checkTwoPerson(a.InitiatedBy, email); err != nil {
			return err
		}
	}
	a.Status = newStatus
	a.ApprovedBy = strings.TrimSpace(email)
	a.DecisionReason = strings.TrimSpace(reason)
	a.DecidedAt = now
	return nil
}

func validateNewApproval(a *model.PendingApproval, now time.Time) error {
	if a == nil || strings.TrimSpace(a.MigrationID) == "" || strings.TrimSpace(a.ApprovalID) == "" ||
		strings.TrimSpace(a.Token) == "" || strings.TrimSpace(a.RequestID) == "" ||
		strings.TrimSpace(a.Action) == "" || strings.TrimSpace(a.RequestHash) == "" {
		return model.BadRequest("INVALID_APPROVAL", "migration_id, approval_id, token, request_id, action, and request_hash are required", nil)
	}
	if !a.ExpiresAt.After(now) {
		return model.BadRequest("INVALID_APPROVAL", "expires_at must be in the future", nil)
	}
	return nil
}

func nullStr(s string) spanner.NullString { return spanner.NullString{StringVal: s, Valid: s != ""} }

// approvalDecideStmt uses DML UPDATE restricted to the decision columns so FGAC approver_role
// only needs SELECT and column-level UPDATE(Status, ApprovedBy, DecisionReason, DecidedAt).
func approvalDecideStmt(a *model.PendingApproval) spanner.Statement {
	return spanner.Statement{
		SQL: `UPDATE PendingApprovals
			SET Status = @status, ApprovedBy = @approvedBy, DecisionReason = @reason, DecidedAt = @decidedAt
			WHERE MigrationId = @m AND ApprovalId = @a`,
		Params: map[string]any{
			"status":     a.Status,
			"approvedBy": nullStr(a.ApprovedBy),
			"reason":     nullStr(a.DecisionReason),
			"decidedAt":  a.DecidedAt,
			"m":          a.MigrationID,
			"a":          a.ApprovalID,
		},
	}
}

func approvalConsumeMutation(a *model.PendingApproval) *spanner.Mutation {
	return spanner.Update(PendingApprovalsTable,
		[]string{"MigrationId", "ApprovalId", "Status", "ConsumedAt"},
		[]any{a.MigrationID, a.ApprovalID, a.Status, a.ConsumedAt},
	)
}

func consumeApprovalForClaim(target *model.PendingApproval, requestRows []*model.PendingApproval, spec *ApprovalClaimSpec, expectedRequestID, expectedRequestHash string, now time.Time) (*model.PendingApproval, error) {
	if target.Status == model.ApprovalStatusConsumed {
		return nil, model.Conflict(
			"APPROVAL_ALREADY_CONSUMED",
			fmt.Sprintf("approval %s was already consumed", target.ApprovalID),
			map[string]any{"approval_id": target.ApprovalID},
		)
	}
	if target.Status == model.ApprovalStatusRejected {
		return nil, model.ApprovalRejected(target)
	}
	if rej := newestRejected(requestRows); rej != nil {
		return nil, model.ApprovalRejected(rej)
	}
	if target.RequestID != expectedRequestID || target.RequestHash != expectedRequestHash {
		return nil, model.Conflict(
			"APPROVAL_REQUEST_MISMATCH",
			fmt.Sprintf("approval %s does not match this request's parameters", target.ApprovalID),
			map[string]any{"approval_id": target.ApprovalID},
		)
	}
	if st := target.EffectiveStatus(now); st != model.ApprovalStatusApproved {
		return nil, model.PreconditionFailed(
			"APPROVAL_NOT_APPROVED",
			fmt.Sprintf("approval %s is %s, not APPROVED", target.ApprovalID, st),
			map[string]any{"approval_id": target.ApprovalID, "status": st},
		)
	}
	if spec.RequireTwoPerson {
		if err := checkTwoPerson(target.InitiatedBy, target.ApprovedBy); err != nil {
			return nil, err
		}
	}
	cp := *target
	cp.Status = model.ApprovalStatusConsumed
	cp.ConsumedAt = now
	return &cp, nil
}

func loadApprovalForClaimTx(ctx context.Context, tx spannerQueryTx, migrationID, approvalID string) (*model.PendingApproval, []*model.PendingApproval, error) {
	rows, err := queryApprovals(ctx, tx, spanner.Statement{
		SQL:    `SELECT ` + pendingApprovalSelectSQL + ` FROM PendingApprovals WHERE MigrationId = @m AND ApprovalId = @a`,
		Params: map[string]any{"m": migrationID, "a": approvalID},
	})
	if err != nil {
		return nil, nil, err
	}
	if len(rows) == 0 {
		return nil, nil, model.NotFound(fmt.Sprintf("approval %q not found", approvalID))
	}
	target := rows[0]
	reqRows, err := queryApprovals(ctx, tx, approvalsByRequestIDStmt(migrationID, target.RequestID))
	if err != nil {
		return nil, nil, err
	}
	return target, reqRows, nil
}

func queryApprovals(ctx context.Context, tx spannerQueryTx, stmt spanner.Statement) ([]*model.PendingApproval, error) {
	iter := tx.Query(ctx, stmt)
	defer iter.Stop()
	var out []*model.PendingApproval
	for {
		row, err := iter.Next()
		if errors.Is(err, iterator.Done) {
			return out, nil
		}
		if err != nil {
			return nil, err
		}
		var (
			a                      model.PendingApproval
			initBy, apprBy, reason spanner.NullString
			decidedAt, consumedAt  spanner.NullTime
		)
		if err := row.Columns(&a.MigrationID, &a.ApprovalID, &a.Token, &a.RequestID, &a.Action, &a.RequestHash, &a.Summary, &a.Status,
			&initBy, &apprBy, &reason, &a.CreatedAt, &a.ExpiresAt, &decidedAt, &consumedAt); err != nil {
			return nil, err
		}
		a.InitiatedBy, a.ApprovedBy, a.DecisionReason = initBy.StringVal, apprBy.StringVal, reason.StringVal
		if decidedAt.Valid {
			a.DecidedAt = decidedAt.Time
		}
		if consumedAt.Valid {
			a.ConsumedAt = consumedAt.Time
		}
		out = append(out, &a)
	}
}

func approvalsByRequestIDStmt(migrationID, requestID string) spanner.Statement {
	return spanner.Statement{
		SQL:    `SELECT ` + pendingApprovalSelectSQL + ` FROM PendingApprovals WHERE MigrationId = @m AND RequestId = @r`,
		Params: map[string]any{"m": migrationID, "r": requestID},
	}
}

func approvalByTokenStmt(token string) spanner.Statement {
	return spanner.Statement{
		SQL:    `SELECT ` + pendingApprovalSelectSQL + ` FROM PendingApprovals WHERE Token = @t`,
		Params: map[string]any{"t": token},
	}
}

// GetOrCreatePendingApproval returns the governing live row (unexpired APPROVED or PENDING) for
// (MigrationId, RequestId, RequestHash), returns 403 APPROVAL_REJECTED if any row for
// (MigrationId, RequestId) was rejected, or inserts a new PENDING row with CreatedAt = now.
func (s *SpannerStore) GetOrCreatePendingApproval(ctx context.Context, a *model.PendingApproval, now time.Time) (*model.PendingApproval, error) {
	if err := validateNewApproval(a, now); err != nil {
		return nil, err
	}
	var out *model.PendingApproval
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		out = nil
		if _, err := txn.ReadRow(ctx, MigrationsTable, spanner.Key{a.MigrationID}, []string{"MigrationId"}); err != nil {
			if spanner.ErrCode(err) == codes.NotFound {
				return model.NotFound(fmt.Sprintf("migration %q not found", a.MigrationID))
			}
			return err
		}
		rows, err := queryApprovals(ctx, txn, approvalsByRequestIDStmt(a.MigrationID, a.RequestID))
		if err != nil {
			return err
		}
		if rej := newestRejected(rows); rej != nil {
			return model.ApprovalRejected(rej)
		}
		if live := governingLiveApproval(rows, a.RequestHash, now); live != nil {
			out = live
			return nil
		}
		minted := model.PendingApproval{
			MigrationID: a.MigrationID,
			ApprovalID:  a.ApprovalID,
			Token:       a.Token,
			RequestID:   a.RequestID,
			Action:      a.Action,
			RequestHash: a.RequestHash,
			Summary:     a.Summary,
			Status:      model.ApprovalStatusPending,
			InitiatedBy: a.InitiatedBy,
			CreatedAt:   now,
			ExpiresAt:   a.ExpiresAt,
		}
		out = &minted
		return txn.BufferWrite([]*spanner.Mutation{spanner.Insert(PendingApprovalsTable, pendingApprovalMintCols, []any{
			minted.MigrationID, minted.ApprovalID, minted.Token, minted.RequestID, minted.Action,
			minted.RequestHash, minted.Summary, minted.Status, nullStr(minted.InitiatedBy),
			minted.CreatedAt, minted.ExpiresAt,
		})})
	})
	if err != nil {
		return nil, unwrapTxnError(err)
	}
	return out, nil
}

// GetApprovalByToken loads one PendingApproval by its unique link token.
func (s *SpannerStore) GetApprovalByToken(ctx context.Context, token string) (*model.PendingApproval, error) {
	rows, err := queryApprovals(ctx, s.client.Single(), approvalByTokenStmt(token))
	if err != nil {
		return nil, err
	}
	if len(rows) == 0 {
		return nil, model.NotFound("approval not found")
	}
	return rows[0], nil
}

// DecideApproval atomically records an approve or reject decision using DML UPDATE on decision
// columns (compatible with approver_role) without extending ExpiresAt. Expired links fail with
// 410 APPROVAL_EXPIRED without mutating the row.
func (s *SpannerStore) DecideApproval(ctx context.Context, token, decision, email, reason string, requireTwoPerson bool, now time.Time) (*model.PendingApproval, error) {
	newStatus, err := normalizeDecision(decision)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(email) == "" {
		return nil, model.BadRequest("MISSING_APPROVER", "approver email is required", nil)
	}
	var out *model.PendingApproval
	_, err = s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		out = nil
		rows, err := queryApprovals(ctx, txn, approvalByTokenStmt(token))
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			return model.NotFound("approval not found")
		}
		a := rows[0]
		if err := applyDecision(a, newStatus, email, reason, requireTwoPerson, now); err != nil {
			return err
		}
		out = a
		_, err = txn.Update(ctx, approvalDecideStmt(a))
		return err
	})
	if err != nil {
		return nil, unwrapTxnError(err)
	}
	return out, nil
}
