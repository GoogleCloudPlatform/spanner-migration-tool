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
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"cloud.google.com/go/spanner"

	"github.com/GoogleCloudPlatform/spanner-migration-tool/migration_core/internal/model"
)

const (
	opStatusInProgress = "IN_PROGRESS"
	opStatusSucceeded  = "SUCCEEDED"
	opStatusFailed     = "FAILED"

	issueSeverityError = "ERROR"
	issueStatusOpen    = "OPEN"
)

// ClaimStatus classifies the outcome of an atomic ClaimOperation transaction.
// The zero value is intentionally invalid so error returns never read as claimed.
type ClaimStatus int

// Supported ClaimOperation outcomes.
const (
	ClaimClaimed ClaimStatus = iota + 1
	ClaimReplaySucceeded
	ClaimReplayFailed
	ClaimReplayInProgress
)

// ClaimResult carries the outcome, migration snapshot, version, and operation record from ClaimOperation.
type ClaimResult struct {
	Status       ClaimStatus
	Migration    *model.Migration
	Version      int64
	OperationRec *model.OperationRecord
}

// ApprovalClaimSpec binds ClaimOperation to atomically consume one APPROVED PendingApproval
// in the same transaction that acquires the operation lease.
type ApprovalClaimSpec struct {
	ApprovalID       string
	RequireTwoPerson bool
}

// ClaimSpec describes a mutating operation claiming an exclusive lease on a migration.
type ClaimSpec struct {
	MigrationID  string
	RequestID    string
	Type         string
	RequestHash  string
	Step         string
	StepDeadline time.Time
	Summary      string
	Now          time.Time
	// Approval optionally consumes a single-use APPROVED PendingApproval atomically with the lease claim.
	Approval *ApprovalClaimSpec
	// Precheck runs against the freshly loaded migration (after any expired-lease reclamation)
	// before acquiring the lease. It must be pure, read-only, and safe to repeat across Spanner
	// transaction retries.
	Precheck func(m *model.Migration) error
}

func mintOperationID() string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "op-" + hex.EncodeToString(b)
}

func operationInProgressError(m *model.Migration) error {
	a := m.ActiveOperation
	return model.Conflict(
		"OPERATION_IN_PROGRESS",
		fmt.Sprintf("operation %q (operation_id=%s, step=%s) is already active on migration %s",
			a.Type, a.OperationID, a.Step, m.MigrationID),
		a,
	)
}

func requestConflictError(reqID string, existing *model.OperationRecord) error {
	return model.Conflict(
		"OPERATION_CONFLICT",
		fmt.Sprintf("request_id %q was already used for %s (operation_id=%s) with different parameters",
			reqID, existing.Type, existing.OperationID),
		map[string]any{
			"request_id":      reqID,
			"operation_id":    existing.OperationID,
			"existing_type":   existing.Type,
			"existing_status": existing.Status,
		},
	)
}

func reclaimExpiredLease(m *model.Migration, expiredOp *model.OperationRecord, now time.Time) (model.OperationRecord, error) {
	op := *m.ActiveOperation
	msg := fmt.Sprintf("operation %s (operation_id=%s) step %q exceeded its deadline (%s); lease reclaimed",
		op.Type, op.OperationID, op.Step, op.StepDeadline.UTC().Format(time.RFC3339))
	errPayload, err := json.Marshal(model.PreconditionFailed("OPERATION_DEADLINE_EXCEEDED", msg, map[string]any{
		"operation_id": op.OperationID,
		"request_id":   expiredOp.RequestID,
		"step":         op.Step,
		"deadline":     op.StepDeadline.UTC().Format(time.RFC3339),
	}))
	if err != nil {
		return model.OperationRecord{}, fmt.Errorf("marshal expired-lease error payload: %w", err)
	}

	reclaimedRec := *expiredOp
	reclaimedRec.Status = opStatusFailed
	reclaimedRec.Summary = msg
	reclaimedRec.ResultJSON = errPayload
	reclaimedRec.UpdatedAt = now

	m.Issues = append(m.Issues, model.Issue{
		ID:       "lease-expired-" + op.OperationID,
		Severity: issueSeverityError,
		Problem:  msg,
		Status:   issueStatusOpen,
		RaisedAt: now,
	})
	m.ActiveOperation = nil
	m.UpdatedAt = now
	return reclaimedRec, nil
}

func validateClaimSpec(spec ClaimSpec) error {
	if strings.TrimSpace(spec.MigrationID) == "" {
		return model.BadRequest("MISSING_MIGRATION_ID", "migration_id is required", nil)
	}
	if strings.TrimSpace(spec.RequestID) == "" {
		return model.BadRequest("MISSING_REQUEST_ID", "request_id is required on every mutating operation", nil)
	}
	if strings.TrimSpace(spec.Type) == "" {
		return model.BadRequest("MISSING_OPERATION_TYPE", "operation type is required", nil)
	}
	if strings.TrimSpace(spec.RequestHash) == "" {
		return model.BadRequest("MISSING_REQUEST_HASH", "request_hash is required on every mutating operation", nil)
	}
	if spec.Now.IsZero() {
		return model.BadRequest("MISSING_NOW", "now timestamp is required", nil)
	}
	if !spec.StepDeadline.After(spec.Now) {
		return model.BadRequest("INVALID_STEP_DEADLINE", "step_deadline must be in the future", nil)
	}
	if spec.Approval != nil && strings.TrimSpace(spec.Approval.ApprovalID) == "" {
		return model.BadRequest("MISSING_APPROVAL_ID", "approval_id is required when Approval is set", nil)
	}
	return nil
}

type claimPlan struct {
	result           ClaimResult
	reclaimedOp      *model.OperationRecord
	newOp            *model.OperationRecord
	consumedApproval *model.PendingApproval
	mutated          bool
	refusalError     error
}

type approvalLoader func() (*model.PendingApproval, []*model.PendingApproval, error)

// applyClaim executes the pure claim state machine:
// 1) expired-deadline reclamation (signaled by expiredOp != nil; committed even when a later
// conflict, Precheck, or approval check refuses the incoming claim),
// 2) (MigrationId, RequestId) replay/conflict check, 3) active-lease check, 4) Precheck,
// 5) optional single-use approval verification and consumption, 6) lease acquisition.
func applyClaim(m *model.Migration, ver int64, expiredOp, existingByReq *model.OperationRecord, spec ClaimSpec, newOpID string, loadApproval approvalLoader) (claimPlan, error) {
	var plan claimPlan
	if expiredOp != nil {
		rec, err := reclaimExpiredLease(m, expiredOp, spec.Now)
		if err != nil {
			return claimPlan{}, err
		}
		plan.reclaimedOp = &rec
		plan.mutated = true
		if existingByReq != nil && existingByReq.OperationID == rec.OperationID {
			existingByReq = &rec
		}
	}

	if existingByReq != nil {
		if existingByReq.Type != spec.Type || existingByReq.RequestHash != spec.RequestHash {
			plan.refusalError = requestConflictError(spec.RequestID, existingByReq)
			return plan, nil
		}
		var status ClaimStatus
		switch existingByReq.Status {
		case opStatusSucceeded:
			status = ClaimReplaySucceeded
		case opStatusFailed:
			status = ClaimReplayFailed
		case opStatusInProgress:
			status = ClaimReplayInProgress
		default:
			return claimPlan{}, fmt.Errorf("unexpected operation status %q for %s", existingByReq.Status, existingByReq.OperationID)
		}
		plan.result = ClaimResult{
			Status:       status,
			Migration:    m,
			Version:      ver,
			OperationRec: existingByReq,
		}
		return plan, nil
	}

	if m.ActiveOperation != nil {
		plan.refusalError = operationInProgressError(m)
		return plan, nil
	}

	if spec.Precheck != nil {
		if err := spec.Precheck(m); err != nil {
			plan.refusalError = err
			return plan, nil
		}
	}

	var consumed *model.PendingApproval
	if spec.Approval != nil {
		target, reqRows, err := loadApproval()
		if err != nil {
			var ae *model.AppError
			if errors.As(err, &ae) {
				plan.refusalError = ae
				return plan, nil
			}
			return claimPlan{}, err
		}
		consumed, err = consumeApprovalForClaim(target, reqRows, spec.Approval, spec.RequestID, spec.RequestHash, spec.Now)
		if err != nil {
			plan.refusalError = err
			return plan, nil
		}
	}

	m.ActiveOperation = &model.ActiveOperation{
		OperationID:  newOpID,
		Type:         spec.Type,
		Step:         spec.Step,
		StartedAt:    spec.Now,
		StepDeadline: spec.StepDeadline,
	}
	summary := spec.Summary
	if summary == "" {
		summary = fmt.Sprintf("Started %s (step=%s).", spec.Type, spec.Step)
	}
	opRec := model.OperationRecord{
		OperationID: newOpID,
		RequestID:   spec.RequestID,
		Type:        spec.Type,
		RequestHash: spec.RequestHash,
		Status:      opStatusInProgress,
		Summary:     summary,
		CreatedAt:   spec.Now,
		UpdatedAt:   spec.Now,
	}
	m.UpdatedAt = spec.Now

	plan.newOp = &opRec
	plan.consumedApproval = consumed
	plan.mutated = true
	plan.result = ClaimResult{
		Status:       ClaimClaimed,
		Migration:    m,
		Version:      ver,
		OperationRec: &opRec,
	}
	return plan, nil
}

// ClaimOperation atomically reclaims expired leases, checks (MigrationId, RequestId) idempotency
// via point index lookup, runs Precheck, optionally consumes one APPROVED PendingApproval,
// acquires the lease with a minted OperationID, and writes only the affected Migration,
// Operations, and PendingApprovals rows inside one Spanner transaction.
func (s *SpannerStore) ClaimOperation(ctx context.Context, spec ClaimSpec) (ClaimResult, error) {
	if err := validateClaimSpec(spec); err != nil {
		return ClaimResult{}, err
	}
	newOpID := mintOperationID()

	var (
		res        ClaimResult
		refusalErr error
	)
	_, err := s.client.ReadWriteTransaction(ctx, func(ctx context.Context, txn *spanner.ReadWriteTransaction) error {
		res, refusalErr = ClaimResult{}, nil
		m, ver, err := readMigrationTx(ctx, txn, spec.MigrationID)
		if err != nil {
			return err
		}

		var expiredOp *model.OperationRecord
		if m.ActiveOperation != nil && !m.ActiveOperation.StepDeadline.IsZero() && spec.Now.After(m.ActiveOperation.StepDeadline) {
			expiredOp, err = readOperationByIDTx(ctx, txn, spec.MigrationID, m.ActiveOperation.OperationID)
			if err != nil {
				return err
			}
		}
		existingByReq, err := findOperationByRequestIDTx(ctx, txn, spec.MigrationID, spec.RequestID)
		if err != nil {
			return err
		}

		loadApr := func() (*model.PendingApproval, []*model.PendingApproval, error) {
			return loadApprovalForClaimTx(ctx, txn, spec.MigrationID, spec.Approval.ApprovalID)
		}
		plan, err := applyClaim(m, ver, expiredOp, existingByReq, spec, newOpID, loadApr)
		if err != nil {
			return err
		}
		if !plan.mutated {
			if plan.refusalError != nil {
				return plan.refusalError
			}
			res = plan.result
			return nil
		}

		nextVer := ver + 1
		if err := writeMigrationTx(ctx, txn, m, nextVer); err != nil {
			return err
		}
		var muts []*spanner.Mutation
		if plan.reclaimedOp != nil {
			muts = append(muts, operationUpdateMutation(spec.MigrationID, *plan.reclaimedOp))
		}
		if plan.newOp != nil {
			muts = append(muts, operationInsertMutation(spec.MigrationID, *plan.newOp))
		}
		if plan.consumedApproval != nil {
			muts = append(muts, approvalConsumeMutation(plan.consumedApproval))
		}
		if len(muts) > 0 {
			if err := txn.BufferWrite(muts); err != nil {
				return err
			}
		}
		if plan.refusalError != nil {
			refusalErr = plan.refusalError
			return nil
		}
		plan.result.Version = nextVer
		res = plan.result
		return nil
	})
	if err != nil {
		return ClaimResult{}, unwrapTxnError(err)
	}
	if refusalErr != nil {
		return ClaimResult{}, refusalErr
	}
	return res, nil
}
