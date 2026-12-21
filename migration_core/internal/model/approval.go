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

package model

import (
	"fmt"
	"net/http"
	"time"
)

// Approval statuses stored in PendingApprovals.Status.
const (
	ApprovalStatusPending  = "PENDING"
	ApprovalStatusApproved = "APPROVED"
	ApprovalStatusRejected = "REJECTED"
	ApprovalStatusConsumed = "CONSUMED"
	ApprovalStatusExpired  = "EXPIRED"
)

// Approval decisions accepted by DecideApproval.
const (
	ApprovalDecisionApprove = "approve"
	ApprovalDecisionReject  = "reject"
)

// PendingApproval represents a row in the PendingApprovals table.
type PendingApproval struct {
	MigrationID    string
	ApprovalID     string
	Token          string
	RequestID      string
	Action         string
	RequestHash    string
	Summary        string
	Status         string
	InitiatedBy    string
	ApprovedBy     string
	DecisionReason string
	CreatedAt      time.Time
	ExpiresAt      time.Time
	DecidedAt      time.Time
	ConsumedAt     time.Time
}

// EffectiveStatus returns EXPIRED when a PENDING or APPROVED row has reached ExpiresAt.
func (a *PendingApproval) EffectiveStatus(now time.Time) string {
	if (a.Status == ApprovalStatusPending || a.Status == ApprovalStatusApproved) && !now.Before(a.ExpiresAt) {
		return ApprovalStatusExpired
	}
	return a.Status
}

// ApprovalRejected constructs the permanent 403 error for a rejected approval request.
func ApprovalRejected(a *PendingApproval) *AppError {
	return &AppError{
		HTTPStatus: http.StatusForbidden,
		Code:       "APPROVAL_REJECTED",
		Message: fmt.Sprintf(
			"%s on migration %s was rejected by %s; this request_id cannot be retried (pass a new request_id to request approval again)",
			a.Action, a.MigrationID, a.ApprovedBy,
		),
		Details: map[string]any{
			"approval_id":     a.ApprovalID,
			"action":          a.Action,
			"migration_id":    a.MigrationID,
			"request_id":      a.RequestID,
			"approved_by":     a.ApprovedBy,
			"decision_reason": a.DecisionReason,
			"decided_at":      a.DecidedAt.UTC().Format(time.RFC3339),
		},
	}
}
