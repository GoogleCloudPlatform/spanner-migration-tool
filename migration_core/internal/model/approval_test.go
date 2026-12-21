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
	"net/http"
	"testing"
	"time"
)

func TestPendingApprovalEffectiveStatus(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	exp := t0.Add(15 * time.Minute)

	for _, tc := range []struct {
		name   string
		status string
		now    time.Time
		want   string
	}{
		{"PendingBeforeExpiry", ApprovalStatusPending, t0, ApprovalStatusPending},
		{"PendingAtExpiry", ApprovalStatusPending, exp, ApprovalStatusExpired},
		{"ApprovedBeforeExpiry", ApprovalStatusApproved, t0, ApprovalStatusApproved},
		{"ApprovedAtExpiry", ApprovalStatusApproved, exp, ApprovalStatusExpired},
		{"ConsumedPastExpiry", ApprovalStatusConsumed, exp.Add(time.Hour), ApprovalStatusConsumed},
		{"RejectedPastExpiry", ApprovalStatusRejected, exp.Add(time.Hour), ApprovalStatusRejected},
	} {
		a := &PendingApproval{Status: tc.status, ExpiresAt: exp}
		if got := a.EffectiveStatus(tc.now); got != tc.want {
			t.Errorf("%s: EffectiveStatus() = %q, want %q", tc.name, got, tc.want)
		}
	}
}

func TestApprovalRejected(t *testing.T) {
	t.Parallel()

	t0 := time.Date(2026, 12, 1, 10, 0, 0, 0, time.UTC)
	err := ApprovalRejected(&PendingApproval{
		MigrationID: "mig-1", ApprovalID: "apr-1", RequestID: "req-1", Action: "approve_plan",
		ApprovedBy: "bob@example.com", DecisionReason: "bad plan", DecidedAt: t0,
	})
	if err.HTTPStatus != http.StatusForbidden || err.Code != "APPROVAL_REJECTED" {
		t.Fatalf("ApprovalRejected = %+v", err)
	}
	details := err.Details.(map[string]any)
	if details["decided_at"] != t0.Format(time.RFC3339) || details["approved_by"] != "bob@example.com" {
		t.Errorf("unexpected details = %+v", details)
	}
}
