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

// Package model defines Migration Core's domain types, validation rules, and canonical error envelopes.
package model

import (
	"fmt"
	"net/http"
)

// AppError is Core's structured error envelope shared across HTTP, MCP, and store layers.
type AppError struct {
	HTTPStatus int    `json:"http_status"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	Details    any    `json:"details,omitempty"`
}

func (e *AppError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// BadRequest constructs a 400 domain error.
func BadRequest(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusBadRequest, Code: code, Message: msg, Details: details}
}

// Forbidden constructs a 403 domain error.
func Forbidden(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusForbidden, Code: code, Message: msg, Details: details}
}

// NotFound constructs a 404 domain error.
func NotFound(msg string) *AppError {
	return &AppError{HTTPStatus: http.StatusNotFound, Code: "NOT_FOUND", Message: msg}
}

// Conflict constructs a 409 domain error.
func Conflict(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusConflict, Code: code, Message: msg, Details: details}
}

// Gone constructs a 410 domain error.
func Gone(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusGone, Code: code, Message: msg, Details: details}
}

// PreconditionFailed constructs a 412 domain error.
func PreconditionFailed(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusPreconditionFailed, Code: code, Message: msg, Details: details}
}

// ServiceUnavailable constructs a 503 domain error.
func ServiceUnavailable(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusServiceUnavailable, Code: code, Message: msg, Details: details}
}
