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

// Package model defines what Migration Core records about each migration in its state database,
// and the errors Core returns to its callers.
package model

import (
	"fmt"
	"net/http"
)

// AppError is the error format Core returns to its callers. HTTPStatus gives the kind of failure,
// Code is a fixed string callers can check, and Details holds optional extra data, such as the ID
// of a conflicting migration.
type AppError struct {
	HTTPStatus int    `json:"http_status"`
	Code       string `json:"code"`
	Message    string `json:"message"`
	Details    any    `json:"details,omitempty"`
}

func (e *AppError) Error() string {
	return fmt.Sprintf("%s: %s", e.Code, e.Message)
}

// BadRequest returns a 400 AppError for invalid input.
func BadRequest(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusBadRequest, Code: code, Message: msg, Details: details}
}

// NotFound returns a 404 AppError for something that does not exist.
func NotFound(msg string) *AppError {
	return &AppError{HTTPStatus: http.StatusNotFound, Code: "NOT_FOUND", Message: msg}
}

// Conflict returns a 409 AppError for a request that clashes with existing or in-progress work.
func Conflict(code, msg string, details any) *AppError {
	return &AppError{HTTPStatus: http.StatusConflict, Code: code, Message: msg, Details: details}
}
