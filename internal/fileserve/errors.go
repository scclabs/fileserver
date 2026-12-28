/*
Copyright 2026.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

package fileserve

import (
	"encoding/json"
	"errors"
	"io/fs"
	"net/http"
	"os"
	"strings"
	"syscall"
)

// Machine-readable error codes returned in JSON error responses.
const (
	CodeInvalidArgument       = "INVALID_ARGUMENT"
	CodeUnauthorized          = "UNAUTHORIZED"
	CodeForbidden             = "FORBIDDEN"
	CodeNotFound              = "NOT_FOUND"
	CodeMethodNotAllowed      = "METHOD_NOT_ALLOWED"
	CodeAlreadyExists         = "ALREADY_EXISTS"
	CodeDirNotEmpty           = "DIR_NOT_EMPTY"
	CodeOffsetMismatch        = "OFFSET_MISMATCH"
	CodeVolumeInUse           = "VOLUME_IN_USE"
	CodeBusy                  = "BUSY"
	CodePreconditionFailed    = "PRECONDITION_FAILED"
	CodeLimitExceeded         = "LIMIT_EXCEEDED"
	CodeFileTooLarge          = "FILE_TOO_LARGE"
	CodeChecksumMismatch      = "CHECKSUM_MISMATCH"
	CodeRateLimited           = "RATE_LIMITED"
	CodeCrossMountUnsupported = "CROSS_MOUNT_UNSUPPORTED"
	CodeInsufficientStorage   = "INSUFFICIENT_STORAGE"
	CodeBackendStarting       = "BACKEND_STARTING"
	CodeAuthUnavailable       = "AUTH_UNAVAILABLE"
	CodeSuspended             = "SUSPENDED"
	CodeWakeTimeout           = "WAKE_TIMEOUT"
	CodeInternalError         = "INTERNAL_ERROR"
)

// ErrorBody is the JSON envelope for error responses.
type ErrorBody struct {
	Error ErrorDetail `json:"error"`
}

// ErrorDetail describes one structured API error without leaking host paths.
type ErrorDetail struct {
	Code          string `json:"code"`
	Message       string `json:"message"`
	CurrentOffset *int64 `json:"currentOffset,omitempty"`
}

// WriteError writes a structured JSON error response.
func WriteError(w http.ResponseWriter, status int, code, msg string) {
	if msg == "" {
		msg = http.StatusText(status)
	}
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(ErrorBody{Error: ErrorDetail{Code: code, Message: msg}})
}

func writeOffsetError(w http.ResponseWriter, current int64, msg string) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(http.StatusConflict)
	_ = json.NewEncoder(w).Encode(ErrorBody{Error: ErrorDetail{
		Code:          CodeOffsetMismatch,
		Message:       msg,
		CurrentOffset: &current,
	}})
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

// mapErr normalizes errors from os.Root: escapes, symlink loops and
// "not a directory" all become fs.ErrNotExist so they surface as 404.
func mapErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, fs.ErrPermission) || errors.Is(err, fs.ErrExist) {
		return err
	}
	if pe, ok := errors.AsType[*fs.PathError](err); ok {
		if errors.Is(pe.Err, syscall.ENOTDIR) || errors.Is(pe.Err, syscall.ELOOP) ||
			strings.Contains(pe.Err.Error(), "escapes from parent") {
			return &fs.PathError{Op: pe.Op, Path: pe.Path, Err: fs.ErrNotExist}
		}
	}
	return err
}

// httpError maps filesystem errors to HTTP status codes and structured JSON
// errors without leaking error details (which may contain host paths).
func httpError(w http.ResponseWriter, err error) {
	err = mapErr(err)
	switch {
	case errors.Is(err, syscall.ENOSPC), errors.Is(err, syscall.EDQUOT):
		WriteError(w, http.StatusInsufficientStorage, CodeInsufficientStorage, "no space left on volume")
	case errors.Is(err, syscall.ENOTEMPTY):
		WriteError(w, http.StatusConflict, CodeDirNotEmpty, "directory is not empty")
	case errors.Is(err, os.ErrNotExist):
		WriteError(w, http.StatusNotFound, CodeNotFound, "not found")
	case errors.Is(err, os.ErrPermission):
		WriteError(w, http.StatusForbidden, CodeForbidden, "forbidden")
	case errors.Is(err, os.ErrExist):
		WriteError(w, http.StatusConflict, CodeAlreadyExists, "already exists")
	case errors.Is(err, os.ErrInvalid), errors.Is(err, syscall.EISDIR):
		WriteError(w, http.StatusBadRequest, CodeInvalidArgument, "invalid path or operation")
	default:
		WriteError(w, http.StatusInternalServerError, CodeInternalError, "internal server error")
	}
}
