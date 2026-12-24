package s3

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

type repackAdminStub struct {
	AdminBackend
}

func (repackAdminStub) RepackPreview(_ context.Context, opts RepackOptions) (RepackPreview, error) {
	return RepackPreview{Options: opts}, nil
}

func (repackAdminStub) RepackStatus(context.Context) (RepackStatus, error) {
	return RepackStatus{State: "idle"}, nil
}

func (repackAdminStub) StartRepack(context.Context, RepackOptions) (RepackStatus, error) {
	return RepackStatus{}, ErrRepackRunning
}

func (repackAdminStub) CancelRepack(context.Context) (RepackStatus, error) {
	return RepackStatus{State: "cancelled"}, nil
}

func TestRepackAdminRoutes(t *testing.T) {
	handler := NewAdmin(repackAdminStub{})
	for _, tc := range []struct {
		method, path, contains string
		code                   int
	}{
		{"GET", "/repack", "Slab Repacker", http.StatusOK},
		{"GET", "/repack/preview?reuploadBudget=12345", "12345", http.StatusOK},
		{"GET", "/repack/preview?reuploadBudget=invalid", "invalid", http.StatusBadRequest},
		{"GET", "/repack/status", "idle", http.StatusOK},
		{"POST", "/repack/start", ErrRepackRunning.Error(), http.StatusConflict},
		{"POST", "/repack/cancel", "cancelled", http.StatusOK},
	} {
		req := httptest.NewRequest(tc.method, tc.path, strings.NewReader("{}"))
		req.Header.Set("Content-Type", "application/json")
		rec := httptest.NewRecorder()
		handler.ServeHTTP(rec, req)
		if rec.Code != tc.code || !strings.Contains(rec.Body.String(), tc.contains) {
			t.Errorf("%s %s: got %d, want %d with %q", tc.method, tc.path, rec.Code, tc.code, tc.contains)
		}
	}
}
