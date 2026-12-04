package svcctl

import (
	"net/http/httptest"
	"testing"
)

func getReload(t *testing.T, s *ReloadStatus) string {
	t.Helper()
	w := httptest.NewRecorder()
	s.handle(t.Context(), nil, nil, w, nil)
	return w.Body.String()
}

func TestReloadStatusNotWatching(t *testing.T) {
	const want = `{"watching":false,"builds_started":0,"builds_reloaded":0,"last_result":""}`
	if got := getReload(t, NewReloadStatus(false)); got != want {
		t.Fatalf("got %s, want %s", got, want)
	}
}

func TestReloadStatusCountsBuilds(t *testing.T) {
	s := NewReloadStatus(true)
	s.BuildStarted()
	if s.started != 1 || s.reloaded != 0 || s.lastStartedAt.IsZero() {
		t.Fatalf("after a start: %+v", s)
	}
	s.BuildReloaded(false)
	if s.reloaded != 1 || s.lastResult != "FAILURE" || s.lastReloadedAt.IsZero() {
		t.Fatalf("after a failure: %+v", s)
	}
	s.BuildStarted()
	s.BuildReloaded(true)
	if s.started != 2 || s.reloaded != 2 || s.lastResult != "SUCCESS" {
		t.Fatalf("after a success: %+v", s)
	}
}
