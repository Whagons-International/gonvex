package server

import (
	"bytes"
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"
	"time"

	"github.com/gonvex/gonvex/server/internal/config"
	"github.com/google/uuid"
)

// Builds 5.0.0+aaaaaaa and 5.0.1+bbbbbbb report before the fix ships in
// 5.0.2+ccccccc; 5.0.3+ddddddd ships after it.
func oldBuildScenario(t *testing.T, ingest func(eventID, release string, at time.Time), status func() (string, bool), resolve func(release string)) {
	t.Helper()
	base := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	ingest("old-1", "5.0.0+aaaaaaa", base)
	ingest("old-2", "5.0.1+bbbbbbb", base.Add(time.Hour))
	resolve("5.0.2+ccccccc")
	for i, release := range []string{"5.0.0+aaaaaaa", "5.0.1+bbbbbbb"} {
		ingest(fmt.Sprintf("stale-%d", i), release, base.Add(time.Duration(2+i)*time.Hour))
		if got, regression := status(); got != "resolved" || regression {
			t.Fatalf("an event from old build %s reopened the group: %s regression=%v", release, got, regression)
		}
	}
	for _, release := range []string{"5.0.2+ccccccc", "5.0.3+ddddddd", "5.0.1+bbbbbbbb", ""} {
		resolve("5.0.2+ccccccc")
		ingest("new-"+release, release, base.Add(5*time.Hour))
		if got, regression := status(); got != "unresolved" || !regression {
			t.Fatalf("an event from %q must reopen the group as a regression: %s regression=%v", release, got, regression)
		}
	}
	// Without a fixed build, any new occurrence still reopens.
	resolve("")
	ingest("legacy", "5.0.0+aaaaaaa", base.Add(6*time.Hour))
	if got, regression := status(); got != "unresolved" || !regression {
		t.Fatalf("resolving without a release must keep reopening on any event: %s regression=%v", got, regression)
	}
}

func TestResolvedErrorIgnoresOldBuildsAndReopensOnFixedOrNewerBuilds(t *testing.T) {
	s := New(config.Config{})
	project := "project-a"
	send := func(method, path, body string) *httptest.ResponseRecorder {
		request := httptest.NewRequest(method, path, bytes.NewBufferString(body))
		request.Header.Set("x-gonvex-project-id", project)
		recorder := httptest.NewRecorder()
		s.Handler().ServeHTTP(recorder, request)
		return recorder
	}
	var fp string
	ingest := func(eventID, release string, at time.Time) {
		event, _ := json.Marshal(capturedError{EventID: eventID, Message: "boom", Culprit: "at save (src/a.ts:1:1)", Release: release, Timestamp: at.Format(time.RFC3339Nano)})
		if recorder := send(http.MethodPost, "/errors/envelope", `{"events":[`+string(event)+`]}`); recorder.Code != http.StatusAccepted {
			t.Fatalf("ingestion failed: %d %s", recorder.Code, recorder.Body.String())
		}
		fp = fingerprint(capturedError{Project: project, Message: "boom", Culprit: "at save (src/a.ts:1:1)"})
	}
	status := func() (string, bool) {
		recorder := send(http.MethodGet, "/dev/errors/groups/"+fp, "")
		var group errorGroup
		if err := json.Unmarshal(recorder.Body.Bytes(), &group); err != nil {
			t.Fatalf("group read failed: %d %s", recorder.Code, recorder.Body.String())
		}
		return group.Status, group.Regression
	}
	resolve := func(release string) {
		// Both field names are accepted; the v2 runtime calls it resolvedInRelease.
		field := "resolvedRelease"
		if release == "5.0.2+ccccccc" {
			field = "resolvedInRelease"
		}
		body, _ := json.Marshal(map[string]string{"status": "resolved", field: release})
		if recorder := send(http.MethodPatch, "/dev/errors/groups/"+fp, string(body)); recorder.Code != http.StatusOK {
			t.Fatalf("resolve failed: %d %s", recorder.Code, recorder.Body.String())
		}
	}
	oldBuildScenario(t, ingest, status, resolve)

	if recorder := send(http.MethodPatch, "/dev/errors/groups/"+fp, `{"status":"ignored","resolvedRelease":"5.0.2+ccccccc"}`); recorder.Code != http.StatusBadRequest {
		t.Fatalf("resolvedRelease without status resolved must be rejected: %d", recorder.Code)
	}
}

func TestPostgresResolvedErrorIgnoresOldBuilds(t *testing.T) {
	url := os.Getenv("GONVEX_ERROR_TEST_POSTGRES_URL")
	if url == "" {
		t.Skip("set GONVEX_ERROR_TEST_POSTGRES_URL to a disposable Postgres database")
	}
	db, err := sql.Open("pgx", url)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	s := New(config.Config{})
	project := "test-error-old-build-" + uuid.NewString()
	s.telemetryDBs[project] = db
	ctx := context.Background()
	template := capturedError{Project: project, Message: "boom", Culprit: "at save (src/a.ts:1:1)"}
	fp := fingerprint(template)
	ingest := func(eventID, release string, at time.Time) {
		event := template
		event.EventID, event.Release, event.Timestamp = eventID, release, at.Format(time.RFC3339Nano)
		if _, accepted, err := s.persistError(ctx, event); err != nil || !accepted {
			t.Fatalf("persist %s: %v %v", eventID, accepted, err)
		}
	}
	status := func() (string, bool) {
		group, _, err := s.persistentErrorGroup(ctx, project, fp)
		if err != nil || group == nil {
			t.Fatalf("read group: %v", err)
		}
		return group.Status, group.Regression
	}
	resolve := func(release string) {
		if _, _, err := s.updatePersistentErrorGroup(ctx, project, fp, errorGroupUpdate{Status: "resolved", ResolvedRelease: release}); err != nil {
			t.Fatal(err)
		}
	}
	oldBuildScenario(t, ingest, status, resolve)
}
