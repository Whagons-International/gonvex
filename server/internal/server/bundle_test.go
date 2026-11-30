package server

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"sync/atomic"
	"testing"

	"github.com/gonvex/gonvex/pkg/manifest"
	"github.com/gonvex/gonvex/pkg/projectbundle"
	"github.com/gonvex/gonvex/server/internal/config"
)

var bundleTestSequence atomic.Uint64

type bundleHashCompatibilityFixture struct {
	Files                map[string]string `json:"files"`
	CanonicalHash        string            `json:"canonicalHash"`
	LegacyTypeScriptHash string            `json:"legacyTypeScriptHash"`
}

func loadBundleHashCompatibilityFixture(t *testing.T, moduleRoot string) bundleHashCompatibilityFixture {
	t.Helper()
	payload, err := os.ReadFile(filepath.Join(moduleRoot, "pkg", "projectbundle", "testdata", "hash_compatibility.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture bundleHashCompatibilityFixture
	if err := json.Unmarshal(payload, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestDevSyncAcceptsLegacyTypeScriptBundleHash(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	fixture := loadBundleHashCompatibilityFixture(t, moduleRoot)
	projectID := fmt.Sprintf("legacy-sync-test-%d", bundleTestSequence.Add(1))
	bundle := manifest.SourceBundle{
		Hash:        fixture.LegacyTypeScriptHash,
		ModulePath:  "gonvexapp/" + projectID,
		PackageName: "app",
		Files:       fixture.Files,
	}
	payload, err := json.Marshal(manifest.Manifest{
		Project:     projectID,
		GeneratedAt: "now",
		Functions: map[string]manifest.FunctionEntry{
			"fixture.echo": {Kind: "query", Handler: "FixtureEcho", File: "app/register.go"},
		},
		Schema: manifest.EmptySchema(),
		Bundle: &bundle,
	})
	if err != nil {
		t.Fatal(err)
	}

	server := New(config.Config{
		NativePluginProjects:     []string{"*"},
		AllowUnauthenticatedSync: true,
		GonvexModuleRoot:         moduleRoot,
		PluginCacheDir:           t.TempDir(),
	})
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(payload)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("legacy bundle sync status = %d, want %d: %s", recorder.Code, http.StatusOK, recorder.Body.String())
	}
	if got := server.runtime.ManifestForProject(projectID).Bundle.Hash; got != fixture.LegacyTypeScriptHash {
		t.Fatalf("stored manifest hash = %q, want original legacy hash %q", got, fixture.LegacyTypeScriptHash)
	}
	result, err := server.executeQuery(context.Background(), projectID, "fixture.echo", json.RawMessage(`{"message":"Ada"}`))
	if err != nil {
		t.Fatalf("execute legacy-hash bundle query: %v", err)
	}
	resultPayload, err := json.Marshal(result)
	if err != nil {
		t.Fatalf("encode legacy-hash bundle query result: %v", err)
	}
	if string(resultPayload) != `{"message":"Ada"}` {
		t.Fatalf("legacy-hash bundle query result = %s", resultPayload)
	}
}

func TestPersistedLegacyTypeScriptBundleHydrates(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	fixture := loadBundleHashCompatibilityFixture(t, moduleRoot)
	projectID := fmt.Sprintf("legacy-hydration-test-%d", bundleTestSequence.Add(1))
	persistedPayload, err := json.Marshal(manifest.Manifest{
		Project:     projectID,
		GeneratedAt: "persisted",
		Functions: map[string]manifest.FunctionEntry{
			"fixture.echo": {Kind: "query", Handler: "FixtureEcho", File: "app/register.go"},
		},
		Schema: manifest.EmptySchema(),
		Bundle: &manifest.SourceBundle{
			Hash:        fixture.LegacyTypeScriptHash,
			ModulePath:  "gonvexapp/" + projectID,
			PackageName: "app",
			Files:       fixture.Files,
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	var persisted manifest.Manifest
	if err := json.Unmarshal(persistedPayload, &persisted); err != nil {
		t.Fatal(err)
	}

	server := New(config.Config{
		NativePluginProjects: []string{"*"},
		GonvexModuleRoot:     moduleRoot,
		PluginCacheDir:       t.TempDir(),
	})
	// hydrateRuntimeState and hydrateRuntimeStateForProject both pass persisted
	// manifests through this boundary after decoding them from Postgres.
	if err := server.syncRuntimeManifest(persisted); err != nil {
		t.Fatalf("hydrate persisted legacy bundle: %v", err)
	}
	if server.runtime.AppForProject(projectID) == nil {
		t.Fatal("persisted legacy bundle did not hydrate an app")
	}
	if got := server.runtime.ManifestForProject(projectID).Bundle.Hash; got != fixture.LegacyTypeScriptHash {
		t.Fatalf("hydrated manifest hash = %q, want persisted legacy hash %q", got, fixture.LegacyTypeScriptHash)
	}
}

func TestDevSyncLoadsProjectBundle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(filepath.Join(moduleRoot, "pkg", "projectbundle", "testdata", "app", "register.go"))
	if err != nil {
		t.Fatal(err)
	}

	projectID := fmt.Sprintf("sync-test-%d", bundleTestSequence.Add(1))
	bundle := manifest.SourceBundle{
		ModulePath:  "gonvexapp/" + projectID,
		PackageName: "app",
		Files: map[string]string{
			"app/register.go": projectbundle.EncodeFile(source),
		},
	}
	bundle.Hash = projectbundle.HashFiles(bundle.Files)

	payload, err := json.Marshal(map[string]any{
		"project":     projectID,
		"generatedAt": "now",
		"functions": map[string]any{
			"sample.echo": map[string]any{"kind": "query", "handler": "SampleEcho", "file": "app/register.go"},
		},
		"schema": map[string]any{"tables": map[string]any{}},
		"bundle": bundle,
	})
	if err != nil {
		t.Fatal(err)
	}

	server := New(config.Config{
		NativePluginProjects:     []string{"*"},
		AllowUnauthenticatedSync: true,
		GonvexModuleRoot:         moduleRoot,
		PluginCacheDir:           t.TempDir(),
	})
	recorder := httptest.NewRecorder()
	server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(payload)))
	if recorder.Code != http.StatusOK {
		t.Fatalf("expected status %d, got %d: %s", http.StatusOK, recorder.Code, recorder.Body.String())
	}

	app := server.runtime.AppForProject(projectID)
	if app == nil {
		t.Fatal("expected synced project app")
	}
	result, err := server.executeQuery(context.Background(), projectID, "sample.echo", json.RawMessage(`{"name":"Ada"}`))
	if err != nil {
		t.Fatalf("execute synced query: %v", err)
	}
	payloadMap, ok := result.(map[string]any)
	if !ok || payloadMap["name"] != "Ada" {
		t.Fatalf("unexpected result: %#v", result)
	}
}

func gonvexModuleRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", os.ErrInvalid
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..", "..")), nil
}

// TestDevSyncRecycleHeaderOnlyForModuleReplacement pins the recycle contract:
// a first bundle load leaves this worker current and an unchanged bundle loads
// nothing, so neither may request a recycle; only a sync that replaces an
// already-loaded module (which Go cannot unload) sets the header.
func TestDevSyncRecycleHeaderOnlyForModuleReplacement(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	source, err := os.ReadFile(filepath.Join(moduleRoot, "pkg", "projectbundle", "testdata", "app", "register.go"))
	if err != nil {
		t.Fatal(err)
	}

	projectID := fmt.Sprintf("sync-test-%d", bundleTestSequence.Add(1))
	payloadFor := func(sourceBytes []byte) []byte {
		bundle := manifest.SourceBundle{
			ModulePath:  "gonvexapp/" + projectID,
			PackageName: "app",
			Files: map[string]string{
				"app/register.go": projectbundle.EncodeFile(sourceBytes),
			},
		}
		bundle.Hash = projectbundle.HashFiles(bundle.Files)
		payload, err := json.Marshal(map[string]any{
			"project":     projectID,
			"generatedAt": "now",
			"functions": map[string]any{
				"sample.echo": map[string]any{"kind": "query", "handler": "SampleEcho", "file": "app/register.go"},
			},
			"schema": map[string]any{"tables": map[string]any{}},
			"bundle": bundle,
		})
		if err != nil {
			t.Fatal(err)
		}
		return payload
	}

	server := New(config.Config{
		NativePluginProjects:     []string{"*"},
		GonvexModuleRoot:         moduleRoot,
		PluginCacheDir:           t.TempDir(),
		AllowUnauthenticatedSync: true,
	})
	sync := func(payload []byte) *httptest.ResponseRecorder {
		recorder := httptest.NewRecorder()
		server.Handler().ServeHTTP(recorder, httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(payload)))
		if recorder.Code != http.StatusOK {
			t.Fatalf("expected status %d, got %d: %s", http.StatusOK, recorder.Code, recorder.Body.String())
		}
		return recorder
	}

	first := sync(payloadFor(source))
	if got := first.Header().Get("X-Gonvex-Recycle-Worker"); got != "" {
		t.Fatalf("first bundle load requested a recycle (header %q), want none", got)
	}
	unchanged := sync(payloadFor(source))
	if got := unchanged.Header().Get("X-Gonvex-Recycle-Worker"); got != "" {
		t.Fatalf("unchanged bundle sync requested a recycle (header %q), want none", got)
	}
	changed := sync(payloadFor(append(append([]byte{}, source...), []byte("\n// generation 2\n")...)))
	if got := changed.Header().Get("X-Gonvex-Recycle-Worker"); got != "1" {
		t.Fatalf("replacement bundle sync recycle header = %q, want \"1\"", got)
	}
}
