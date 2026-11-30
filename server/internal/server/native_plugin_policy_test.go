package server

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"

	"github.com/gonvex/gonvex/pkg/manifest"
	"github.com/gonvex/gonvex/pkg/projectbundle"
	"github.com/gonvex/gonvex/server/internal/config"
)

func TestNativePluginPolicyTrustsOnlyOperatorProjects(t *testing.T) {
	keyed := config.Config{
		AdminKey:             "admin",
		ProjectKeys:          map[string]string{"env-project": "env-key"},
		NativePluginProjects: []string{" listed-project ", ""},
	}
	allow := nativePluginPolicy(keyed)
	// handleCreateProject adds dashboard projects to this map after boot; they
	// must not inherit the operator trust of the boot-time env snapshot.
	keyed.ProjectKeys["dashboard-project"] = "dashboard-key"
	for projectID, want := range map[string]bool{
		"listed-project":    true,
		"env-project":       true,
		"dashboard-project": false,
		"":                  false,
	} {
		if got := allow(projectID); got != want {
			t.Errorf("keyed runtime allow(%q) = %v, want %v", projectID, got, want)
		}
	}
	if !nativePluginPolicy(config.Config{AdminKey: "admin", NativePluginProjects: []string{"*"}})("anything") {
		t.Error(`GONVEX_NATIVE_PLUGIN_PROJECTS="*" did not allow every project`)
	}
	// No runtime shape implies trust-all; local stacks opt in with "*".
	for name, cfg := range map[string]config.Config{
		"no configuration":           {},
		"dashboard session secret":   {DashboardSecret: "secret"},
		"dashboard auth project":     {DashboardAuthProjectID: "dashboard-auth"},
		"unauthenticated sync":       {AllowUnauthenticatedSync: true},
		"admin key":                  {AdminKey: "admin"},
		"dev sync key":               {DevSyncKey: "sync"},
		"require auth":               {RequireAuth: true},
		"empty project keys element": {ProjectKeys: map[string]string{"blank-key": " "}},
	} {
		if nativePluginPolicy(cfg)("anything") || nativePluginPolicy(cfg)("blank-key") {
			t.Errorf("runtime with %s trusted an unlisted project", name)
		}
	}
}

func TestNativePluginPolicyIgnoresMalformedProjectKeys(t *testing.T) {
	t.Setenv("GONVEX_PROJECT_KEYS", `{"broken":`)
	t.Setenv("GONVEX_NATIVE_PLUGIN_PROJECTS", "")
	cfg := config.FromEnv()
	if len(cfg.ProjectKeys) != 0 {
		t.Fatalf("malformed GONVEX_PROJECT_KEYS parsed as %v", cfg.ProjectKeys)
	}
	if nativePluginPolicy(cfg)("broken") || nativePluginPolicy(cfg)("anything") {
		t.Fatal("malformed GONVEX_PROJECT_KEYS widened native plugin trust")
	}
}

func untrustedBundleManifest(project string) manifest.Manifest {
	files := map[string]string{"app/register.go": projectbundle.EncodeFile([]byte("package app\n\nfunc init() { panic(\"must never run\") }\n"))}
	return manifest.Manifest{
		Project:   project,
		Functions: map[string]manifest.FunctionEntry{},
		Schema:    manifest.EmptySchema(),
		Bundle:    &manifest.SourceBundle{Hash: projectbundle.HashFiles(files), PackageName: "app", Files: files},
	}
}

func postSync(t *testing.T, server *Server, payload any, project string, key string) *httptest.ResponseRecorder {
	t.Helper()
	raw, err := json.Marshal(payload)
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(raw))
	request.Header.Set("x-gonvex-project-id", project)
	if key != "" {
		request.Header.Set("x-gonvex-key", key)
	}
	recorder := httptest.NewRecorder()
	server.handleDevSync(recorder, request)
	return recorder
}

func requireNativePluginRefusal(t *testing.T, server *Server, recorder *httptest.ResponseRecorder, project string) {
	t.Helper()
	if recorder.Code != http.StatusForbidden || !strings.Contains(recorder.Body.String(), "native Go plugins are not enabled") {
		t.Fatalf("untrusted project bundle sync = %d %s, want 403 native plugin refusal", recorder.Code, recorder.Body.String())
	}
	if recorder.Header().Get("X-Gonvex-Recycle-Worker") != "" {
		t.Fatal("refused sync asked the supervisor to recycle the worker")
	}
	if server.runtime.AppForProject(project) != nil || server.runtime.ManifestForProject(project).Bundle != nil {
		t.Fatal("refused bundle was loaded into the runtime")
	}
}

// TestDevSyncRejectsNativeBundleForUntrustedProjectKey is the WHSEC-2026-008
// regression: a project's own valid sync key used to be enough to compile and
// dlopen arbitrary Go inside the shared runtime process.
func TestDevSyncRejectsNativeBundleForUntrustedProjectKey(t *testing.T) {
	server := New(config.Config{
		AdminKey:       "admin",
		ProjectKeys:    map[string]string{"operator-project": "operator-key"},
		PluginCacheDir: t.TempDir(),
	})
	// Same registration handleCreateProject performs for a dashboard project.
	server.config.ProjectKeys["tenant-dev-project"] = "tenant-dev-key"

	recorder := postSync(t, server, untrustedBundleManifest("tenant-dev-project"), "tenant-dev-project", "tenant-dev-key")
	requireNativePluginRefusal(t, server, recorder, "tenant-dev-project")

	// A persisted bundle written before this policy is skipped at hydration
	// without turning /healthz red, and remembered so per-request hydration
	// stops re-reading the control database for it.
	err := server.syncRuntimeManifest(untrustedBundleManifest("tenant-dev-project"))
	if !errors.Is(err, projectbundle.ErrNativePluginNotAllowed) {
		t.Fatalf("hydrating untrusted persisted bundle error = %v, want ErrNativePluginNotAllowed", err)
	}
	if count := server.runtimeHydrationFailureCount(); count != 0 {
		t.Fatalf("policy refusal counted as %d hydration failures", count)
	}
	if !server.bundleRefused("tenant-dev-project") {
		t.Fatal("refused persisted bundle was not remembered")
	}
	schemaOnly := untrustedBundleManifest("tenant-dev-project")
	schemaOnly.Bundle = nil
	if err := server.syncRuntimeManifest(schemaOnly); err != nil {
		t.Fatalf("schema-only manifest for an untrusted project: %v", err)
	}
	if server.bundleRefused("tenant-dev-project") {
		t.Fatal("a successful sync did not clear the refused-bundle marker")
	}
}

// TestDevSyncDashboardAuthRuntimeWithoutKeysDoesNotTrustAll covers a runtime
// that has dashboard auth but no sync keys, even with unauthenticated sync on.
func TestDevSyncDashboardAuthRuntimeWithoutKeysDoesNotTrustAll(t *testing.T) {
	server := New(config.Config{
		DashboardSecret:          "dashboard-secret",
		AllowUnauthenticatedSync: true,
		PluginCacheDir:           t.TempDir(),
	})
	recorder := postSync(t, server, untrustedBundleManifest("dashboard-project"), "dashboard-project", "")
	requireNativePluginRefusal(t, server, recorder, "dashboard-project")
}

func fixtureBundleManifest(t *testing.T, moduleRoot string, projectID string) manifest.Manifest {
	t.Helper()
	fixture := loadBundleHashCompatibilityFixture(t, moduleRoot)
	return manifest.Manifest{
		Project: projectID,
		Functions: map[string]manifest.FunctionEntry{
			"fixture.echo": {Kind: "query", Handler: "FixtureEcho", File: "app/register.go"},
		},
		Schema: manifest.EmptySchema(),
		Bundle: &manifest.SourceBundle{
			Hash:        fixture.CanonicalHash,
			ModulePath:  "gonvexapp/" + projectID,
			PackageName: "app",
			Files:       fixture.Files,
		},
	}
}

func requireFixtureEcho(t *testing.T, server *Server, projectID string) {
	t.Helper()
	if server.runtime.AppForProject(projectID) == nil {
		t.Fatal("trusted bundle was not loaded")
	}
	result, err := server.executeQuery(context.Background(), projectID, "fixture.echo", json.RawMessage(`{"message":"Ada"}`))
	if err != nil {
		t.Fatalf("execute trusted bundle query: %v", err)
	}
	if encoded, _ := json.Marshal(result); string(encoded) != `{"message":"Ada"}` {
		t.Fatalf("trusted bundle query result = %s", encoded)
	}
}

// TestDevSyncLoadsNativeBundleForAllowlistedProject is the positive control
// for how Whagons' own backend deploys (registry key + allowlist), and proves
// an untrusted project cannot reuse the trusted project's compiled bundle by
// sending the identical module path and hash.
func TestDevSyncLoadsNativeBundleForAllowlistedProject(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows")
	}
	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	projectID := fmt.Sprintf("allowlisted-sync-test-%d", bundleTestSequence.Add(1))
	server := New(config.Config{
		AdminKey:             "admin",
		ProjectKeys:          map[string]string{"operator-project": "operator-key"},
		NativePluginProjects: []string{projectID},
		GonvexModuleRoot:     moduleRoot,
		PluginCacheDir:       t.TempDir(),
	})
	// Registry-created project keys, trusted only through the allowlist.
	server.config.ProjectKeys[projectID] = "allowlisted-key"
	server.config.ProjectKeys["copycat-project"] = "copycat-key"

	trusted := fixtureBundleManifest(t, moduleRoot, projectID)
	if recorder := postSync(t, server, trusted, projectID, "allowlisted-key"); recorder.Code != http.StatusOK {
		t.Fatalf("allowlisted bundle sync = %d %s, want 200", recorder.Code, recorder.Body.String())
	}
	requireFixtureEcho(t, server, projectID)

	copycat := trusted
	copycat.Project = "copycat-project"
	recorder := postSync(t, server, copycat, "copycat-project", "copycat-key")
	requireNativePluginRefusal(t, server, recorder, "copycat-project")
	if err := server.syncRuntimeManifest(copycat); !errors.Is(err, projectbundle.ErrNativePluginNotAllowed) {
		t.Fatalf("loader reused the trusted bundle for an untrusted project: %v", err)
	}
	if server.runtime.AppForProject("copycat-project") != nil {
		t.Fatal("untrusted project received the trusted project's app")
	}
}

// TestDevSyncLoadsNativeBundleForEnvConfiguredProjectKey: a project whose key
// the operator set in GONVEX_PROJECT_KEYS is trusted without an allowlist entry.
func TestDevSyncLoadsNativeBundleForEnvConfiguredProjectKey(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows")
	}
	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	projectID := fmt.Sprintf("env-key-sync-test-%d", bundleTestSequence.Add(1))
	server := New(config.Config{
		AdminKey:         "admin",
		ProjectKeys:      map[string]string{projectID: "env-key"},
		GonvexModuleRoot: moduleRoot,
		PluginCacheDir:   t.TempDir(),
	})
	if recorder := postSync(t, server, fixtureBundleManifest(t, moduleRoot, projectID), projectID, "env-key"); recorder.Code != http.StatusOK {
		t.Fatalf("env-key project bundle sync = %d %s, want 200", recorder.Code, recorder.Body.String())
	}
	requireFixtureEcho(t, server, projectID)
}
