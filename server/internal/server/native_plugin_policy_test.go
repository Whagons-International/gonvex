package server

import (
	"bytes"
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
	if !nativePluginPolicy(config.Config{})("anything") {
		t.Error("unconfigured local runtime no longer loads plugins; zero-config gonvex dev would break")
	}
	for name, cfg := range map[string]config.Config{
		"admin key":    {AdminKey: "admin"},
		"dev sync key": {DevSyncKey: "sync"},
		"require auth": {RequireAuth: true},
	} {
		if nativePluginPolicy(cfg)("anything") {
			t.Errorf("runtime with %s trusted an unlisted project", name)
		}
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

	files := map[string]string{"app/register.go": projectbundle.EncodeFile([]byte("package app\n\nfunc init() { panic(\"must never run\") }\n"))}
	payload, err := json.Marshal(manifest.Manifest{
		Project:   "tenant-dev-project",
		Functions: map[string]manifest.FunctionEntry{},
		Schema:    manifest.EmptySchema(),
		Bundle:    &manifest.SourceBundle{Hash: projectbundle.HashFiles(files), PackageName: "app", Files: files},
	})
	if err != nil {
		t.Fatal(err)
	}
	request := httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(payload))
	request.Header.Set("x-gonvex-project-id", "tenant-dev-project")
	request.Header.Set("x-gonvex-key", "tenant-dev-key")
	recorder := httptest.NewRecorder()
	server.handleDevSync(recorder, request)

	if recorder.Code != http.StatusForbidden || !strings.Contains(recorder.Body.String(), "native Go plugins are not enabled") {
		t.Fatalf("untrusted project bundle sync = %d %s, want 403 native plugin refusal", recorder.Code, recorder.Body.String())
	}
	if recorder.Header().Get("X-Gonvex-Recycle-Worker") != "" {
		t.Fatal("refused sync asked the supervisor to recycle the worker")
	}
	if server.runtime.AppForProject("tenant-dev-project") != nil || server.runtime.ManifestForProject("tenant-dev-project").Bundle != nil {
		t.Fatal("refused bundle was loaded into the runtime")
	}

	// A persisted bundle written before this policy is skipped at hydration
	// without turning /healthz red for the whole runtime.
	err = server.syncRuntimeManifest(manifest.Manifest{
		Project: "tenant-dev-project",
		Schema:  manifest.EmptySchema(),
		Bundle:  &manifest.SourceBundle{Hash: projectbundle.HashFiles(files), PackageName: "app", Files: files},
	})
	if !errors.Is(err, projectbundle.ErrNativePluginNotAllowed) {
		t.Fatalf("hydrating untrusted persisted bundle error = %v, want ErrNativePluginNotAllowed", err)
	}
	if count := server.runtimeHydrationFailureCount(); count != 0 {
		t.Fatalf("policy refusal counted as %d hydration failures", count)
	}
}

// TestDevSyncLoadsNativeBundleForAllowlistedProject is the positive control:
// an operator-allowlisted project (how Whagons' own backend deploys) still
// syncs, compiles and serves its Go functions with its per-project key.
func TestDevSyncLoadsNativeBundleForAllowlistedProject(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows")
	}
	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}
	fixture := loadBundleHashCompatibilityFixture(t, moduleRoot)
	projectID := fmt.Sprintf("allowlisted-sync-test-%d", bundleTestSequence.Add(1))
	payload, err := json.Marshal(manifest.Manifest{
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
	})
	if err != nil {
		t.Fatal(err)
	}
	server := New(config.Config{
		AdminKey:             "admin",
		ProjectKeys:          map[string]string{"operator-project": "operator-key"},
		NativePluginProjects: []string{projectID},
		GonvexModuleRoot:     moduleRoot,
		PluginCacheDir:       t.TempDir(),
	})
	// Registry-created project key, trusted only through the allowlist.
	server.config.ProjectKeys[projectID] = "allowlisted-key"

	request := httptest.NewRequest(http.MethodPost, "/dev/sync", bytes.NewReader(payload))
	request.Header.Set("x-gonvex-project-id", projectID)
	request.Header.Set("x-gonvex-key", "allowlisted-key")
	recorder := httptest.NewRecorder()
	server.handleDevSync(recorder, request)
	if recorder.Code != http.StatusOK {
		t.Fatalf("allowlisted bundle sync = %d %s, want 200", recorder.Code, recorder.Body.String())
	}
	if server.runtime.AppForProject(projectID) == nil {
		t.Fatal("allowlisted bundle was not loaded")
	}
}
