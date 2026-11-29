package projectbundle_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/pkg/manifest"
	"github.com/gonvex/gonvex/pkg/projectbundle"
)

func TestLoadRejectsUnsafeBundleFilePathsBeforeWriting(t *testing.T) {
	tests := []struct {
		name string
		path func(string) string
	}{
		{name: "empty", path: func(string) string { return "" }},
		{name: "current directory", path: func(string) string { return "." }},
		{name: "parent traversal", path: func(string) string { return "../../escaped.go" }},
		{name: "in-bundle parent segment", path: func(string) string { return "app/../register.go" }},
		{name: "cleaned parent traversal", path: func(string) string { return "app/../../escaped.go" }},
		{name: "backslash parent traversal", path: func(string) string { return `..\..\escaped.go` }},
		{name: "mixed separator parent traversal", path: func(string) string { return `app\../..\escaped.go` }},
		{name: "windows normalized parent traversal", path: func(string) string { return "app/.. /escaped.go" }},
		{name: "posix absolute", path: func(root string) string { return filepath.Join(root, "absolute.go") }},
		{name: "windows drive absolute with backslashes", path: func(string) string { return `C:\escaped.go` }},
		{name: "windows drive absolute with slashes", path: func(string) string { return `C:/escaped.go` }},
		{name: "windows drive relative", path: func(string) string { return `C:escaped.go` }},
		{name: "windows UNC absolute", path: func(string) string { return `\\server\share\escaped.go` }},
		{name: "windows UNC absolute with slashes", path: func(string) string { return `//server/share/escaped.go` }},
		{name: "NUL byte", path: func(string) string { return "app/invalid\x00.go" }},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			root := t.TempDir()
			cacheDir := filepath.Join(root, "cache")
			bundlePath := test.path(root)
			files := map[string]string{bundlePath: projectbundle.EncodeFile([]byte("package app\n"))}
			bundle := manifest.SourceBundle{
				Hash:        projectbundle.HashFiles(files),
				ModulePath:  "gonvexapp/unsafe-path-test",
				PackageName: "app",
				Files:       files,
			}

			loader := projectbundle.NewLoader(cacheDir, "")
			_, err := loader.Load("unsafe-path-test", bundle)
			if err == nil || !strings.Contains(err.Error(), "invalid bundle file path") {
				t.Fatalf("Load() error = %v, want invalid bundle file path", err)
			}
			if _, statErr := os.Stat(cacheDir); !os.IsNotExist(statErr) {
				t.Fatalf("cache directory was created before rejecting %q: %v", bundlePath, statErr)
			}
		})
	}
}

func TestLoadProjectBundle(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}

	source, err := os.ReadFile(filepath.Join("testdata", "app", "register.go"))
	if err != nil {
		t.Fatal(err)
	}

	bundle := manifest.SourceBundle{
		Hash:        "test",
		ModulePath:  "gonvexapp/test-project",
		PackageName: "app",
		Files: map[string]string{
			"app/register.go":     projectbundle.EncodeFile(source),
			"migrations/0001.sql": projectbundle.EncodeFile([]byte("SELECT 1;\n")),
		},
	}
	bundle.Hash = projectbundle.HashFiles(bundle.Files)

	loader := projectbundle.NewLoader(t.TempDir(), moduleRoot)
	app, err := loader.Load("test-project", bundle)
	if err != nil {
		t.Fatalf("load bundle: %v", err)
	}
	if _, ok := app.Lookup("sample.echo"); !ok {
		t.Fatalf("expected sample.echo to be registered")
	}
}

func TestLoadSharedProjectBundleForMultipleProjects(t *testing.T) {
	if runtime.GOOS == "windows" {
		t.Skip("Go plugin bundles are not supported on Windows; use Linux/macOS runtime for plugin-backed sync tests")
	}

	moduleRoot, err := gonvexModuleRoot()
	if err != nil {
		t.Fatal(err)
	}

	source, err := os.ReadFile(filepath.Join("testdata", "app", "register.go"))
	if err != nil {
		t.Fatal(err)
	}

	bundle := manifest.SourceBundle{
		ModulePath:  "gonvexapp/shared-project",
		PackageName: "app",
		Files: map[string]string{
			"app/register.go": projectbundle.EncodeFile(source),
		},
	}
	bundle.Hash = projectbundle.HashFiles(bundle.Files)

	loader := projectbundle.NewLoader(t.TempDir(), moduleRoot)
	var sharedApp *gonvex.App
	for _, projectID := range []string{"web-project", "mobile-alias-project"} {
		app, loadErr := loader.Load(projectID, bundle)
		if loadErr != nil {
			t.Fatalf("load shared bundle for %s: %v", projectID, loadErr)
		}
		if _, ok := app.Lookup("sample.echo"); !ok {
			t.Fatalf("expected sample.echo to be registered for %s", projectID)
		}
		if sharedApp != nil && app != sharedApp {
			t.Fatalf("shared source bundle was opened more than once")
		}
		sharedApp = app
	}
}

func gonvexModuleRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", os.ErrInvalid
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..")), nil
}
