package projectbundle_test

import (
	"errors"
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
			loader.SetNativePluginPolicy(trustAllProjects)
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

func TestLoadRejectsAliasedBundleFilePathsBeforeWriting(t *testing.T) {
	tests := []struct {
		name      string
		files     map[string]string
		wantError string
	}{
		{
			name: "case folded files",
			files: map[string]string{
				"app/Foo.go": projectbundle.EncodeFile([]byte("package app\n")),
				"app/foo.go": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
		{
			name: "unicode normalized files",
			files: map[string]string{
				"app/caf\u00e9.go":  projectbundle.EncodeFile([]byte("package app\n")),
				"app/cafe\u0301.go": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
		{
			name: "case folded file and directory",
			files: map[string]string{
				"app/Feature":      projectbundle.EncodeFile([]byte("package app\n")),
				"app/feature/x.go": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
		{
			name: "case folded parent directories",
			files: map[string]string{
				"assets/Feature/a.txt": projectbundle.EncodeFile([]byte("a")),
				"assets/feature/b.txt": projectbundle.EncodeFile([]byte("b")),
			},
		},
		{
			name: "unicode normalized parent directories",
			files: map[string]string{
				"assets/caf\u00e9/a.txt":  projectbundle.EncodeFile([]byte("a")),
				"assets/cafe\u0301/b.txt": projectbundle.EncodeFile([]byte("b")),
			},
		},
		{
			name:      "windows short name parent directory",
			wantError: "invalid bundle file path",
			files: map[string]string{
				"assets/PROGRAM FILES/a.txt": projectbundle.EncodeFile([]byte("a")),
				"assets/progra~1/b.txt":      projectbundle.EncodeFile([]byte("b")),
			},
		},
		{
			name:      "windows numbered short name parent directory",
			wantError: "invalid bundle file path",
			files: map[string]string{
				"assets/PROGRAM FILES/a.txt": projectbundle.EncodeFile([]byte("a")),
				"assets/PROGRAM FOO/b.txt":   projectbundle.EncodeFile([]byte("b")),
				"assets/progra~2/c.txt":      projectbundle.EncodeFile([]byte("c")),
			},
		},
		{
			name: "exact file and directory prefix",
			files: map[string]string{
				"assets/feature":       projectbundle.EncodeFile([]byte("file")),
				"assets/feature/a.txt": projectbundle.EncodeFile([]byte("nested")),
			},
		},
		{
			name: "normalized file and directory prefix",
			files: map[string]string{
				"assets/Feature":       projectbundle.EncodeFile([]byte("file")),
				"assets/feature/a.txt": projectbundle.EncodeFile([]byte("nested")),
			},
		},
		{
			name: "generated go mod",
			files: map[string]string{
				"GO.MOD": projectbundle.EncodeFile([]byte("module attacker\n")),
			},
		},
		{
			name:      "generated plugin main short name",
			wantError: "invalid bundle file path",
			files: map[string]string{
				"PLUGIN~1.GO": projectbundle.EncodeFile([]byte("package main\n")),
			},
		},
		{
			name: "required app directory",
			files: map[string]string{
				"APP": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
		{
			name: "required app directory uppercase descendant",
			files: map[string]string{
				"APP/evil.go": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
		{
			name: "required app directory mixed-case nested descendant",
			files: map[string]string{
				"App/nested/evil.go": projectbundle.EncodeFile([]byte("package app\n")),
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			cacheDir := filepath.Join(t.TempDir(), "cache")
			bundle := manifest.SourceBundle{
				Hash:        projectbundle.HashFiles(test.files),
				ModulePath:  "gonvexapp/aliased-path-test",
				PackageName: "app",
				Files:       test.files,
			}

			loader := projectbundle.NewLoader(cacheDir, "")
			loader.SetNativePluginPolicy(trustAllProjects)
			_, err := loader.Load("aliased-path-test", bundle)
			wantError := test.wantError
			if wantError == "" {
				wantError = "bundle file path collision"
			}
			if err == nil || !strings.Contains(err.Error(), wantError) {
				t.Fatalf("Load() error = %v, want %s", err, wantError)
			}
			if _, statErr := os.Stat(cacheDir); !os.IsNotExist(statErr) {
				t.Fatalf("cache directory was created before rejecting aliases: %v", statErr)
			}
		})
	}
}

func TestLoadRejectsMismatchedBundleHashBeforeWriting(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	bundle := manifest.SourceBundle{
		Hash:        strings.Repeat("0", 64),
		ModulePath:  "gonvexapp/mismatched-hash-test",
		PackageName: "app",
		Files: map[string]string{
			"app/register.go": projectbundle.EncodeFile([]byte("package app\n")),
		},
	}

	loader := projectbundle.NewLoader(cacheDir, "")
	loader.SetNativePluginPolicy(trustAllProjects)
	_, err := loader.Load("mismatched-hash-test", bundle)
	if err == nil || !strings.Contains(err.Error(), "bundle hash does not match source files") {
		t.Fatalf("Load() error = %v, want bundle hash mismatch", err)
	}
	if _, statErr := os.Stat(cacheDir); !os.IsNotExist(statErr) {
		t.Fatalf("cache directory was created before rejecting mismatched hash: %v", statErr)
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
			"app/register.go":              projectbundle.EncodeFile(source),
			"assets/feature/one/data.txt":  projectbundle.EncodeFile([]byte("one")),
			"assets/feature/two/data.txt":  projectbundle.EncodeFile([]byte("two")),
			"migrations/nested/0001.sql":   projectbundle.EncodeFile([]byte("SELECT 1;\n")),
			"migrations/nested/README.txt": projectbundle.EncodeFile([]byte("migration")),
		},
	}
	bundle.Hash = projectbundle.HashFiles(bundle.Files)

	loader := projectbundle.NewLoader(t.TempDir(), moduleRoot)
	loader.SetNativePluginPolicy(trustAllProjects)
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
	loader.SetNativePluginPolicy(trustAllProjects)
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

// trustAllProjects is the explicit opt-in a local or test runtime must make;
// a Loader without a policy refuses every bundle.
func trustAllProjects(string) bool { return true }

func TestLoaderWithoutPolicyRefusesBundles(t *testing.T) {
	files := map[string]string{"app/register.go": projectbundle.EncodeFile([]byte("package app\n"))}
	_, err := projectbundle.NewLoader(t.TempDir(), "").Load("any-project", manifest.SourceBundle{Hash: projectbundle.HashFiles(files), Files: files})
	if !errors.Is(err, projectbundle.ErrNativePluginNotAllowed) {
		t.Fatalf("Load() without a policy error = %v, want ErrNativePluginNotAllowed", err)
	}
}

func gonvexModuleRoot() (string, error) {
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		return "", os.ErrInvalid
	}
	return filepath.Clean(filepath.Join(filepath.Dir(file), "..", "..")), nil
}

func TestLoadRejectsUntrustedProjectBeforeWriting(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	files := map[string]string{
		"app/register.go": projectbundle.EncodeFile([]byte("package app\n\nfunc init() { panic(\"must never run\") }\n")),
	}
	loader := projectbundle.NewLoader(cacheDir, "")
	loader.SetNativePluginPolicy(func(projectID string) bool { return projectID == "operator-project" })

	_, err := loader.Load("tenant-project", manifest.SourceBundle{Hash: projectbundle.HashFiles(files), PackageName: "app", Files: files})
	if !errors.Is(err, projectbundle.ErrNativePluginNotAllowed) {
		t.Fatalf("Load() error = %v, want ErrNativePluginNotAllowed", err)
	}
	if _, statErr := os.Stat(cacheDir); !os.IsNotExist(statErr) {
		t.Fatalf("cache directory was created for an untrusted project: %v", statErr)
	}
	if loader.AppForProject("tenant-project") != nil {
		t.Fatal("untrusted project has a loaded app")
	}
}
