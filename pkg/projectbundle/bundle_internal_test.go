package projectbundle

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

type hashCompatibilityFixture struct {
	Files                map[string]string `json:"files"`
	CanonicalHash        string            `json:"canonicalHash"`
	LegacyTypeScriptHash string            `json:"legacyTypeScriptHash"`
}

func readHashCompatibilityFixture(t *testing.T) hashCompatibilityFixture {
	t.Helper()
	payload, err := os.ReadFile(filepath.Join("testdata", "hash_compatibility.json"))
	if err != nil {
		t.Fatal(err)
	}
	var fixture hashCompatibilityFixture
	if err := json.Unmarshal(payload, &fixture); err != nil {
		t.Fatal(err)
	}
	return fixture
}

func TestBundleHashCompatibilityFixture(t *testing.T) {
	fixture := readHashCompatibilityFixture(t)
	canonicalNames := sortedKeys(fixture.Files)
	legacyNames := legacyTypeScriptSortedKeys(fixture.Files)
	if canonicalNames[2] != "app/\ue000.go" || canonicalNames[3] != "app/\U00010000.go" {
		t.Fatalf("canonical supplementary-plane order = %q, want BMP before non-BMP", canonicalNames[2:])
	}
	if legacyNames[2] != "app/\U00010000.go" || legacyNames[3] != "app/\ue000.go" {
		t.Fatalf("legacy TypeScript supplementary-plane order = %q, want UTF-16 order", legacyNames[2:])
	}
	if got := HashFiles(fixture.Files); got != fixture.CanonicalHash {
		t.Fatalf("canonical hash = %q, want %q", got, fixture.CanonicalHash)
	}
	if got := legacyTypeScriptHashFiles(fixture.Files); got != fixture.LegacyTypeScriptHash {
		t.Fatalf("legacy TypeScript hash = %q, want %q", got, fixture.LegacyTypeScriptHash)
	}
	for name, claimedHash := range map[string]string{
		"canonical": fixture.CanonicalHash,
		"legacy":    fixture.LegacyTypeScriptHash,
	} {
		t.Run(name, func(t *testing.T) {
			got, err := verifyBundleHash(fixture.Files, claimedHash)
			if err != nil {
				t.Fatalf("verifyBundleHash() error = %v", err)
			}
			if got != fixture.CanonicalHash {
				t.Fatalf("verified hash = %q, want canonical %q", got, fixture.CanonicalHash)
			}
		})
	}
	if _, err := verifyBundleHash(fixture.Files, strings.Repeat("0", 64)); err == nil || !strings.Contains(err.Error(), "bundle hash does not match source files") {
		t.Fatalf("verifyBundleHash() mismatch error = %v", err)
	}
	tampered := cloneFiles(fixture.Files)
	tampered["app/worker.go"] += "A"
	for name, claimedHash := range map[string]string{
		"canonical": fixture.CanonicalHash,
		"legacy":    fixture.LegacyTypeScriptHash,
	} {
		t.Run("reject tampered content with "+name+" claim", func(t *testing.T) {
			if _, err := verifyBundleHash(tampered, claimedHash); err == nil || !strings.Contains(err.Error(), "bundle hash does not match source files") {
				t.Fatalf("verifyBundleHash() tampered-content error = %v", err)
			}
		})
	}
	for name, files := range map[string]map[string]string{
		"unsafe legacy path": {
			"app:register.go": fixture.Files["app/register.go"],
		},
		"aliased legacy paths": {
			"app/Worker.go": fixture.Files["app/worker.go"],
			"app/worker.go": fixture.Files["app/worker.go"],
		},
	} {
		t.Run(name, func(t *testing.T) {
			if _, err := verifyBundleHash(files, legacyTypeScriptHashFiles(files)); err == nil {
				t.Fatal("legacy hash accepted invalid or colliding paths")
			}
		})
	}
}

func TestProjectWorkDirPreservesCacheMarkersForUnsafeAndCollidingIDs(t *testing.T) {
	testRoot := t.TempDir()
	cacheDir := filepath.Join(testRoot, "cache")
	if err := os.MkdirAll(cacheDir, 0o700); err != nil {
		t.Fatal(err)
	}
	cacheMarker := filepath.Join(cacheDir, "cache-marker")
	parentMarker := filepath.Join(testRoot, "parent-marker")
	for _, marker := range []string{cacheMarker, parentMarker} {
		if err := os.WriteFile(marker, []byte("preserve"), 0o600); err != nil {
			t.Fatal(err)
		}
	}

	workspaces := map[string]string{}
	for _, projectID := range []string{".", "..", "team/a", "team?a"} {
		cacheRoot, projectDir, err := newProjectWorkDir(cacheDir, projectID)
		if err != nil {
			t.Fatalf("newProjectWorkDir(%q): %v", projectID, err)
		}
		if !strings.HasPrefix(filepath.Base(projectDir), "project-"+projectCacheKey(projectID)+"-") {
			t.Fatalf("workspace %q is not keyed by the project digest", projectDir)
		}
		if otherID, exists := workspaces[projectDir]; exists {
			t.Fatalf("project IDs %q and %q shared workspace %q", otherID, projectID, projectDir)
		}
		workspaces[projectDir] = projectID
		if err := removeProjectWorkDir(cacheRoot, projectDir); err != nil {
			t.Fatalf("removeProjectWorkDir(%q): %v", projectID, err)
		}
		for _, marker := range []string{cacheMarker, parentMarker} {
			if contents, err := os.ReadFile(marker); err != nil || string(contents) != "preserve" {
				t.Fatalf("marker %q changed after project %q cleanup: contents=%q err=%v", marker, projectID, contents, err)
			}
		}
	}
}

func TestRemoveProjectWorkDirRefusesCacheRootAndAncestor(t *testing.T) {
	testRoot := t.TempDir()
	cacheRoot := filepath.Join(testRoot, "cache")
	if err := os.MkdirAll(cacheRoot, 0o700); err != nil {
		t.Fatal(err)
	}
	marker := filepath.Join(cacheRoot, "marker")
	if err := os.WriteFile(marker, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}

	for _, target := range []string{cacheRoot, testRoot} {
		if err := removeProjectWorkDir(cacheRoot, target); err == nil {
			t.Fatalf("removeProjectWorkDir(%q, %q) succeeded", cacheRoot, target)
		}
	}
	if contents, err := os.ReadFile(marker); err != nil || string(contents) != "preserve" {
		t.Fatalf("cache marker changed: contents=%q err=%v", contents, err)
	}
}

func TestProjectWorkDirsAreExclusiveAcrossConcurrentLoads(t *testing.T) {
	cacheDir := filepath.Join(t.TempDir(), "cache")
	const count = 8
	directories := make(chan string, count)
	errors := make(chan error, count)
	var wait sync.WaitGroup
	for index := 0; index < count; index++ {
		wait.Add(1)
		go func() {
			defer wait.Done()
			cacheRoot, projectDir, err := newProjectWorkDir(cacheDir, "same-project")
			if err != nil {
				errors <- err
				return
			}
			directories <- projectDir
			errors <- removeProjectWorkDir(cacheRoot, projectDir)
		}()
	}
	wait.Wait()
	close(directories)
	close(errors)
	for err := range errors {
		if err != nil {
			t.Fatal(err)
		}
	}
	seen := map[string]bool{}
	for directory := range directories {
		if seen[directory] {
			t.Fatalf("concurrent loads shared workspace %q", directory)
		}
		seen[directory] = true
	}
	if len(seen) != count {
		t.Fatalf("created %d workspaces, want %d", len(seen), count)
	}
}

func TestSafeHashPrefixCannotInjectAPath(t *testing.T) {
	prefix := safeHashPrefix("../../../../outside")
	if strings.ContainsAny(prefix, `/\\:`) || len(prefix) != 12 {
		t.Fatalf("unsafe hash prefix %q", prefix)
	}
}

func TestWriteFileExclusiveDoesNotFollowExistingSymlink(t *testing.T) {
	root := t.TempDir()
	marker := filepath.Join(root, "marker")
	if err := os.WriteFile(marker, []byte("preserve"), 0o600); err != nil {
		t.Fatal(err)
	}
	target := filepath.Join(root, "target")
	if err := os.Symlink(marker, target); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	if err := writeFileExclusive(target, []byte("overwrite"), 0o600); err == nil {
		t.Fatal("writeFileExclusive followed an existing symlink")
	}
	if contents, err := os.ReadFile(marker); err != nil || string(contents) != "preserve" {
		t.Fatalf("symlink target changed: contents=%q err=%v", contents, err)
	}
}
