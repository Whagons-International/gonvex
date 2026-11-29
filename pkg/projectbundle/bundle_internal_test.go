package projectbundle

import (
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
)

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
