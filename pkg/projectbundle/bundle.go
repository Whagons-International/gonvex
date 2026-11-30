package projectbundle

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode/utf16"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/pkg/manifest"
	"golang.org/x/sync/singleflight"
	"golang.org/x/text/cases"
	"golang.org/x/text/unicode/norm"
)

var safeProjectID = regexp.MustCompile(`[^a-zA-Z0-9._-]+`)

// godanticImportPath is the module the AI-assistant project bundle imports to
// embed the godantic agent. When a bundle imports it, renderGoMod wires a
// require+replace to the copy vendored at <moduleRoot>/third_party/godantic.
const godanticImportPath = "github.com/Desarso/godantic"

type Loader struct {
	mu                 sync.RWMutex
	cacheDir           string
	moduleRoot         string
	runtimeFingerprint string
	apps               map[string]*loadedProject
	// sharedBundles prevents project aliases backed by the same source bundle
	// from opening the same Go plugin identity more than once in a worker.
	sharedBundles     map[string]*gonvex.App
	sharedBundleLoads singleflight.Group
	// allowNativePlugin decides which projects may compile and dlopen a native
	// Go plugin into this process. nil denies every project: callers must
	// install an explicit policy with SetNativePluginPolicy.
	allowNativePlugin func(projectID string) bool
}

// ErrNativePluginNotAllowed rejects a source bundle for a project the operator
// has not trusted to run native Go inside the shared runtime process.
var ErrNativePluginNotAllowed = errors.New("native Go plugins are not enabled for this project on this runtime; an operator must add its project ID to GONVEX_NATIVE_PLUGIN_PROJECTS")

// SetNativePluginPolicy installs the project trust check used before any
// bundle is written, compiled or opened. A loaded plugin shares the runtime's
// address space, environment and credentials, so only operator-owned projects
// may pass.
func (l *Loader) SetNativePluginPolicy(allow func(projectID string) bool) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.allowNativePlugin = allow
}

// NativePluginAllowed reports whether projectID may load a native Go plugin.
func (l *Loader) NativePluginAllowed(projectID string) bool {
	l.mu.RLock()
	allow := l.allowNativePlugin
	l.mu.RUnlock()
	return allow != nil && allow(strings.TrimSpace(projectID))
}

var (
	runtimeFingerprintOnce  sync.Once
	runtimeFingerprintValue string
)

type loadedProject struct {
	hash string
	app  *gonvex.App
}

func NewLoader(cacheDir string, moduleRoot string) *Loader {
	if strings.TrimSpace(cacheDir) == "" {
		cacheDir = filepath.Join(os.TempDir(), "gonvex-project-bundles")
	}
	return &Loader{
		cacheDir:           cacheDir,
		moduleRoot:         strings.TrimSpace(moduleRoot),
		runtimeFingerprint: currentRuntimeFingerprint(),
		apps:               map[string]*loadedProject{},
		sharedBundles:      map[string]*gonvex.App{},
	}
}

// currentRuntimeFingerprint scopes compiled Go plugins to the exact host
// binary they were built against. plugin.Open can poison a process after it
// attempts to load an incompatible plugin, so cache compatibility must be
// decided before opening the file rather than by retrying after an error.
func currentRuntimeFingerprint() string {
	runtimeFingerprintOnce.Do(func() {
		executable, err := os.Executable()
		if err == nil {
			file, openErr := os.Open(executable)
			if openErr == nil {
				hasher := sha256.New()
				if _, copyErr := io.Copy(hasher, file); copyErr == nil {
					runtimeFingerprintValue = hex.EncodeToString(hasher.Sum(nil))[:12]
				}
				_ = file.Close()
			}
		}
		if runtimeFingerprintValue == "" {
			fallback := fmt.Sprintf("%d-%d", os.Getpid(), time.Now().UnixNano())
			sum := sha256.Sum256([]byte(fallback))
			runtimeFingerprintValue = hex.EncodeToString(sum[:])[:12]
		}
	})
	return runtimeFingerprintValue
}

func (l *Loader) AppForProject(projectID string) *gonvex.App {
	if projectID == "" {
		return nil
	}
	l.mu.RLock()
	defer l.mu.RUnlock()
	if loaded, ok := l.apps[projectID]; ok && loaded != nil && loaded.app != nil {
		return loaded.app
	}
	return nil
}

func (l *Loader) Load(projectID string, bundle manifest.SourceBundle) (*gonvex.App, error) {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return nil, fmt.Errorf("project id is required to load a bundle")
	}
	// Decide trust before touching the bundle: even compiling it runs the Go
	// toolchain (cgo, go mod tidy) with the runtime's environment, and its
	// output is echoed back to the caller.
	if !l.NativePluginAllowed(projectID) {
		return nil, fmt.Errorf("%w: project %q", ErrNativePluginNotAllowed, projectID)
	}
	if bundle.Hash == "" {
		return nil, fmt.Errorf("bundle hash is required")
	}
	if len(bundle.Files) == 0 {
		return nil, fmt.Errorf("bundle has no source files")
	}
	// Snapshot the untrusted map before validation and hashing so a caller cannot
	// change the path/content set between verification and compilation.
	bundle.Files = cloneFiles(bundle.Files)
	canonicalHash, err := verifyBundleHash(bundle.Files, bundle.Hash)
	if err != nil {
		return nil, err
	}
	// Canonicalize accepted legacy manifests immediately. Cache keys, generated
	// module paths, and plugin filenames must have one identity for one file set.
	bundle.Hash = canonicalHash
	l.mu.RLock()
	if cached, ok := l.apps[projectID]; ok && cached.hash == bundle.Hash && cached.app != nil {
		l.mu.RUnlock()
		return cached.app, nil
	}
	l.mu.RUnlock()

	modulePath := strings.TrimSpace(bundle.ModulePath)
	if modulePath == "" {
		modulePath = defaultModulePath(projectID)
	}
	packageName := strings.TrimSpace(bundle.PackageName)
	if packageName == "" {
		packageName = "app"
	}
	// Go identifies plugins by their generated module path. Use the full bundle
	// hash here (rather than the filename's shortened prefix) so every alias for
	// that identity converges on the same in-process App without weakening the
	// source-content identity.
	sharedBundleKey := strings.Join([]string{modulePath, bundle.Hash}, "\x00")
	value, err, _ := l.sharedBundleLoads.Do(sharedBundleKey, func() (any, error) {
		l.mu.RLock()
		app := l.sharedBundles[sharedBundleKey]
		l.mu.RUnlock()
		if app != nil {
			return app, nil
		}

		app, compileErr := l.compileBundle(projectID, modulePath, packageName, bundle)
		if compileErr != nil {
			return nil, compileErr
		}
		l.mu.Lock()
		l.sharedBundles[sharedBundleKey] = app
		l.mu.Unlock()
		return app, nil
	})
	if err != nil {
		return nil, err
	}
	app := value.(*gonvex.App)
	l.mu.Lock()
	l.apps[projectID] = &loadedProject{hash: bundle.Hash, app: app}
	l.mu.Unlock()
	return app, nil
}

func (l *Loader) compileBundle(projectID string, modulePath string, packageName string, bundle manifest.SourceBundle) (_ *gonvex.App, resultErr error) {
	localizedPaths, err := preflightBundlePaths(bundle.Files, bundle.Hash)
	if err != nil {
		return nil, err
	}
	cacheRoot, projectDir, err := newProjectWorkDir(l.cacheDir, projectID)
	if err != nil {
		return nil, err
	}
	defer func() {
		if cleanupErr := removeProjectWorkDir(cacheRoot, projectDir); cleanupErr != nil {
			resultErr = errors.Join(resultErr, fmt.Errorf("remove project bundle workspace: %w", cleanupErr))
		}
	}()

	appDir := filepath.Join(projectDir, "app")
	if err := os.MkdirAll(appDir, 0o755); err != nil {
		return nil, fmt.Errorf("create project bundle dir: %w", err)
	}

	needsGodantic := false
	for _, relPath := range sortedKeys(bundle.Files) {
		encoded := bundle.Files[relPath]
		content, err := decodeFile(encoded)
		if err != nil {
			return nil, fmt.Errorf("decode %s: %w", relPath, err)
		}
		if strings.Contains(string(content), godanticImportPath) {
			needsGodantic = true
		}
		target, err := bundleFileTarget(projectDir, localizedPaths[relPath])
		if err != nil {
			return nil, fmt.Errorf("resolve bundle file path %q: %w", relPath, err)
		}
		if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
			return nil, fmt.Errorf("create dir for %s: %w", relPath, err)
		}
		if err := writeFileExclusive(target, content, 0o644); err != nil {
			return nil, fmt.Errorf("write %s: %w", relPath, err)
		}
	}

	buildModulePath := modulePath + "/" + safeHashPrefix(bundle.Hash)
	if err := writeFileExclusive(filepath.Join(projectDir, "plugin_main.go"), []byte(renderPluginMain(buildModulePath, packageName)), 0o644); err != nil {
		return nil, fmt.Errorf("write plugin main: %w", err)
	}
	if err := writeFileExclusive(filepath.Join(projectDir, "go.mod"), []byte(renderGoMod(buildModulePath, bundle.GoVersion, l.moduleRoot, needsGodantic)), 0o644); err != nil {
		return nil, fmt.Errorf("write go.mod: %w", err)
	}

	app, err := l.compileAndRegister(projectID, projectDir, packageName, bundle.Hash)
	if err != nil {
		return nil, err
	}
	return app, nil
}

type bundlePathReservation struct {
	key       string
	path      string
	directory bool
}

func preflightBundlePaths(files map[string]string, hash string) (map[string]string, error) {
	localized := make(map[string]string, len(files))
	reservations := newBundlePathReservations()
	generated := []bundlePathReservation{
		{path: "app", directory: true},
		{path: "go.mod"},
		{path: "plugin_main.go"},
	}
	if hash != "" {
		generated = append(generated, bundlePathReservation{
			path: "gonvex_project_" + safeHashPrefix(hash) + ".so",
		})
	}
	for _, reservation := range generated {
		if err := reservations.add(reservation); err != nil {
			return nil, err
		}
	}
	for _, relPath := range sortedKeys(files) {
		localPath, err := localBundlePath(relPath)
		if err != nil {
			return nil, fmt.Errorf("invalid bundle file path %q: %w", relPath, err)
		}
		segments := strings.Split(relPath, "/")
		for index := range segments {
			prefix := strings.Join(segments[:index+1], "/")
			if err := reservations.add(bundlePathReservation{
				path:      prefix,
				directory: index < len(segments)-1,
			}); err != nil {
				return nil, err
			}
		}
		localized[relPath] = localPath
	}
	return localized, nil
}

type bundlePathReservations struct {
	canonical map[string]bundlePathReservation
}

func newBundlePathReservations() *bundlePathReservations {
	return &bundlePathReservations{
		canonical: map[string]bundlePathReservation{},
	}
}

func (reservations *bundlePathReservations) add(candidate bundlePathReservation) error {
	candidate.key = bundlePathKey(candidate.path)
	if existing, ok := reservations.canonical[candidate.key]; ok {
		// Multiple files commonly share the exact same parent directory. Only
		// that exact directory spelling and type may reuse a reservation.
		if existing.path == candidate.path && existing.directory && candidate.directory {
			return nil
		}
		return bundlePathCollision(existing.path, candidate.path)
	}
	reservations.canonical[candidate.key] = candidate
	return nil
}

func bundlePathCollision(left string, right string) error {
	if right < left {
		left, right = right, left
	}
	return fmt.Errorf("bundle file path collision between %q and %q", left, right)
}

func isWindowsShortNameAlias(segment string) bool {
	base := segment
	extension := ""
	if dot := strings.LastIndexByte(segment, '.'); dot >= 0 {
		base = segment[:dot]
		extension = segment[dot+1:]
	}
	tilde := strings.LastIndexByte(base, '~')
	if tilde < 1 || tilde > 6 || tilde == len(base)-1 {
		return false
	}
	if !isWindowsShortNameComponent(base[:tilde], 6) || (extension != "" && !isWindowsShortNameComponent(extension, 3)) {
		return false
	}
	for index := tilde + 1; index < len(base); index++ {
		if base[index] < '0' || base[index] > '9' || index == tilde+1 && base[index] == '0' {
			return false
		}
	}
	return true
}

func isWindowsShortNameComponent(component string, maxLength int) bool {
	if component == "" || len(component) > maxLength {
		return false
	}
	for index := 0; index < len(component); index++ {
		if !isWindowsShortNameByte(component[index]) {
			return false
		}
	}
	return true
}

func isWindowsShortNameByte(character byte) bool {
	if character >= 'a' && character <= 'z' || character >= 'A' && character <= 'Z' || character >= '0' && character <= '9' {
		return true
	}
	return strings.ContainsRune("$%'-_@~`!(){}^#&", rune(character))
}

func localBundlePath(relPath string) (string, error) {
	if strings.ContainsRune(relPath, '\x00') {
		return "", fmt.Errorf("path contains NUL")
	}
	// Bundle paths are slash-separated on every platform. Reject backslashes
	// everywhere so Windows-rooted and traversal forms cannot be interpreted
	// differently by the host that compiles the bundle.
	if strings.ContainsRune(relPath, '\\') {
		return "", fmt.Errorf("path contains a backslash")
	}
	// Colons can introduce Windows drive-relative paths or alternate data
	// streams. They are not emitted by the slash-normalized bundle builder.
	if strings.ContainsRune(relPath, ':') {
		return "", fmt.Errorf("path contains a colon")
	}
	if !fs.ValidPath(relPath) {
		return "", fmt.Errorf("path is not a clean relative file path")
	}
	for _, segment := range strings.Split(relPath, "/") {
		// Win32 normalizes trailing spaces and periods in short paths. Reject
		// those aliases before a segment such as ".. " can become traversal.
		if strings.HasSuffix(segment, " ") || strings.HasSuffix(segment, ".") {
			return "", fmt.Errorf("path segment has a trailing space or period")
		}
		// A literal DOS 8.3 name may resolve to a different long-name sibling
		// depending on filesystem settings and creation order. Reject the alias
		// syntax on every host so one signed bundle has one path identity.
		if isWindowsShortNameAlias(segment) {
			return "", fmt.Errorf("path segment is a Windows short-name alias")
		}
	}
	localized, err := filepath.Localize(relPath)
	if err != nil {
		return "", fmt.Errorf("path cannot be represented on this platform: %w", err)
	}
	return localized, nil
}

func bundleFileTarget(projectDir string, localizedPath string) (string, error) {
	root, err := filepath.Abs(projectDir)
	if err != nil {
		return "", fmt.Errorf("resolve project bundle directory: %w", err)
	}
	target, err := filepath.Abs(filepath.Join(root, localizedPath))
	if err != nil {
		return "", fmt.Errorf("resolve bundle file target: %w", err)
	}
	if err := requireStrictDescendant(root, target); err != nil {
		return "", fmt.Errorf("check bundle file containment: %w", err)
	}
	return target, nil
}

func bundlePathKey(path string) string {
	return norm.NFC.String(cases.Fold().String(norm.NFC.String(path)))
}

func projectCacheKey(projectID string) string {
	digest := sha256.Sum256([]byte(strings.TrimSpace(projectID)))
	return hex.EncodeToString(digest[:])
}

func newProjectWorkDir(cacheDir string, projectID string) (string, string, error) {
	cacheRoot, err := filepath.Abs(cacheDir)
	if err != nil {
		return "", "", fmt.Errorf("resolve project bundle cache: %w", err)
	}
	if err := os.MkdirAll(cacheRoot, 0o700); err != nil {
		return "", "", fmt.Errorf("create project bundle cache: %w", err)
	}
	cacheRoot, err = filepath.EvalSymlinks(cacheRoot)
	if err != nil {
		return "", "", fmt.Errorf("resolve project bundle cache links: %w", err)
	}
	projectDir, err := os.MkdirTemp(cacheRoot, "project-"+projectCacheKey(projectID)+"-")
	if err != nil {
		return "", "", fmt.Errorf("create project bundle workspace: %w", err)
	}
	if err := requireStrictDescendant(cacheRoot, projectDir); err != nil {
		return "", "", fmt.Errorf("check project bundle workspace containment: %w", err)
	}
	return cacheRoot, projectDir, nil
}

func removeProjectWorkDir(cacheRoot string, projectDir string) error {
	if err := requireStrictDescendant(cacheRoot, projectDir); err != nil {
		return err
	}
	return os.RemoveAll(projectDir)
}

func requireStrictDescendant(root string, target string) error {
	root, err := filepath.Abs(root)
	if err != nil {
		return fmt.Errorf("resolve root: %w", err)
	}
	target, err = filepath.Abs(target)
	if err != nil {
		return fmt.Errorf("resolve target: %w", err)
	}

	rel, err := filepath.Rel(root, target)
	if err != nil {
		return fmt.Errorf("compare paths: %w", err)
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return fmt.Errorf("path is not strictly within root")
	}
	return nil
}

func writeFileExclusive(path string, content []byte, mode fs.FileMode) error {
	file, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, mode)
	if err != nil {
		return err
	}
	if _, err := file.Write(content); err != nil {
		_ = file.Close()
		return err
	}
	return file.Close()
}

func cloneFiles(files map[string]string) map[string]string {
	cloned := make(map[string]string, len(files))
	for path, content := range files {
		cloned[path] = content
	}
	return cloned
}

func verifyBundleHash(files map[string]string, claimedHash string) (string, error) {
	// Validate normalized path shape and aliases before considering either hash.
	// This keeps the temporary legacy verifier from becoming a path-normalizing
	// or collision-based downgrade oracle.
	if _, err := preflightBundlePaths(files, ""); err != nil {
		return "", err
	}
	canonicalHash := HashFiles(files)
	legacyHash := legacyTypeScriptHashFiles(files)
	if claimedHash != canonicalHash && claimedHash != legacyHash {
		return "", fmt.Errorf("bundle hash does not match source files")
	}
	// The generated output name uses the canonical identity even when the
	// manifest supplied the accepted legacy digest.
	if _, err := preflightBundlePaths(files, canonicalHash); err != nil {
		return "", err
	}
	return canonicalHash, nil
}

func HashFiles(files map[string]string) string {
	hasher := sha256.New()
	keys := sortedKeys(files)
	for _, path := range keys {
		hasher.Write([]byte(path))
		hasher.Write([]byte{0})
		hasher.Write([]byte(files[path]))
		hasher.Write([]byte{0})
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

// legacyTypeScriptHashFiles reproduces the exact source-bundle framing shipped
// by @gonvex/cli before canonical NUL delimiters were adopted. Keep it private:
// new producers must emit HashFiles, while the loader accepts this digest only
// to hydrate and replace persisted manifests created by older clients.
func legacyTypeScriptHashFiles(files map[string]string) string {
	hasher := sha256.New()
	for _, path := range legacyTypeScriptSortedKeys(files) {
		hasher.Write([]byte(path))
		hasher.Write([]byte{':'})
		hasher.Write([]byte(files[path]))
		hasher.Write([]byte{';'})
	}
	return hex.EncodeToString(hasher.Sum(nil))
}

func DetectPackageName(source string) string {
	match := regexp.MustCompile(`(?m)^package\s+([A-Za-z_][A-Za-z0-9_]*)`).FindStringSubmatch(source)
	if len(match) == 2 {
		return match[1]
	}
	return "app"
}

func DefaultModulePath(projectID string) string {
	return defaultModulePath(projectID)
}

func defaultModulePath(projectID string) string {
	return "gonvexapp/" + sanitizeProjectID(projectID)
}

func sanitizeProjectID(projectID string) string {
	projectID = strings.TrimSpace(projectID)
	if projectID == "" {
		return "project"
	}
	return safeProjectID.ReplaceAllString(projectID, "-")
}

func safeHashPrefix(hash string) string {
	hash = strings.TrimSpace(hash)
	if len(hash) >= 12 {
		prefix := hash[:12]
		if _, err := hex.DecodeString(prefix); err == nil {
			return strings.ToLower(prefix)
		}
	}
	digest := sha256.Sum256([]byte(hash))
	return hex.EncodeToString(digest[:])[:12]
}

func renderPluginMain(modulePath string, _ string) string {
	return fmt.Sprintf(`package main

import (
	gonvexpkg "github.com/gonvex/gonvex/pkg/gonvex"
	apppkg "%s/app"
)

func Register(app *gonvexpkg.App) {
	apppkg.Register(app)
}
`, modulePath)
}

func renderGoMod(modulePath string, goVersion string, moduleRoot string, includeGodantic bool) string {
	if strings.TrimSpace(goVersion) == "" {
		goVersion = "1.22"
	}
	builder := strings.Builder{}
	builder.WriteString("module ")
	builder.WriteString(modulePath)
	builder.WriteString("\n\ngo ")
	builder.WriteString(goVersion)
	builder.WriteString("\n\nrequire github.com/gonvex/gonvex v0.0.0\n")
	if moduleRoot != "" {
		builder.WriteString("\nreplace github.com/gonvex/gonvex => ")
		builder.WriteString(filepath.ToSlash(moduleRoot))
		builder.WriteString("\n")
	}
	// Optional godantic wiring: only when the bundle imports godantic AND a
	// vendored copy exists at <moduleRoot>/third_party/godantic. This lets gonvex
	// actions embed the godantic agent (the AI assistant) while leaving projects
	// that don't use it untouched. go mod tidy resolves it from the local replace.
	if includeGodantic && moduleRoot != "" {
		godanticRoot := filepath.Join(moduleRoot, "third_party", "godantic")
		if _, err := os.Stat(filepath.Join(godanticRoot, "go.mod")); err == nil {
			builder.WriteString("\nrequire github.com/Desarso/godantic v0.0.0\n")
			builder.WriteString("\nreplace github.com/Desarso/godantic => ")
			builder.WriteString(filepath.ToSlash(godanticRoot))
			builder.WriteString("\n")
		}
	}
	return builder.String()
}

func sortedKeys(files map[string]string) []string {
	keys := make([]string, 0, len(files))
	for key := range files {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		return canonicalFilenameCompare(keys[i], keys[j]) < 0
	})
	return keys
}

// canonicalFilenameCompare orders names by their UTF-8 bytes. This is the
// cross-language source-bundle order used by both Go and the TypeScript CLI.
func canonicalFilenameCompare(left string, right string) int {
	return bytes.Compare([]byte(left), []byte(right))
}

// legacyTypeScriptSortedKeys preserves Array.prototype.sort's historical
// UTF-16 code-unit ordering for manifests emitted before canonical framing.
func legacyTypeScriptSortedKeys(files map[string]string) []string {
	keys := make([]string, 0, len(files))
	for key := range files {
		keys = append(keys, key)
	}
	sort.Slice(keys, func(i, j int) bool {
		left := utf16.Encode([]rune(keys[i]))
		right := utf16.Encode([]rune(keys[j]))
		for index := 0; index < len(left) && index < len(right); index++ {
			if left[index] != right[index] {
				return left[index] < right[index]
			}
		}
		return len(left) < len(right)
	})
	return keys
}
