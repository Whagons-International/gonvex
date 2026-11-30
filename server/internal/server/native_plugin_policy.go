package server

import (
	"log/slog"
	"strings"

	"github.com/gonvex/gonvex/server/internal/config"
)

// nativePluginPolicy decides which projects may compile and load a synced Go
// bundle. A loaded plugin runs inside this shared multi-project process with its
// environment (admin key, control-database credentials, storage keys) and every
// project's database reachable, so a per-project sync key must not be enough on
// its own. Trusted projects are:
//
//   - every ID in GONVEX_NATIVE_PLUGIN_PROJECTS, or all projects when it is "*";
//   - projects whose key the operator configured in GONVEX_PROJECT_KEYS at boot
//     (runtime-created dashboard projects are added to that map later and are
//     deliberately not part of this snapshot).
//
// There is no implicit trust-all default: local and test runtimes opt in with
// GONVEX_NATIVE_PLUGIN_PROJECTS=* (see .env.example and docker-compose.yml).
// Every other project can still sync schema-only manifests, but any source
// bundle is rejected before it is written, compiled or opened.
func nativePluginPolicy(cfg config.Config) func(projectID string) bool {
	trusted := map[string]struct{}{}
	allowAll := false
	for _, projectID := range cfg.NativePluginProjects {
		projectID = strings.TrimSpace(projectID)
		if projectID == "*" {
			allowAll = true
		} else if projectID != "" {
			trusted[projectID] = struct{}{}
		}
	}
	for projectID, key := range cfg.ProjectKeys {
		if projectID = strings.TrimSpace(projectID); projectID != "" && strings.TrimSpace(key) != "" {
			trusted[projectID] = struct{}{}
		}
	}
	if allowAll {
		slog.Warn("native Go plugins are enabled for every project on this runtime (GONVEX_NATIVE_PLUGIN_PROJECTS=*); only use this on a single-owner or local runtime")
	} else {
		slog.Info("native Go plugins are limited to trusted projects", "trustedProjects", len(trusted))
	}
	return func(projectID string) bool {
		if allowAll {
			return true
		}
		_, ok := trusted[strings.TrimSpace(projectID)]
		return ok
	}
}
