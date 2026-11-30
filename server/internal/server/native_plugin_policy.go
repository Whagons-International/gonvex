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
//     deliberately not part of this snapshot);
//   - every project on an unconfigured local box: no admin, sync or project key
//     and GONVEX_REQUIRE_AUTH off, which is the zero-config `gonvex dev` setup.
//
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
	localBox := strings.TrimSpace(cfg.AdminKey) == "" &&
		strings.TrimSpace(cfg.DevSyncKey) == "" &&
		len(cfg.ProjectKeys) == 0 &&
		!cfg.RequireAuth
	switch {
	case allowAll:
		slog.Warn("native Go plugins are enabled for every project on this runtime (GONVEX_NATIVE_PLUGIN_PROJECTS=*); only use this on a single-owner runtime")
	case localBox:
		slog.Info("native Go plugins are enabled for every project: no runtime credentials are configured, so this is treated as a local dev runtime")
		allowAll = true
	default:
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
