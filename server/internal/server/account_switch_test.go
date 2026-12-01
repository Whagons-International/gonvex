package server

import (
	"context"
	"testing"

	"github.com/gonvex/gonvex/server/internal/config"
)

func TestAccountSwitchResetsPrincipalStateWithEitherQueryCacheSetting(t *testing.T) {
	for _, queryCacheEnabled := range []bool{false, true} {
		t.Run(cacheSettingName(queryCacheEnabled), func(t *testing.T) {
			connection := authenticatedAccountSwitchConnection(t, queryCacheEnabled, `{"sub":"user-a","email":"a@example.test"}`)
			oldSyncScope := connection.currentSyncScope()

			priorSync := &syncSubscription{conn: connection, id: "sync-private", path: "sync.private"}
			connection.syncs[priorSync.id] = priorSync
			queryCtx, cancelQuery := context.WithCancel(context.Background())
			priorToken := newSubscriptionToken("prior-principal-revision")
			connection.subs["query-private"] = querySubscription{
				conn: connection, id: "query-private", project: connection.project, tenant: connection.tenant,
				path: "queries.private", caller: connection.caller(), ctx: queryCtx, cancel: cancelQuery,
				token: priorToken, cacheScope: connection.currentCacheScope(),
			}

			connection.handle(context.Background(), clientMessage{
				Type: "auth", ID: "switch-user", Project: "project-a", Tenant: "tenant-a",
				Token: devJWT(`{"sub":"user-b","email":"b@example.test"}`),
			})

			if len(connection.syncs) != 0 {
				t.Fatalf("account switch retained %d prior-principal sync subscription(s)", len(connection.syncs))
			}
			priorSync.mu.Lock()
			closed := priorSync.closed
			priorSync.mu.Unlock()
			if !closed {
				t.Fatal("account switch did not close the prior-principal sync subscription")
			}
			if connection.currentSyncScope() == "" || connection.currentSyncScope() == oldSyncScope {
				t.Fatalf("account switch retained sync resume scope %q", connection.currentSyncScope())
			}
			if priorToken.active.Load() {
				t.Fatal("account switch left the prior-principal query listener active")
			}
			select {
			case <-queryCtx.Done():
			default:
				t.Fatal("account switch did not cancel the prior-principal query listener")
			}
			connection.mu.Lock()
			rebound := connection.subs["query-private"]
			connection.mu.Unlock()
			if rebound.token == priorToken || !rebound.token.active.Load() || rebound.caller.user.ID != "user-b" {
				t.Fatalf("query listener was not rebound to the new principal: %#v", rebound.caller.user)
			}
			if currentListenerCacheRevision(rebound) != "" {
				t.Fatal("query listener retained the prior principal's cache revision")
			}
			connection.cancelSubscriptions()
		})
	}
}

func TestSamePrincipalRefreshPreservesSyncWithEitherQueryCacheSetting(t *testing.T) {
	for _, queryCacheEnabled := range []bool{false, true} {
		t.Run(cacheSettingName(queryCacheEnabled), func(t *testing.T) {
			claims := `{"sub":"user-a","email":"a@example.test"}`
			connection := authenticatedAccountSwitchConnection(t, queryCacheEnabled, claims)
			priorScope := connection.currentSyncScope()
			prior := &syncSubscription{conn: connection, id: "sync-private", path: "sync.private"}
			connection.syncs[prior.id] = prior

			connection.handle(context.Background(), clientMessage{
				Type: "auth", ID: "refresh-user", Project: "project-a", Tenant: "tenant-a",
				Token: devJWT(claims),
			})

			if connection.syncs[prior.id] != prior || connection.currentSyncScope() != priorScope {
				t.Fatal("identical-principal refresh reset sync state")
			}
			prior.mu.Lock()
			closed := prior.closed
			prior.mu.Unlock()
			if closed {
				t.Fatal("identical-principal refresh closed the active sync")
			}
			connection.closeAllSyncs()
		})
	}
}

func TestPermissionChangeResetsSyncWhenQueryCacheDisabled(t *testing.T) {
	connection := authenticatedAccountSwitchConnection(t, false, `{"sub":"user-a","email":"a@example.test"}`)
	connection.mu.Lock()
	connection.perms = map[string]any{"role": "member"}
	connection.syncScope = ""
	connection.mu.Unlock()
	prior := &syncSubscription{conn: connection, id: "sync-private", path: "sync.private"}
	connection.syncs[prior.id] = prior

	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "refresh-permissions", Project: "project-a", Tenant: "tenant-a",
		Token: devJWT(`{"sub":"user-a","email":"a@example.test"}`),
	})

	if len(connection.syncs) != 0 {
		t.Fatal("permission change retained prior visibility state")
	}
}

func authenticatedAccountSwitchConnection(t *testing.T, queryCacheEnabled bool, claims string) *wsConn {
	t.Helper()
	runtime := New(config.Config{QueryCacheEnabled: queryCacheEnabled})
	connection := &wsConn{
		server: runtime, project: "project-a", tenant: "tenant-a",
		subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "initial-auth", Project: "project-a", Tenant: "tenant-a", Token: devJWT(claims),
	})
	connection.mu.Lock()
	authenticated := connection.auth
	connection.mu.Unlock()
	if !authenticated {
		t.Fatal("test connection did not authenticate")
	}
	return connection
}

func cacheSettingName(enabled bool) string {
	if enabled {
		return "query-cache-enabled"
	}
	return "query-cache-disabled"
}
