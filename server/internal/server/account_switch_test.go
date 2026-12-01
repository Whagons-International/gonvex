package server

import (
	"context"
	"encoding/json"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/server/internal/config"
)

func TestPreparedQueryDeliveryCannotCrossPrincipalSwitch(t *testing.T) {
	testPreparedQueryDeliveryCannotCrossPrincipalSwitch(t, false)
}

func TestPreparedQueryFanoutCannotCrossPrincipalSwitch(t *testing.T) {
	testPreparedQueryDeliveryCannotCrossPrincipalSwitch(t, true)
}

func testPreparedQueryDeliveryCannotCrossPrincipalSwitch(t *testing.T, fanout bool) {
	t.Helper()
	connection, peer := newSyncReadyTestConnection(t, false)
	connection.server = New(config.Config{})
	t.Cleanup(connection.server.Close)
	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "initial-auth", Project: "project-a", Tenant: "tenant-a",
		Token: devJWT(`{"sub":"user-a","email":"a@example.test"}`),
	})
	readSyncTestFrames(t, peer, 1)

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	connection.queryFanout = fanout
	listenerCount := 1
	if fanout {
		listenerCount = 2
	}
	listeners := make([]querySubscription, 0, listenerCount)
	connection.mu.Lock()
	for index := range listenerCount {
		listener := querySubscription{
			conn: connection, id: fmt.Sprintf("private-query-%d", index), project: "project-a", tenant: "tenant-a",
			path: "queries.private", caller: callerContext{user: connection.user, permissions: connection.perms},
			ctx: ctx, cancel: cancel, token: newSubscriptionToken(), authEpoch: connection.authEpoch,
		}
		connection.subs[listener.id] = listener
		listeners = append(listeners, listener)
	}
	connection.mu.Unlock()
	group := &sharedSubscription{manager: connection.server.subscriptions, path: "queries.private"}

	prepared := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	connection.setBeforeAuthWrite(func() {
		once.Do(func() {
			close(prepared)
			<-release
		})
	})
	delivered := make(chan struct{})
	go func() {
		defer close(delivered)
		group.broadcastTo(listeners, serverMessage{
			Type: "query.result", Path: group.path, Result: json.RawMessage(`[{"owner":"user-a"}]`),
		}, 0, time.Now())
	}()
	<-prepared

	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "switch-user", Project: "project-a", Tenant: "tenant-a",
		Token: devJWT(`{"sub":"user-b","email":"b@example.test"}`),
	})
	close(release)
	<-delivered
	connection.setBeforeAuthWrite(nil)
	connection.write(serverMessage{Type: "test.marker"})

	for {
		frame := readSyncTestFrames(t, peer, 1)[0]
		if frame.Type == "test.marker" {
			break
		}
		if frame.Type == "query.result" || frame.Type == "query.fanout" {
			t.Fatalf("prior-principal query crossed the auth transition: %#v", frame)
		}
	}
}

func TestPreparedSyncDeltaCannotCrossPrincipalSwitch(t *testing.T) {
	connection, peer := newSyncReadyTestConnection(t, false)
	connection.server = New(config.Config{})
	t.Cleanup(connection.server.Close)
	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "initial-auth", Project: "project-a", Tenant: "tenant-a",
		Token: devJWT(`{"sub":"user-a","email":"a@example.test"}`),
	})
	readSyncTestFrames(t, peer, 1)

	subscription := &syncSubscription{
		conn: connection, id: "private-sync", path: "sync.private", authEpoch: connection.currentAuthEpoch(),
	}
	connection.mu.Lock()
	connection.syncs[subscription.id] = subscription
	connection.mu.Unlock()
	prepared := make(chan struct{})
	release := make(chan struct{})
	var once sync.Once
	connection.setBeforeAuthWrite(func() {
		once.Do(func() {
			close(prepared)
			<-release
		})
	})
	delivered := make(chan struct{})
	go func() {
		defer close(delivered)
		connection.writeSyncDelivery(subscription, serverMessage{
			Type: "sync.delta", ID: subscription.id, Path: subscription.path,
			Upserts: []json.RawMessage{json.RawMessage(`{"owner":"user-a"}`)},
		})
	}()
	<-prepared

	connection.handle(context.Background(), clientMessage{
		Type: "auth", ID: "switch-user", Project: "project-a", Tenant: "tenant-a",
		Token: devJWT(`{"sub":"user-b","email":"b@example.test"}`),
	})
	close(release)
	<-delivered
	connection.setBeforeAuthWrite(nil)
	connection.write(serverMessage{Type: "test.marker"})

	for {
		frame := readSyncTestFrames(t, peer, 1)[0]
		if frame.Type == "test.marker" {
			break
		}
		if frame.Type == "sync.delta" {
			t.Fatalf("prior-principal sync delta crossed the auth transition: %#v", frame)
		}
	}
}

func TestNativeSessionRevalidationResetsChangedPrincipalState(t *testing.T) {
	for _, test := range []struct {
		name        string
		user        appAuthUser
		permissions map[string]any
	}{
		{name: "email", user: appAuthUser{ID: "user-a", Email: "new@example.test"}, permissions: map[string]any{"role": "member"}},
		{name: "permissions", user: appAuthUser{ID: "user-a", Email: "old@example.test"}, permissions: map[string]any{"role": "admin"}},
	} {
		t.Run(test.name, func(t *testing.T) {
			connection, priorToken, priorSync := nativeRevalidationConnection(t, test.user, test.permissions)
			priorEpoch := connection.currentAuthEpoch()

			if err := connection.revalidateAppAuth(context.Background()); err != nil {
				t.Fatal(err)
			}

			connection.mu.Lock()
			rebound := connection.subs["private-query"]
			remainingSyncs := len(connection.syncs)
			connection.mu.Unlock()
			if remainingSyncs != 0 || !priorSync.closed {
				t.Fatal("native principal change retained prior sync state")
			}
			if priorToken.active.Load() || rebound.token == priorToken || rebound.caller.user.Email != test.user.Email {
				t.Fatal("native principal change retained the prior query caller or token")
			}
			if connection.currentAuthEpoch() == priorEpoch {
				t.Fatal("native principal change did not rotate the connection auth epoch")
			}
			connection.cancelSubscriptions()
		})
	}
}

func TestNativeSessionRevalidationPreservesIdenticalPrincipalState(t *testing.T) {
	user := appAuthUser{ID: "user-a", Email: "old@example.test"}
	permissions := map[string]any{"role": "member"}
	connection, priorToken, priorSync := nativeRevalidationConnection(t, user, permissions)
	priorEpoch := connection.currentAuthEpoch()

	if err := connection.revalidateAppAuth(context.Background()); err != nil {
		t.Fatal(err)
	}

	connection.mu.Lock()
	currentToken := connection.subs["private-query"].token
	currentSync := connection.syncs[priorSync.id]
	connection.mu.Unlock()
	if currentToken != priorToken || currentSync != priorSync || priorSync.closed || connection.currentAuthEpoch() != priorEpoch {
		t.Fatal("identical native principal refresh did not preserve live state")
	}
	connection.cancelSubscriptions()
}

func nativeRevalidationConnection(t *testing.T, refreshedUser appAuthUser, refreshedPermissions map[string]any) (*wsConn, *subscriptionToken, *syncSubscription) {
	t.Helper()
	runtime := New(config.Config{LandlordURL: "postgres://test.invalid/runtime"})
	t.Cleanup(runtime.Close)
	runtime.appAuthConfigMu.Lock()
	runtime.appAuthRequirements["project-a"] = appAuthRequirementCacheEntry{Enabled: true, ExpiresAt: time.Now().Add(time.Hour)}
	runtime.appAuthConfigMu.Unlock()
	runtime.appSessionValidation = func(context.Context, string, string, string) (validatedAppSession, string, error) {
		return validatedAppSession{ProjectID: "project-a", User: refreshedUser, Permissions: refreshedPermissions}, "tenant-a", nil
	}
	oldUser := &gonvex.User{ID: "user-a", Email: "old@example.test"}
	oldPermissions := map[string]any{"role": "member"}
	connection := &wsConn{
		server: runtime, project: "project-a", tenant: "tenant-a", user: oldUser, perms: oldPermissions,
		auth: true, authToken: "gvx_session_test", authCheckedAt: time.Now().Add(-time.Hour), authEpoch: 7,
		syncScope: syncVisibilityScope("project-a", "tenant-a", callerContext{user: oldUser, permissions: oldPermissions}),
		subs:      map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	priorToken := newSubscriptionToken("old-revision")
	connection.subs["private-query"] = querySubscription{
		conn: connection, id: "private-query", project: "project-a", tenant: "tenant-a", path: "queries.private",
		caller: callerContext{user: oldUser, permissions: oldPermissions}, ctx: ctx, cancel: cancel,
		token: priorToken, authEpoch: connection.authEpoch,
	}
	priorSync := &syncSubscription{conn: connection, id: "private-sync", path: "sync.private", authEpoch: connection.authEpoch}
	connection.syncs[priorSync.id] = priorSync
	return connection, priorToken, priorSync
}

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
