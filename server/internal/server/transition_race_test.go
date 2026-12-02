package server

import (
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/server/internal/config"
)

// A sync opened after the epoch rotates but before the replacement caller is
// published must not be accepted as belonging to the replacement principal.
func TestConcurrentSyncOpenCannotAdoptTransitionEpoch(t *testing.T) {
	for _, test := range []struct {
		name       string
		transition func(*wsConn)
	}{
		{
			name: "principal replacement",
			transition: func(connection *wsConn) {
				connection.applySocketAuthentication(context.Background(), socketAuthentication{
					User:        &gonvex.User{ID: "user-b", Email: "b@example.test"},
					Permissions: map[string]any{"role": "member"}, ProjectID: "project-a", TenantID: "tenant-a",
				}, "gvx_session_b", nil, "", true)
			},
		},
		{name: "authentication clear", transition: func(connection *wsConn) { connection.clearAuthentication() }},
	} {
		t.Run(test.name, func(t *testing.T) {
			testConcurrentSyncOpenCannotAdoptTransitionEpoch(t, test.transition)
		})
	}
}

func testConcurrentSyncOpenCannotAdoptTransitionEpoch(t *testing.T, transition func(*wsConn)) {
	t.Helper()
	runtime := New(config.Config{})
	t.Cleanup(runtime.Close)
	oldUser := &gonvex.User{ID: "user-a", Email: "a@example.test"}
	connection := &wsConn{
		server: runtime, project: "project-a", tenant: "tenant-a", user: oldUser,
		perms: map[string]any{"role": "member"}, auth: true, authToken: "gvx_session_a",
		authCheckedAt: time.Now(), authEpoch: 7, subs: map[string]querySubscription{},
		syncs: map[string]*syncSubscription{},
	}
	connection.syncScope = syncVisibilityScope(connection.project, connection.tenant, connection.caller())

	blocker := &syncSubscription{conn: connection, id: "existing", authEpoch: connection.authEpoch}
	connection.syncs[blocker.id] = blocker
	blocker.mu.Lock()

	done := make(chan struct{})
	go func() {
		defer close(done)
		transition(connection)
	}()

	deadline := time.After(2 * time.Second)
	var late *syncSubscription
	for late == nil {
		select {
		case <-deadline:
			blocker.mu.Unlock()
			t.Fatal("principal transition did not reach the sync-drain window")
		default:
		}
		connection.mu.Lock()
		if connection.authEpoch == 8 && connection.user == oldUser && len(connection.syncs) == 0 {
			late = &syncSubscription{conn: connection, id: "late", path: "sync.private", authEpoch: connection.authEpoch}
			connection.syncs[late.id] = late
		}
		connection.mu.Unlock()
	}
	if _, ok := connection.currentSyncAuthSnapshot(); ok {
		blocker.mu.Unlock()
		t.Fatal("sync auth snapshot was admitted while the prior principal was draining")
	}

	blocker.mu.Unlock()
	<-done
	if connection.writeSyncDelivery(late, serverMessage{
		Type: "sync.snapshot", ID: late.id, Path: late.path,
		Result: []json.RawMessage{json.RawMessage(`{"owner":"user-a"}`)},
	}) {
		t.Fatal("old-principal sync snapshot was accepted under the replacement principal's epoch")
	}
}
