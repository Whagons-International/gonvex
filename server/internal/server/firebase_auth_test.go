package server

import (
	"context"
	"crypto"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/pkg/manifest"
	"github.com/gonvex/gonvex/server/internal/config"
)

// firebaseTestSigner serves a JWKS for one generated key and mints tokens with
// it, so verification can be exercised without reaching Google.
type firebaseTestSigner struct {
	key   *rsa.PrivateKey
	keyID string
	jwks  *httptest.Server
}

func newFirebaseTestSigner(t *testing.T) *firebaseTestSigner {
	t.Helper()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	signer := &firebaseTestSigner{key: key, keyID: "test-key-1"}
	signer.jwks = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		exponent := big.NewInt(int64(key.PublicKey.E)).Bytes()
		_ = json.NewEncoder(w).Encode(map[string]any{
			"keys": []map[string]string{{
				"kty": "RSA",
				"kid": signer.keyID,
				"alg": "RS256",
				"n":   base64.RawURLEncoding.EncodeToString(key.PublicKey.N.Bytes()),
				"e":   base64.RawURLEncoding.EncodeToString(exponent),
			}},
		})
	}))
	t.Cleanup(signer.jwks.Close)
	return signer
}

func (f *firebaseTestSigner) token(t *testing.T, claims map[string]any) string {
	t.Helper()
	header, err := json.Marshal(map[string]string{"alg": "RS256", "kid": f.keyID, "typ": "JWT"})
	if err != nil {
		t.Fatal(err)
	}
	payload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	signingInput := base64.RawURLEncoding.EncodeToString(header) + "." + base64.RawURLEncoding.EncodeToString(payload)
	digest := sha256.Sum256([]byte(signingInput))
	signature, err := rsa.SignPKCS1v15(rand.Reader, f.key, crypto.SHA256, digest[:])
	if err != nil {
		t.Fatal(err)
	}
	return signingInput + "." + base64.RawURLEncoding.EncodeToString(signature)
}

func (f *firebaseTestSigner) server(project string) *Server {
	runtime := New(config.Config{FirebaseProjectID: project, FirebaseJWKSURL: f.jwks.URL})
	allowFirebaseTestMembership(runtime)
	return runtime
}

func allowFirebaseTestMembership(runtime *Server) {
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, tenantID string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return &firebaseTenantMembership{
			UserID: identity.Subject, FirebaseUID: identity.Subject, Email: identity.Email,
			Permissions: map[string]any{"globalRoles": []any{"member"}, "tenantId": tenantID},
		}, nil
	}
}

func validFirebaseClaims(project string) map[string]any {
	now := time.Now().Unix()
	return map[string]any{
		"iss":            "https://securetoken.google.com/" + project,
		"aud":            project,
		"sub":            "firebase-user-123",
		"email":          "malek.gabriel33@gmail.com",
		"email_verified": true,
		"iat":            now - 60,
		"exp":            now + 3600,
	}
}

func TestVerifiedFirebaseTokenAuthenticates(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := signer.server("whagons-5")

	user, _, project, tenant, err := server.authenticateSocket(
		context.Background(), "whagons-5", "whagons-5", signer.token(t, validFirebaseClaims("whagons-5")), "calaluna")
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "firebase-user-123" {
		t.Fatalf("expected verified subject, got %q", user.ID)
	}
	if user.Email != "malek.gabriel33@gmail.com" {
		t.Fatalf("expected verified email, got %q", user.Email)
	}
	if project != "whagons-5" || tenant != "calaluna" {
		t.Fatalf("expected requested project/tenant, got %q/%q", project, tenant)
	}
}

// Public unified runtimes keep authentication enforcement enabled globally,
// while legacy projects can opt into a trusted external identity provider.
// A verified Firebase token must remain usable in that configuration; it is
// not a Gonvex landlord session and therefore cannot be looked up in sessions.
func TestVerifiedFirebaseTokenAuthenticatesWhenRuntimeRequiresAuth(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "whagons-5",
		FirebaseJWKSURL:   signer.jwks.URL,
	})
	allowFirebaseTestMembership(server)

	user, _, project, tenant, err := server.authenticateSocket(
		context.Background(),
		"whagons-5",
		"whagons-5",
		signer.token(t, validFirebaseClaims("whagons-5")),
		"calaluna",
	)
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "firebase-user-123" || user.Email != "malek.gabriel33@gmail.com" {
		t.Fatalf("expected verified Firebase user, got %#v", user)
	}
	if project != "whagons-5" || tenant != "calaluna" {
		t.Fatalf("expected requested project/tenant, got %q/%q", project, tenant)
	}
}

func TestPublicHTTPPassesOpaqueBearerToApplicationAuth(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:     true,
		FirebaseJWKSURL: signer.jwks.URL,
	})
	runtime.projectEnvCache = map[string]projectEnvCacheEntry{
		"whagons-project": {
			values: map[string]string{
				"FIREBASE_SERVICE_ACCOUNT_KEY": `{"project_id":"whagons-5"}`,
			},
			fetchedAt: time.Now(),
		},
	}
	app := gonvex.NewApp()
	app.PublicHTTP("/external-api", func(ctx *gonvex.HTTPContext, request gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		if ctx.User != nil {
			return gonvex.HTTPResponse{Status: http.StatusInternalServerError}, nil
		}
		credential := request.Headers["authorization"]
		if len(credential) == 0 {
			credential = request.Headers["x-api-key"]
		}
		return gonvex.HTTPResponse{
			Status: http.StatusOK,
			Body:   []byte(credential[0]),
		}, nil
	})
	runtime.app = app

	request := httptest.NewRequest(http.MethodGet, "/external-api", nil)
	request.Header.Set("x-gonvex-project-id", "whagons-project")
	request.Header.Set("authorization", "Bearer whg_live_test_credential")
	response := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK || response.Body.String() != "Bearer whg_live_test_credential" {
		t.Fatalf("opaque application bearer did not reach public handler: %d %s", response.Code, response.Body.String())
	}

	apiKeyRequest := httptest.NewRequest(http.MethodGet, "/external-api", nil)
	apiKeyRequest.Header.Set("x-gonvex-project-id", "whagons-project")
	apiKeyRequest.Header.Set("x-api-key", "whg_live_test_credential")
	apiKeyResponse := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(apiKeyResponse, apiKeyRequest)
	if apiKeyResponse.Code != http.StatusOK || apiKeyResponse.Body.String() != "whg_live_test_credential" {
		t.Fatalf("x-api-key did not reach public handler: %d %s", apiKeyResponse.Code, apiKeyResponse.Body.String())
	}
}

func TestPublicHTTPPassesOpaqueBearerWithoutFirebaseConfiguration(t *testing.T) {
	runtime := New(config.Config{RequireAuth: true})
	app := gonvex.NewApp()
	app.PublicHTTP("/external-api", func(ctx *gonvex.HTTPContext, request gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		if ctx.User != nil {
			return gonvex.HTTPResponse{Status: http.StatusInternalServerError}, nil
		}
		return gonvex.HTTPResponse{
			Status: http.StatusOK,
			Body:   []byte(request.Headers["authorization"][0]),
		}, nil
	})
	runtime.app = app

	request := httptest.NewRequest(http.MethodGet, "/external-api", nil)
	request.Header.Set("authorization", "Bearer whg_live_test_credential")
	response := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK || response.Body.String() != "Bearer whg_live_test_credential" {
		t.Fatalf("opaque application bearer did not reach public handler: %d %s", response.Code, response.Body.String())
	}
}

func TestPublicHTTPStillRejectsMalformedFirebaseJWT(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "whagons-5",
		FirebaseJWKSURL:   signer.jwks.URL,
	})
	allowFirebaseTestMembership(runtime)
	app := gonvex.NewApp()
	app.PublicHTTP("/external-api", func(_ *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		return gonvex.HTTPResponse{Status: http.StatusOK}, nil
	})
	runtime.app = app

	request := httptest.NewRequest(http.MethodGet, "/external-api", nil)
	request.Header.Set("authorization", "Bearer not-base64.not-base64.not-base64")
	response := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized || !strings.Contains(response.Body.String(), "Firebase ID token") {
		t.Fatalf("JWT-shaped Firebase credential was not rejected: %d %s", response.Code, response.Body.String())
	}
}

func TestPublicHTTPReceivesVerifiedFirebaseCaller(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "whagons-5",
		FirebaseJWKSURL:   signer.jwks.URL,
	})
	allowFirebaseTestMembership(runtime)
	app := gonvex.NewApp()
	app.PublicHTTP("/optional-user", func(ctx *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		if ctx.User == nil {
			return gonvex.HTTPResponse{Status: http.StatusUnauthorized}, nil
		}
		return gonvex.HTTPResponse{Status: http.StatusOK, Body: []byte(ctx.User.ID)}, nil
	})
	runtime.app = app

	request := httptest.NewRequest(http.MethodGet, "/optional-user", nil)
	request.Header.Set("authorization", "Bearer "+signer.token(t, validFirebaseClaims("whagons-5")))
	response := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusOK || response.Body.String() != "firebase-user-123" {
		t.Fatalf("verified Firebase caller did not reach public handler: %d %s", response.Code, response.Body.String())
	}
}

func TestProtectedHTTPRejectsOpaqueApplicationBearer(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "whagons-5",
		FirebaseJWKSURL:   signer.jwks.URL,
	})
	app := gonvex.NewApp()
	app.HTTP("/protected", func(_ *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		return gonvex.HTTPResponse{Status: http.StatusOK}, nil
	})
	runtime.app = app

	request := httptest.NewRequest(http.MethodGet, "/protected", nil)
	request.Header.Set("authorization", "Bearer whg_live_test_credential")
	response := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(response, request)

	if response.Code != http.StatusUnauthorized {
		t.Fatalf("protected handler accepted application-owned bearer: %d %s", response.Code, response.Body.String())
	}
}

func TestFirebaseAuthenticationConfigurationIsProjectScoped(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := New(config.Config{
		RequireAuth:     true,
		FirebaseJWKSURL: signer.jwks.URL,
	})
	allowFirebaseTestMembership(server)
	server.projectEnvCache = map[string]projectEnvCacheEntry{
		"whagons-project": {
			values: map[string]string{
				"FIREBASE_SERVICE_ACCOUNT_KEY": `{"project_id":"whagons-5","private_key":"not-used-for-token-verification"}`,
			},
			fetchedAt: time.Now(),
		},
	}
	token := signer.token(t, validFirebaseClaims("whagons-5"))

	user, _, project, _, err := server.authenticateSocket(
		context.Background(), "whagons-project", "whagons-project", token, "calaluna")
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "firebase-user-123" || project != "whagons-project" {
		t.Fatalf("expected project-scoped Firebase identity, got user=%#v project=%q", user, project)
	}

	if _, _, _, _, err := server.authenticateSocket(
		context.Background(), "native-project", "native-project", token, "native-tenant"); err == nil {
		t.Fatal("expected the same Firebase token to be rejected for an unconfigured project")
	}
}

// The whole point of the change: an attacker-minted token that is merely
// well-formed must not authenticate as the user it names.
func TestForgedFirebaseTokenIsRejected(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := signer.server("whagons-5")
	forged := devJWT(`{"sub":"firebase-user-123","email":"malek.gabriel33@gmail.com"}`)

	if _, _, _, _, err := server.authenticateSocket(context.Background(), "whagons-5", "whagons-5", forged, "calaluna"); err == nil {
		t.Fatal("expected a forged token to be rejected")
	}
}

func TestFirebaseTokenSignedByAnotherKeyIsRejected(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	attacker := newFirebaseTestSigner(t)
	attacker.keyID = signer.keyID
	server := signer.server("whagons-5")

	token := attacker.token(t, validFirebaseClaims("whagons-5"))
	_, err := server.verifyFirebaseIDToken(context.Background(), "whagons-5", token)
	if err == nil || !strings.Contains(err.Error(), "signature is invalid") {
		t.Fatalf("expected a signature failure, got %v", err)
	}
}

func TestFirebaseTokenClaimsAreEnforced(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := signer.server("whagons-5")
	now := time.Now().Unix()

	cases := []struct {
		name    string
		mutate  func(map[string]any)
		message string
	}{
		{"expired", func(c map[string]any) { c["exp"] = now - 1 }, "has expired"},
		{"other project audience", func(c map[string]any) { c["aud"] = "someone-elses-project" }, "audience is invalid"},
		{"other project issuer", func(c map[string]any) {
			c["iss"] = "https://securetoken.google.com/someone-elses-project"
		}, "issuer is invalid"},
		{"no subject", func(c map[string]any) { c["sub"] = "" }, "no subject"},
		{"issued in the future", func(c map[string]any) { c["iat"] = now + 3600 }, "issued in the future"},
	}
	for _, testCase := range cases {
		t.Run(testCase.name, func(t *testing.T) {
			claims := validFirebaseClaims("whagons-5")
			testCase.mutate(claims)
			_, err := server.verifyFirebaseIDToken(context.Background(), "whagons-5", signer.token(t, claims))
			if err == nil || !strings.Contains(err.Error(), testCase.message) {
				t.Fatalf("expected %q, got %v", testCase.message, err)
			}
		})
	}
}

// A browser on the sign-in page connects before it has a token. That must fail
// authentication rather than silently becoming the synthetic "dev" user, while
// still leaving unauthenticated public queries to the project's own auth policy.
func TestTokenlessAuthDoesNotBecomeDevUser(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	server := signer.server("whagons-5")

	_, _, _, _, err := server.authenticateSocket(context.Background(), "whagons-5", "whagons-5", "", "calaluna")
	if err == nil {
		t.Fatal("expected a token-less connect to be rejected")
	}
	if !strings.Contains(err.Error(), "authentication is required") {
		t.Fatalf("expected an authentication error, got %v", err)
	}
}

// Without the env var configured nothing changes, so existing local and
// self-hosted deployments keep working until they opt in.
func TestUnconfiguredFirebaseProjectKeepsLegacyBehavior(t *testing.T) {
	server := New(config.Config{})
	token := devJWT(fmt.Sprintf(`{"sub":%q}`, "firebase-user-123"))

	user, _, _, _, err := server.authenticateSocket(context.Background(), "whagons-5", "whagons-5", token, "calaluna")
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "firebase-user-123" {
		t.Fatalf("expected legacy unverified decode, got %q", user.ID)
	}
}

func TestFirebaseTenantAdmissionRequiresLiveExplicitMembership(t *testing.T) {
	baseURL := tenantRegistryTestPostgresURL(t)
	databaseURL := createTenantRegistryTestDatabase(t, baseURL, "gonvex_firebase_membership_"+tenantRegistryTestSuffix(t))
	db, err := sql.Open("pgx", databaseURL)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if _, err := db.Exec(`
		CREATE TABLE "users" (
			id TEXT PRIMARY KEY,
			"tenantId" TEXT,
			"firebaseUid" TEXT,
			email TEXT,
			"isActive" BOOLEAN,
			"developerMode" BOOLEAN,
			"isDeveloperGhost" BOOLEAN,
			"deletedAt" BIGINT,
			"globalRoles" JSONB,
			permissions JSONB
		);
		CREATE INDEX users_firebase_uid ON "users" ("firebaseUid");
		CREATE INDEX users_email ON "users" (lower(email));
		CREATE TABLE "userTenantMap" (
			id TEXT PRIMARY KEY,
			"tenantId" TEXT,
			"firebaseUid" TEXT,
			"userId" TEXT
		);
		CREATE INDEX user_tenant_map_lookup ON "userTenantMap" ("tenantId", "firebaseUid");
		CREATE TABLE "developerEmails" (email TEXT PRIMARY KEY);
	`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`
		INSERT INTO "users" (id, "tenantId", "firebaseUid", email, "isActive", "developerMode", "isDeveloperGhost", "globalRoles", permissions)
		VALUES
			('user-a', 'tenant-a', 'firebase-user-123', 'member@example.test', TRUE, FALSE, FALSE, '["manager"]', '{"kpi:read":true}'),
			('user-disabled', 'tenant-a', 'disabled-subject', 'disabled@example.test', FALSE, FALSE, FALSE, '[]', '{}'),
			('user-deleted', 'tenant-a', 'deleted-subject', 'deleted@example.test', TRUE, FALSE, FALSE, '[]', '{}'),
			('user-alias', 'tenant-a', 'legacy-firebase-alias', 'alias@example.test', TRUE, FALSE, FALSE, '["viewer"]', '{}'),
			('user-tenant-scoped-exact', 'tenant-a', 'tenant-scoped-subject', 'tenant-scoped@example.test', FALSE, FALSE, FALSE, '[]', '{}'),
			('user-tenant-scoped-alias', 'tenant-a', 'tenant-scoped-legacy', 'tenant-scoped@example.test', TRUE, FALSE, FALSE, '["viewer"]', '{}'),
			('user-developer', 'tenant-a', 'developer-subject', 'private-profile@example.test', FALSE, TRUE, TRUE, '["developer"]', '{}');
		UPDATE "users" SET "deletedAt" = 1 WHERE id = 'user-deleted';
		INSERT INTO "userTenantMap" (id, "tenantId", "firebaseUid", "userId") VALUES
			('map-disabled', 'tenant-b', 'disabled-subject', 'user-disabled'),
			('map-deleted', 'tenant-b', 'deleted-subject', 'user-deleted'),
			('map-alias', 'tenant-b', 'legacy-firebase-alias', 'user-alias'),
			('map-tenant-scoped-alias', 'tenant-b', 'tenant-scoped-legacy', 'user-tenant-scoped-alias'),
			('map-developer', 'tenant-b', 'developer-subject', 'user-developer');
		INSERT INTO "developerEmails" (email) VALUES ('developer@example.test');
	`); err != nil {
		t.Fatal(err)
	}

	signer := newFirebaseTestSigner(t)
	const runtimeProject = "runtime-project"
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "firebase-project",
		FirebaseJWKSURL:   signer.jwks.URL,
		ProjectDatabases:  map[string]string{runtimeProject: databaseURL},
		TenantDatabases: map[string]string{
			runtimeProject + ":tenant-a": databaseURL,
			runtimeProject + ":tenant-b": databaseURL,
		},
	})
	claims := validFirebaseClaims("firebase-project")
	claims["email"] = "member@example.test"
	token := signer.token(t, claims)

	directUser, directPermissions, _, directTenant, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", token, "tenant-a",
	)
	if err != nil || directUser.ID != "firebase-user-123" || directTenant != "tenant-a" || directPermissions["kpi:read"] != true {
		t.Fatalf("active direct membership was not admitted with permissions: user=%#v permissions=%#v tenant=%q err=%v", directUser, directPermissions, directTenant, err)
	}
	if _, _, _, _, err := runtime.authenticateSocket(context.Background(), runtimeProject, "", token, "tenant-b"); err == nil {
		t.Fatal("a tenant-A Firebase identity selected tenant B without an explicit membership")
	}
	if _, _, _, _, err := runtime.authenticateSocket(context.Background(), runtimeProject, "", token, "tenant-c"); err == nil || !strings.Contains(err.Error(), "not related") {
		t.Fatalf("unknown tenant relationship was not rejected: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO "userTenantMap" (id, "tenantId", "firebaseUid", "userId") VALUES ('map-active', 'tenant-b', 'firebase-user-123', 'user-a')`); err != nil {
		t.Fatal(err)
	}
	user, permissions, project, tenant, err := runtime.authenticateSocket(context.Background(), runtimeProject, "", token, "tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	if user.ID != "firebase-user-123" || project != runtimeProject || tenant != "tenant-b" || permissions["kpi:read"] != true {
		t.Fatalf("active membership context = user=%#v permissions=%#v project=%q tenant=%q", user, permissions, project, tenant)
	}
	if roles, ok := permissions["globalRoles"].([]any); !ok || len(roles) != 1 || roles[0] != "manager" {
		t.Fatalf("active membership roles were not loaded: %#v", permissions)
	}
	liveAuthentication, err := runtime.authenticateSocketWithState(context.Background(), runtimeProject, "", token, "tenant-b")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(`DELETE FROM "userTenantMap" WHERE id = 'map-active'`); err != nil {
		t.Fatal(err)
	}
	liveConnection := &wsConn{
		server: runtime, project: runtimeProject, tenant: "tenant-b", user: liveAuthentication.User,
		perms: liveAuthentication.Permissions, auth: true, authToken: token,
		authCheckedAt: time.Now().Add(-firebaseMembershipRevalidationInterval), firebaseAuth: liveAuthentication.Firebase,
		subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	if err := liveConnection.revalidateAppAuth(context.Background()); err == nil {
		t.Fatal("deleting a live membership mapping did not revoke the existing Firebase socket")
	}

	for subject, email := range map[string]string{
		"disabled-subject": "disabled@example.test",
		"deleted-subject":  "deleted@example.test",
	} {
		claims := validFirebaseClaims("firebase-project")
		claims["sub"] = subject
		claims["email"] = email
		if _, _, _, _, err := runtime.authenticateSocket(context.Background(), runtimeProject, "", signer.token(t, claims), "tenant-b"); err == nil {
			t.Fatalf("%s user was admitted through a surviving membership mapping", subject)
		}
	}

	aliasClaims := validFirebaseClaims("firebase-project")
	aliasClaims["sub"] = "rotated-firebase-subject"
	aliasClaims["email"] = "alias@example.test"
	alias, aliasPermissions, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, aliasClaims), "tenant-b",
	)
	if err != nil || alias.ID != "rotated-firebase-subject" {
		t.Fatalf("verified email alias did not resolve its explicit membership: user=%#v permissions=%#v err=%v", alias, aliasPermissions, err)
	}
	aliasClaims["email_verified"] = false
	if _, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, aliasClaims), "tenant-b",
	); err == nil {
		t.Fatal("unverified email alias was admitted to a tenant membership")
	}
	tenantScopedClaims := validFirebaseClaims("firebase-project")
	tenantScopedClaims["sub"] = "tenant-scoped-subject"
	tenantScopedClaims["email"] = "tenant-scoped@example.test"
	tenantScopedAlias, err := runtime.authenticateSocketWithState(
		context.Background(), runtimeProject, "", signer.token(t, tenantScopedClaims), "tenant-b",
	)
	if err != nil || tenantScopedAlias.Firebase == nil || tenantScopedAlias.Firebase.MembershipUserID != "user-tenant-scoped-alias" {
		t.Fatalf("an exact binding in another tenant blocked verified-email rotation for the requested tenant: %#v err=%v", tenantScopedAlias, err)
	}

	developerClaims := validFirebaseClaims("firebase-project")
	developerClaims["sub"] = "developer-subject"
	developerClaims["email"] = "developer@example.test"
	developer, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, developerClaims), "tenant-b",
	)
	if err != nil || developer.ID != "developer-subject" || developer.Email != "developer@example.test" {
		t.Fatalf("explicit whitelisted developer exception was not preserved: user=%#v err=%v", developer, err)
	}
	firstVisitDeveloperClaims := validFirebaseClaims("firebase-project")
	firstVisitDeveloperClaims["sub"] = "new-developer-subject"
	firstVisitDeveloperClaims["email"] = "developer@example.test"
	firstVisitDeveloper, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, firstVisitDeveloperClaims), "tenant-b",
	)
	if err != nil || firstVisitDeveloper.ID != "new-developer-subject" {
		t.Fatalf("verified whitelisted developer without prior tenant row was not admitted: user=%#v err=%v", firstVisitDeveloper, err)
	}
	firstVisitDeveloperClaims["email_verified"] = false
	if _, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, firstVisitDeveloperClaims), "tenant-b",
	); err == nil {
		t.Fatal("unverified email matching developerEmails was admitted")
	}
	if _, err := db.Exec(`DELETE FROM "developerEmails" WHERE email = 'developer@example.test'`); err != nil {
		t.Fatal(err)
	}
	if _, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, developerClaims), "tenant-b",
	); err == nil {
		t.Fatal("disabled developer was admitted after removal from the explicit allowlist")
	}
	firstVisitDeveloperClaims["email_verified"] = true
	if _, _, _, _, err := runtime.authenticateSocket(
		context.Background(), runtimeProject, "", signer.token(t, firstVisitDeveloperClaims), "tenant-b",
	); err == nil {
		t.Fatal("first-visit developer was admitted after removal from developerEmails")
	}

	// An exact subject or id binding for the requested tenant is authoritative,
	// even when it has been disabled, deleted, or left as an unauthorized ghost.
	// None of those states may fall through to an active same-email sibling.
	if _, err := db.Exec(`
		INSERT INTO "users" (id, "tenantId", "firebaseUid", email, "isActive", "developerMode", "isDeveloperGhost", "deletedAt", "globalRoles", permissions)
		VALUES
			('user-precedence-disabled', 'tenant-a', 'precedence-subject', 'precedence@example.test', FALSE, FALSE, FALSE, NULL, '[]', '{}'),
			('user-precedence-email', 'tenant-a', 'precedence-legacy', 'Precedence@Example.test', TRUE, FALSE, FALSE, NULL, '["viewer"]', '{}'),
			('user-precedence-deleted', 'tenant-a', 'deleted-precedence-subject', 'deleted-precedence@example.test', TRUE, FALSE, FALSE, 1, '[]', '{}'),
			('user-precedence-deleted-email', 'tenant-a', 'deleted-precedence-legacy', 'Deleted-Precedence@Example.test', TRUE, FALSE, FALSE, NULL, '["viewer"]', '{}'),
			('user-precedence-ghost', 'tenant-a', 'ghost-precedence-subject', 'ghost-precedence@example.test', TRUE, FALSE, TRUE, NULL, '[]', '{}'),
			('user-precedence-ghost-email', 'tenant-a', 'ghost-precedence-legacy', 'Ghost-Precedence@Example.test', TRUE, FALSE, FALSE, NULL, '["viewer"]', '{}'),
			('id-precedence-subject', 'tenant-a', 'id-precedence-old-uid', 'id-precedence@example.test', FALSE, FALSE, FALSE, NULL, '[]', '{}'),
			('user-precedence-id-email', 'tenant-a', 'id-precedence-legacy', 'Id-Precedence@Example.test', TRUE, FALSE, FALSE, NULL, '["viewer"]', '{}');
	`); err != nil {
		t.Fatal(err)
	}
	for _, exactBinding := range []struct {
		subject string
		email   string
	}{
		{subject: "precedence-subject", email: "precedence@example.test"},
		{subject: "deleted-precedence-subject", email: "deleted-precedence@example.test"},
		{subject: "ghost-precedence-subject", email: "ghost-precedence@example.test"},
		{subject: "id-precedence-subject", email: "id-precedence@example.test"},
	} {
		claims := validFirebaseClaims("firebase-project")
		claims["sub"] = exactBinding.subject
		claims["email"] = exactBinding.email
		if _, err := runtime.authenticateSocketWithState(context.Background(), runtimeProject, "", signer.token(t, claims), "tenant-a"); err == nil || !strings.Contains(err.Error(), "active tenant membership is required") {
			t.Fatalf("inadmissible exact binding %q was not authoritatively denied: %v", exactBinding.subject, err)
		}
	}
	if _, err := db.Exec(`UPDATE "users" SET "isActive" = TRUE WHERE id = 'user-precedence-disabled'`); err != nil {
		t.Fatal(err)
	}
	precedenceClaims := validFirebaseClaims("firebase-project")
	precedenceClaims["sub"] = "precedence-subject"
	precedenceClaims["email"] = "precedence@example.test"
	preferred, err := runtime.authenticateSocketWithState(context.Background(), runtimeProject, "", signer.token(t, precedenceClaims), "tenant-a")
	if err != nil || preferred.Firebase == nil || preferred.Firebase.MembershipUserID != "user-precedence-disabled" {
		t.Fatalf("an admissible subject row did not outrank its email sibling: %#v err=%v", preferred, err)
	}
}

func TestFirebaseMembershipRemovalClearsQuerySyncAndResumeState(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth: true, FirebaseProjectID: "firebase-project", FirebaseJWKSURL: signer.jwks.URL, QueryCacheEnabled: true,
	})
	active := true
	permissions := map[string]any{"globalRoles": []any{"member"}}
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		if !active {
			return nil, fmt.Errorf("active tenant membership is required")
		}
		return &firebaseTenantMembership{UserID: "member-a", FirebaseUID: identity.Subject, Email: identity.Email, Permissions: permissions}, nil
	}
	token := signer.token(t, validFirebaseClaims("firebase-project"))
	authentication, err := runtime.authenticateSocketWithState(context.Background(), "project-a", "", token, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	directive := runtime.queryCacheDirective(authentication.ProjectID, authentication.TenantID, callerContext{user: authentication.User, permissions: authentication.Permissions})
	connection := &wsConn{
		server: runtime, project: authentication.ProjectID, tenant: authentication.TenantID,
		user: authentication.User, perms: authentication.Permissions, auth: true, authToken: token,
		authCheckedAt: time.Now().Add(-firebaseMembershipRevalidationInterval), firebaseAuth: authentication.Firebase,
		cacheScope: directive.Scope, syncScope: directive.SyncScope,
		subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	query := querySubscription{
		conn: connection, id: "query-a", project: "project-a", tenant: "tenant-a",
		caller: callerContext{user: authentication.User, permissions: authentication.Permissions},
		token:  newSubscriptionToken("cached-revision"),
	}
	connection.subs[query.id] = query
	sync := &syncSubscription{conn: connection, id: "sync-a", project: "project-a", tenant: "tenant-a", path: "sync.kpiCards"}
	connection.syncs[sync.id] = sync

	active = false
	runtime.executeSubscription(context.Background(), query, "test", 0)

	connection.mu.Lock()
	remainingQuery := connection.subs[query.id]
	authenticated := connection.auth
	cacheScope := connection.cacheScope
	syncScope := connection.syncScope
	remainingSyncs := len(connection.syncs)
	connection.mu.Unlock()
	if authenticated || cacheScope != "" || syncScope != "" || remainingSyncs != 0 {
		t.Fatalf("revoked Firebase membership retained auth/resume state: auth=%t cache=%q sync=%q syncs=%d", authenticated, cacheScope, syncScope, remainingSyncs)
	}
	if remainingQuery.caller.user != nil || remainingQuery.token.cacheRevision.Load().(string) != "" {
		t.Fatal("revoked Firebase membership retained a live query caller or cache revision")
	}
	if !sync.closed {
		t.Fatal("revoked Firebase membership left the prior sync stream open")
	}

	syncConnection := &wsConn{
		server: runtime, project: authentication.ProjectID, tenant: authentication.TenantID,
		user: authentication.User, perms: authentication.Permissions, auth: true, authToken: token,
		authCheckedAt: time.Now().Add(-firebaseMembershipRevalidationInterval), firebaseAuth: authentication.Firebase,
		subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	liveSync := &syncSubscription{conn: syncConnection, id: "sync-delivery", project: "project-a", tenant: "tenant-a", path: "sync.kpiCards"}
	syncConnection.syncs[liveSync.id] = liveSync
	if err := runtime.deliverSync(liveSync); err != nil {
		t.Fatal(err)
	}
	syncConnection.mu.Lock()
	syncAuthenticated := syncConnection.auth
	syncCount := len(syncConnection.syncs)
	syncConnection.mu.Unlock()
	if syncAuthenticated || syncCount != 0 || !liveSync.closed {
		t.Fatalf("revoked Firebase membership survived sync delivery: auth=%t syncs=%d closed=%t", syncAuthenticated, syncCount, liveSync.closed)
	}
}

func TestFirebaseExpiryAndPermissionChangeInvalidateLiveAndCachedState(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth: true, FirebaseProjectID: "firebase-project", FirebaseJWKSURL: signer.jwks.URL, QueryCacheEnabled: true,
	})
	permissions := map[string]any{"globalRoles": []any{"member"}}
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return &firebaseTenantMembership{UserID: "member-a", FirebaseUID: identity.Subject, Email: identity.Email, Permissions: permissions}, nil
	}
	token := signer.token(t, validFirebaseClaims("firebase-project"))
	first, err := runtime.authenticateSocketWithState(context.Background(), "project-a", "", token, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	firstDirective := runtime.queryCacheDirective(first.ProjectID, first.TenantID, callerContext{user: first.User, permissions: first.Permissions})
	connection := &wsConn{
		server: runtime, project: first.ProjectID, tenant: first.TenantID, user: first.User, perms: first.Permissions,
		auth: true, authToken: token, authCheckedAt: time.Now(), firebaseAuth: first.Firebase,
		cacheScope: firstDirective.Scope, syncScope: firstDirective.SyncScope,
		subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	connection.firebaseAuth.ExpiresAt = time.Now().Add(-time.Second)
	if err := connection.revalidateAppAuth(context.Background()); err == nil || !strings.Contains(err.Error(), "expired") {
		t.Fatalf("expired Firebase socket revalidation = %v", err)
	}

	connection.firebaseAuth.ExpiresAt = time.Now().Add(time.Hour)
	connection.authCheckedAt = time.Now().Add(-firebaseMembershipRevalidationInterval)
	permissions = map[string]any{"globalRoles": []any{"admin"}}
	if err := connection.revalidateAppAuth(context.Background()); err == nil || !strings.Contains(err.Error(), "permissions changed") {
		t.Fatalf("changed Firebase permissions did not invalidate the live scope: %v", err)
	}
	connection.clearAuthentication()
	if connection.cacheScope != "" || connection.syncScope != "" {
		t.Fatal("permission change retained a stale resume scope")
	}
	second, err := runtime.authenticateSocketWithState(context.Background(), "project-a", "", token, "tenant-a")
	if err != nil {
		t.Fatal(err)
	}
	secondDirective := runtime.queryCacheDirective(second.ProjectID, second.TenantID, callerContext{user: second.User, permissions: second.Permissions})
	if firstDirective.Scope == secondDirective.Scope || firstDirective.SyncScope == secondDirective.SyncScope {
		t.Fatal("changed Firebase permissions reused a prior query or sync resume scope")
	}
}

func TestFirebaseSocketPreservesSignedEmailAcrossMembershipProfileMismatch(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth: true, FirebaseProjectID: "firebase-project", FirebaseJWKSURL: signer.jwks.URL,
	})
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return &firebaseTenantMembership{
			UserID: "developer-row", FirebaseUID: identity.Subject,
			Email: "private-profile@example.test", Permissions: map[string]any{"globalRoles": []any{"developer"}},
		}, nil
	}
	claims := validFirebaseClaims("firebase-project")
	claims["sub"] = "developer-uid"
	claims["email"] = "signed-developer@example.test"

	authentication, err := runtime.authenticateSocketWithState(
		context.Background(), "project-a", "", signer.token(t, claims), "tenant-a",
	)
	if err != nil {
		t.Fatal(err)
	}
	if authentication.User.ID != "developer-uid" || authentication.User.Email != "signed-developer@example.test" {
		t.Fatalf("application identity = %#v, want signed Firebase subject and email", authentication.User)
	}
	if authentication.Firebase == nil || authentication.Firebase.MembershipUserID != "developer-row" {
		t.Fatalf("membership revalidation context = %#v", authentication.Firebase)
	}
	connection := &wsConn{
		server: runtime, project: authentication.ProjectID, tenant: authentication.TenantID,
		user: authentication.User, perms: authentication.Permissions, auth: true,
		authToken: signer.token(t, claims), authCheckedAt: time.Now().Add(-firebaseMembershipRevalidationInterval),
		firebaseAuth: authentication.Firebase, subs: map[string]querySubscription{}, syncs: map[string]*syncSubscription{},
	}
	if err := connection.revalidateAppAuth(context.Background()); err != nil {
		t.Fatal(err)
	}
	if connection.user.Email != "signed-developer@example.test" {
		t.Fatalf("revalidated application email = %q, want signed Firebase email", connection.user.Email)
	}
}

func TestSharedQueryDeliveryRevalidatesEveryConcreteListener(t *testing.T) {
	for _, mode := range []struct {
		name         string
		dependencies manifest.FunctionDependencies
		visibility   string
	}{
		{name: "permissions", dependencies: manifest.FunctionDependencies{ShareByPermissions: true}},
		{name: "visibility", dependencies: manifest.FunctionDependencies{ShareByVisibility: "visibility.resolve"}, visibility: "shared-scope"},
	} {
		for _, scenario := range []string{"membership-removal", "token-expiry", "permission-change"} {
			for _, revokedFirst := range []bool{true, false} {
				order := "valid-first"
				if revokedFirst {
					order = "revoked-first"
				}
				t.Run(mode.name+"/"+scenario+"/"+order, func(t *testing.T) {
					signer := newFirebaseTestSigner(t)
					runtime := New(config.Config{
						RequireAuth: true, FirebaseProjectID: "firebase-project", FirebaseJWKSURL: signer.jwks.URL,
					})
					if err := runtime.runtime.SyncManifest(manifest.Manifest{
						Project: "project-a", Schema: manifest.EmptySchema(),
						Functions: map[string]manifest.FunctionEntry{
							"reports.shared": {Kind: manifest.FunctionKindQuery, Dependencies: mode.dependencies},
						},
					}); err != nil {
						t.Fatal(err)
					}
					memberPermissions := map[string]any{"globalRoles": []any{"member"}}
					runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
						if identity.Subject == "revoked-user" {
							switch scenario {
							case "membership-removal":
								return nil, fmt.Errorf("active tenant membership is required")
							case "permission-change":
								return &firebaseTenantMembership{
									UserID: "member-" + identity.Subject, FirebaseUID: identity.Subject, Email: identity.Email,
									Permissions: map[string]any{"globalRoles": []any{"admin"}},
								}, nil
							}
						}
						return &firebaseTenantMembership{
							UserID: "member-" + identity.Subject, FirebaseUID: identity.Subject, Email: identity.Email,
							Permissions: memberPermissions,
						}, nil
					}

					makeListener := func(userID string, expired bool) (*wsConn, querySubscription, *syncSubscription, interface {
						ReadJSON(any) error
						SetReadDeadline(time.Time) error
					}) {
						t.Helper()
						connection, peer := newSyncReadyTestConnection(t, false)
						claims := validFirebaseClaims("firebase-project")
						claims["sub"] = userID
						claims["email"] = userID + "@example.test"
						token := signer.token(t, claims)
						expiresAt := time.Now().Add(time.Hour)
						if expired {
							expiresAt = time.Now().Add(-time.Second)
						}
						connection.server = runtime
						connection.project = "project-a"
						connection.tenant = "tenant-a"
						connection.user = &gonvex.User{ID: userID, Email: userID + "@example.test"}
						connection.perms = memberPermissions
						connection.auth = true
						connection.authToken = token
						connection.authCheckedAt = time.Now().Add(-firebaseMembershipRevalidationInterval)
						connection.firebaseAuth = &firebaseSocketAuthContext{
							Subject: userID, MembershipUserID: "member-" + userID, ExpiresAt: expiresAt,
						}
						connection.cacheScope = "query-cache-" + userID
						connection.syncScope = "sync-resume-" + userID
						ctx, cancel := context.WithCancel(context.Background())
						t.Cleanup(cancel)
						listener := querySubscription{
							conn: connection, id: "query-" + userID, project: "project-a", tenant: "tenant-a",
							path: "reports.shared", args: json.RawMessage(`{}`),
							caller: callerContext{user: connection.user, permissions: memberPermissions},
							ctx:    ctx, cancel: cancel, token: newSubscriptionToken("cached-" + userID),
							cacheScope: connection.cacheScope, visibilityKey: mode.visibility,
						}
						connection.subs[listener.id] = listener
						sync := &syncSubscription{
							conn: connection, id: "sync-" + userID, path: "sync.reports", project: "project-a", tenant: "tenant-a",
						}
						connection.syncs[sync.id] = sync
						return connection, listener, sync, peer
					}

					revoked, revokedListener, revokedSync, revokedPeer := makeListener("revoked-user", scenario == "token-expiry")
					valid, validListener, _, validPeer := makeListener("valid-user", false)
					revokedKey, _, _ := runtime.subscriptions.groupKeyAndDependencies(revokedListener)
					validKey, _, _ := runtime.subscriptions.groupKeyAndDependencies(validListener)
					if revokedKey != validKey {
						t.Fatal("test listeners did not form the same declared shared-query group")
					}

					listeners := []querySubscription{validListener, revokedListener}
					if revokedFirst {
						listeners[0], listeners[1] = listeners[1], listeners[0]
					}
					group := &sharedSubscription{
						manager: runtime.subscriptions, project: "project-a", tenant: "tenant-a", path: "reports.shared",
						listeners: map[*subscriptionToken]querySubscription{
							revokedListener.token: revokedListener,
							validListener.token:   validListener,
						},
					}
					group.broadcastTo(listeners, serverMessage{
						Type: "query.result", Path: group.path, Result: json.RawMessage(`[{"id":"safe"}]`),
						Reason: "invalidate", CacheRevision: "fresh-revision",
					}, 0, time.Now())

					if err := validPeer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
						t.Fatal(err)
					}
					var validFrame serverMessage
					if err := validPeer.ReadJSON(&validFrame); err != nil {
						t.Fatal(err)
					}
					if validFrame.Type != "query.result" || validFrame.ID != validListener.id {
						t.Fatalf("valid listener frame = %#v", validFrame)
					}

					// Authentication invalidation may emit the non-data-bearing sync reset,
					// but the revoked socket must receive no query result/progress/patch.
					if err := revokedPeer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
						t.Fatal(err)
					}
					var reset serverMessage
					if err := revokedPeer.ReadJSON(&reset); err != nil {
						t.Fatal(err)
					}
					if reset.Type != "sync.reset" || reset.ID != revokedSync.id {
						t.Fatalf("revoked listener received unexpected frame: %#v", reset)
					}
					if err := revokedPeer.SetReadDeadline(time.Now().Add(50 * time.Millisecond)); err != nil {
						t.Fatal(err)
					}
					var leaked serverMessage
					if err := revokedPeer.ReadJSON(&leaked); err == nil {
						t.Fatalf("revoked listener received query data: %#v", leaked)
					}

					revoked.mu.Lock()
					remaining := revoked.subs[revokedListener.id]
					revokedAuth := revoked.auth
					revokedCache, revokedResume := revoked.cacheScope, revoked.syncScope
					revokedSyncs := len(revoked.syncs)
					revoked.mu.Unlock()
					if revokedAuth || revokedCache != "" || revokedResume != "" || revokedSyncs != 0 || !revokedSync.closed {
						t.Fatalf("revoked connection retained state: auth=%t cache=%q resume=%q syncs=%d closed=%t", revokedAuth, revokedCache, revokedResume, revokedSyncs, revokedSync.closed)
					}
					if remaining.caller.user != nil || remaining.token.cacheRevision.Load().(string) != "" || revokedListener.token.active.Load() {
						t.Fatal("revoked connection retained query caller, cache revision, or active delivery token")
					}
					valid.mu.Lock()
					validAuth := valid.auth
					valid.mu.Unlock()
					if !validAuth || !validListener.token.active.Load() {
						t.Fatal("valid connection was cleared with the revoked listener")
					}
				})
			}
		}
	}
}

func TestSharedQueryDeliveryRevalidatesOncePerConnectionBeforeFanout(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth: true, FirebaseProjectID: "firebase-project", FirebaseJWKSURL: signer.jwks.URL,
	})
	permissions := map[string]any{"globalRoles": []any{"member"}}
	membershipLookups := 0
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		membershipLookups++
		return &firebaseTenantMembership{
			UserID: "member-a", FirebaseUID: identity.Subject, Email: identity.Email, Permissions: permissions,
		}, nil
	}
	connection, peer := newSyncReadyTestConnection(t, false)
	claims := validFirebaseClaims("firebase-project")
	claims["sub"] = "fanout-user"
	claims["email"] = "fanout@example.test"
	connection.server = runtime
	connection.project = "project-a"
	connection.tenant = "tenant-a"
	connection.user = &gonvex.User{ID: "fanout-user", Email: "fanout@example.test"}
	connection.perms = permissions
	connection.auth = true
	connection.authToken = signer.token(t, claims)
	connection.authCheckedAt = time.Now().Add(-firebaseMembershipRevalidationInterval)
	connection.firebaseAuth = &firebaseSocketAuthContext{
		Subject: "fanout-user", MembershipUserID: "member-a", ExpiresAt: time.Now().Add(time.Hour),
	}
	connection.queryFanout = true
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	listeners := make([]querySubscription, 0, 2)
	for _, id := range []string{"query-a", "query-b"} {
		listener := querySubscription{
			conn: connection, id: id, project: "project-a", tenant: "tenant-a", path: "reports.shared",
			caller: callerContext{user: connection.user, permissions: permissions},
			ctx:    ctx, cancel: cancel, token: newSubscriptionToken(), cacheScope: "shared-cache",
		}
		connection.subs[id] = listener
		listeners = append(listeners, listener)
	}
	group := &sharedSubscription{manager: runtime.subscriptions, project: "project-a", tenant: "tenant-a", path: "reports.shared"}
	group.broadcastTo(listeners, serverMessage{
		Type: "query.result", Path: group.path, Result: json.RawMessage(`[{"id":"safe"}]`),
		Reason: "invalidate", CacheRevision: "fanout-revision",
	}, 0, time.Now())

	if membershipLookups != 1 {
		t.Fatalf("one connection was revalidated %d times, want once", membershipLookups)
	}
	if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
		t.Fatal(err)
	}
	var frame serverMessage
	if err := peer.ReadJSON(&frame); err != nil {
		t.Fatal(err)
	}
	if frame.Type != "query.fanout" || frame.QueryType != "query.result" || len(frame.IDs) != 2 {
		t.Fatalf("fanout frame = %#v", frame)
	}
}

func TestFirebaseAccountScopedSocketAllowsOnlyAccountScopedFunctions(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "firebase-project",
		FirebaseJWKSURL:   signer.jwks.URL,
		QueryCacheEnabled: true,
	})
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, _ firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return nil, fmt.Errorf("active tenant membership is required")
	}

	app := gonvex.NewApp()
	app.Query("users.myTenants", func(ctx *gonvex.QueryCtx, _ map[string]any) (map[string]any, error) {
		return map[string]any{"userId": ctx.User.ID, "email": ctx.User.Email}, nil
	}, gonvex.AccountScoped())
	app.Query("tasks.list", func(_ *gonvex.QueryCtx, _ map[string]any) ([]string, error) {
		return []string{"secret-task"}, nil
	})
	app.Mutation("tenants.create", func(ctx *gonvex.MutationCtx, _ map[string]any) (map[string]any, error) {
		return map[string]any{"creator": ctx.User.ID}, nil
	}, gonvex.AccountScoped())
	app.Mutation("tasks.create", func(_ *gonvex.MutationCtx, _ map[string]any) (string, error) {
		return "should-not-run", nil
	})
	app.Action("auth.createCustomToken", func(ctx *gonvex.ActionCtx, _ map[string]any) (map[string]any, error) {
		return map[string]any{"uid": ctx.User.ID}, nil
	}, gonvex.AccountScoped())
	app.Action("tasks.bulkDelete", func(_ *gonvex.ActionCtx, _ map[string]any) (string, error) {
		return "should-not-run", nil
	})
	runtime.app = app

	claims := validFirebaseClaims("firebase-project")
	claims["sub"] = "first-time-user"
	claims["email"] = "founder@example.test"
	token := signer.token(t, claims)

	// Explicitly selecting a tenant still rejects a caller without membership.
	if _, err := runtime.authenticateSocketWithState(context.Background(), "project-a", "", token, "tenant-b"); err == nil {
		t.Fatal("tenant-scoped auth succeeded without tenant membership")
	}
	// Invalid or expired tokens are still rejected on tenantless sockets.
	expiredClaims := validFirebaseClaims("firebase-project")
	expiredClaims["exp"] = time.Now().Add(-time.Minute).Unix()
	if _, err := runtime.authenticateSocketWithState(context.Background(), "project-a", "", signer.token(t, expiredClaims), ""); err == nil {
		t.Fatal("expired Firebase token authenticated account-scoped socket")
	}

	// Connecting without selecting a tenant authenticates in account-scoped mode.
	connection, peer := newSyncReadyTestConnection(t, false)
	connection.server = runtime
	connection.project = "project-a"
	connection.tenant = "project-a"
	connection.tenantPinned = false

	readFrame := func() serverMessage {
		t.Helper()
		if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
			t.Fatal(err)
		}
		var frame serverMessage
		if err := peer.ReadJSON(&frame); err != nil {
			t.Fatal(err)
		}
		return frame
	}

	connection.handle(context.Background(), clientMessage{Type: "auth", ID: "auth-1", Project: "project-a", Token: token})
	authFrame := readFrame()
	if authFrame.Type != "auth.result" {
		t.Fatalf("expected account-scoped auth.result, got %#v", authFrame)
	}
	if !connection.isFirebaseAccountScoped() {
		t.Fatal("expected connection to be marked account-scoped")
	}
	if connection.currentCacheScope() != "" {
		t.Fatalf("account-scoped socket must not receive tenant queryCache scope, got %q", connection.currentCacheScope())
	}

	// Tenant-scoped query, mutation, action, and sync must all be rejected.
	connection.handle(context.Background(), clientMessage{Type: "query.subscribe", ID: "q-secret", Path: "tasks.list"})
	if frame := readFrame(); frame.Type != "query.error" || frame.ID != "q-secret" || !strings.Contains(frame.Error, "active tenant membership is required") {
		t.Fatalf("non-account-scoped query was not rejected: %#v", frame)
	}
	connection.handle(context.Background(), clientMessage{Type: "mutation.call", ID: "m-secret", Path: "tasks.create"})
	if frame := readFrame(); frame.Type != "mutation.error" || frame.ID != "m-secret" || !strings.Contains(frame.Error, "active tenant membership is required") {
		t.Fatalf("non-account-scoped mutation was not rejected: %#v", frame)
	}
	connection.handle(context.Background(), clientMessage{Type: "action.call", ID: "a-secret", Path: "tasks.bulkDelete"})
	if frame := readFrame(); frame.Type != "action.error" || frame.ID != "a-secret" || !strings.Contains(frame.Error, "active tenant membership is required") {
		t.Fatalf("non-account-scoped action was not rejected: %#v", frame)
	}
	connection.handle(context.Background(), clientMessage{Type: "sync.open", ID: "s-secret", Path: "sync.tasks"})
	if frame := readFrame(); frame.Type != "sync.error" || frame.ID != "s-secret" || !strings.Contains(frame.Error, "active tenant membership is required") {
		t.Fatalf("sync.open was not rejected on account-scoped socket: %#v", frame)
	}
	connection.handle(context.Background(), clientMessage{
		Type:  "sync.openMany",
		Opens: []syncOpenRequest{{ID: "s-batch-1", Path: "sync.tasks"}, {ID: "s-batch-2", Path: "sync.users"}},
	})
	for _, wantID := range []string{"s-batch-1", "s-batch-2"} {
		if frame := readFrame(); frame.Type != "sync.error" || frame.ID != wantID || !strings.Contains(frame.Error, "active tenant membership is required") {
			t.Fatalf("sync.openMany item %s was not rejected: %#v", wantID, frame)
		}
	}

	// Mixed batches reject tenant-scoped entries while permitting account-scoped entries.
	connection.handle(context.Background(), clientMessage{
		Type: "mutation.callMany",
		Calls: []mutationCallRequest{
			{ID: "m-batch-secret", Path: "tasks.create"},
			{ID: "m-batch-allowed", Path: "tenants.create"},
		},
	})
	if frame := readFrame(); frame.Type != "mutation.error" || frame.ID != "m-batch-secret" {
		t.Fatalf("expected batch tenant mutation error first, got %#v", frame)
	}
	if frame := readFrame(); frame.Type != "mutation.result" || frame.ID != "m-batch-allowed" {
		t.Fatalf("expected account-scoped mutation result, got %#v", frame)
	}

	// Account-scoped query and action execute with the verified Firebase user.
	connection.handle(context.Background(), clientMessage{Type: "query.subscribe", ID: "q-allowed", Path: "users.myTenants"})
	if frame := readFrame(); frame.Type != "query.result" || frame.ID != "q-allowed" {
		t.Fatalf("expected account-scoped query result, got %#v", frame)
	}
	connection.handle(context.Background(), clientMessage{Type: "action.call", ID: "a-allowed", Path: "auth.createCustomToken"})
	if frame := readFrame(); frame.Type != "action.result" || frame.ID != "a-allowed" {
		t.Fatalf("expected account-scoped action result, got %#v", frame)
	}

	// Downgrading from a tenant-member socket to an account-scoped socket drops
	// existing tenant-only subscriptions.
	connection.mu.Lock()
	connection.subs["q-carried-over"] = querySubscription{
		conn: connection, id: "q-carried-over", project: "project-a", tenant: "tenant-a", path: "tasks.list",
		caller: callerContext{user: &gonvex.User{ID: "first-time-user"}}, token: newSubscriptionToken(),
	}
	connection.firebaseAuth = &firebaseSocketAuthContext{
		Subject: "first-time-user", MembershipUserID: "member-1", ExpiresAt: time.Now().Add(time.Hour),
	}
	connection.mu.Unlock()
	connection.handle(context.Background(), clientMessage{Type: "auth", ID: "auth-2", Project: "project-a", Token: token})
	sawDropped := false
	sawAuth := false
	for i := 0; i < 4 && (!sawDropped || !sawAuth); i++ {
		frame := readFrame()
		if frame.Type == "query.error" && frame.ID == "q-carried-over" && strings.Contains(frame.Error, "active tenant membership is required") {
			sawDropped = true
		}
		if frame.Type == "auth.result" && frame.ID == "auth-2" {
			sawAuth = true
		}
	}
	if !sawDropped || !sawAuth {
		t.Fatalf("expected tenant-only subscription to be dropped on downgrade to account-scoped auth (dropped=%v auth=%v)", sawDropped, sawAuth)
	}
}

func TestFirebaseHTTPAccountScopedAndPublicInvitationAcceptance(t *testing.T) {
	signer := newFirebaseTestSigner(t)
	runtime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "firebase-project",
		FirebaseJWKSURL:   signer.jwks.URL,
	})
	runtime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, _ firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return nil, fmt.Errorf("active tenant membership is required")
	}

	app := gonvex.NewApp()
	app.HTTP("/api/v1/tenant-only", func(ctx *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		return gonvex.HTTPResponse{Status: http.StatusOK, Body: []byte(ctx.User.ID)}, nil
	})
	app.HTTP("/api/internal/account-only", func(ctx *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		return gonvex.HTTPResponse{Status: http.StatusOK, Body: []byte(ctx.User.ID + ":" + ctx.User.Email)}, nil
	}, gonvex.AccountScoped())
	app.PublicHTTP("/api/public/invitation/accept", func(ctx *gonvex.HTTPContext, _ gonvex.HTTPRequest) (gonvex.HTTPResponse, error) {
		if ctx.User == nil {
			return gonvex.HTTPResponse{Status: http.StatusUnauthorized}, nil
		}
		return gonvex.HTTPResponse{Status: http.StatusOK, Body: []byte(ctx.TenantID + ":" + ctx.User.ID)}, nil
	})
	runtime.app = app

	claims := validFirebaseClaims("firebase-project")
	claims["sub"] = "invited-user"
	claims["email"] = "invited@example.test"
	token := signer.token(t, claims)

	// Protected non-AccountScoped HTTP route without membership must return 401.
	req := httptest.NewRequest(http.MethodPost, "/api/v1/tenant-only?project=project-a", nil)
	req.Header.Set("authorization", "Bearer "+token)
	res := httptest.NewRecorder()
	runtime.Handler().ServeHTTP(res, req)
	if res.Code != http.StatusUnauthorized {
		t.Fatalf("tenant-only HTTP without membership returned %d %s, want 401", res.Code, res.Body.String())
	}

	// Protected AccountScoped HTTP route with tenantless verified Firebase token must succeed.
	req = httptest.NewRequest(http.MethodPost, "/api/internal/account-only?project=project-a", nil)
	req.Header.Set("authorization", "Bearer "+token)
	res = httptest.NewRecorder()
	runtime.Handler().ServeHTTP(res, req)
	if res.Code != http.StatusOK || res.Body.String() != "invited-user:invited@example.test" {
		t.Fatalf("account-only HTTP returned %d %q", res.Code, res.Body.String())
	}

	// PublicHTTP with a known tenant and valid Firebase token authenticates the
	// verified caller even before tenant membership exists, while rejecting
	// unknown tenants and forged JWTs.
	publicFn, _ := app.Lookup("/api/public/invitation/accept")
	tenantRuntime := New(config.Config{
		RequireAuth:       true,
		FirebaseProjectID: "firebase-project",
		FirebaseJWKSURL:   signer.jwks.URL,
		ProjectDatabases:  map[string]string{"project-a": "postgres://unused/project_a"},
		TenantDatabases:   map[string]string{"project-a:tenant-a": "postgres://unused/tenant_a"},
	})
	tenantRuntime.firebaseMembershipLookup = func(_ context.Context, _ string, _ string, _ firebaseTokenIdentity) (*firebaseTenantMembership, error) {
		return nil, fmt.Errorf("active tenant membership is required")
	}
	auth, err := tenantRuntime.authenticateRegisteredHTTP(context.Background(), "project-a", "tenant-a", token, publicFn)
	if err != nil || auth.User == nil || auth.User.ID != "invited-user" || auth.TenantID != "tenant-a" {
		t.Fatalf("public invitation accept auth = %#v err=%v", auth, err)
	}
	if _, err := tenantRuntime.authenticateRegisteredHTTP(context.Background(), "project-a", "tenant-unknown", token, publicFn); err == nil || !strings.Contains(err.Error(), "not related") {
		t.Fatalf("expected unknown tenant rejection, got %v", err)
	}
	if _, err := tenantRuntime.authenticateRegisteredHTTP(context.Background(), "project-a", "tenant-a", token+"corrupted", publicFn); err == nil {
		t.Fatal("expected forged JWT rejection on public invitation accept")
	}
}
