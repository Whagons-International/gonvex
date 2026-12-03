package server

import (
	"context"
	"database/sql"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"strings"

	"github.com/gonvex/gonvex/pkg/gonvex"
	"github.com/gonvex/gonvex/server/internal/landlord"
)

type socketAuthentication struct {
	User        *gonvex.User
	Permissions map[string]any
	ProjectID   string
	TenantID    string
	Firebase    *firebaseSocketAuthContext
}

func (s *Server) authenticateSocket(ctx context.Context, projectID string, currentTenantID string, token string, requestedTenantID string) (*gonvex.User, map[string]any, string, string, error) {
	authentication, err := s.authenticateSocketWithState(ctx, projectID, currentTenantID, token, requestedTenantID)
	if err != nil {
		return nil, nil, "", "", err
	}
	return authentication.User, authentication.Permissions, authentication.ProjectID, authentication.TenantID, nil
}

func (s *Server) authenticateSocketWithState(ctx context.Context, projectID string, currentTenantID string, token string, requestedTenantID string) (socketAuthentication, error) {
	if err := s.requireProjectDatabase(projectID); err != nil {
		return socketAuthentication{}, err
	}
	if strings.HasPrefix(strings.TrimSpace(token), "gvx_session_") {
		session, tenantID, err := s.validateAppSession(ctx, projectID, token, requestedTenantID)
		if err != nil {
			return socketAuthentication{}, err
		}
		return socketAuthentication{
			User: &gonvex.User{ID: session.User.ID, Email: session.User.Email}, Permissions: session.Permissions,
			ProjectID: session.ProjectID, TenantID: tenantID,
		}, nil
	}
	if strings.TrimSpace(s.projectRegistryURL()) != "" {
		nativeEnabled, err := s.nativeAppAuthEnabled(ctx, projectID)
		if err != nil {
			return socketAuthentication{}, fmt.Errorf("project authentication configuration is unavailable")
		}
		if nativeEnabled {
			return socketAuthentication{}, fmt.Errorf("a Gonvex app session is required")
		}
	}
	// Both fallbacks below hand the app an identity taken from the presented
	// token rather than a Gonvex session. That identity is only trustworthy
	// when the token's signature was checked, which firebaseIdentityFromToken
	// does whenever the project declares Firebase configuration.
	firebaseProjectID := s.firebaseProjectID(ctx, projectID)
	appIdentity := func() (socketAuthentication, error) {
		explicitTenant := strings.TrimSpace(requestedTenantID)
		if explicitTenant == "" {
			explicitTenant = strings.TrimSpace(currentTenantID)
		}
		tenant := tenantIDFromRequest(projectID, explicitTenant)
		if firebaseProjectID == "" {
			user, err := s.firebaseIdentityFromToken(ctx, firebaseProjectID, token)
			if err != nil {
				return socketAuthentication{}, err
			}
			return socketAuthentication{User: user, Permissions: map[string]any{}, ProjectID: projectID, TenantID: tenant}, nil
		}
		if explicitTenant == "" {
			// A client connecting without selecting a tenant (for example on a
			// landlord origin for tenant discovery or first-organization creation)
			// must still present a cryptographically verified Firebase token. If
			// the caller holds an active membership in the default project tenant,
			// admit them normally; otherwise bind an account-scoped session that
			// can only invoke functions explicitly marked gonvex.AccountScoped().
			identity, err := s.authenticateFirebaseAccount(ctx, projectID, token)
			if err != nil {
				return socketAuthentication{}, err
			}
			user := &gonvex.User{ID: identity.Subject, Email: identity.Email}
			if membership, err := s.resolveFirebaseTenantMembership(ctx, projectID, tenant, *identity); err == nil && membership != nil {
				return socketAuthentication{
					User: user, Permissions: membership.Permissions, ProjectID: projectID, TenantID: tenant,
					Firebase: &firebaseSocketAuthContext{
						Subject: identity.Subject, MembershipUserID: membership.UserID, ExpiresAt: identity.ExpiresAt,
					},
				}, nil
			}
			return socketAuthentication{
				User: user, Permissions: map[string]any{}, ProjectID: projectID, TenantID: tenant,
				Firebase: &firebaseSocketAuthContext{
					Subject: identity.Subject, AccountScoped: true, ExpiresAt: identity.ExpiresAt,
				},
			}, nil
		}
		identity, membership, err := s.authenticateFirebaseTenant(ctx, projectID, tenant, token)
		if err != nil {
			return socketAuthentication{}, err
		}
		// Keep the signed Firebase email in the application identity. The stored
		// membership email can legitimately differ (for example, a private
		// profile address), while application developer gates must re-check the
		// exact verified email that the runtime admitted against developerEmails.
		user := &gonvex.User{ID: identity.Subject, Email: identity.Email}
		return socketAuthentication{
			User: user, Permissions: membership.Permissions, ProjectID: projectID, TenantID: tenant,
			Firebase: &firebaseSocketAuthContext{
				Subject: identity.Subject, MembershipUserID: membership.UserID, ExpiresAt: identity.ExpiresAt,
			},
		}, nil
	}
	hasVerifiedAppIdentity := firebaseProjectID != ""

	if s.config.LandlordURL == "" {
		if s.config.RequireAuth && !hasVerifiedAppIdentity {
			return socketAuthentication{}, fmt.Errorf("landlord database URL is not configured")
		}
		authentication, err := appIdentity()
		if err != nil {
			return socketAuthentication{}, err
		}
		return authentication, nil
	}

	session, err := landlord.ValidateSession(ctx, s.config.LandlordURL, token, requestedTenantID)
	if err != nil {
		if s.config.RequireAuth && !hasVerifiedAppIdentity {
			return socketAuthentication{}, err
		}
		authentication, identityErr := appIdentity()
		if identityErr != nil {
			return socketAuthentication{}, identityErr
		}
		return authentication, nil
	}
	user := &gonvex.User{ID: session.UserID, Email: session.Email}
	permissions, err := s.loadTenantPermissions(ctx, projectID, session.ActiveTenantID, session.UserID)
	if err != nil {
		return socketAuthentication{}, err
	}
	return socketAuthentication{
		User: user, Permissions: permissions, ProjectID: projectID, TenantID: session.ActiveTenantID,
	}, nil
}

func devUserFromJWT(token string) *gonvex.User {
	user := &gonvex.User{ID: "dev"}
	parts := strings.Split(token, ".")
	if len(parts) < 2 {
		return user
	}
	payload, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return user
	}
	var claims map[string]any
	if err := json.Unmarshal(payload, &claims); err != nil {
		return user
	}
	for _, key := range []string{"sub", "user_id", "uid"} {
		if value := strings.TrimSpace(fmt.Sprint(claims[key])); value != "" && value != "<nil>" {
			user.ID = value
			break
		}
	}
	if email := strings.TrimSpace(fmt.Sprint(claims["email"])); email != "" && email != "<nil>" {
		user.Email = email
	}
	return user
}

func (s *Server) loadTenantPermissions(ctx context.Context, projectID string, tenantID string, userID string) (map[string]any, error) {
	s.hydrateProjectTenantDatabases(ctx, projectID)
	databaseURL := s.databaseURLForTenant(projectID, tenantID)
	var err error
	databaseURL, err = s.ensureRuntimeTenantDatabase(ctx, projectID, tenantIDFromRequest(projectID, tenantID), databaseURL)
	if err != nil {
		return nil, err
	}
	store, err := s.tenantStores.Store(ctx, tenantStoreKey(projectID, tenantID), databaseURL)
	if err != nil {
		return nil, err
	}
	if store.DB == nil {
		return map[string]any{}, nil
	}

	var role string
	var rawPermissions []byte
	if err := store.DB.QueryRowContext(ctx, `
		SELECT role, permissions
		FROM members
		WHERE user_id = $1
	`, userID).Scan(&role, &rawPermissions); err != nil {
		if err == sql.ErrNoRows {
			return nil, fmt.Errorf("tenant member %q not found", userID)
		}
		return nil, err
	}

	permissions := map[string]any{}
	if len(rawPermissions) > 0 {
		var parsed map[string]any
		if err := json.Unmarshal(rawPermissions, &parsed); err != nil {
			return nil, err
		}
		for key, value := range parsed {
			permissions[key] = value
		}
	}
	permissions["role"] = role
	return permissions, nil
}
