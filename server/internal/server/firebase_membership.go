package server

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"strings"
	"time"
)

const firebaseMembershipRevalidationInterval = 5 * time.Second

type firebaseTenantMembership struct {
	UserID      string
	FirebaseUID string
	Email       string
	Permissions map[string]any
}

type firebaseSocketAuthContext struct {
	Subject          string
	MembershipUserID string
	ExpiresAt        time.Time
}

type firebaseMembershipCandidate struct {
	ID             string
	FirebaseUID    string
	Email          string
	TenantID       string
	Active         bool
	DeveloperMode  bool
	DeveloperGhost bool
	GlobalRoles    json.RawMessage
	RawPermissions json.RawMessage
}

func (s *Server) authenticateFirebaseTenant(ctx context.Context, projectID string, tenantID string, token string) (*firebaseTokenIdentity, *firebaseTenantMembership, error) {
	if strings.TrimSpace(token) == "" {
		return nil, nil, fmt.Errorf("authentication is required")
	}
	firebaseProjectID := s.firebaseProjectID(ctx, projectID)
	if firebaseProjectID == "" {
		return nil, nil, fmt.Errorf("Firebase authentication is not configured")
	}
	identity, err := s.verifyFirebaseIDTokenIdentity(ctx, firebaseProjectID, token)
	if err != nil {
		return nil, nil, err
	}
	membership, err := s.resolveFirebaseTenantMembership(ctx, projectID, tenantID, identity)
	if err != nil {
		return nil, nil, err
	}
	return &identity, membership, nil
}

// resolveFirebaseTenantMembership is the legacy Firebase admission boundary.
// A same-project token proves only an external identity; it does not grant a
// tenant. The requested tenant must be a registered project relationship and
// the project's landlord database must contain a live user plus an explicit
// direct or userTenantMap membership for that identity.
func (s *Server) resolveFirebaseTenantMembership(ctx context.Context, projectID string, tenantID string, identity firebaseTokenIdentity) (*firebaseTenantMembership, error) {
	if s.firebaseMembershipLookup != nil {
		return s.firebaseMembershipLookup(ctx, projectID, tenantID, identity)
	}
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return nil, fmt.Errorf("tenant membership is required")
	}
	if err := s.requireKnownTenantRelationship(ctx, projectID, tenantID); err != nil {
		return nil, err
	}
	landlordURL := strings.TrimSpace(s.databaseURLForProject(projectID))
	if landlordURL == "" {
		return nil, fmt.Errorf("project database is unavailable")
	}
	store, err := s.tenantStores.Store(ctx, tenantStoreKey(projectID, "__landlord__"), landlordURL)
	if err != nil || store == nil || store.DB == nil {
		if err != nil {
			return nil, err
		}
		return nil, fmt.Errorf("project database is unavailable")
	}

	// Candidates are tried in a fixed precedence: exact Firebase subject, then
	// physical user id, then (for verified emails only) an email match. The
	// email phase cannot use an index, so it runs only when no subject or id
	// row is admissible. That yields the same first admissible row as one
	// combined ordered query, without scanning users on every admission.
	membership, found, err := s.firstAdmissibleFirebaseCandidate(ctx, store.DB, tenantID, identity, firebaseSubjectCandidates)
	if err != nil {
		return nil, err
	}
	if found {
		return membership, nil
	}
	if identity.EmailVerified && strings.TrimSpace(identity.Email) != "" {
		membership, found, err = s.firstAdmissibleFirebaseCandidate(ctx, store.DB, tenantID, identity, firebaseEmailCandidates)
		if err != nil {
			return nil, err
		}
		if found {
			return membership, nil
		}
	}
	return nil, fmt.Errorf("active tenant membership is required")
}

type firebaseCandidateLookup func(context.Context, *sql.DB, string, firebaseTokenIdentity) ([]firebaseMembershipCandidate, error)

func (s *Server) firstAdmissibleFirebaseCandidate(ctx context.Context, db *sql.DB, tenantID string, identity firebaseTokenIdentity, lookup firebaseCandidateLookup) (*firebaseTenantMembership, bool, error) {
	candidates, err := lookup(ctx, db, tenantID, identity)
	if err != nil {
		return nil, false, fmt.Errorf("tenant membership is unavailable")
	}
	for _, candidate := range candidates {
		if (!candidate.Active || candidate.DeveloperGhost) && !firebaseCandidateIsVerifiedDeveloper(ctx, db, identity, candidate) {
			continue
		}
		member, membershipErr := firebaseCandidateBelongsToTenant(ctx, db, tenantID, identity.Subject, candidate)
		if membershipErr != nil {
			return nil, false, fmt.Errorf("tenant membership is unavailable")
		}
		if !member {
			continue
		}
		permissions, permissionsErr := firebaseCandidatePermissions(candidate)
		if permissionsErr != nil {
			return nil, false, fmt.Errorf("tenant permissions are invalid")
		}
		return &firebaseTenantMembership{
			UserID:      candidate.ID,
			FirebaseUID: candidate.FirebaseUID,
			Email:       strings.ToLower(strings.TrimSpace(candidate.Email)),
			Permissions: permissions,
		}, true, nil
	}
	return nil, false, nil
}

func (s *Server) requireKnownTenantRelationship(ctx context.Context, projectID string, tenantID string) error {
	projectID = strings.TrimSpace(projectID)
	tenantID = strings.TrimSpace(tenantID)
	if tenantID == "" {
		return fmt.Errorf("tenant membership is required")
	}
	if tenantID == projectID {
		if strings.TrimSpace(s.databaseURLForProject(projectID)) == "" {
			return fmt.Errorf("project database is unavailable")
		}
		return nil
	}
	s.hydrateProjectTenantDatabases(ctx, projectID)
	s.projectMu.RLock()
	_, known := tenantForDatabaseRouting(s.tenants, projectID, tenantID)
	s.projectMu.RUnlock()
	if !known || strings.TrimSpace(s.databaseURLForTenant(projectID, tenantID)) == "" {
		return fmt.Errorf("tenant %q is not related to project %q", tenantID, projectID)
	}
	return nil
}

const firebaseMembershipCandidateColumns = `
	SELECT id, COALESCE("firebaseUid", ''), COALESCE(email, ''), COALESCE("tenantId", ''),
		COALESCE("isActive", TRUE),
		COALESCE((to_jsonb(u)->>'developerMode')::boolean, (to_jsonb(u)->>'developer_mode')::boolean, FALSE),
		COALESCE((to_jsonb(u)->>'isDeveloperGhost')::boolean, (to_jsonb(u)->>'is_developer_ghost')::boolean, FALSE),
		COALESCE(to_jsonb(u)->'globalRoles', to_jsonb(u)->'global_roles', '[]'::jsonb),
		COALESCE(to_jsonb(u)->'permissions', '{}'::jsonb)
	FROM "users" u
	WHERE "deletedAt" IS NULL`

// firebaseSubjectCandidates returns rows whose Firebase subject or physical id
// is the token subject, both index lookups, subject matches first.
func firebaseSubjectCandidates(ctx context.Context, db *sql.DB, tenantID string, identity firebaseTokenIdentity) ([]firebaseMembershipCandidate, error) {
	return queryFirebaseMembershipCandidates(ctx, db, firebaseMembershipCandidateColumns+`
		  AND ("firebaseUid" = $1 OR id = $1)
		ORDER BY
			CASE WHEN "firebaseUid" = $1 THEN 0 ELSE 1 END,
			CASE WHEN "tenantId" = $2 THEN 0 ELSE 1 END,
			id
		LIMIT 100
	`, identity.Subject, tenantID)
}

// firebaseEmailCandidates returns the remaining rows that match the signed,
// verified token email. Rows already covered by the subject phase are excluded.
func firebaseEmailCandidates(ctx context.Context, db *sql.DB, tenantID string, identity firebaseTokenIdentity) ([]firebaseMembershipCandidate, error) {
	return queryFirebaseMembershipCandidates(ctx, db, firebaseMembershipCandidateColumns+`
		  AND lower(email) = lower($3)
		  AND COALESCE("firebaseUid", '') <> $1
		  AND id <> $1
		ORDER BY
			CASE WHEN "tenantId" = $2 THEN 0 ELSE 1 END,
			id
		LIMIT 100
	`, identity.Subject, tenantID, identity.Email)
}

func queryFirebaseMembershipCandidates(ctx context.Context, db *sql.DB, query string, args ...any) ([]firebaseMembershipCandidate, error) {
	rows, err := db.QueryContext(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	candidates := make([]firebaseMembershipCandidate, 0, 4)
	for rows.Next() {
		var candidate firebaseMembershipCandidate
		if err := rows.Scan(
			&candidate.ID,
			&candidate.FirebaseUID,
			&candidate.Email,
			&candidate.TenantID,
			&candidate.Active,
			&candidate.DeveloperMode,
			&candidate.DeveloperGhost,
			&candidate.GlobalRoles,
			&candidate.RawPermissions,
		); err != nil {
			return nil, err
		}
		candidates = append(candidates, candidate)
	}
	return candidates, rows.Err()
}

// Whagons has one existing disabled/ghost-user exception: an explicitly
// enabled developer-mode row whose exact Firebase identity and signed-token
// email are present in developerEmails. Mirror that narrow application contract so
// the runtime fix does not silently remove support access while still denying
// ordinary disabled and ghost rows.
func firebaseCandidateIsVerifiedDeveloper(ctx context.Context, db *sql.DB, identity firebaseTokenIdentity, candidate firebaseMembershipCandidate) bool {
	if !candidate.DeveloperMode || candidate.FirebaseUID != identity.Subject || identity.Email == "" {
		return false
	}
	var allowed bool
	if err := db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1 FROM "developerEmails"
			WHERE lower(email) = lower($1)
		)
	`, identity.Email).Scan(&allowed); err != nil {
		return false
	}
	return allowed
}

func firebaseCandidateBelongsToTenant(ctx context.Context, db *sql.DB, tenantID string, subject string, candidate firebaseMembershipCandidate) (bool, error) {
	if strings.TrimSpace(candidate.TenantID) == tenantID {
		return true, nil
	}
	var mapped bool
	err := db.QueryRowContext(ctx, `
		SELECT EXISTS (
			SELECT 1
			FROM "userTenantMap" membership
			WHERE membership."tenantId" = $1
			  AND (
				membership."firebaseUid" = $2 OR
				($3 <> '' AND membership."firebaseUid" = $3) OR
				COALESCE(to_jsonb(membership)->>'userId', to_jsonb(membership)->>'user_id', '') = $4
			  )
		)
	`, tenantID, subject, candidate.FirebaseUID, candidate.ID).Scan(&mapped)
	return mapped, err
}

func firebaseCandidatePermissions(candidate firebaseMembershipCandidate) (map[string]any, error) {
	permissions := map[string]any{}
	if len(candidate.RawPermissions) > 0 {
		if err := json.Unmarshal(candidate.RawPermissions, &permissions); err != nil {
			return nil, err
		}
	}
	roles := []any{}
	if len(candidate.GlobalRoles) > 0 {
		if err := json.Unmarshal(candidate.GlobalRoles, &roles); err != nil {
			return nil, err
		}
	}
	permissions["globalRoles"] = roles
	return permissions, nil
}
