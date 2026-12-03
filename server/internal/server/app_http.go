package server

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/gonvex/gonvex/pkg/gonvex"
)

const maxRegisteredHTTPBodyBytes = 2 << 20

func (s *Server) handleRegisteredHTTP(w http.ResponseWriter, r *http.Request) {
	project := s.projectIDForRegisteredHTTP(r)
	app := s.appForProject(r.Context(), project)
	if app == nil {
		http.NotFound(w, r)
		return
	}
	function, ok := app.Lookup(r.URL.Path)
	if !ok || function.Kind != gonvex.FunctionKindHTTP {
		http.NotFound(w, r)
		return
	}

	kind := string(gonvex.FunctionKindHTTP)
	s.metrics.recordFunctionStart(kind)
	started := time.Now()
	var opErr error
	defer func() {
		s.metrics.recordFunctionEnd(kind)
		s.metrics.recordFunction(project, r.URL.Path, kind, time.Since(started), opErr)
	}()

	requestedTenant := tenantID(r)
	tenant := tenantIDFromRequest(project, requestedTenant)
	caller := callerContext{}
	token := bearerToken(r)
	requiresRuntimeAuth := s.projectRequiresAuthentication(r.Context(), project) && !function.Public
	if !requiresRuntimeAuth && token != "" {
		requiresRuntimeAuth = runtimeOwnsOptionalHTTPBearer(token)
	}
	if requiresRuntimeAuth {
		authentication, err := s.authenticateRegisteredHTTP(r.Context(), project, requestedTenant, token, function)
		if err != nil {
			opErr = err
			w.Header().Set("www-authenticate", "Bearer")
			writeJSON(w, http.StatusUnauthorized, map[string]string{"error": err.Error()})
			return
		}
		project = authentication.ProjectID
		tenant = authentication.TenantID
		caller = callerContext{user: authentication.User, permissions: authentication.Permissions}
	}

	body, err := io.ReadAll(io.LimitReader(r.Body, maxRegisteredHTTPBodyBytes+1))
	if err != nil {
		opErr = err
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": err.Error()})
		return
	}
	if len(body) > maxRegisteredHTTPBodyBytes {
		opErr = fmt.Errorf("request body too large")
		writeJSON(w, http.StatusRequestEntityTooLarge, map[string]string{"error": "request body too large"})
		return
	}

	httpCtx, err := s.httpContext(r.Context(), project, tenant, caller)
	if err != nil {
		opErr = err
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}

	headers := mapHeaderValues(r.Header)
	if r.Host != "" {
		headers["host"] = []string{r.Host}
	}

	response, err := app.ExecuteHTTP(httpCtx, r.URL.Path, gonvex.HTTPRequest{
		Method:     r.Method,
		Path:       r.URL.Path,
		RawQuery:   r.URL.RawQuery,
		Query:      mapQueryValues(r.URL.Query()),
		Headers:    headers,
		Body:       body,
		RemoteAddr: r.RemoteAddr,
	})
	if err != nil {
		opErr = err
		writeJSON(w, http.StatusInternalServerError, map[string]string{"error": err.Error()})
		return
	}
	writeHTTPResponse(w, response)
}

// authenticateRegisteredHTTP applies the socket authentication rules to
// registered HTTP routes while enforcing account-scope boundaries:
//   - Protected routes without AccountScoped require full tenant membership.
//   - AccountScoped routes accept a verified tenantless Firebase identity.
//   - PublicHTTP routes own their own authorization; when a Firebase JWT is
//     presented, the runtime still verifies its signature and claims (and any
//     requested tenant relationship) so handlers receive an authenticated
//     ctx.User even before tenant membership exists (for example invitation
//     acceptance).
func (s *Server) authenticateRegisteredHTTP(
	ctx context.Context,
	projectID string,
	requestedTenantID string,
	token string,
	function gonvex.Function,
) (socketAuthentication, error) {
	authentication, err := s.authenticateSocketWithState(ctx, projectID, "", token, requestedTenantID)
	if err == nil {
		if authentication.Firebase != nil && authentication.Firebase.AccountScoped && !function.AccountScoped && !function.Public {
			return socketAuthentication{}, fmt.Errorf("active tenant membership is required")
		}
		return authentication, nil
	}
	if !function.Public || strings.HasPrefix(strings.TrimSpace(token), "gvx_session_") {
		return socketAuthentication{}, err
	}
	if s.firebaseProjectID(ctx, projectID) == "" {
		return socketAuthentication{}, err
	}
	if strings.TrimSpace(s.projectRegistryURL()) != "" {
		nativeEnabled, nativeErr := s.nativeAppAuthEnabled(ctx, projectID)
		if nativeErr != nil || nativeEnabled {
			return socketAuthentication{}, err
		}
	}
	identity, verifyErr := s.authenticateFirebaseAccount(ctx, projectID, token)
	if verifyErr != nil {
		return socketAuthentication{}, verifyErr
	}
	tenant := tenantIDFromRequest(projectID, requestedTenantID)
	if strings.TrimSpace(requestedTenantID) != "" {
		if relErr := s.requireKnownTenantRelationship(ctx, projectID, requestedTenantID); relErr != nil {
			return socketAuthentication{}, relErr
		}
	}
	return socketAuthentication{
		User:        &gonvex.User{ID: identity.Subject, Email: identity.Email},
		Permissions: map[string]any{},
		ProjectID:   projectID,
		TenantID:    tenant,
		Firebase: &firebaseSocketAuthContext{
			Subject:       identity.Subject,
			AccountScoped: true,
			ExpiresAt:     identity.ExpiresAt,
		},
	}, nil
}

// Public HTTP functions are application-owned authentication boundaries. They
// must receive opaque provider/API credentials (for example a webhook bearer)
// unchanged. Runtime-owned sessions and JWT-shaped Firebase credentials still
// authenticate here so an optional verified caller is available to the app.
// Protected functions always authenticate, regardless of token shape.
func runtimeOwnsOptionalHTTPBearer(token string) bool {
	token = strings.TrimSpace(token)
	if token == "" {
		return false
	}
	if strings.HasPrefix(token, "gvx_session_") {
		return true
	}
	return jwtShaped(token)
}

func jwtShaped(token string) bool {
	parts := strings.Split(strings.TrimSpace(token), ".")
	return len(parts) == 3 && parts[0] != "" && parts[1] != "" && parts[2] != ""
}

func (s *Server) httpContext(ctx context.Context, projectID string, tenantID string, caller callerContext) (*gonvex.HTTPContext, error) {
	runtimeCtx, err := s.runtimeContext(ctx, projectID, tenantID, caller)
	if err != nil {
		return nil, err
	}
	return &gonvex.HTTPContext{RuntimeContext: runtimeCtx}, nil
}

func (s *Server) projectIDForRegisteredHTTP(r *http.Request) string {
	if project := projectID(r); project != "" {
		return project
	}
	host := strings.ToLower(strings.TrimSpace(r.Host))
	if name, _, found := strings.Cut(host, ":"); found {
		host = name
	}
	if project := strings.TrimSpace(s.config.ProjectHosts[host]); project != "" {
		return project
	}
	projects := s.runtime.ProjectIDs()
	if len(projects) == 1 {
		return projects[0]
	}
	if len(s.config.ProjectDatabases) == 1 {
		for project := range s.config.ProjectDatabases {
			return project
		}
	}
	return ""
}

func mapHeaderValues(header http.Header) map[string][]string {
	out := make(map[string][]string, len(header))
	for key, values := range header {
		copied := make([]string, len(values))
		copy(copied, values)
		out[strings.ToLower(key)] = copied
	}
	return out
}

func mapQueryValues(values map[string][]string) map[string][]string {
	out := make(map[string][]string, len(values))
	for key, entries := range values {
		copied := make([]string, len(entries))
		copy(copied, entries)
		out[key] = copied
	}
	return out
}

func writeHTTPResponse(w http.ResponseWriter, response gonvex.HTTPResponse) {
	for key, values := range response.Headers {
		for _, value := range values {
			w.Header().Add(key, value)
		}
	}
	status := response.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	if len(response.Body) > 0 {
		_, _ = w.Write(response.Body)
	}
}
