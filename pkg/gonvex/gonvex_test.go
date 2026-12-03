package gonvex

import (
	"context"
	"encoding/json"
	"errors"
	"testing"
)

type echoArgs struct {
	Name string `json:"name"`
}

func TestAppDispatchesQuery(t *testing.T) {
	app := NewApp()
	app.Query("hello.echo", func(ctx *QueryCtx, args echoArgs) (map[string]string, error) {
		return map[string]string{
			"name":    args.Name,
			"project": ctx.ProjectID,
			"tenant":  ctx.TenantID,
		}, nil
	})

	result, err := app.ExecuteQuery(&QueryCtx{RuntimeContext: RuntimeContext{
		Context:   context.Background(),
		ProjectID: "project-a",
	}}, "hello.echo", json.RawMessage(`{"name":"Ada"}`))
	if err != nil {
		t.Fatalf("execute query: %v", err)
	}

	payload, ok := result.(map[string]string)
	if !ok {
		t.Fatalf("expected map result, got %T", result)
	}
	if payload["name"] != "Ada" || payload["project"] != "project-a" || payload["tenant"] != "project-a" {
		t.Fatalf("unexpected payload: %#v", payload)
	}
}

func TestRuntimeContextNormalizesTenantAndProjectEphemeralStores(t *testing.T) {
	app := NewApp()
	app.Query("ephemeral.scopes", func(ctx *QueryCtx, _ struct{}) (bool, error) {
		var value map[string]any
		_, tenantErr := ctx.Ephemeral.Get("lease", &value)
		_, projectErr := ctx.ProjectEphemeral.Get("lease", &value)
		return errors.Is(tenantErr, ErrEphemeralNotConfigured) &&
			errors.Is(projectErr, ErrEphemeralNotConfigured), nil
	})

	result, err := app.ExecuteQuery(&QueryCtx{}, "ephemeral.scopes", json.RawMessage(`{}`))
	if err != nil {
		t.Fatal(err)
	}
	if result != true {
		t.Fatalf("normalized scopes = %#v, want both unavailable stores", result)
	}
}

func TestPublicHTTPRecordsExplicitAnonymousVisibility(t *testing.T) {
	app := NewApp()
	handler := func(_ *HTTPContext, _ HTTPRequest) (HTTPResponse, error) {
		return HTTPResponse{Status: 202}, nil
	}
	app.HTTP("/private", handler)
	app.PublicHTTP("/provider-signed", handler)

	private, ok := app.Lookup("/private")
	if !ok || private.Public {
		t.Fatalf("ordinary HTTP handler visibility = %#v", private)
	}
	public, ok := app.Lookup("/provider-signed")
	if !ok || !public.Public || public.Kind != FunctionKindHTTP {
		t.Fatalf("public HTTP handler visibility = %#v", public)
	}
}

func TestAccountScopedRecordsExplicitFunctionFlag(t *testing.T) {
	app := NewApp()
	app.Query("users.myTenants", func(_ *QueryCtx, _ map[string]any) ([]string, error) { return nil, nil }, AccountScoped())
	app.Query("tasks.list", func(_ *QueryCtx, _ map[string]any) ([]string, error) { return nil, nil })
	app.Mutation("tenants.create", func(_ *MutationCtx, _ map[string]any) (string, error) { return "ok", nil }, AccountScoped())
	app.Action("auth.handoff", func(_ *ActionCtx, _ map[string]any) (string, error) { return "ok", nil }, AccountScoped())
	app.HTTP("/api/internal/dev", func(_ *HTTPContext, _ HTTPRequest) (HTTPResponse, error) {
		return HTTPResponse{Status: 200}, nil
	}, Reads("developerEmails"), AccountScoped())

	for _, path := range []string{"users.myTenants", "tenants.create", "auth.handoff", "/api/internal/dev"} {
		fn, ok := app.Lookup(path)
		if !ok || !fn.AccountScoped {
			t.Fatalf("expected %s to be AccountScoped, got %#v", path, fn)
		}
	}
	if fn, ok := app.Lookup("tasks.list"); !ok || fn.AccountScoped {
		t.Fatalf("ordinary query must default to tenant-scoped, got %#v", fn)
	}
}

func TestAppDispatchRejectsUnknownArgFields(t *testing.T) {
	app := NewApp()
	app.Query("hello.echo", func(ctx *QueryCtx, args echoArgs) (string, error) {
		return args.Name, nil
	})

	_, err := app.ExecuteQuery(&QueryCtx{}, "hello.echo", json.RawMessage(`{"name":"Ada","extra":true}`))
	if err == nil {
		t.Fatal("expected invalid args error")
	}
	var dispatchErr *DispatchError
	if !errors.As(err, &dispatchErr) {
		t.Fatalf("expected DispatchError, got %T", err)
	}
	if dispatchErr.Code != "invalid_args" {
		t.Fatalf("expected invalid_args, got %q", dispatchErr.Code)
	}
}

func TestAppDispatchRejectsWrongKind(t *testing.T) {
	app := NewApp()
	app.Mutation("hello.echo", func(ctx *MutationCtx, args echoArgs) (string, error) {
		return args.Name, nil
	})

	_, err := app.ExecuteQuery(&QueryCtx{}, "hello.echo", json.RawMessage(`{"name":"Ada"}`))
	if err == nil {
		t.Fatal("expected wrong kind error")
	}
	var dispatchErr *DispatchError
	if !errors.As(err, &dispatchErr) {
		t.Fatalf("expected DispatchError, got %T", err)
	}
	if dispatchErr.Code != "wrong_kind" {
		t.Fatalf("expected wrong_kind, got %q", dispatchErr.Code)
	}
}

func TestAppRegisterRejectsInvalidSignature(t *testing.T) {
	defer func() {
		if recover() == nil {
			t.Fatal("expected invalid registration to panic")
		}
	}()

	NewApp().Query("bad.signature", func(args echoArgs) (string, error) {
		return args.Name, nil
	})
}
