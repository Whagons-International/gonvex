package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/gonvex/gonvex/pkg/manifest"
	"github.com/gonvex/gonvex/pkg/projectbundle"
)

func TestParseRegistrationsIncludesPublicHTTPAsHTTP(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "register.go")
	source := `package backend

func Register(app interface{ PublicHTTP(string, any) }) {
	app.PublicHTTP("/webhooks/provider", ProviderWebhook)
}
`
	if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}
	entries, err := parseRegistrations(dir, path)
	if err != nil {
		t.Fatal(err)
	}
	entry, ok := entries["/webhooks/provider"]
	if !ok || entry.Kind != manifest.FunctionKindHTTP || entry.Handler != "ProviderWebhook" {
		t.Fatalf("public HTTP registration = %#v", entry)
	}
}

func TestBuildManifestShipsRootMigrationFiles(t *testing.T) {
	root := t.TempDir()
	backend := filepath.Join(root, "gonvex")
	if err := os.MkdirAll(filepath.Join(root, "migrations"), 0o755); err != nil {
		t.Fatal(err)
	}
	goFile := filepath.Join(backend, "register.go")
	if err := os.MkdirAll(backend, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(goFile, []byte("package app\nfunc Register(any) {}\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	sql := []byte("-- gonvex:scope tenant\nSELECT 1;\n")
	if err := os.WriteFile(filepath.Join(root, "migrations", "0001_start.sql"), sql, 0o644); err != nil {
		t.Fatal(err)
	}
	bundle, err := buildManifest(root, []string{goFile}, "project")
	if err != nil {
		t.Fatal(err)
	}
	if got := bundle.Bundle.Files["migrations/0001_start.sql"]; got != projectbundle.EncodeFile(sql) {
		t.Fatalf("migration was not bundled: %q", got)
	}
}

func TestParseRegistrationsIncludesDependencyOptions(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "tasks.go")
	source := `package app
import "github.com/gonvex/gonvex/pkg/gonvex"
func Register(app *gonvex.App) {
	  app.Query("tasks.list", ListTasks,
	    gonvex.Reads("tasks").Columns("id", "title").Filters("status").OrdersBy("updated_at").Windowed(),
	    gonvex.ReadsEphemeral(),
	    gonvex.ShareByPermissions(),
	    gonvex.ShareByVisibility("internal.taskVisibility"),
	    gonvex.ShareResultFrom("internal.tasksShared", "query"),
	  )
  app.Mutation("tasks.update", UpdateTask, gonvex.Writes("tasks").Columns("title"))
  app.Mutation("presence.beat", Beat, gonvex.WritesEphemeral())
}`
	if err := os.WriteFile(file, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := parseRegistrations(root, file)
	if err != nil {
		t.Fatal(err)
	}
	query := entries["tasks.list"]
	if len(query.Dependencies.Reads) != 1 || !query.Dependencies.Reads[0].Windowed || !query.Dependencies.ReadsEphemeral || !query.Dependencies.ShareByPermissions {
		t.Fatalf("query dependencies = %#v", query.Dependencies)
	}
	if query.Dependencies.ShareByVisibility != "internal.taskVisibility" || query.Dependencies.ShareResultFrom != "internal.tasksShared" || query.Dependencies.ShareResultField != "query" {
		t.Fatalf("query sharing dependencies = %#v", query.Dependencies)
	}
	mutation := entries["tasks.update"]
	if len(mutation.Dependencies.Writes) != 1 || mutation.Dependencies.Writes[0].Table != "tasks" {
		t.Fatalf("mutation dependencies = %#v", mutation.Dependencies)
	}
	if beat := entries["presence.beat"]; !beat.Dependencies.WritesEphemeral {
		t.Fatalf("ephemeral mutation dependencies = %#v", beat.Dependencies)
	}
}

func TestParseRegistrationsIncludesAccountScopedFlag(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "tenants.go")
	source := `package app
import "github.com/gonvex/gonvex/pkg/gonvex"
func Register(app *gonvex.App) {
	app.Mutation("tenants.create", CreateTenant, gonvex.AccountScoped())
	app.Query("developer.access", DevAccess, gonvex.Reads("developerEmails"), gonvex.AccountScoped())
	app.Query("tasks.list", ListTasks, gonvex.Reads("tasks"))
}`
	if err := os.WriteFile(file, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := parseRegistrations(root, file)
	if err != nil {
		t.Fatal(err)
	}
	if !entries["tenants.create"].AccountScoped {
		t.Fatalf("expected tenants.create AccountScoped, got %#v", entries["tenants.create"])
	}
	if dev := entries["developer.access"]; !dev.AccountScoped || len(dev.Dependencies.Reads) != 1 || dev.Dependencies.Reads[0].Table != "developerEmails" {
		t.Fatalf("developer.access entry = %#v", dev)
	}
	if entries["tasks.list"].AccountScoped {
		t.Fatalf("expected tasks.list tenant-scoped, got %#v", entries["tasks.list"])
	}
}

func TestParseRegistrationsIncludesCompleteProgressiveSyncDefinition(t *testing.T) {
	root := t.TempDir()
	file := filepath.Join(root, "sync.go")
	source := `package app
import "github.com/gonvex/gonvex/pkg/gonvex"
func Register(app *gonvex.App) {
  app.Sync("sync.tasks", ListTasks,
    gonvex.SyncTable("tasks").
      Key("_id").
      EqualArg("tenantId").
      VisibilityDependsOn("taskAcks", "taskApprovalInstances", "taskWorkspaceContexts").
      OrderBy("id", "desc").
      Progressive().
      Budget(100, 4194304),
    gonvex.Reads("tasks", "taskAcks"),
  )
}`
	if err := os.WriteFile(file, []byte(source), 0o600); err != nil {
		t.Fatal(err)
	}
	entries, err := parseRegistrations(root, file)
	if err != nil {
		t.Fatal(err)
	}
	entry := entries["sync.tasks"]
	if entry.Sync == nil {
		t.Fatal("sync definition was not parsed")
	}
	if entry.Sync.Mode != "progressive" || entry.Sync.MaxRows != 100 || entry.Sync.MaxBytes != 4194304 {
		t.Fatalf("progressive sync budget = %#v", entry.Sync)
	}
	if got := strings.Join(entry.Sync.VisibilityTables, ","); got != "taskAcks,taskApprovalInstances,taskWorkspaceContexts" {
		t.Fatalf("visibility dependencies = %q", got)
	}
	if len(entry.Dependencies.Reads) != 2 {
		t.Fatalf("sync reads = %#v", entry.Dependencies.Reads)
	}
}

func TestParseSchemaScopesTables(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "schema.go")
	source := `package backend

import "github.com/gonvex/gonvex/pkg/gonvex"

func Schema(s *gonvex.Schema) {
	s.LandlordTable("billing_accounts", func(t *gonvex.Table) {
		t.ID("id")
		t.String("tenant_id")
	})
	s.TenantTable("tasks", func(t *gonvex.Table) {
		t.ID("id")
		t.String("title")
	})
	s.Table("messages", func(t *gonvex.Table) {
		t.ID("id")
		t.String("body")
		t.TrigramIndex("body_trgm", "body")
	})
}
`
	if err := os.WriteFile(path, []byte(source), 0o644); err != nil {
		t.Fatal(err)
	}

	schema, err := parseSchema(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := schema.LandlordTables["billing_accounts"]; !ok {
		t.Fatalf("expected billing_accounts in landlord tables")
	}
	if _, ok := schema.TenantTables["tasks"]; !ok {
		t.Fatalf("expected tasks in tenant tables")
	}
	if _, ok := schema.TenantTables["messages"]; !ok {
		t.Fatalf("expected legacy Table shorthand in tenant tables")
	}
	if _, ok := schema.Tables["billing_accounts"]; ok {
		t.Fatalf("did not expect landlord table in legacy tenant tables")
	}
	index := schema.TenantTables["messages"].Indexes["body_trgm"]
	if index.Kind != "trigram" {
		t.Fatalf("expected trigram index kind, got %q", index.Kind)
	}
	if len(index.Columns) != 1 || index.Columns[0] != "body" {
		t.Fatalf("expected body trigram index column, got %#v", index.Columns)
	}
}

func TestWriteBindingsWritesScopedSchemaFiles(t *testing.T) {
	root := t.TempDir()
	m := manifest.Manifest{
		Project:     "test-project",
		GeneratedAt: "2026-01-01T00:00:00Z",
		Functions:   map[string]manifest.FunctionEntry{},
		Schema: manifest.Schema{
			Tables: map[string]manifest.Table{
				"tasks": {Columns: map[string]manifest.Column{"id": {Type: "id", PrimaryKey: true}}, Indexes: map[string]manifest.Index{}},
			},
			LandlordTables: map[string]manifest.Table{
				"billing_accounts": {Columns: map[string]manifest.Column{"id": {Type: "id", PrimaryKey: true}}, Indexes: map[string]manifest.Index{}},
			},
			TenantTables: map[string]manifest.Table{
				"tasks": {Columns: map[string]manifest.Column{"id": {Type: "id", PrimaryKey: true}}, Indexes: map[string]manifest.Index{}},
			},
		},
	}

	if err := writeBindings(root, m); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{
		"gonvex/_generated/schema.ts",
		"gonvex/_generated/landlord/schema.ts",
		"gonvex/_generated/landlord/tables.ts",
		"gonvex/_generated/tenant/schema.ts",
		"gonvex/_generated/tenant/tables.ts",
	} {
		if _, err := os.Stat(filepath.Join(root, rel)); err != nil {
			t.Fatalf("expected generated file %s: %v", rel, err)
		}
	}

	topLevel, err := os.ReadFile(filepath.Join(root, "gonvex/_generated/schema.ts"))
	if err != nil {
		t.Fatal(err)
	}
	content := string(topLevel)
	if !strings.Contains(content, "billing_accounts") || !strings.Contains(content, "tasks") {
		t.Fatalf("expected top-level schema to contain landlord and tenant tables:\n%s", content)
	}
}
