package config

import (
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
)

// Existing configs from before the ExtraSources field was added must still
// parse cleanly. The new field stays at the zero value (Disabled=false,
// empty paths) — and because empty paths skip in the daemon, an empty
// ExtraSources block on an upgraded config behaves identically to "use
// defaults" via Load(). Load() itself fills in default extra paths.
func TestConfig_OldSchemaStillParses(t *testing.T) {
	old := []byte(`{
		"neura_base_url": "https://neura.abhirupghosh.com",
		"api_key": "k",
		"upload_interval_seconds": 5,
		"max_batch_bytes": 4194304,
		"http_timeout_seconds": 30,
		"cwd_resolver": {"enabled": true, "ttl_hours": 6, "backfill_minutes": 15, "git_timeout_seconds": 5, "upload_enabled": true}
	}`)
	var c Config
	if err := json.Unmarshal(old, &c); err != nil {
		t.Fatalf("old schema must parse: %v", err)
	}
	if c.NeuraBaseURL != "https://neura.abhirupghosh.com" {
		t.Fatalf("neura_base_url lost: %q", c.NeuraBaseURL)
	}
	// ExtraSources is the zero value when not present in JSON.
	if c.ExtraSources.ClaudeHistoryPath != "" || c.ExtraSources.Disabled {
		t.Fatalf("ExtraSources should be zero, got %+v", c.ExtraSources)
	}
}

func TestConfig_DefaultsPopulatesExtraSources(t *testing.T) {
	c := defaults()
	if c.ExtraSources.ClaudeHistoryPath == "" {
		t.Fatal("defaults() must seed ExtraSources.ClaudeHistoryPath")
	}
	if c.ExtraSources.CodexHistoryPath == "" {
		t.Fatal("defaults() must seed ExtraSources.CodexHistoryPath")
	}
	if c.ExtraSources.CodexSessionIndexPath == "" {
		t.Fatal("defaults() must seed ExtraSources.CodexSessionIndexPath")
	}
}

func TestConfig_MeshDefaultsAndLoad(t *testing.T) {
	c := defaults()
	if c.Mesh.Enabled {
		t.Fatal("Mesh.Enabled must default to false")
	}
	if c.Mesh.ReportSeconds != 10 {
		t.Fatalf("Mesh.ReportSeconds = %d, want 10", c.Mesh.ReportSeconds)
	}
	if len(c.Mesh.RepoOwnerAllowlist) != 1 || c.Mesh.RepoOwnerAllowlist[0] != "abhirupghosh" {
		t.Fatalf("Mesh.RepoOwnerAllowlist = %v, want [abhirupghosh]", c.Mesh.RepoOwnerAllowlist)
	}
	if c.Mesh.TmuxInject {
		t.Fatal("Mesh.TmuxInject must default to false")
	}
	if filepath.Base(c.Mesh.StateDir) != "mesh" {
		t.Fatalf("Mesh.StateDir = %q, want .../mesh", c.Mesh.StateDir)
	}

	home := t.TempDir()
	t.Setenv("HOME", home)
	cfgPath := filepath.Join(t.TempDir(), "config.json")
	if err := os.WriteFile(cfgPath, []byte(`{
		"neura_base_url": "https://api.neura.abhirupghosh.com",
		"api_key": "sk-test",
		"mesh": {"enabled": true, "state_dir": "~/.neura/custom-mesh"}
	}`), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("CODE_TELEMETRY_CONFIG", cfgPath)
	t.Setenv("CODE_TELEMETRY_NEURA_URL", "")
	t.Setenv("CODE_TELEMETRY_API_KEY", "")

	loaded, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}
	if !loaded.Mesh.Enabled || loaded.Mesh.ReportSeconds != 10 {
		t.Fatalf("unexpected mesh config: %+v", loaded.Mesh)
	}
	wantDir := filepath.Join(home, ".neura", "custom-mesh")
	if loaded.Mesh.StateDir != wantDir {
		t.Fatalf("StateDir = %q, want %q", loaded.Mesh.StateDir, wantDir)
	}
	if len(loaded.Mesh.RepoOwnerAllowlist) != 1 || loaded.Mesh.RepoOwnerAllowlist[0] != "abhirupghosh" {
		t.Fatalf("allowlist lost on partial mesh config: %v", loaded.Mesh.RepoOwnerAllowlist)
	}
}
