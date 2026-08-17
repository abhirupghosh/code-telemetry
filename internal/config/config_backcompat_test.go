package config

import (
	"encoding/json"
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

func TestApplyEnv_AcceptsSharedAPIAuthToken(t *testing.T) {
	t.Setenv("API_AUTH_TOKEN", "shared-org-key")
	t.Setenv("CODE_TELEMETRY_API_KEY", "")
	t.Setenv("TELEMETRY_DAEMON_USER_ID", "user-1")
	c := defaults()
	c.NeuraBaseURL = "https://api.neura.abhirupghosh.com"
	applyEnv(c)
	if c.APIKey != "shared-org-key" {
		t.Fatalf("APIKey = %q, want shared-org-key", c.APIKey)
	}
	if c.NeuraUserID != "user-1" {
		t.Fatalf("NeuraUserID = %q, want user-1", c.NeuraUserID)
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
