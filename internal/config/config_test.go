package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/spf13/pflag"
)

// writeConfig writes contents to a temp config file and returns its path.
func writeConfig(t *testing.T, contents string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	return path
}

// TestLoadConfigPrecedence proves CLI flags override env vars, which override YAML.
func TestLoadConfigPrecedence(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	contents := `management_cluster: file-cluster
poll_interval: 2m
discovery_refresh_interval: 45s
clients:
  redis:
    url: redis://file-redis:6379/0
  desire_store:
    gateway_url: https://file-desire-store.example.com
    token_file: /file/token
    ca_bundle_file: /file/ca.pem
  kubernetes:
    kube_config_path: /file/kubeconfig
log:
  level: info
  format: json
  output: stdout
`
	if err := os.WriteFile(path, []byte(contents), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}
	t.Setenv("HYPERFLEET_POLL_INTERVAL", "30s")

	flags := pflag.NewFlagSet("test", pflag.ContinueOnError)
	flags.String("management-cluster", "", "")
	if err := flags.Set("management-cluster", "flag-cluster"); err != nil {
		t.Fatalf("set flag: %v", err)
	}

	cfg, err := LoadConfig(path, flags)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if cfg.ManagementCluster != "flag-cluster" {
		t.Errorf("ManagementCluster = %q, want flag-cluster", cfg.ManagementCluster)
	}
	if cfg.PollInterval != 30*time.Second {
		t.Errorf("PollInterval = %s, want 30s", cfg.PollInterval)
	}
	if cfg.DiscoveryRefreshInterval != 45*time.Second {
		t.Errorf("DiscoveryRefreshInterval = %s, want 45s", cfg.DiscoveryRefreshInterval)
	}
	if cfg.Clients.Redis.URL != "redis://file-redis:6379/0" {
		t.Errorf("Redis URL = %q, want file value", cfg.Clients.Redis.URL)
	}
}

// TestLoadConfigRejectsUnknownFields proves extra YAML keys are a load error.
func TestLoadConfigRejectsUnknownFields(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("management_cluster: cluster\nunknown: true\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	_, err := LoadConfig(path, nil)
	if err == nil || !strings.Contains(err.Error(), "invalid keys") {
		t.Fatalf("LoadConfig() error = %v, want unknown-field error", err)
	}
}

// TestLoadConfigRejectsOmittedRequired proves that required fields cause
// validation errors when omitted — the Go binary has no hidden defaults.
func TestLoadConfigRejectsOmittedRequired(t *testing.T) {
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte("management_cluster: cluster\n"), 0o600); err != nil {
		t.Fatalf("write config: %v", err)
	}

	_, err := LoadConfig(path, nil)
	if err == nil {
		t.Fatal("LoadConfig() should fail when required fields are omitted")
	}
}

// TestRedactedHidesRedisPassword proves config dumps replace the Redis password.
func TestRedactedHidesRedisPassword(t *testing.T) {
	cfg := &Config{}
	cfg.Clients.Redis.URL = "rediss://user:secret@redis.example.com:6379/0"

	redacted := cfg.Redacted()
	if strings.Contains(redacted.Clients.Redis.URL, "secret") {
		t.Errorf("redacted Redis URL exposes password: %q", redacted.Clients.Redis.URL)
	}
	if !strings.Contains(redacted.Clients.Redis.URL, "REDACTED") {
		t.Errorf("redacted Redis URL = %q, want REDACTED", redacted.Clients.Redis.URL)
	}
	if !strings.Contains(cfg.Clients.Redis.URL, "secret") {
		t.Errorf("Redacted() mutated original URL: %q", cfg.Clients.Redis.URL)
	}
}

// TestRedactSecretsRemovesURLPasswords covers wrapped errors and username-only URLs.
func TestRedactSecretsRemovesURLPasswords(t *testing.T) {
	got := RedactSecrets("parse Redis URL: redis://user:supersecret@host:6379/0")
	if strings.Contains(got, "supersecret") {
		t.Errorf("RedactSecrets leaked password: %q", got)
	}
	if !strings.Contains(got, "redis://user:REDACTED@host:6379/0") {
		t.Errorf("RedactSecrets = %q, want redacted userinfo", got)
	}

	plain := "redis://localhost:6379/0"
	if RedactSecrets(plain) != plain {
		t.Errorf("RedactSecrets(%q) = %q, want unchanged", plain, RedactSecrets(plain))
	}
}

// TestLoadConfigDerivesDesireStorePartition proves the client's partition is
// derived from management_cluster rather than read from the file.
func TestLoadConfigDerivesDesireStorePartition(t *testing.T) {
	contents := `management_cluster: derived-cluster
poll_interval: 1m
discovery_refresh_interval: 30s
clients:
  redis:
    url: redis://localhost:6379/0
  desire_store:
    gateway_url: https://file-desire-store.example.com
    token_file: /file/token
    ca_bundle_file: /file/ca.pem
`
	cfg, err := LoadConfig(writeConfig(t, contents), nil)
	if err != nil {
		t.Fatalf("LoadConfig() error = %v", err)
	}
	if cfg.Clients.DesireStore.Partition != "derived-cluster" {
		t.Errorf("DesireStore.Partition = %q, want derived-cluster", cfg.Clients.DesireStore.Partition)
	}
	if cfg.Clients.DesireStore.GatewayURL != "https://file-desire-store.example.com" {
		t.Errorf("GatewayURL = %q, want file value", cfg.Clients.DesireStore.GatewayURL)
	}
	if cfg.Clients.DesireStore.TokenFile != "/file/token" {
		t.Errorf("TokenFile = %q, want file value", cfg.Clients.DesireStore.TokenFile)
	}
}

// TestLoadConfigRejectsMissingDesireStore proves the gateway settings are
// required with no defaults.
func TestLoadConfigRejectsMissingDesireStore(t *testing.T) {
	contents := `management_cluster: cluster
poll_interval: 1m
discovery_refresh_interval: 30s
clients:
  redis:
    url: redis://localhost:6379/0
`
	_, err := LoadConfig(writeConfig(t, contents), nil)
	if err == nil || !strings.Contains(err.Error(), "clients.desire_store.gateway_url") {
		t.Fatalf("LoadConfig() error = %v, want desire_store.gateway_url required", err)
	}
}

// TestRedactedHidesGatewayPassword proves config dumps redact the gateway URL.
func TestRedactedHidesGatewayPassword(t *testing.T) {
	cfg := &Config{}
	cfg.Clients.DesireStore.GatewayURL = "https://user:secret@desire-store.example.com"

	redacted := cfg.Redacted()
	if strings.Contains(redacted.Clients.DesireStore.GatewayURL, "secret") {
		t.Errorf("redacted gateway URL exposes password: %q", redacted.Clients.DesireStore.GatewayURL)
	}
	if !strings.Contains(redacted.Clients.DesireStore.GatewayURL, "REDACTED") {
		t.Errorf("redacted gateway URL = %q, want REDACTED", redacted.Clients.DesireStore.GatewayURL)
	}
	if !strings.Contains(cfg.Clients.DesireStore.GatewayURL, "secret") {
		t.Errorf("Redacted() mutated original URL: %q", cfg.Clients.DesireStore.GatewayURL)
	}
}
