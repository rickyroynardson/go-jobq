package config

import (
	"log/slog"
	"os"
	"path/filepath"
	"testing"
	"time"
)

var envKeys = []string{
	"APP_ENV",
	"OTEL_EXPORTER_OTLP_ENDPOINT",
	"OTEL_SDK_DISABLED",
	"JOBQD_GRPC_ADDR",
	"JOBQD_LOG_LEVEL",
	"JOBQD_ADMIN_ENABLED",
	"JOBQD_TLS_CERT_FILE",
	"JOBQD_TLS_KEY_FILE",
	"JOBQD_TLS_CLIENT_CA_FILE",
	"DATABASE_URL",
	"JOBQD_DEFAULT_LEASE",
	"JOBQD_SHUTDOWN_TIMEOUT",
	"JOBQD_SUCCEEDED_RETENTION",
	"JOBQD_FAILED_RETENTION",
}

// clearEnv unsets every config variable for the duration of the test.
func clearEnv(t *testing.T) {
	t.Helper()
	for _, key := range envKeys {
		// Register restoration, then unset: godotenv treats "" as explicit.
		t.Setenv(key, "")
		if err := os.Unsetenv(key); err != nil {
			t.Fatalf("unset %s: %v", key, err)
		}
	}
}

func useEnvFile(t *testing.T, contents string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, ".env"), []byte(contents), 0o600); err != nil {
		t.Fatalf("write .env: %v", err)
	}
	t.Chdir(dir)
}

func TestMutualTLSConfig(t *testing.T) {
	clearEnv(t)
	cfg, err := Load()
	if err != nil || cfg.TLS.Enabled() {
		t.Fatalf("unexpected default TLS configuration: %v", err)
	}
	t.Setenv("JOBQD_TLS_CERT_FILE", "server.pem")
	t.Setenv("JOBQD_TLS_KEY_FILE", "server.key")
	if _, err := Load(); err == nil {
		t.Fatal("accepted TLS without a client CA")
	}
	t.Setenv("JOBQD_TLS_CLIENT_CA_FILE", "ca.pem")
	cfg, err = Load()
	if err != nil || !cfg.TLS.Enabled() {
		t.Fatalf("expected mutual TLS: %v", err)
	}
}

func TestRetentionConfig(t *testing.T) {
	clearEnv(t)
	cfg, err := Load()
	if err != nil || cfg.SucceededRetention != 0 || cfg.FailedRetention != 0 {
		t.Fatalf("expected cleanup disabled by default: %v", err)
	}
	t.Setenv("JOBQD_SUCCEEDED_RETENTION", "168h")
	cfg, err = Load()
	if err != nil || cfg.SucceededRetention != 168*time.Hour || cfg.FailedRetention != 0 {
		t.Fatalf("unexpected succeeded retention: %v", err)
	}
	t.Setenv("JOBQD_FAILED_RETENTION", "86400")
	cfg, err = Load()
	if err != nil || cfg.FailedRetention != 24*time.Hour {
		t.Fatalf("unexpected failed retention: %v", err)
	}
	for _, raw := range []string{"0", "-1h", "500ms", "bad"} {
		t.Setenv("JOBQD_FAILED_RETENTION", raw)
		if _, err := Load(); err == nil {
			t.Errorf("accepted retention %q", raw)
		}
	}
}

func TestAdminOptIn(t *testing.T) {
	clearEnv(t)
	cfg, err := Load()
	if err != nil || cfg.AdminEnabled {
		t.Fatalf("admin should be disabled by default: %v", err)
	}
	t.Setenv("JOBQD_ADMIN_ENABLED", "true")
	cfg, err = Load()
	if err != nil || !cfg.AdminEnabled {
		t.Fatalf("admin should be enabled: %v", err)
	}
	t.Setenv("JOBQD_ADMIN_ENABLED", "invalid")
	if _, err := Load(); err == nil {
		t.Fatal("accepted invalid admin setting")
	}
}

func TestLogLevel(t *testing.T) {
	clearEnv(t)
	for raw, want := range map[string]slog.Level{"": slog.LevelInfo, "debug": slog.LevelDebug, "WARN": slog.LevelWarn} {
		t.Setenv("JOBQD_LOG_LEVEL", raw)
		cfg, err := Load()
		if err != nil || cfg.LogLevel != want {
			t.Fatalf("level %q: got %v, %v", raw, cfg.LogLevel, err)
		}
	}
	t.Setenv("JOBQD_LOG_LEVEL", "invalid")
	if _, err := Load(); err == nil {
		t.Fatal("accepted invalid log level")
	}
}

func TestTelemetryOptIn(t *testing.T) {
	clearEnv(t)
	useEnvFile(t, "OTEL_EXPORTER_OTLP_ENDPOINT=http://localhost:4317\n")
	cfg, err := Load()
	if err != nil || cfg.TelemetryEnabled {
		t.Fatalf("expected telemetry off by default: %v", err)
	}
	t.Setenv("APP_ENV", "development")
	cfg, err = Load()
	if err != nil || !cfg.TelemetryEnabled {
		t.Fatalf("expected telemetry enabled by endpoint: %v", err)
	}
	t.Setenv("OTEL_SDK_DISABLED", "true")
	cfg, err = Load()
	if err != nil || cfg.TelemetryEnabled {
		t.Fatalf("expected disabled flag to override endpoint: %v", err)
	}
}

func TestLoadDefaults(t *testing.T) {
	clearEnv(t)
	t.Chdir(t.TempDir())

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Env != "production" {
		t.Errorf("Env = %q, want production", cfg.Env)
	}
	if cfg.GRPCAddr != ":9090" {
		t.Errorf("GRPCAddr = %q, want :9090", cfg.GRPCAddr)
	}
	if cfg.DatabaseURL != "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.DefaultLease != 60*time.Second {
		t.Errorf("DefaultLease = %v, want 60s", cfg.DefaultLease)
	}
	if cfg.ShutdownTimeout != 10*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 10s", cfg.ShutdownTimeout)
	}
}

func TestLoadReadsDotEnvInDevelopment(t *testing.T) {
	clearEnv(t)
	t.Setenv("APP_ENV", "development")
	useEnvFile(t, `
JOBQD_GRPC_ADDR=:9191
DATABASE_URL=postgres://localhost/jobqd_test
JOBQD_DEFAULT_LEASE=45s
JOBQD_SHUTDOWN_TIMEOUT=5
`)

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.Env != "development" {
		t.Errorf("Env = %q, want development", cfg.Env)
	}
	if cfg.GRPCAddr != ":9191" {
		t.Errorf("GRPCAddr = %q, want :9191", cfg.GRPCAddr)
	}
	if cfg.DatabaseURL != "postgres://localhost/jobqd_test" {
		t.Errorf("DatabaseURL = %q", cfg.DatabaseURL)
	}
	if cfg.DefaultLease != 45*time.Second {
		t.Errorf("DefaultLease = %v, want 45s", cfg.DefaultLease)
	}
	if cfg.ShutdownTimeout != 5*time.Second {
		t.Errorf("ShutdownTimeout = %v, want 5s", cfg.ShutdownTimeout)
	}
}

func TestLoadIgnoresDotEnvOutsideDevelopment(t *testing.T) {
	for _, appEnv := range []string{"", "production", "staging"} {
		t.Run("APP_ENV="+appEnv, func(t *testing.T) {
			clearEnv(t)
			if appEnv != "" {
				t.Setenv("APP_ENV", appEnv)
			}
			useEnvFile(t, "JOBQD_GRPC_ADDR=:9191\n")

			cfg, err := Load()
			if err != nil {
				t.Fatalf("Load: %v", err)
			}
			if cfg.GRPCAddr != ":9090" {
				t.Errorf("GRPCAddr = %q, .env must not be loaded outside development", cfg.GRPCAddr)
			}
		})
	}
}

func TestEnvironmentOverridesDotEnv(t *testing.T) {
	clearEnv(t)
	t.Setenv("APP_ENV", "development")
	useEnvFile(t, "JOBQD_GRPC_ADDR=:9191\nJOBQD_DEFAULT_LEASE=45s\n")
	t.Setenv("JOBQD_GRPC_ADDR", ":7070")

	cfg, err := Load()
	if err != nil {
		t.Fatalf("Load: %v", err)
	}

	if cfg.GRPCAddr != ":7070" {
		t.Errorf("GRPCAddr = %q, want env value :7070", cfg.GRPCAddr)
	}
	if cfg.DefaultLease != 45*time.Second {
		t.Errorf("DefaultLease = %v, want .env value 45s", cfg.DefaultLease)
	}
}

func TestLoadRejectsInvalidDuration(t *testing.T) {
	clearEnv(t)
	t.Chdir(t.TempDir())
	for _, tc := range []struct{ key, value string }{
		{"JOBQD_DEFAULT_LEASE", "soon"},
		{"JOBQD_DEFAULT_LEASE", "500ms"},
		{"JOBQD_DEFAULT_LEASE", "18446744075"},
		{"JOBQD_SHUTDOWN_TIMEOUT", "0"},
		{"JOBQD_SHUTDOWN_TIMEOUT", "-5s"},
	} {
		t.Run(tc.key+"="+tc.value, func(t *testing.T) {
			t.Setenv(tc.key, tc.value)
			if _, err := Load(); err == nil {
				t.Fatal("expected invalid duration to fail")
			}
		})
	}
}
