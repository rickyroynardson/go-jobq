package config

import (
	"errors"
	"fmt"
	"io/fs"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"time"

	"github.com/joho/godotenv"

	"github.com/rickyroynardson/go-jobq/internal/transport"
)

type Config struct {
	Env              string
	TelemetryEnabled bool
	AdminEnabled     bool
	TLS              transport.Files
	LogLevel         slog.Level
	// GRPCAddr is the address the gRPC server listens on, e.g. ":9090".
	GRPCAddr string
	// DatabaseURL is the postgres connection string used by the pgx pool.
	DatabaseURL string
	// DefaultLease is how long a dequeued job is claimed for when the client does not request an explicit lease.
	DefaultLease time.Duration
	// ShutdownTimeout bounds how long a graceful shutdown may take.
	ShutdownTimeout time.Duration
	// Unset retention periods keep jobs in that state indefinitely.
	SucceededRetention time.Duration
	FailedRetention    time.Duration
}

func Load() (Config, error) {
	appEnv := strings.ToLower(env("APP_ENV", "production"))

	if isDevelopment(appEnv) {
		if err := loadDotEnv(); err != nil {
			return Config{}, err
		}
	}

	cfg := Config{
		Env: appEnv,
		TLS: transport.Files{
			Cert: os.Getenv("JOBQD_TLS_CERT_FILE"),
			Key:  os.Getenv("JOBQD_TLS_KEY_FILE"),
			CA:   os.Getenv("JOBQD_TLS_CLIENT_CA_FILE"),
		},
		TelemetryEnabled: os.Getenv("OTEL_EXPORTER_OTLP_ENDPOINT") != "" &&
			!strings.EqualFold(os.Getenv("OTEL_SDK_DISABLED"), "true"),
		GRPCAddr:    env("JOBQD_GRPC_ADDR", ":9090"),
		DatabaseURL: env("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/postgres?sslmode=disable"),
	}

	if err := cfg.TLS.Validate(); err != nil {
		return Config{}, fmt.Errorf("config: JOBQD_TLS: %w", err)
	}
	if err := cfg.LogLevel.UnmarshalText([]byte(env("JOBQD_LOG_LEVEL", "info"))); err != nil {
		return Config{}, fmt.Errorf("config: JOBQD_LOG_LEVEL: %w", err)
	}

	admin, err := strconv.ParseBool(env("JOBQD_ADMIN_ENABLED", "false"))
	if err != nil {
		return Config{}, errors.New("config: JOBQD_ADMIN_ENABLED must be a boolean")
	}
	cfg.AdminEnabled = admin

	lease, err := envDuration("JOBQD_DEFAULT_LEASE", 60*time.Second)
	if err != nil {
		return Config{}, err
	}
	if lease < time.Second {
		return Config{}, errors.New("config: JOBQD_DEFAULT_LEASE must be at least 1s")
	}
	cfg.DefaultLease = lease

	timeout, err := envDuration("JOBQD_SHUTDOWN_TIMEOUT", 10*time.Second)
	if err != nil {
		return Config{}, err
	}
	cfg.ShutdownTimeout = timeout

	cfg.SucceededRetention, err = retentionDuration("JOBQD_SUCCEEDED_RETENTION")
	if err != nil {
		return Config{}, err
	}
	cfg.FailedRetention, err = retentionDuration("JOBQD_FAILED_RETENTION")
	if err != nil {
		return Config{}, err
	}

	return cfg, nil
}

func retentionDuration(key string) (time.Duration, error) {
	d, err := envDuration(key, 0)
	if err != nil {
		return 0, err
	}
	if d%time.Second != 0 {
		return 0, fmt.Errorf("config: %s must be a whole number of seconds", key)
	}
	return d, nil
}

func isDevelopment(appEnv string) bool {
	switch appEnv {
	case "development", "dev", "local":
		return true
	default:
		return false
	}
}

func loadDotEnv() error {
	if err := godotenv.Load(); err != nil && !errors.Is(err, fs.ErrNotExist) {
		return fmt.Errorf("config: load .env: %w", err)
	}
	return nil
}

func env(key, fallback string) string {
	if v, ok := os.LookupEnv(key); ok && v != "" {
		return v
	}
	return fallback
}

func envDuration(key string, fallback time.Duration) (time.Duration, error) {
	raw, ok := os.LookupEnv(key)
	if !ok || raw == "" {
		return fallback, nil
	}

	// Accept both Go durations ("90s") and bare seconds ("90").
	if _, err := strconv.ParseInt(raw, 10, 64); err == nil {
		raw += "s"
	}

	d, err := time.ParseDuration(raw)
	if err != nil {
		return 0, fmt.Errorf("config: parse %s: %w", key, err)
	}
	if d <= 0 {
		return 0, fmt.Errorf("config: %s must be positive", key)
	}
	return d, nil
}
