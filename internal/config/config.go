package config

import (
	"bufio"
	"os"
	"strconv"
	"strings"
	"time"
)

// Config holds runtime settings for the catalog service, backend server, and TUI client.
type Config struct {
	HTTPAddr        string
	TCPAddr         string
	UDPAddr         string
	CatalogGRPCAddr string
	GRPCTimeout     time.Duration

	RedisAddr string
	RedisTTL  time.Duration

	BackendDBPath   string
	CatalogDBPath   string
	CatalogSeedPath string

	JWTSecret   string
	AdminAPIKey string

	BackendHTTPURL string
	BackendTCPAddr string
	BackendUDPAddr string
	BackendWSURL   string
}

// Load reads optional .env overrides (without overwriting existing OS env vars)
// and resolves all configuration fields with documented localhost defaults.
func Load() Config {
	loadDotEnv(".env")

	grpcTimeoutMs := getEnvInt("GRPC_TIMEOUT_MS", 2000)
	if grpcTimeoutMs <= 0 {
		grpcTimeoutMs = 2000
	}
	redisTTLSec := getEnvInt("REDIS_TTL_SECONDS", 30)
	if redisTTLSec <= 0 {
		redisTTLSec = 30
	}

	return Config{
		HTTPAddr:        getEnv("HTTP_ADDR", ":8080"),
		TCPAddr:         getEnv("TCP_ADDR", ":9090"),
		UDPAddr:         getEnv("UDP_ADDR", ":9091"),
		CatalogGRPCAddr: getEnv("CATALOG_GRPC_ADDR", "127.0.0.1:9092"),
		GRPCTimeout:     time.Duration(grpcTimeoutMs) * time.Millisecond,

		RedisAddr: getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisTTL:  time.Duration(redisTTLSec) * time.Second,

		BackendDBPath:   getEnv("BACKEND_DB_PATH", "data/backend.db"),
		CatalogDBPath:   getEnv("CATALOG_DB_PATH", "data/catalog.db"),
		CatalogSeedPath: getEnv("CATALOG_SEED_PATH", "data/catalog_seed.json"),

		JWTSecret:   getEnv("JWT_SECRET", "dev-mangahub-jwt-secret-change-me"),
		AdminAPIKey: getEnv("ADMIN_API_KEY", "dev-admin-key"),

		BackendHTTPURL: strings.TrimRight(getEnv("BACKEND_HTTP_URL", "http://127.0.0.1:8080"), "/"),
		BackendTCPAddr: getEnv("BACKEND_TCP_ADDR", "127.0.0.1:9090"),
		BackendUDPAddr: getEnv("BACKEND_UDP_ADDR", "127.0.0.1:9091"),
		BackendWSURL:   getEnv("BACKEND_WS_URL", "ws://127.0.0.1:8080/ws"),
	}
}

func getEnv(key, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(key)); v != "" {
		return v
	}
	return fallback
}

func getEnvInt(key string, fallback int) int {
	v := strings.TrimSpace(os.Getenv(key))
	if v == "" {
		return fallback
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return n
}

func loadDotEnv(path string) {
	f, err := os.Open(path)
	if err != nil {
		return
	}
	defer f.Close()

	scanner := bufio.NewScanner(f)
	for scanner.Scan() {
		line := strings.TrimSpace(scanner.Text())
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		k, v, ok := strings.Cut(line, "=")
		if !ok {
			continue
		}
		key := strings.TrimSpace(k)
		val := strings.TrimSpace(v)
		val = strings.Trim(val, `"'`)
		if key != "" && os.Getenv(key) == "" {
			_ = os.Setenv(key, val)
		}
	}
}
