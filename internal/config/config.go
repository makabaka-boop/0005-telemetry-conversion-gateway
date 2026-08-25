package config

import (
	"os"
	"strconv"
)

// Config holds runtime configuration loaded from environment variables.
type Config struct {
	Addr        string
	DatabaseURL string
	BadDir      string
	UploadsDir  string
	MaxFileSize int64
	WorkerCount int
}

func Load() Config {
	return Config{
		Addr:        getEnv("ADDR", ":8080"),
		DatabaseURL: getEnv("DATABASE_URL", "postgres://postgres:postgres@localhost:5432/telemetry?sslmode=disable"),
		BadDir:      getEnv("BAD_DIR", "/data/bad"),
		UploadsDir:  getEnv("UPLOADS_DIR", "/data/uploads"),
		MaxFileSize: getInt64("MAX_FILE_SIZE", 10<<20),
		WorkerCount: getInt("WORKER_COUNT", 2),
	}
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getInt(key string, def int) int {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.Atoi(v)
	if err != nil {
		return def
	}
	return n
}

func getInt64(key string, def int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return def
	}
	n, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return def
	}
	return n
}
