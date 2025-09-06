package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Database DatabaseConfig
	Kafka    KafkaConfig
	HTTP     HTTPConfig
	Cache    CacheConfig
	Migrate  MigrateConfig
}

type DatabaseConfig struct {
	DSN             string
	MaxOpenConns    int
	MaxIdleConns    int
	ConnMaxLifetime time.Duration
	ConnMaxIdleTime time.Duration
}

type KafkaConfig struct {
	Brokers []string
	Topic   string
	GroupID string
}

type HTTPConfig struct {
	Port         string
	ReadTimeout  time.Duration
	WriteTimeout time.Duration
	IdleTimeout  time.Duration
}

type CacheConfig struct {
	MaxItems int
	TTL      time.Duration
}

type MigrateConfig struct {
	Run  bool
	Path string
}

func Load() (*Config, error) {
	dsn := getEnv("POSTGRES_DSN", "")
	if dsn == "" {
		return nil, fmt.Errorf("POSTGRES_DSN is required")
	}

	maxOpen := getInt("DB_MAX_OPEN_CONNS", 10)
	maxIdle := getInt("DB_MAX_IDLE_CONNS", 5)
	lifeMin := getInt("DB_CONN_MAX_LIFETIME_MIN", 30)
	idleMin := getInt("DB_CONN_MAX_IDLE_TIME_MIN", 5)

	// Kafka
	brokers := splitAndTrim(getEnv("KAFKA_BROKERS", ""))
	topic := getEnv("KAFKA_TOPIC", "")
	group := getEnv("KAFKA_GROUP_ID", "")

	// HTTP
	port := getEnv("HTTP_PORT", "8081")
	rt := time.Duration(getInt("HTTP_READ_TIMEOUT_S", 5)) * time.Second
	wt := time.Duration(getInt("HTTP_WRITE_TIMEOUT_S", 10)) * time.Second
	it := time.Duration(getInt("HTTP_IDLE_TIMEOUT_S", 60)) * time.Second

	// Cache
	cacheMax := getInt("CACHE_MAX_ITEMS", 1000)
	cacheTTL := time.Duration(getInt("CACHE_TTL_MIN", 60)) * time.Minute

	// Migrations
	migRun := getBool("MIGRATIONS_RUN", false)
	migPath := getEnv("MIGRATIONS_PATH", "./migrations")

	cfg := &Config{
		Database: DatabaseConfig{
			DSN:             dsn,
			MaxOpenConns:    maxOpen,
			MaxIdleConns:    maxIdle,
			ConnMaxLifetime: time.Duration(lifeMin) * time.Minute,
			ConnMaxIdleTime: time.Duration(idleMin) * time.Minute,
		},
		Kafka: KafkaConfig{
			Brokers: brokers,
			Topic:   topic,
			GroupID: group,
		},
		HTTP: HTTPConfig{
			Port:         port,
			ReadTimeout:  rt,
			WriteTimeout: wt,
			IdleTimeout:  it,
		},
		Cache: CacheConfig{
			MaxItems: cacheMax,
			TTL:      cacheTTL,
		},
		Migrate: MigrateConfig{
			Run:  migRun,
			Path: migPath,
		},
	}

	return cfg, nil
}

func getEnv(key, def string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return def
}

func getInt(key string, def int) int {
	if v := os.Getenv(key); v != "" {
		if n, err := strconv.Atoi(v); err == nil {
			return n
		}
	}
	return def
}

func getBool(key string, def bool) bool {
	if v := os.Getenv(key); v != "" {
		switch strings.ToLower(strings.TrimSpace(v)) {
		case "1", "true", "yes", "y", "on":
			return true
		case "0", "false", "no", "n", "off":
			return false
		}
	}
	return def
}

func splitAndTrim(v string) []string {
	if v == "" {
		return nil
	}
	parts := []string{}
	for _, s := range strings.Split(v, ",") {
		s = strings.TrimSpace(s)
		if s != "" {
			parts = append(parts, s)
		}
	}
	return parts
}
