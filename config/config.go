package config

import (
	"fmt"
	"os"

	"go.yaml.in/yaml/v4"
)

// Config общий для обоих сервисов: каждый читает свой yaml и использует нужные секции.
type Config struct {
	Database DatabaseConfig   `yaml:"database"`
	Kafka    KafkaConfig      `yaml:"kafka"`
	Redis    RedisConfig      `yaml:"redis"`
	GRPC     GRPCConfig       `yaml:"grpc"`
	Order    OrderSettings    `yaml:"order"`
	Matching MatchingSettings `yaml:"matching"`
}

type DatabaseConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Username string `yaml:"username"`
	Password string `yaml:"password"`
	DBName   string `yaml:"name"`
	SSLMode  string `yaml:"ssl_mode"`
}

type KafkaConfig struct {
	Host             string `yaml:"host"`
	Port             int    `yaml:"port"`
	TradesTopic      string `yaml:"trades_topic"`
	OrderEventsTopic string `yaml:"order_events_topic"`
	ConsumerGroup    string `yaml:"consumer_group"`
}

type RedisConfig struct {
	Host     string `yaml:"host"`
	Port     int    `yaml:"port"`
	Password string `yaml:"password"`
	DB       int    `yaml:"db"`
}

type GRPCConfig struct {
	Port         int    `yaml:"port"`
	HTTPPort     int    `yaml:"http_port"`
	MatchingAddr string `yaml:"matching_addr"`
	SwaggerPath  string `yaml:"swagger_path"`
}

type OrderSettings struct {
	IdempotencyTTLSeconds int    `yaml:"idempotency_ttl_seconds"`
	MaxQuantity           string `yaml:"max_quantity"`
}

type MatchingSettings struct {
	Symbols              []string `yaml:"symbols"`
	OutboxPollIntervalMs int      `yaml:"outbox_poll_interval_ms"`
	OutboxBatchSize      int      `yaml:"outbox_batch_size"`
	// OrderTTLSeconds: через сколько секунд неисполненный остаток заявки
	// снимается с книги (статус expired, резерв возвращается через order-events).
	// 0 = авто-экспирация выключена.
	OrderTTLSeconds int `yaml:"order_ttl_seconds"`
}

func LoadConfig(filename string) (*Config, error) {
	data, err := os.ReadFile(filename)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file: %w", err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to unmarshal YAML: %w", err)
	}

	return &cfg, nil
}

// PostgresDSN собирает строку подключения к Postgres.
func (d DatabaseConfig) PostgresDSN() string {
	return fmt.Sprintf("postgres://%s:%s@%s:%d/%s?sslmode=%s",
		d.Username, d.Password, d.Host, d.Port, d.DBName, d.SSLMode)
}

// Brokers возвращает список брокеров Kafka для kafka-go.
func (k KafkaConfig) Brokers() []string {
	return []string{fmt.Sprintf("%s:%d", k.Host, k.Port)}
}

// Addr возвращает адрес Redis в формате host:port.
func (r RedisConfig) Addr() string {
	return fmt.Sprintf("%s:%d", r.Host, r.Port)
}
