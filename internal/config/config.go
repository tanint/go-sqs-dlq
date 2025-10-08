package config

import (
	"fmt"
	"time"

	"github.com/spf13/viper"
)

type Config struct {
	App      AppConfig
	AWS      AWSConfig
	SQS      SQSConfig
	Consumer ConsumerConfig
	DLQ      DLQConfig
}

type AppConfig struct {
	Env      string
	Port     string
	LogLevel string
}

type AWSConfig struct {
	Region          string
	Endpoint        string
	AccessKeyID     string
	SecretAccessKey string
}

type SQSConfig struct {
	QueueURL          string
	DLQURL            string
	MaxMessages       int32
	WaitTimeSeconds   int32
	VisibilityTimeout int32
}

type ConsumerConfig struct {
	Workers      int
	PollInterval time.Duration
}

type DLQConfig struct {
	MonitorInterval time.Duration
	AutoReprocess   bool
}

// Load reads configuration from environment variables and config files
func Load() (*Config, error) {
	v := viper.New()

	// Set default values
	setDefaults(v)

	// Read from .env file if it exists
	v.SetConfigName(".env")
	v.SetConfigType("env")
	v.AddConfigPath(".")
	v.AddConfigPath("..")
	v.AddConfigPath("../..")

	// Read config file (optional)
	_ = v.ReadInConfig()

	// Override with environment variables
	v.AutomaticEnv()

	cfg := &Config{
		App: AppConfig{
			Env:      v.GetString("APP_ENV"),
			Port:     v.GetString("APP_PORT"),
			LogLevel: v.GetString("LOG_LEVEL"),
		},
		AWS: AWSConfig{
			Region:          v.GetString("AWS_REGION"),
			Endpoint:        v.GetString("AWS_ENDPOINT"),
			AccessKeyID:     v.GetString("AWS_ACCESS_KEY_ID"),
			SecretAccessKey: v.GetString("AWS_SECRET_ACCESS_KEY"),
		},
		SQS: SQSConfig{
			QueueURL:          v.GetString("SQS_QUEUE_URL"),
			DLQURL:            v.GetString("SQS_DLQ_URL"),
			MaxMessages:       v.GetInt32("SQS_MAX_MESSAGES"),
			WaitTimeSeconds:   v.GetInt32("SQS_WAIT_TIME_SECONDS"),
			VisibilityTimeout: v.GetInt32("SQS_VISIBILITY_TIMEOUT"),
		},
		Consumer: ConsumerConfig{
			Workers:      v.GetInt("CONSUMER_WORKERS"),
			PollInterval: v.GetDuration("CONSUMER_POLL_INTERVAL"),
		},
		DLQ: DLQConfig{
			MonitorInterval: v.GetDuration("DLQ_MONITOR_INTERVAL"),
			AutoReprocess:   v.GetBool("DLQ_MONITOR_AUTO_REPROCESS"),
		},
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid configuration: %w", err)
	}

	return cfg, nil
}

func setDefaults(v *viper.Viper) {
	// App defaults
	v.SetDefault("APP_ENV", "development")
	v.SetDefault("APP_PORT", "8080")
	v.SetDefault("LOG_LEVEL", "info")

	// AWS defaults
	v.SetDefault("AWS_REGION", "ap-southeast-1")
	v.SetDefault("AWS_ENDPOINT", "http://localhost:4566")
	v.SetDefault("AWS_ACCESS_KEY_ID", "test")
	v.SetDefault("AWS_SECRET_ACCESS_KEY", "test")

	// SQS defaults
	v.SetDefault("SQS_QUEUE_URL", "http://localhost:4566/000000000000/orders-queue")
	v.SetDefault("SQS_DLQ_URL", "http://localhost:4566/000000000000/orders-dlq")
	v.SetDefault("SQS_MAX_MESSAGES", 10)
	v.SetDefault("SQS_WAIT_TIME_SECONDS", 10)
	v.SetDefault("SQS_VISIBILITY_TIMEOUT", 30)

	// Consumer defaults
	v.SetDefault("CONSUMER_WORKERS", 3)
	v.SetDefault("CONSUMER_POLL_INTERVAL", "5s")

	// DLQ Monitor defaults
	v.SetDefault("DLQ_MONITOR_INTERVAL", "30s")
	v.SetDefault("DLQ_MONITOR_AUTO_REPROCESS", false)
}

// Validate checks if the configuration is valid
func (c *Config) Validate() error {
	if c.AWS.Region == "" {
		return fmt.Errorf("AWS_REGION is required")
	}
	if c.SQS.QueueURL == "" {
		return fmt.Errorf("SQS_QUEUE_URL is required")
	}
	if c.SQS.DLQURL == "" {
		return fmt.Errorf("SQS_DLQ_URL is required")
	}
	if c.Consumer.Workers < 1 {
		return fmt.Errorf("CONSUMER_WORKERS must be at least 1")
	}
	return nil
}

// IsProduction returns true if running in production environment
func (c *Config) IsProduction() bool {
	return c.App.Env == "production"
}

// IsDevelopment returns true if running in development environment
func (c *Config) IsDevelopment() bool {
	return c.App.Env == "development"
}
