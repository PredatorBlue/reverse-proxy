package config

import (
	"fmt"
	"net/url"
	"os"
	"time"

	"gopkg.in/yaml.v3"
)

type Config struct {
	Server      ServerConfig  `yaml:"server"`
	RetryBudget RetryConfig   `yaml:"retry_budget"`
	Pools       []PoolConfig  `yaml:"pools"`
	Routes      []RouteConfig `yaml:"routes"`
}

type ServerConfig struct {
	ListenAddr      string        `yaml:"listen_addr"`
	AdminAddr       string        `yaml:"admin_addr"`
	ReadTimeout     time.Duration `yaml:"read_timeout"`
	WriteTimeout    time.Duration `yaml:"write_timeout"`
	ShutdownTimeout time.Duration `yaml:"shutdown_timeout"`
	Reload          ReloadConfig  `yaml:"reload"`
}

type ReloadConfig struct {
	Enabled  bool          `yaml:"enabled"`
	Interval time.Duration `yaml:"interval"`
	FilePath string        `yaml:"file_path"`
}

type RetryConfig struct {
	MaxRetryRatio float64 `yaml:"max_retry_ratio"` // e.g. 0.20 (20%)
}

type PoolConfig struct {
	Name           string               `yaml:"name"`
	Strategy       string               `yaml:"strategy"` // "round-robin", "p2c", "ewma"
	CircuitBreaker CircuitBreakerConfig `yaml:"circuit_breaker"`
	HealthCheck    HealthCheckConfig    `yaml:"health_check"`
	Backends       []BackendConfig      `yaml:"backends"`
}

type CircuitBreakerConfig struct {
	Enabled                 bool          `yaml:"enabled"`
	Cooldown                time.Duration `yaml:"cooldown"`
	MinRequests             int           `yaml:"min_requests"`
	FailureRateThreshold    float64       `yaml:"failure_rate_threshold"`
	LatencyStdDevMultiplier float64       `yaml:"latency_stddev_multiplier"`
}

type HealthCheckConfig struct {
	Enabled            bool          `yaml:"enabled"`
	Interval           time.Duration `yaml:"interval"`
	Timeout            time.Duration `yaml:"timeout"`
	Path               string        `yaml:"path"`
	HealthyThreshold   int           `yaml:"healthy_threshold"`
	UnhealthyThreshold int           `yaml:"unhealthy_threshold"`
}

type BackendConfig struct {
	URL    string `yaml:"url"`
	Weight int    `yaml:"weight"`
}

type RouteConfig struct {
	Host        string `yaml:"host"`
	PathPrefix  string `yaml:"path_prefix"`
	Pool        string `yaml:"pool"`
	StripPrefix string `yaml:"strip_prefix"`
}

// LoadConfig loads and parses a YAML configuration file.
func LoadConfig(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("failed to read config file %s: %w", path, err)
	}

	var cfg Config
	if err := yaml.Unmarshal(data, &cfg); err != nil {
		return nil, fmt.Errorf("failed to parse YAML config: %w", err)
	}

	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("invalid config: %w", err)
	}

	return &cfg, nil
}

// Validate checks configuration sanity and sets defaults if unspecified.
func (c *Config) Validate() error {
	if c.Server.ListenAddr == "" {
		c.Server.ListenAddr = ":8080"
	}
	if c.Server.AdminAddr == "" {
		c.Server.AdminAddr = ":8081"
	}
	if c.Server.ReadTimeout == 0 {
		c.Server.ReadTimeout = 10 * time.Second
	}
	if c.Server.WriteTimeout == 0 {
		c.Server.WriteTimeout = 10 * time.Second
	}
	if c.Server.ShutdownTimeout == 0 {
		c.Server.ShutdownTimeout = 15 * time.Second
	}
	if c.Server.Reload.Interval == 0 {
		c.Server.Reload.Interval = 2 * time.Second
	}
	if c.RetryBudget.MaxRetryRatio <= 0 || c.RetryBudget.MaxRetryRatio > 1.0 {
		c.RetryBudget.MaxRetryRatio = 0.20 // Default 20% retry budget
	}

	if len(c.Pools) == 0 {
		return fmt.Errorf("at least one backend pool must be defined")
	}

	poolNames := make(map[string]bool)
	for i := range c.Pools {
		pool := &c.Pools[i]
		if pool.Name == "" {
			return fmt.Errorf("pool index %d missing name", i)
		}
		if poolNames[pool.Name] {
			return fmt.Errorf("duplicate pool name: %s", pool.Name)
		}
		poolNames[pool.Name] = true

		if pool.Strategy == "" {
			pool.Strategy = "round-robin"
		}
		switch pool.Strategy {
		case "round-robin", "p2c", "ewma":
		default:
			return fmt.Errorf("pool %s has unsupported strategy: %s", pool.Name, pool.Strategy)
		}

		if pool.HealthCheck.Enabled {
			if pool.HealthCheck.Interval == 0 {
				pool.HealthCheck.Interval = 5 * time.Second
			}
			if pool.HealthCheck.Timeout == 0 {
				pool.HealthCheck.Timeout = 2 * time.Second
			}
			if pool.HealthCheck.HealthyThreshold <= 0 {
				pool.HealthCheck.HealthyThreshold = 2
			}
			if pool.HealthCheck.UnhealthyThreshold <= 0 {
				pool.HealthCheck.UnhealthyThreshold = 3
			}
		}

		if pool.CircuitBreaker.Enabled {
			if pool.CircuitBreaker.Cooldown == 0 {
				pool.CircuitBreaker.Cooldown = 5 * time.Second
			}
			if pool.CircuitBreaker.MinRequests <= 0 {
				pool.CircuitBreaker.MinRequests = 10
			}
			if pool.CircuitBreaker.FailureRateThreshold <= 0 {
				pool.CircuitBreaker.FailureRateThreshold = 0.50
			}
			if pool.CircuitBreaker.LatencyStdDevMultiplier <= 0 {
				pool.CircuitBreaker.LatencyStdDevMultiplier = 2.5
			}
		}

		if len(pool.Backends) == 0 {
			return fmt.Errorf("pool %s has no backends", pool.Name)
		}

		for j, b := range pool.Backends {
			if b.URL == "" {
				return fmt.Errorf("pool %s backend %d has empty URL", pool.Name, j)
			}
			parsed, err := url.Parse(b.URL)
			if err != nil || parsed.Scheme == "" || parsed.Host == "" {
				return fmt.Errorf("pool %s backend %d invalid URL %q: %v", pool.Name, j, b.URL, err)
			}
		}
	}

	if len(c.Routes) == 0 {
		return fmt.Errorf("at least one route must be defined")
	}

	for i, r := range c.Routes {
		if r.Pool == "" {
			return fmt.Errorf("route index %d missing target pool", i)
		}
		if !poolNames[r.Pool] {
			return fmt.Errorf("route index %d points to non-existent pool %q", i, r.Pool)
		}
	}

	return nil
}
