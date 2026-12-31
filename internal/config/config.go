// Package config loads and checks the warmnode YAML configuration.
//
// Loading refuses unknown keys, so a typo never silently falls back to a
// default. Secrets only live in files; their paths are in this config.
package config

import (
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"strings"
	"time"

	"k8s.io/apimachinery/pkg/api/resource"
	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/yaml"
)

const (
	defaultNamespace   = "warmnode"
	defaultConfigMap   = "warmnode-slots"
	defaultJoinTimeout = 90 * time.Second
)

// Config is everything the warmnode program needs.
type Config struct {
	ClusterID  string  `json:"clusterID"`
	Listen     string  `json:"listen"`
	TLS        TLS     `json:"tls"`
	Virtax     Virtax  `json:"virtax"`
	Kubeconfig string  `json:"kubeconfig"`
	Namespace  string  `json:"namespace"`
	ConfigMap  string  `json:"configMap"`
	Join       Join    `json:"join"`
	Groups     []Group `json:"groups"`
}

// TLS names the server key pair and the CA that signs client certificates.
type TLS struct {
	Cert     string `json:"cert"`
	Key      string `json:"key"`
	ClientCA string `json:"clientCA"`
}

// Virtax is where the virtax control API is and how to authenticate to it.
type Virtax struct {
	Address string `json:"address"`
	KeyFile string `json:"keyFile"`
}

// Join tells a new node how to join the cluster.
type Join struct {
	Server    string   `json:"server"`
	TokenFile string   `json:"tokenFile"`
	Timeout   Duration `json:"timeout"`
}

// Group is one node group.
type Group struct {
	ID          string            `json:"id"`
	Min         int               `json:"min"`
	Max         int               `json:"max"`
	CPUs        int32             `json:"cpus"`
	Memory      string            `json:"memory"`
	Network     string            `json:"network"`
	Point       string            `json:"point"`
	ColdDisk    string            `json:"coldDisk"`
	ColdCommand []string          `json:"coldCommand"`
	Labels      map[string]string `json:"labels"`
}

// MemoryBytes returns the memory quantity in bytes. Validate must have passed.
func (g Group) MemoryBytes() int64 {
	q := resource.MustParse(g.Memory)
	return q.Value()
}

// Duration is a time.Duration written as a Go duration string such as "90s".
type Duration time.Duration

// Duration returns the value as a time.Duration.
func (d Duration) Duration() time.Duration { return time.Duration(d) }

// UnmarshalJSON reads a duration string.
func (d *Duration) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return fmt.Errorf("join.timeout: want a duration string such as \"90s\"")
	}
	v, err := time.ParseDuration(s)
	if err != nil {
		return fmt.Errorf("join.timeout: %q is not a Go duration", s)
	}
	*d = Duration(v)
	return nil
}

// Load reads the YAML file, refuses unknown keys and validates the result.
func Load(path string) (*Config, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	cfg := &Config{}
	if err := yaml.UnmarshalStrict(raw, cfg); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	if err := cfg.Validate(); err != nil {
		return nil, fmt.Errorf("config: %s: %w", path, err)
	}
	return cfg, nil
}

// ReadSecret reads a file holding a secret and trims surrounding space. An
// empty file is an error. The content is never part of an error.
func ReadSecret(path string) (string, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return "", fmt.Errorf("read %s: %w", path, err)
	}
	s := strings.TrimSpace(string(raw))
	if s == "" {
		return "", fmt.Errorf("%s is empty", path)
	}
	return s, nil
}

// Validate fills in the defaults and checks every field, naming the bad one.
func (c *Config) Validate() error {
	if c.Namespace == "" {
		c.Namespace = defaultNamespace
	}
	if c.ConfigMap == "" {
		c.ConfigMap = defaultConfigMap
	}
	if c.Join.Timeout == 0 {
		c.Join.Timeout = Duration(defaultJoinTimeout)
	}
	if errs := validation.IsDNS1123Label(c.ClusterID); len(errs) > 0 {
		return fmt.Errorf("clusterID %q is not a DNS label: %s", c.ClusterID, strings.Join(errs, "; "))
	}
	if err := validListen(c.Listen); err != nil {
		return err
	}
	for name, path := range map[string]string{
		"tls.cert":       c.TLS.Cert,
		"tls.key":        c.TLS.Key,
		"tls.clientCA":   c.TLS.ClientCA,
		"virtax.address": c.Virtax.Address,
		"virtax.keyFile": c.Virtax.KeyFile,
		"kubeconfig":     c.Kubeconfig,
		"join.server":    c.Join.Server,
		"join.tokenFile": c.Join.TokenFile,
	} {
		if strings.TrimSpace(path) == "" {
			return fmt.Errorf("%s is required", name)
		}
	}
	if c.Join.Timeout < 0 {
		return fmt.Errorf("join.timeout must not be negative, got %s", time.Duration(c.Join.Timeout))
	}
	if len(c.Groups) == 0 {
		return fmt.Errorf("groups: at least one group is required")
	}
	seen := make(map[string]bool, len(c.Groups))
	for i, g := range c.Groups {
		where := fmt.Sprintf("groups[%d]", i)
		if errs := validation.IsDNS1123Label(g.ID); len(errs) > 0 {
			return fmt.Errorf("%s.id %q is not a DNS label: %s", where, g.ID, strings.Join(errs, "; "))
		}
		if seen[g.ID] {
			return fmt.Errorf("%s.id %q is used twice", where, g.ID)
		}
		seen[g.ID] = true
		if g.Min < 0 {
			return fmt.Errorf("%s.min must not be negative, got %d", where, g.Min)
		}
		if g.Max < g.Min {
			return fmt.Errorf("%s.max %d is below min %d", where, g.Max, g.Min)
		}
		if g.CPUs <= 0 {
			return fmt.Errorf("%s.cpus must be positive, got %d", where, g.CPUs)
		}
		q, err := resource.ParseQuantity(g.Memory)
		if err != nil {
			return fmt.Errorf("%s.memory %q is not a Kubernetes quantity: %v", where, g.Memory, err)
		}
		if q.Sign() <= 0 {
			return fmt.Errorf("%s.memory must be positive, got %q", where, g.Memory)
		}
		if g.Network == "" {
			return fmt.Errorf("%s.network is required", where)
		}
		if g.ColdDisk == "" {
			return fmt.Errorf("%s.coldDisk is required", where)
		}
		for k, v := range g.Labels {
			if errs := validation.IsQualifiedName(k); len(errs) > 0 {
				return fmt.Errorf("%s.labels: %q is not a label key: %s", where, k, strings.Join(errs, "; "))
			}
			if errs := validation.IsValidLabelValue(v); len(errs) > 0 {
				return fmt.Errorf("%s.labels[%q] %q is not a label value: %s", where, k, v, strings.Join(errs, "; "))
			}
		}
	}
	return nil
}

func validListen(addr string) error {
	host, port, err := net.SplitHostPort(addr)
	if err != nil {
		return fmt.Errorf("listen %q is not host:port: %v", addr, err)
	}
	if host != "" && net.ParseIP(host) == nil {
		if errs := validation.IsDNS1123Subdomain(host); len(errs) > 0 {
			return fmt.Errorf("listen %q has a bad host: %s", addr, strings.Join(errs, "; "))
		}
	}
	n, err := strconv.Atoi(port)
	if err != nil {
		return fmt.Errorf("listen %q has a non-numeric port", addr)
	}
	if errs := validation.IsValidPortNum(n); len(errs) > 0 {
		return fmt.Errorf("listen %q has a bad port: %s", addr, strings.Join(errs, "; "))
	}
	return nil
}
