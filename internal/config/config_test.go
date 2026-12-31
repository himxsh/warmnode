package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

const good = `
clusterID: mine
listen: 127.0.0.1:9443
tls:
  cert: /tls/cert
  key: /tls/key
  clientCA: /tls/ca
virtax:
  address: 127.0.0.1:9000
  keyFile: /run/virtax.key
kubeconfig: /kube/config
join:
  server: https://10.0.0.1:6443
  tokenFile: /run/token
groups:
  - id: small
    min: 0
    max: 3
    cpus: 2
    memory: 2Gi
    network: lan
    point: base
    coldDisk: oci://debian
    coldCommand: [/sbin/init]
    labels:
      role: worker
  - id: big
    max: 1
    cpus: 8
    memory: 16Gi
    network: lan
    coldDisk: oci://debian
`

func write(t *testing.T, body string) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "config.yaml")
	if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestLoad(t *testing.T) {
	cfg, err := Load(write(t, good))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Namespace != "warmnode" || cfg.ConfigMap != "warmnode-slots" {
		t.Errorf("defaults: %q %q", cfg.Namespace, cfg.ConfigMap)
	}
	if cfg.Join.Timeout.Duration() != 90*time.Second {
		t.Errorf("timeout = %s", cfg.Join.Timeout.Duration())
	}
	if got := cfg.Groups[0].MemoryBytes(); got != 2<<30 {
		t.Errorf("memory = %d", got)
	}
	if cfg.Groups[0].Point != "base" || cfg.Groups[1].Point != "" {
		t.Errorf("point: %+v", cfg.Groups)
	}

	cfg, err = Load(write(t, strings.Replace(good, "  tokenFile: /run/token", "  tokenFile: /run/token\n  timeout: 5s", 1)))
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Join.Timeout.Duration() != 5*time.Second {
		t.Errorf("timeout = %s", cfg.Join.Timeout.Duration())
	}
}

func TestLoadRefuses(t *testing.T) {
	cases := []struct{ name, old, new, want string }{
		{"unknown key", "clusterID: mine", "clusterID: mine\nbogus: 1", "bogus"},
		{"bad clusterID", "clusterID: mine", "clusterID: Mine_1", "clusterID"},
		{"bad listen", "listen: 127.0.0.1:9443", "listen: nope", "listen"},
		{"missing cert", "cert: /tls/cert", "cert: \"\"", "tls.cert"},
		{"missing key file", "keyFile: /run/virtax.key", "keyFile: \"\"", "virtax.keyFile"},
		{"bad timeout", "tokenFile: /run/token", "tokenFile: /run/token\n  timeout: soon", "timeout"},
		{"no groups", "groups:", "grops:", "grops"},
		{"bad group id", "id: small", "id: Small", "groups[0].id"},
		{"duplicate id", "id: big", "id: small", "used twice"},
		{"negative min", "id: small\n    min: 0", "id: small\n    min: -1", "groups[0].min"},
		{"max below min", "min: 0", "min: 4", "groups[0].max"},
		{"no cpus", "cpus: 2", "cpus: 0", "groups[0].cpus"},
		{"bad memory", "memory: 2Gi", "memory: 2GB", "groups[0].memory"},
		{"zero memory", "memory: 2Gi", "memory: 0", "groups[0].memory"},
		{"no network", "network: lan\n    point", "network: \"\"\n    point", "groups[0].network"},
		{"no coldDisk", "coldDisk: oci://debian\n    coldCommand", "coldDisk: \"\"\n    coldCommand", "groups[0].coldDisk"},
		{"bad label key", "role: worker", "role_: worker", "groups[0].labels"},
		{"bad label value", "role: worker", "role: \"bad value\"", "groups[0].labels"},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			body := strings.Replace(good, c.old, c.new, 1)
			if body == good {
				t.Fatalf("case did not change the config")
			}
			_, err := Load(write(t, body))
			if err == nil {
				t.Fatal("accepted")
			}
			if !strings.Contains(err.Error(), c.want) {
				t.Errorf("error %q does not name %q", err, c.want)
			}
		})
	}
}

func TestReadSecret(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "secret")
	if err := os.WriteFile(path, []byte(" s3cr3t\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	got, err := ReadSecret(path)
	if err != nil || got != "s3cr3t" {
		t.Fatalf("ReadSecret = %q, %v", got, err)
	}
	empty := filepath.Join(dir, "empty")
	if err := os.WriteFile(empty, []byte(" \n"), 0o600); err != nil {
		t.Fatal(err)
	}
	_, err = ReadSecret(empty)
	if err == nil || !strings.Contains(err.Error(), "empty") {
		t.Fatalf("empty secret: %v", err)
	}
	if _, err := ReadSecret(filepath.Join(dir, "missing")); err == nil {
		t.Fatal("missing file accepted")
	}
}
