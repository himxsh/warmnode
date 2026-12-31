package main

import (
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"io"
	"log/slog"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes/fake"

	"github.com/himxsh/warmnode/internal/config"
	pb "github.com/himxsh/warmnode/internal/pb/externalgrpc"
	"github.com/himxsh/warmnode/internal/slots"
	"github.com/himxsh/warmnode/internal/virtax"
	"github.com/himxsh/warmnode/internal/virtax/virtaxfake"
)

const testCluster = "mine"

func hasSlots(t *testing.T, kube *fake.Clientset, name string) bool {
	t.Helper()
	_, err := kube.CoreV1().ConfigMaps("warmnode").Get(context.Background(), name, metav1.GetOptions{})
	return err == nil
}

func TestStartupCheck(t *testing.T) {
	ctx := context.Background()

	// A clean cluster gets its store.
	kube, vx := fake.NewClientset(), virtaxfake.New()
	if err := startupCheck(ctx, vx, kube, testCluster, "warmnode", "warmnode-slots"); err != nil {
		t.Fatal(err)
	}
	if !hasSlots(t, kube, "warmnode-slots") {
		t.Fatal("configmap was not created")
	}

	// Live objects without a store must stop the start.
	for _, wantDisk := range []bool{false, true} {
		kube, vx = fake.NewClientset(), virtaxfake.New()
		labels := map[string]string{clusterLabel: testCluster, "warmnode.dev/slot": "abc"}
		if wantDisk {
			vx.AddDisk("boot", labels)
		} else if _, err := vx.CreateMachine(ctx, virtax.MachineSpec{Name: "m", Labels: labels, Disk: vx.AddDisk("d", nil).ID}); err != nil {
			t.Fatal(err)
		}
		err := startupCheck(ctx, vx, kube, testCluster, "warmnode", "warmnode-slots")
		want := "0 machines and 1 disks"
		if !wantDisk {
			want = "1 machines and 0 disks"
		}
		if err == nil || !strings.Contains(err.Error(), "refusing to start") || !strings.Contains(err.Error(), want) {
			t.Fatalf("disk=%v: err = %v", wantDisk, err)
		}
		if hasSlots(t, kube, "warmnode-slots") {
			t.Fatal("configmap was created next to live objects")
		}
	}

	// An unreachable virtax creates nothing.
	kube, vx = fake.NewClientset(), virtaxfake.New()
	vx.Before = func(string) error { return virtax.ErrUnavailable }
	if err := startupCheck(ctx, vx, kube, testCluster, "warmnode", "warmnode-slots"); err == nil {
		t.Fatal("unreachable virtax accepted")
	}
	if hasSlots(t, kube, "warmnode-slots") {
		t.Fatal("configmap was created while virtax could not be asked")
	}
}

// certs writes a CA, a server and a client certificate for 127.0.0.1.
func certs(t *testing.T) (dir string, ca *x509.Certificate, server tls.Certificate, client tls.Certificate, pool *x509.CertPool) {
	t.Helper()
	dir = t.TempDir()
	pool = x509.NewCertPool()

	caKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	caTmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "warmnode-test-ca"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		IsCA:                  true,
		KeyUsage:              x509.KeyUsageCertSign,
		BasicConstraintsValid: true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, &caKey.PublicKey, caKey)
	if err != nil {
		t.Fatal(err)
	}
	ca, err = x509.ParseCertificate(caDER)
	if err != nil {
		t.Fatal(err)
	}
	pool.AddCert(ca)
	writePEM(t, filepath.Join(dir, "ca.pem"), "CERTIFICATE", caDER)

	issue := func(name string, serial int64, usage []x509.ExtKeyUsage) tls.Certificate {
		key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		tmpl := &x509.Certificate{
			SerialNumber: big.NewInt(serial),
			Subject:      pkix.Name{CommonName: name},
			NotBefore:    time.Now().Add(-time.Hour),
			NotAfter:     time.Now().Add(time.Hour),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  usage,
		}
		if name == "server" {
			tmpl.IPAddresses = []net.IP{net.IPv4(127, 0, 0, 1)}
		}
		der, err := x509.CreateCertificate(rand.Reader, tmpl, ca, &key.PublicKey, caKey)
		if err != nil {
			t.Fatal(err)
		}
		certPath := filepath.Join(dir, name+".pem")
		writePEM(t, certPath, "CERTIFICATE", der)
		keyDER, err := x509.MarshalECPrivateKey(key)
		if err != nil {
			t.Fatal(err)
		}
		keyPath := filepath.Join(dir, name+".key")
		writePEM(t, keyPath, "EC PRIVATE KEY", keyDER)
		got, err := tls.LoadX509KeyPair(certPath, keyPath)
		if err != nil {
			t.Fatal(err)
		}
		return got
	}
	return dir, ca, issue("server", 2, []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth}), issue("client", 3, []x509.ExtKeyUsage{x509.ExtKeyUsageClientAuth}), pool
}

func testLogger() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

func writePEM(t *testing.T, path, kind string, der []byte) {
	t.Helper()
	if err := os.WriteFile(path, pem.EncodeToMemory(&pem.Block{Type: kind, Bytes: der}), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestServeMutualTLS(t *testing.T) {
	dir, _, _, clientCert, pool := certs(t)
	cfg := &config.Config{
		ClusterID: testCluster,
		TLS:       config.TLS{Cert: filepath.Join(dir, "server.pem"), Key: filepath.Join(dir, "server.key"), ClientCA: filepath.Join(dir, "ca.pem")},
		Join:      config.Join{Server: "https://127.0.0.1:6443", TokenFile: filepath.Join(dir, "token")},
		Groups: []config.Group{{
			ID: "small", Max: 2, CPUs: 2, Memory: "2Gi", Network: "lan", ColdDisk: "oci://debian",
		}},
	}
	if err := os.WriteFile(cfg.Join.TokenFile, []byte("token\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// Reconcile passes against an empty store must not end the world.
	kube := fake.NewClientset(&corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: "warmnode"}})
	store := slots.NewStore(kube, "warmnode", "warmnode-slots")
	if err := store.Init(context.Background()); err != nil {
		t.Fatal(err)
	}

	lis, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- serve(ctx, lis, cfg, virtaxfake.New(), kube, store, testLogger()) }()

	dial := func(withCert bool) (*grpc.ClientConn, error) {
		tc := &tls.Config{RootCAs: pool, MinVersion: tls.VersionTLS13}
		if withCert {
			tc.Certificates = []tls.Certificate{clientCert}
		}
		return grpc.NewClient(lis.Addr().String(), grpc.WithTransportCredentials(credentials.NewTLS(tc)),
			grpc.WithContextDialer(func(ctx context.Context, addr string) (net.Conn, error) {
				var d net.Dialer
				return d.DialContext(ctx, "tcp", lis.Addr().String())
			}))
	}

	withCert, err := dial(true)
	if err != nil {
		t.Fatal(err)
	}
	defer withCert.Close()
	cctx, ccancel := context.WithTimeout(ctx, 5*time.Second)
	defer ccancel()
	ans, err := pb.NewCloudProviderClient(withCert).NodeGroups(cctx, &pb.NodeGroupsRequest{})
	if err != nil {
		t.Fatalf("with client certificate: %v", err)
	}
	if len(ans.GetNodeGroups()) != 1 || ans.GetNodeGroups()[0].GetId() != "small" {
		t.Fatalf("groups = %v", ans.GetNodeGroups())
	}

	withoutCert, err := dial(false)
	if err != nil {
		t.Fatal(err)
	}
	defer withoutCert.Close()
	cctx2, ccancel2 := context.WithTimeout(ctx, 5*time.Second)
	defer ccancel2()
	if _, err := pb.NewCloudProviderClient(withoutCert).NodeGroups(cctx2, &pb.NodeGroupsRequest{}); err == nil {
		t.Fatal("a client without a certificate was served")
	}

	cancel()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, grpc.ErrServerStopped) {
			t.Fatalf("serve: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("serve did not stop")
	}
}
