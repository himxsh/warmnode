// Command warmnode serves the externalgrpc provider and shows the slots.
package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"net"
	"os"
	"os/signal"
	"sync"
	"syscall"
	"text/tabwriter"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/himxsh/warmnode/internal/config"
	pb "github.com/himxsh/warmnode/internal/pb/externalgrpc"
	"github.com/himxsh/warmnode/internal/provider"
	"github.com/himxsh/warmnode/internal/reconcile"
	"github.com/himxsh/warmnode/internal/slots"
	"github.com/himxsh/warmnode/internal/virtax"
)

// clusterLabel is the label on every virtax object warmnode owns.
const clusterLabel = "warmnode.dev/cluster"

func main() {
	slog.SetDefault(slog.New(slog.NewTextHandler(os.Stderr, nil)))
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, "warmnode:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	if len(args) == 0 {
		return errors.New("usage: warmnode serve|status -config FILE")
	}
	switch args[0] {
	case "serve":
		return serveCmd(args[1:])
	case "status":
		return statusCmd(args[1:])
	}
	return fmt.Errorf("unknown subcommand %q, want serve or status", args[0])
}

// configFlag parses the flags of one subcommand and returns the config path.
func configFlag(name string, args []string) (string, error) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	path := fs.String("config", "", "path to the configuration file")
	if err := fs.Parse(args); err != nil {
		return "", err
	}
	if fs.NArg() > 0 {
		return "", fmt.Errorf("%s: unexpected argument %q", name, fs.Arg(0))
	}
	if *path == "" {
		return "", fmt.Errorf("%s: -config is required", name)
	}
	return *path, nil
}

func serveCmd(args []string) error {
	path, err := configFlag("warmnode serve", args)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	log := slog.Default()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	kube, err := kubeClient(cfg.Kubeconfig)
	if err != nil {
		return err
	}
	if _, err := kube.CoreV1().Namespaces().Get(ctx, cfg.Namespace, metav1.GetOptions{}); err != nil {
		return fmt.Errorf("namespace %q must exist already: %w", cfg.Namespace, err)
	}
	key, err := config.ReadSecret(cfg.Virtax.KeyFile)
	if err != nil {
		return err
	}
	vx, err := virtax.Dial(cfg.Virtax.Address, key)
	if err != nil {
		return fmt.Errorf("virtax: %w", err)
	}
	defer vx.Close()
	store := slots.NewStore(kube, cfg.Namespace, cfg.ConfigMap)

	for {
		err := startupCheck(ctx, vx, kube, cfg.ClusterID, cfg.Namespace, cfg.ConfigMap)
		if err == nil {
			break
		}
		if ctx.Err() != nil {
			return nil
		}
		log.Error("startup check failed, retrying", "err", err)
		timer := time.NewTimer(2 * time.Second)
		select {
		case <-ctx.Done():
			timer.Stop()
			return nil
		case <-timer.C:
		}
	}

	lis, err := net.Listen("tcp", cfg.Listen)
	if err != nil {
		return err
	}
	log.Info("serving", "address", lis.Addr().String(), "namespace", cfg.Namespace, "configmap", cfg.ConfigMap)
	return serve(ctx, lis, cfg, vx, kube, store, log)
}

// startupCheck creates the slot ConfigMap only when that is safe. A missing
// store next to live virtax objects would make the reconciler take those
// objects for orphans and delete running nodes, so it refuses instead.
func startupCheck(ctx context.Context, vx virtax.API, kube kubernetes.Interface, clusterID, namespace, name string) error {
	_, err := kube.CoreV1().ConfigMaps(namespace).Get(ctx, name, metav1.GetOptions{})
	switch {
	case err == nil:
		return nil
	case !apierrors.IsNotFound(err):
		return fmt.Errorf("slots configmap %s/%s: %w", namespace, name, err)
	}
	want := map[string]string{clusterLabel: clusterID}
	machines, err := vx.ListMachines(ctx, want)
	if err != nil {
		return fmt.Errorf("ask virtax for machines: %w", err)
	}
	disks, err := vx.ListDisks(ctx, want)
	if err != nil {
		return fmt.Errorf("ask virtax for disks: %w", err)
	}
	if n := len(machines) + len(disks); n > 0 {
		return fmt.Errorf("refusing to start: slots ConfigMap %s/%s is missing but virtax still has %d machines and %d disks with label %s=%s",
			namespace, name, len(machines), len(disks), clusterLabel, clusterID)
	}
	return slots.NewStore(kube, namespace, name).Init(ctx)
}

// serve runs the reconciler and the mutual TLS gRPC server until ctx is done.
// The server stops gracefully within five seconds; the reconciler is waited for.
func serve(ctx context.Context, lis net.Listener, cfg *config.Config, vx virtax.API, kube kubernetes.Interface, store *slots.Store, log *slog.Logger) error {
	tc, err := tlsConfig(cfg.TLS)
	if err != nil {
		return err
	}
	token, err := config.ReadSecret(cfg.Join.TokenFile)
	if err != nil {
		return err
	}

	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	kick := make(chan struct{}, 1)
	kickNow := func() {
		select {
		case kick <- struct{}{}:
		default:
		}
	}
	rec := reconcile.New(reconcile.Config{
		ClusterID:   cfg.ClusterID,
		Groups:      groupMap(cfg.Groups),
		ServerURL:   cfg.Join.Server,
		Token:       token,
		JoinTimeout: cfg.Join.Timeout.Duration(),
	}, vx, kube, store)

	srv := grpc.NewServer(grpc.Creds(credentials.NewTLS(tc)))
	pb.RegisterCloudProviderServer(srv, provider.New(providerGroups(cfg.Groups), store, kube, kickNow))

	var wg sync.WaitGroup
	wg.Add(1)
	go func() {
		defer wg.Done()
		rec.Run(ctx, kick)
	}()

	errc := make(chan error, 1)
	go func() { errc <- srv.Serve(lis) }()

	var serveErr error
	select {
	case <-ctx.Done():
	case serveErr = <-errc:
		cancel()
	}

	stopped := make(chan struct{})
	go func() {
		srv.GracefulStop()
		close(stopped)
	}()
	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		log.Warn("gRPC clients did not finish, stopping at once")
		srv.Stop()
	}
	// RunOnce may have started work; Run stops at its next check.
	cancel()
	wg.Wait()
	return serveErr
}

// tlsConfig builds mutual TLS: a client certificate is required and must be
// signed by the configured CA, and TLS 1.3 is the minimum.
func tlsConfig(files config.TLS) (*tls.Config, error) {
	cert, err := tls.LoadX509KeyPair(files.Cert, files.Key)
	if err != nil {
		return nil, fmt.Errorf("tls: load key pair: %w", err)
	}
	pem, err := os.ReadFile(files.ClientCA)
	if err != nil {
		return nil, fmt.Errorf("tls: read client CA: %w", err)
	}
	pool := x509.NewCertPool()
	if !pool.AppendCertsFromPEM(pem) {
		return nil, fmt.Errorf("tls: client CA %s holds no certificate", files.ClientCA)
	}
	return &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientCAs:    pool,
		ClientAuth:   tls.RequireAndVerifyClientCert,
		MinVersion:   tls.VersionTLS13,
	}, nil
}

func statusCmd(args []string) error {
	path, err := configFlag("warmnode status", args)
	if err != nil {
		return err
	}
	cfg, err := config.Load(path)
	if err != nil {
		return err
	}
	kube, err := kubeClient(cfg.Kubeconfig)
	if err != nil {
		return err
	}
	list, err := slots.NewStore(kube, cfg.Namespace, cfg.ConfigMap).List(context.Background())
	if err != nil {
		return err
	}
	printSlots(os.Stdout, list, time.Now())
	return nil
}

func printSlots(w io.Writer, list []slots.Slot, now time.Time) {
	tw := tabwriter.NewWriter(w, 0, 0, 2, ' ', 0)
	fmt.Fprintln(tw, "ID\tGROUP\tNODE\tSTATE\tATTEMPT\tFORK\tAGE\tERROR")
	for _, sl := range list {
		state := "creating"
		switch {
		case sl.Deleting:
			state = "deleting"
		case sl.Error != nil:
			state = "failed"
		case sl.Joined:
			state = "running"
		}
		start := "fork"
		if sl.Cold {
			start = "cold"
		}
		msg := "-"
		if sl.Error != nil {
			if msg = sl.Error.Message; msg == "" {
				msg = "-"
			}
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%s\t%d\t%s\t%s\t%s\n",
			sl.ID, sl.Group, sl.NodeName(), state, sl.Attempt, start, now.Sub(sl.Created).Round(time.Second), msg)
	}
	tw.Flush()
}

func kubeClient(path string) (kubernetes.Interface, error) {
	rc, err := clientcmd.BuildConfigFromFlags("", path)
	if err != nil {
		return nil, fmt.Errorf("kubeconfig: %w", err)
	}
	// The default of 5 requests a second would hold up a scale-up of a few nodes.
	rc.QPS, rc.Burst = 50, 100
	client, err := kubernetes.NewForConfig(rc)
	if err != nil {
		return nil, fmt.Errorf("kubernetes: %w", err)
	}
	return client, nil
}

func providerGroups(groups []config.Group) []provider.Group {
	out := make([]provider.Group, 0, len(groups))
	for _, g := range groups {
		out = append(out, provider.Group{
			ID:     g.ID,
			Min:    g.Min,
			Max:    g.Max,
			CPUs:   g.CPUs,
			Memory: g.MemoryBytes(),
			Labels: g.Labels,
		})
	}
	return out
}

func groupMap(groups []config.Group) map[string]reconcile.Group {
	out := make(map[string]reconcile.Group, len(groups))
	for _, g := range groups {
		out[g.ID] = reconcile.Group{
			Point:       g.Point,
			ColdDisk:    g.ColdDisk,
			Network:     g.Network,
			CPUs:        g.CPUs,
			Memory:      g.MemoryBytes(),
			ColdCommand: g.ColdCommand,
			Labels:      g.Labels,
		}
	}
	return out
}
