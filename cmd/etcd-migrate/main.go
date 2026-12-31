// etcd-migrate copies the keys of an etcd into a kube-foundationdb shim, so
// that an API server (kube-apiserver, kcp) that ran on the etcd can be
// started on the shim. See docs/migration.md.
package main

import (
	"context"
	"crypto/tls"
	"flag"
	"fmt"
	"math"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"go.etcd.io/etcd/client/pkg/v3/transport"
	clientv3 "go.etcd.io/etcd/client/v3"

	"github.com/railgrid/kube-foundationdb/pkg/migrate"
)

type endpoint struct {
	endpoints, caFile, certFile, keyFile string
}

func (e *endpoint) flags(fs *flag.FlagSet, name, what string) {
	fs.StringVar(&e.endpoints, name+"-endpoints", "", "Comma-separated endpoints of "+what+", for example https://etcd-0:2379. Required.")
	fs.StringVar(&e.caFile, name+"-cacert", "", "CA certificate to verify "+what+" with.")
	fs.StringVar(&e.certFile, name+"-cert", "", "Client certificate for "+what+".")
	fs.StringVar(&e.keyFile, name+"-key", "", "Key of the client certificate for "+what+".")
}

func (e *endpoint) client(name string) (*clientv3.Client, error) {
	if e.endpoints == "" {
		return nil, fmt.Errorf("--%s-endpoints is required", name)
	}
	var tlsConfig *tls.Config
	if e.caFile != "" || e.certFile != "" || e.keyFile != "" {
		info := transport.TLSInfo{TrustedCAFile: e.caFile, CertFile: e.certFile, KeyFile: e.keyFile}
		var err error
		if tlsConfig, err = info.ClientConfig(); err != nil {
			return nil, fmt.Errorf("TLS settings of the %s: %w", name, err)
		}
	}
	return clientv3.New(clientv3.Config{
		Endpoints:   strings.Split(e.endpoints, ","),
		TLS:         tlsConfig,
		DialTimeout: 10 * time.Second,
		// a page of the source is many values, and one value may be large
		MaxCallRecvMsgSize: math.MaxInt32,
		MaxCallSendMsgSize: 64 << 20,
	})
}

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "error:", err)
		os.Exit(1)
	}
}

func run() error {
	fs := flag.NewFlagSet("etcd-migrate", flag.ContinueOnError)
	fs.Usage = func() {
		fmt.Fprint(fs.Output(), `Copies the keys of an etcd into a kube-foundationdb shim.

Stop every API server that uses the etcd first. The copy only adds what the
target does not have, so an interrupted run can be run again. When it is
done it reads both sides again and compares them.

`)
		fs.PrintDefaults()
	}
	var source, target endpoint
	source.flags(fs, "source", "the etcd to copy from")
	target.flags(fs, "target", "the kube-foundationdb shim to copy to")
	opts := migrate.Options{Out: os.Stdout}
	fs.StringVar(&opts.Prefix, "prefix", "/", "Copy the keys that start with this. / is every Kubernetes and kcp key.")
	fs.StringVar(&opts.Leases, "leases", migrate.LeasesSkip, "Keys with a TTL (Kubernetes Events, API server leases): skip, or keep to copy them with the time they have left.")
	fs.IntVar(&opts.Workers, "workers", 16, "Concurrent writes to the target.")
	fs.Int64Var(&opts.PageSize, "page-size", 500, "Keys read from the source per request.")
	fs.BoolVar(&opts.DryRun, "dry-run", false, "Read the source and report; write nothing.")
	fs.BoolVar(&opts.VerifyOnly, "verify-only", false, "Compare source and target; write nothing.")
	fs.BoolVar(&opts.AllowLive, "allow-live", false, "Do not fail when the source changes during the copy. The copy is then not consistent; for rehearsals only.")
	if err := fs.Parse(os.Args[1:]); err != nil {
		if err == flag.ErrHelp {
			return nil
		}
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument %q", fs.Arg(0))
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	src, err := source.client("source")
	if err != nil {
		return err
	}
	defer src.Close()
	if opts.DryRun {
		_, err := migrate.Run(ctx, src, src, opts)
		return err
	}
	dst, err := target.client("target")
	if err != nil {
		return err
	}
	defer dst.Close()

	_, err = migrate.Run(ctx, src, dst, opts)
	return err
}
