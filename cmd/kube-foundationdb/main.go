package main

import (
	"context"
	"errors"
	"os"

	"github.com/k3s-io/kine/pkg/app"
	"github.com/sirupsen/logrus"
	"github.com/urfave/cli/v2"

	"github.com/railgrid/kube-foundationdb/pkg/drivers/fdb"
)

func main() {
	logrus.SetLevel(logrus.InfoLevel)
	a := app.New()
	a.Name = "kube-foundationdb"
	a.Usage = "etcd shim backed by FoundationDB, for Kubernetes/kcp API servers"
	defaultToFDB(a)
	a.Flags = append(a.Flags, fdb.ConfigFlags()...)
	if err := a.Run(os.Args); err != nil {
		if !errors.Is(err, context.Canceled) {
			logrus.Fatal(err)
		}
	}
}

// defaultToFDB makes the binary FoundationDB-backed out of the box. kine picks
// its driver from the scheme of --endpoint and falls back to sqlite without
// one. Changing the default of the flag, instead of adding the flag to the
// arguments, leaves --endpoint=..., -endpoint and KINE_ENDPOINT in charge.
func defaultToFDB(a *cli.App) {
	for _, flag := range a.Flags {
		if endpoint, ok := flag.(*cli.StringFlag); ok && endpoint.Name == "endpoint" {
			endpoint.Value = "fdb://"
			endpoint.Usage = "Storage endpoint: fdb://<cluster string>, or fdb:// to use the cluster file (FDB_CLUSTER_FILE, or /etc/foundationdb/fdb.cluster)."
		}
	}
}
