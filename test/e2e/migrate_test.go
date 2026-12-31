package e2e

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime/schema"
	"k8s.io/apimachinery/pkg/util/wait"
	"k8s.io/client-go/dynamic"
	"k8s.io/client-go/kubernetes"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"

	"github.com/railgrid/kube-foundationdb/pkg/migrate"
)

var workspaceGVR = schema.GroupVersionResource{Group: "tenancy.kcp.io", Version: "v1alpha1", Resource: "workspaces"}

// startStoppable is startProcess for a process the test stops itself.
func startStoppable(t *testing.T, logPath string, cmd *exec.Cmd) (stop func()) {
	dumpLogOnFailure(t, logPath)
	logFile, err := os.OpenFile(logPath, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
	if err != nil {
		t.Fatal(err)
	}
	cmd.Stdout = logFile
	cmd.Stderr = logFile
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s: %v", cmd.Path, err)
	}
	stopped := false
	stop = func() {
		if stopped {
			return
		}
		stopped = true
		syscall.Kill(-cmd.Process.Pid, syscall.SIGTERM)
		done := make(chan struct{})
		go func() { cmd.Wait(); close(done) }()
		select {
		case <-done:
		case <-time.After(30 * time.Second):
			syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL)
			<-done
		}
		logFile.Close()
	}
	t.Cleanup(stop)
	return stop
}

func waitForKCP(t *testing.T, ctx context.Context, kubeconfigPath string) *rest.Config {
	var cfg *rest.Config
	err := wait.PollUntilContextTimeout(ctx, time.Second, 3*time.Minute, true, func(ctx context.Context) (bool, error) {
		c, err := clientcmd.BuildConfigFromFlags("", kubeconfigPath)
		if err != nil {
			return false, nil
		}
		client, err := kubernetes.NewForConfig(c)
		if err != nil {
			return false, nil
		}
		var status int
		if client.RESTClient().Get().AbsPath("/readyz").Do(ctx).StatusCode(&status).Error() != nil {
			return false, nil
		}
		cfg = c
		return status == 200, nil
	})
	if err != nil {
		t.Fatalf("kcp never became ready: %v", err)
	}
	return cfg
}

func waitForWorkspace(t *testing.T, ctx context.Context, dyn dynamic.Interface, name string) {
	err := wait.PollUntilContextTimeout(ctx, 2*time.Second, 2*time.Minute, true, func(ctx context.Context) (bool, error) {
		got, err := dyn.Resource(workspaceGVR).Get(ctx, name, metav1.GetOptions{})
		if err != nil {
			return false, nil
		}
		phase, _, _ := unstructured.NestedString(got.Object, "status", "phase")
		return phase == "Ready", nil
	})
	if err != nil {
		t.Fatalf("workspace %s never became ready: %v", name, err)
	}
}

func createWorkspace(t *testing.T, ctx context.Context, dyn dynamic.Interface, name string) {
	ws := &unstructured.Unstructured{Object: map[string]any{
		"apiVersion": "tenancy.kcp.io/v1alpha1",
		"kind":       "Workspace",
		"metadata":   map[string]any{"name": name},
	}}
	if _, err := dyn.Resource(workspaceGVR).Create(ctx, ws, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
}

// TestMigrateFromEtcd runs kcp on a real etcd, fills it, stops it, copies the
// etcd into the shim with pkg/migrate, and starts the same kcp on the shim:
// everything it had must be there, and it must keep working.
func TestMigrateFromEtcd(t *testing.T) {
	etcdBinary := os.Getenv("ETCD_BINARY")
	if etcdBinary == "" {
		t.Skip("ETCD_BINARY is not set: the etcd to migrate from (hack/download-etcd.sh prints one)")
	}
	root := repoRoot(t)
	shimBinary := envOr("KUBE_FDB_SHIM", filepath.Join(root, "bin", "kube-foundationdb"))
	kcpBinary := envOr("KCP_BINARY", filepath.Join(root, "..", "..", "kcp-dev", "kcp", "bin", "kcp"))
	clusterFile := envOr("KUBE_FDB_CLUSTER_FILE", filepath.Join(root, ".fdb", "fdb.cluster"))
	for name, path := range map[string]string{"etcd": etcdBinary, "shim": shimBinary, "kcp": kcpBinary, "fdb cluster file": clusterFile} {
		if _, err := os.Stat(path); err != nil {
			t.Fatalf("%s not found at %s: %v", name, path, err)
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), 12*time.Minute)
	defer cancel()

	workDir := t.TempDir()
	etcdPort, etcdPeerPort, shimPort, kcpPort := freePort(t), freePort(t), freePort(t), freePort(t)
	etcdURL := fmt.Sprintf("http://127.0.0.1:%d", etcdPort)
	shimURL := fmt.Sprintf("http://127.0.0.1:%d", shimPort)
	kcpRoot := filepath.Join(workDir, "kcp")
	kubeconfigPath := filepath.Join(kcpRoot, "admin.kubeconfig")

	startKCP := func(etcdServers string) (stop func()) {
		return startStoppable(t, filepath.Join(workDir, "kcp.log"), exec.Command(kcpBinary, "start",
			"--root-directory", kcpRoot,
			"--etcd-servers", etcdServers,
			"--secure-port", fmt.Sprintf("%d", kcpPort),
			"--bind-address", "127.0.0.1",
			"--external-hostname", "127.0.0.1",
		))
	}

	// 1. kcp on etcd.
	peerURL := fmt.Sprintf("http://127.0.0.1:%d", etcdPeerPort)
	stopEtcd := startStoppable(t, filepath.Join(workDir, "etcd.log"), exec.Command(etcdBinary,
		"--name", "source", "--data-dir", filepath.Join(workDir, "etcd"),
		"--listen-client-urls", etcdURL, "--advertise-client-urls", etcdURL,
		"--listen-peer-urls", peerURL, "--initial-advertise-peer-urls", peerURL,
		"--initial-cluster", "source="+peerURL,
	))
	stopKCP := startKCP(etcdURL)
	cfg := waitForKCP(t, ctx, kubeconfigPath)
	client := kubernetes.NewForConfigOrDie(cfg)
	dyn := dynamic.NewForConfigOrDie(cfg)
	t.Log("kcp is ready on etcd")

	// 2. Things to find again: many small objects, one large, a Secret, and
	// a workspace with an object of its own.
	const ns, configMaps = "migrated", 150
	if _, err := client.CoreV1().Namespaces().Create(ctx, &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: ns}}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	for i := range configMaps {
		cm := &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: fmt.Sprintf("cm-%03d", i)},
			Data:       map[string]string{"index": fmt.Sprint(i)},
		}
		if _, err := client.CoreV1().ConfigMaps(ns).Create(ctx, cm, metav1.CreateOptions{}); err != nil {
			t.Fatal(err)
		}
	}
	large := strings.Repeat("0123456789abcdef", 900*1024/16) // 900 KiB, near the API server's limit
	if _, err := client.CoreV1().ConfigMaps(ns).Create(ctx, &corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Name: "large"}, Data: map[string]string{"blob": large},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	if _, err := client.CoreV1().Secrets(ns).Create(ctx, &corev1.Secret{
		ObjectMeta: metav1.ObjectMeta{Name: "secret"}, Data: map[string][]byte{"token": []byte("s3cr3t")},
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	// an Event: a key with a TTL, which the copy leaves out by default
	if _, err := client.CoreV1().Events(ns).Create(ctx, &corev1.Event{
		ObjectMeta:     metav1.ObjectMeta{Name: "an-event"},
		InvolvedObject: corev1.ObjectReference{Kind: "ConfigMap", Namespace: ns, Name: "large"},
		Reason:         "Testing", Message: "leased key",
	}, metav1.CreateOptions{}); err != nil {
		t.Fatal(err)
	}
	createWorkspace(t, ctx, dyn, "before")
	waitForWorkspace(t, ctx, dyn, "before")

	// kcp writes a new admin kubeconfig on every start, so the workspace
	// client is built from the current one
	workspaceClient := func(cfg *rest.Config) kubernetes.Interface {
		wsCfg := rest.CopyConfig(cfg)
		wsCfg.Host = strings.TrimSuffix(cfg.Host, "/clusters/root") + "/clusters/root:before"
		return kubernetes.NewForConfigOrDie(wsCfg)
	}
	wsClient := workspaceClient(cfg)
	err := wait.PollUntilContextTimeout(ctx, time.Second, time.Minute, true, func(ctx context.Context) (bool, error) {
		_, err := wsClient.CoreV1().ConfigMaps("default").Create(ctx, &corev1.ConfigMap{
			ObjectMeta: metav1.ObjectMeta{Name: "in-workspace"}, Data: map[string]string{"where": "root:before"},
		}, metav1.CreateOptions{})
		return err == nil, nil
	})
	if err != nil {
		t.Fatalf("could not write into the workspace: %v", err)
	}

	// 3. Stop kcp; etcd stays up to be read.
	stopKCP()
	t.Log("kcp stopped")

	// 4. Copy.
	shimCmd := exec.Command(shimBinary,
		"--listen-address", fmt.Sprintf("127.0.0.1:%d", shimPort),
		"--metrics-bind-address", "0",
		"--fdb-directory", fmt.Sprintf("kcp-migrate-%d", time.Now().UnixNano()),
		"--fdb-clean-directory-on-start",
	)
	shimCmd.Env = append(os.Environ(), "FDB_CLUSTER_FILE="+clusterFile)
	startProcess(t, filepath.Join(workDir, "shim.log"), shimCmd)

	source, err := clientv3.New(clientv3.Config{Endpoints: []string{etcdURL}, DialTimeout: 10 * time.Second, MaxCallRecvMsgSize: 1 << 30})
	if err != nil {
		t.Fatal(err)
	}
	defer source.Close()
	target, err := clientv3.New(clientv3.Config{Endpoints: []string{shimURL}, DialTimeout: 10 * time.Second, MaxCallRecvMsgSize: 1 << 30, MaxCallSendMsgSize: 64 << 20})
	if err != nil {
		t.Fatal(err)
	}
	defer target.Close()

	var out bytes.Buffer
	opts := migrate.Options{Prefix: "/", PageSize: 100, Workers: 8, Out: &out}
	res, err := migrate.Run(ctx, source, target, opts)
	t.Logf("migration output:\n%s", out.String())
	if err != nil {
		t.Fatalf("migration failed: %v", err)
	}
	if res.Created < configMaps || res.Verified != res.Created {
		t.Fatalf("created %d keys and verified %d, expected the same number, at least %d", res.Created, res.Verified, configMaps)
	}
	if res.LeasedSkipped == 0 {
		t.Fatal("expected the Event, a key with a lease, to be skipped")
	}
	if res.LargestValue < 900*1024 {
		t.Fatalf("the largest value read was %d bytes, expected the 900 KiB ConfigMap", res.LargestValue)
	}

	// a second run finds everything there and writes nothing
	out.Reset()
	again, err := migrate.Run(ctx, source, target, opts)
	if err != nil {
		t.Fatalf("second migration run failed: %v\n%s", err, out.String())
	}
	if again.Created != 0 || again.AlreadyThere != res.Created {
		t.Fatalf("second run created %d and found %d, expected 0 and %d", again.Created, again.AlreadyThere, res.Created)
	}

	// a watch that resumes from one of the etcd's revisions is told that it
	// is gone, so that the client lists again
	watchCtx, cancelWatch := context.WithTimeout(ctx, 30*time.Second)
	stale := <-target.Watch(watchCtx, "/registry/", clientv3.WithPrefix(), clientv3.WithRev(res.SourceRevision))
	cancelWatch()
	if stale.CompactRevision == 0 {
		t.Fatalf("a watch from the etcd's revision %d was not refused as compacted: %d events, err %v", res.SourceRevision, len(stale.Events), stale.Err())
	}

	// 5. etcd goes away for good; the same kcp starts on the shim.
	stopEtcd()
	startKCP(shimURL)
	cfg = waitForKCP(t, ctx, kubeconfigPath)
	client = kubernetes.NewForConfigOrDie(cfg)
	dyn = dynamic.NewForConfigOrDie(cfg)
	wsClient = workspaceClient(cfg)
	t.Log("kcp is ready on FoundationDB")

	// 6. Everything is there.
	list, err := client.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{Limit: 40})
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]string{}
	for {
		for _, cm := range list.Items {
			found[cm.Name] = cm.Data["index"]
		}
		if list.Continue == "" {
			break
		}
		if list, err = client.CoreV1().ConfigMaps(ns).List(ctx, metav1.ListOptions{Limit: 40, Continue: list.Continue}); err != nil {
			t.Fatal(err)
		}
	}
	for i := range configMaps {
		if found[fmt.Sprintf("cm-%03d", i)] != fmt.Sprint(i) {
			t.Fatalf("ConfigMap cm-%03d is missing or changed after the migration", i)
		}
	}
	if cm, err := client.CoreV1().ConfigMaps(ns).Get(ctx, "large", metav1.GetOptions{}); err != nil || cm.Data["blob"] != large {
		t.Fatalf("the large ConfigMap did not survive: %v", err)
	}
	if secret, err := client.CoreV1().Secrets(ns).Get(ctx, "secret", metav1.GetOptions{}); err != nil || string(secret.Data["token"]) != "s3cr3t" {
		t.Fatalf("the Secret did not survive: %v", err)
	}
	waitForWorkspace(t, ctx, dyn, "before")
	if cm, err := wsClient.CoreV1().ConfigMaps("default").Get(ctx, "in-workspace", metav1.GetOptions{}); err != nil || cm.Data["where"] != "root:before" {
		t.Fatalf("the ConfigMap in the workspace did not survive: %v", err)
	}

	// 7. And it keeps working: an update of a migrated object, a delete,
	// and a new workspace, which takes kcp's controllers and their watches.
	cm, err := client.CoreV1().ConfigMaps(ns).Get(ctx, "cm-000", metav1.GetOptions{})
	if err != nil {
		t.Fatal(err)
	}
	cm.Data["after"] = "migration"
	if _, err := client.CoreV1().ConfigMaps(ns).Update(ctx, cm, metav1.UpdateOptions{}); err != nil {
		t.Fatalf("updating a migrated object: %v", err)
	}
	if err := client.CoreV1().ConfigMaps(ns).Delete(ctx, "cm-001", metav1.DeleteOptions{}); err != nil {
		t.Fatalf("deleting a migrated object: %v", err)
	}
	createWorkspace(t, ctx, dyn, "after")
	waitForWorkspace(t, ctx, dyn, "after")
}
