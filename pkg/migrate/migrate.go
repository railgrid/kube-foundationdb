// Package migrate copies the keys of an etcd into a kube-foundationdb shim.
//
// It talks the etcd API to both sides, so it needs neither cgo nor a
// FoundationDB client. The shim only serves the requests an API server
// makes, so keys are written the way an API server creates an object: a
// transaction that puts the key if it does not exist.
//
// Values are copied byte for byte. Revisions are not: every key gets a new
// one from the target, so API clients relist after the switch.
package migrate

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
	"golang.org/x/sync/errgroup"
)

// kineHealthKey is written by the shim itself and is in no source etcd.
const kineHealthKey = "/registry/health"

const (
	// LeasesSkip leaves out keys that have a lease (a TTL): Kubernetes
	// Events and the API servers' own leases, which are recreated.
	LeasesSkip = "skip"
	// LeasesKeep copies them with the time they have left.
	LeasesKeep = "keep"
)

type Options struct {
	// Prefix limits the copy to the keys that start with it.
	Prefix string
	// PageSize is the number of keys read from the source per request.
	PageSize int64
	// Workers is the number of concurrent writes to the target.
	Workers int
	// Leases is LeasesSkip or LeasesKeep.
	Leases string
	// DryRun reads the source and reports, writing nothing.
	DryRun bool
	// VerifyOnly compares source and target, writing nothing.
	VerifyOnly bool
	// AllowLive does not fail when the source changes during the copy.
	AllowLive bool
	// Out receives progress and the report.
	Out io.Writer
}

type Result struct {
	SourceRevision int64
	// TargetRevision is the revision the target was compacted at once the
	// copy was verified.
	TargetRevision int64
	Keys           int64
	Bytes          int64
	Created        int64
	AlreadyThere   int64
	LeasedSkipped  int64
	LeasedCopied   int64
	LeasedExpired  int64
	LargestKey     string
	LargestValue   int
	// ChangedDuringCopy are keys without a lease that were written or
	// deleted in the source after the copy started (at most 20 are kept).
	ChangedDuringCopy []string
	Verified          int64
}

func (o *Options) defaults() error {
	if o.Prefix == "" {
		return errors.New("a prefix is required: / copies every Kubernetes and kcp key")
	}
	if o.PageSize <= 0 {
		o.PageSize = 500
	}
	if o.Workers <= 0 {
		o.Workers = 16
	}
	switch o.Leases {
	case "":
		o.Leases = LeasesSkip
	case LeasesSkip, LeasesKeep:
	default:
		return fmt.Errorf("leases must be %s or %s, got %q", LeasesSkip, LeasesKeep, o.Leases)
	}
	if o.Out == nil {
		o.Out = io.Discard
	}
	return nil
}

// Run copies the source into the target and then compares the two.
func Run(ctx context.Context, source, target *clientv3.Client, opts Options) (*Result, error) {
	if err := opts.defaults(); err != nil {
		return nil, err
	}
	m := &migration{source: source, target: target, opts: opts, res: &Result{}, leaseTTL: map[int64]int64{}}

	// The revision everything is read at, so that the copy is one
	// consistent picture of the source.
	head, err := source.Get(ctx, opts.Prefix, clientv3.WithCountOnly(), clientv3.WithPrefix())
	if err != nil {
		return nil, fmt.Errorf("reading the source: %w", err)
	}
	m.res.SourceRevision = head.Header.Revision
	fmt.Fprintf(opts.Out, "source: %d keys under %q at revision %d\n", head.Count, opts.Prefix, m.res.SourceRevision)

	if opts.VerifyOnly {
		return m.res, m.verify(ctx)
	}

	changes := m.watchSource(ctx)
	if err := m.copy(ctx); err != nil {
		return m.res, err
	}
	if opts.DryRun {
		changes.stop()
		m.report()
		return m.res, nil
	}
	if err := changes.finish(ctx, m); err != nil {
		return m.res, err
	}
	m.report()
	if len(m.res.ChangedDuringCopy) > 0 && !opts.AllowLive {
		return m.res, fmt.Errorf("the source changed during the copy (%d or more keys, for example %s): stop everything that writes to it and run the copy again, which only adds what is missing",
			len(m.res.ChangedDuringCopy), m.res.ChangedDuringCopy[0])
	}
	if err := m.verify(ctx); err != nil {
		return m.res, err
	}
	return m.res, m.sealHistory(ctx)
}

// sealHistory compacts the target at its newest revision. The copy is the
// only history the target has, and it is not the source's: a client that
// comes back with a resource version from the source must be told that the
// version is gone, so that it lists again, and not be sent the whole copy as
// if each key had just been created. Compaction keeps the newest revision of
// every key, so nothing is lost.
func (m *migration) sealHistory(ctx context.Context) error {
	head, err := m.target.Get(ctx, m.opts.Prefix, clientv3.WithCountOnly(), clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("reading the target: %w", err)
	}
	if _, err := m.target.Compact(ctx, head.Header.Revision); err != nil {
		return fmt.Errorf("compacting the target at revision %d: %w", head.Header.Revision, err)
	}
	m.res.TargetRevision = head.Header.Revision
	fmt.Fprintf(m.opts.Out, "target compacted at revision %d: resource versions from the source are now reported as too old\n", head.Header.Revision)
	return nil
}

type migration struct {
	source, target *clientv3.Client
	opts           Options
	res            *Result

	leaseMu  sync.Mutex
	leaseTTL map[int64]int64

	created, alreadyThere, leasedCopied, leasedExpired atomic.Int64
}

func (m *migration) report() {
	r := m.res
	r.Created = m.created.Load()
	r.AlreadyThere = m.alreadyThere.Load()
	r.LeasedCopied = m.leasedCopied.Load()
	r.LeasedExpired = m.leasedExpired.Load()
	fmt.Fprintf(m.opts.Out, "read %d keys, %d bytes of values; largest value %d bytes (%s)\n", r.Keys, r.Bytes, r.LargestValue, r.LargestKey)
	if m.opts.DryRun {
		fmt.Fprintf(m.opts.Out, "dry run: nothing written; %d keys have a lease\n", r.LeasedSkipped+r.LeasedCopied)
		return
	}
	fmt.Fprintf(m.opts.Out, "created %d, already in the target %d, with a lease: skipped %d, copied %d, expired %d\n",
		r.Created, r.AlreadyThere, r.LeasedSkipped, r.LeasedCopied, r.LeasedExpired)
}

// scan calls fn for every key under the prefix at the revision, in key
// order. The pages are those an API server asks for when it lists.
func scan(ctx context.Context, cli *clientv3.Client, prefix string, revision, pageSize int64, fn func(key, value []byte, lease int64) error) (int64, error) {
	end := clientv3.GetPrefixRangeEnd(prefix)
	start := prefix
	for {
		opts := []clientv3.OpOption{clientv3.WithRange(end), clientv3.WithLimit(pageSize)}
		if revision > 0 {
			opts = append(opts, clientv3.WithRev(revision))
		}
		resp, err := cli.Get(ctx, start, opts...)
		if err != nil {
			return revision, err
		}
		if revision == 0 {
			revision = resp.Header.Revision
		}
		for _, kv := range resp.Kvs {
			if err := fn(kv.Key, kv.Value, kv.Lease); err != nil {
				return revision, err
			}
		}
		if !resp.More || len(resp.Kvs) == 0 {
			return revision, nil
		}
		start = string(resp.Kvs[len(resp.Kvs)-1].Key) + "\x00"
	}
}

type item struct {
	key, value []byte
	lease      int64
}

func (m *migration) copy(ctx context.Context) error {
	group, ctx := errgroup.WithContext(ctx)
	items := make(chan item, m.opts.Workers*4)

	if !m.opts.DryRun {
		for range m.opts.Workers {
			group.Go(func() error {
				for it := range items {
					if err := m.write(ctx, it); err != nil {
						return err
					}
				}
				return nil
			})
		}
	}

	group.Go(func() error {
		defer close(items)
		started := time.Now()
		lastReport := started
		_, err := scan(ctx, m.source, m.opts.Prefix, m.res.SourceRevision, m.opts.PageSize, func(key, value []byte, lease int64) error {
			r := m.res
			r.Keys++
			r.Bytes += int64(len(value))
			if len(value) > r.LargestValue {
				r.LargestValue = len(value)
				r.LargestKey = string(key)
			}
			if lease != 0 && (m.opts.Leases == LeasesSkip || m.opts.DryRun) {
				r.LeasedSkipped++
				return nil
			}
			if m.opts.DryRun {
				return nil
			}
			if time.Since(lastReport) > 10*time.Second {
				lastReport = time.Now()
				fmt.Fprintf(m.opts.Out, "  %d keys read, %.0f keys/s\n", r.Keys, float64(r.Keys)/time.Since(started).Seconds())
			}
			select {
			case items <- item{key: key, value: value, lease: lease}:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
		if err != nil {
			return fmt.Errorf("reading the source at revision %d (if it was compacted, the source is still in use): %w", m.res.SourceRevision, err)
		}
		return nil
	})
	return group.Wait()
}

// remainingTTL is the number of seconds the source lease has left, 0 if it
// has expired.
func (m *migration) remainingTTL(ctx context.Context, lease int64) (int64, error) {
	m.leaseMu.Lock()
	defer m.leaseMu.Unlock()
	if ttl, ok := m.leaseTTL[lease]; ok {
		return ttl, nil
	}
	resp, err := m.source.TimeToLive(ctx, clientv3.LeaseID(lease))
	if err != nil {
		return 0, fmt.Errorf("reading lease %x of the source: %w", lease, err)
	}
	ttl := max(resp.TTL, 0)
	m.leaseTTL[lease] = ttl
	return ttl, nil
}

func (m *migration) write(ctx context.Context, it item) error {
	key := string(it.key)
	var putOpts []clientv3.OpOption
	if it.lease != 0 {
		ttl, err := m.remainingTTL(ctx, it.lease)
		if err != nil {
			return err
		}
		if ttl == 0 {
			m.leasedExpired.Add(1)
			return nil
		}
		// the shim's leases are their TTL: a lease is granted per key
		grant, err := m.target.Grant(ctx, ttl)
		if err != nil {
			return fmt.Errorf("granting a lease for %s: %w", key, err)
		}
		putOpts = append(putOpts, clientv3.WithLease(grant.ID))
	}

	resp, err := m.target.Txn(ctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(it.value), putOpts...)).
		Commit()
	if err != nil {
		return fmt.Errorf("writing %s (%d bytes): %w", key, len(it.value), err)
	}
	if resp.Succeeded {
		if it.lease != 0 {
			m.leasedCopied.Add(1)
		} else {
			m.created.Add(1)
		}
		return nil
	}

	// The key is there already: an earlier run that was interrupted. It
	// must hold what the source holds.
	existing, err := m.target.Get(ctx, key)
	if err != nil {
		return fmt.Errorf("reading %s from the target: %w", key, err)
	}
	if len(existing.Kvs) == 1 && bytes.Equal(existing.Kvs[0].Value, it.value) {
		m.alreadyThere.Add(1)
		return nil
	}
	return fmt.Errorf("%s is already in the target with a different value: the target must be empty, or hold an earlier run of this same copy", key)
}

// sourceChanges follows the source while it is copied. A copy of a store
// that is still written to is not a copy of anything, and the way to know is
// to look.
type sourceChanges struct {
	cancel context.CancelFunc
	watch  clientv3.WatchChan

	mu      sync.Mutex
	seen    int64
	changed map[string]struct{}
	err     error
	done    chan struct{}
}

func (m *migration) watchSource(ctx context.Context) *sourceChanges {
	ctx, cancel := context.WithCancel(ctx)
	c := &sourceChanges{cancel: cancel, changed: map[string]struct{}{}, done: make(chan struct{})}
	c.watch = m.source.Watch(clientv3.WithRequireLeader(ctx), m.opts.Prefix,
		clientv3.WithPrefix(), clientv3.WithRev(m.res.SourceRevision+1), clientv3.WithPrevKV(), clientv3.WithProgressNotify())
	go func() {
		defer close(c.done)
		for resp := range c.watch {
			c.mu.Lock()
			if err := resp.Err(); err != nil {
				c.err = err
				c.mu.Unlock()
				return
			}
			c.seen = max(c.seen, resp.Header.Revision)
			for _, ev := range resp.Events {
				// keys with a lease come and go by themselves (Events
				// expire) and are not part of the copy unless asked for
				leased := ev.Kv.Lease != 0
				if ev.Type == clientv3.EventTypeDelete {
					leased = ev.PrevKv != nil && ev.PrevKv.Lease != 0
				}
				if leased && m.opts.Leases == LeasesSkip {
					continue
				}
				if len(c.changed) < 20 {
					c.changed[string(ev.Kv.Key)] = struct{}{}
				}
			}
			c.mu.Unlock()
		}
	}()
	return c
}

func (c *sourceChanges) stop() {
	c.cancel()
	<-c.done
}

// finish waits until the watch has seen everything the source holds now and
// records what changed.
func (c *sourceChanges) finish(ctx context.Context, m *migration) error {
	defer c.stop()
	now, err := m.source.Get(ctx, m.opts.Prefix, clientv3.WithCountOnly(), clientv3.WithPrefix())
	if err != nil {
		return fmt.Errorf("reading the source: %w", err)
	}
	deadline := time.After(time.Minute)
	tick := time.NewTicker(200 * time.Millisecond)
	defer tick.Stop()
	for {
		c.mu.Lock()
		seen, watchErr := c.seen, c.err
		c.mu.Unlock()
		if watchErr != nil {
			return fmt.Errorf("watching the source for changes: %w", watchErr)
		}
		// a source nobody writes to stays at the revision the copy read
		if now.Header.Revision == m.res.SourceRevision || seen >= now.Header.Revision {
			break
		}
		if err := m.source.RequestProgress(ctx); err != nil {
			return fmt.Errorf("watching the source for changes: %w", err)
		}
		select {
		case <-tick.C:
		case <-deadline:
			return fmt.Errorf("the watch on the source did not reach revision %d within a minute", now.Header.Revision)
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key := range c.changed {
		m.res.ChangedDuringCopy = append(m.res.ChangedDuringCopy, key)
	}
	sort.Strings(m.res.ChangedDuringCopy)
	return nil
}

type entry struct {
	key    string
	value  []byte
	leased bool
}

// stream turns a scan into a channel, for the merge in verify.
func stream(ctx context.Context, cli *clientv3.Client, prefix string, revision, pageSize int64) (<-chan entry, func() error) {
	out := make(chan entry, 256)
	var err error
	go func() {
		defer close(out)
		_, err = scan(ctx, cli, prefix, revision, pageSize, func(key, value []byte, lease int64) error {
			select {
			case out <- entry{key: string(key), value: value, leased: lease != 0}:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		})
	}()
	return out, func() error { return err }
}

// verify reads both sides again, in key order, and compares them key by key
// and byte by byte. Keys with a lease are left out: they expire on their own
// clock on each side.
func (m *migration) verify(ctx context.Context) error {
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()

	src, srcErr := stream(ctx, m.source, m.opts.Prefix, m.res.SourceRevision, m.opts.PageSize)
	dst, dstErr := stream(ctx, m.target, m.opts.Prefix, 0, m.opts.PageSize)

	next := func(ch <-chan entry, skip func(entry) bool) (entry, bool) {
		for e := range ch {
			if !skip(e) {
				return e, true
			}
		}
		return entry{}, false
	}
	skipSource := func(e entry) bool { return e.leased }
	skipTarget := func(e entry) bool { return e.leased || e.key == kineHealthKey }

	var missing, different, extra []string
	note := func(list *[]string, key string) {
		if len(*list) < 20 {
			*list = append(*list, key)
		}
	}
	var nMissing, nDifferent, nExtra, same int64

	s, sok := next(src, skipSource)
	d, dok := next(dst, skipTarget)
	for sok || dok {
		switch {
		case sok && (!dok || s.key < d.key):
			nMissing++
			note(&missing, s.key)
			s, sok = next(src, skipSource)
		case dok && (!sok || d.key < s.key):
			nExtra++
			note(&extra, d.key)
			d, dok = next(dst, skipTarget)
		default:
			if bytes.Equal(s.value, d.value) {
				same++
			} else {
				nDifferent++
				note(&different, s.key)
			}
			s, sok = next(src, skipSource)
			d, dok = next(dst, skipTarget)
		}
	}
	if err := srcErr(); err != nil {
		return fmt.Errorf("verifying: reading the source: %w", err)
	}
	if err := dstErr(); err != nil {
		return fmt.Errorf("verifying: reading the target: %w", err)
	}

	m.res.Verified = same
	if nMissing+nDifferent+nExtra > 0 {
		return fmt.Errorf("source and target differ: %d keys identical, %d missing from the target %v, %d with another value %v, %d only in the target %v (at most 20 of each are listed)",
			same, nMissing, missing, nDifferent, different, nExtra, extra)
	}
	fmt.Fprintf(m.opts.Out, "verified: %d keys without a lease are identical in source and target\n", same)
	return nil
}
