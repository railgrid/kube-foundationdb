package fdb

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"

	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

// https://github.com/etcd-io/etcd/blob/f072712e29a2dafc92e7cfb3c76cea60e0d508b2/server/storage/mvcc/watcher_group.go#L28
// `var` is for testing purposes
var maxBatchSize = 1000

type AfterResult struct {
	currentRevision int64
	compactRevision int64
	events          []*server.Event
}

func (a *AfterResult) String() string {
	return fmt.Sprintf("currentRev=%d, records=%d", a.currentRevision, len(a.events))
}

// Watch streams every event from revision on (0: from now). kine filters the
// events by key range per watcher.
//
// The first batch is read from the revision log; later ones come from the
// poll loop through the broadcaster. Every batch carries the revision the
// watcher is caught up to, which kine compares with CurrentRevision to
// decide whether a watcher is synced and may be sent progress.
func (f *FDB) Watch(ctx context.Context, revision int64) server.WatchResult {
	// subscribe before the initial read so that nothing is missed in between
	ctx, cancel := context.WithCancel(ctx)
	readChan := f.broadcaster.Watch(ctx, f.startWatch)

	result := make(chan server.EventBatch, 100)
	errc := make(chan error, 1)
	wr := server.WatchResult{Eventc: result, Errorc: errc}

	var batch server.EventBatch
	if revision == 0 {
		rev, err := f.latestRevision()
		if err != nil {
			logrus.Errorf("Failed to read the current revision for a watch: %v", err)
			errc <- server.ErrGRPCUnhealthy
			cancel()
		}
		wr.CurrentRevision = rev
		batch.CurrentRev = rev
	} else {
		// the requested revision itself is part of the watch
		afterResult, err := f.afterAll(revision - 1)
		logrus.Tracef("INITIAL POLL rev=%d => latestRev=%d res=%v err=%v", revision, afterResult.currentRevision, len(afterResult.events), err)
		wr.CurrentRevision = afterResult.currentRevision
		if err != nil {
			if errors.Is(err, server.ErrCompacted) {
				wr.CompactRevision = afterResult.compactRevision
			} else {
				logrus.Errorf("Failed to read the events from revision %d: %v", revision, err)
				errc <- server.ErrGRPCUnhealthy
			}
			cancel()
		} else {
			batch = server.EventBatch{Events: afterResult.events, CurrentRev: afterResult.currentRevision}
		}
	}

	result <- batch

	rev := wr.CurrentRevision
	go func() {
		defer cancel()
		defer close(result)
		// The broadcaster closes readChan when the watch is cancelled, and
		// when it drops this watcher for being too slow.
		for b := range readChan {
			if b.CurrentRev <= rev {
				// entirely covered by the initial read
				continue
			}
			select {
			case result <- b.After(rev):
			case <-ctx.Done():
				// the consumer may have stopped reading
				return
			}
		}
	}()

	return wr
}

func (f *FDB) startWatch() (chan server.EventBatch, error) {
	// A fresh cursor: the events before it are read by each watcher itself.
	pollStart, err := f.latestRevision()
	if err != nil {
		return nil, err
	}

	c := make(chan server.EventBatch)
	f.backgroundReadWg.Add(1)
	go f.poll(c, pollStart)
	return c, nil
}

func (f *FDB) poll(result chan server.EventBatch, pollStart int64) {
	defer f.backgroundReadWg.Done()
	f.lastWatchRev.Store(pollStart)
	// a fresh poll cursor skips earlier events, so tracked counts seeded
	// against an older cursor can no longer be maintained
	f.counts.reset()
	f.pollActive.Store(true)
	defer f.pollActive.Store(false)

	defer close(result)

	for {
		select {
		case <-f.ctx.Done():
			return
		default:
		}

		watchFuture, err := transact("watch", f.db, nil, func(tr fdb.Transaction) (fdb.FutureNil, error) {
			return f.watch.Watch(&tr), nil
		})
		if err != nil {
			logrus.Errorf("Error registering the watch err=%v", err)
			select {
			case <-f.ctx.Done():
				return
			case <-time.After(pollErrorBackoff):
			}
			continue
		}

		currentRev := f.lastWatchRev.Load()
		logrus.Tracef("POLLING lastRev=%d", currentRev)
		events, err := f.afterBatch(currentRev)
		if err != nil {
			// afterBatch already retries every retryable FDB error inside
			// transact(); what reaches us is either fatal or the cluster being
			// unable to serve right now. Re-polling immediately just spins,
			// so back off and start the poll over from the same cursor.
			logrus.Errorf("Error in 'afterBatch' err=%v", err)
			watchFuture.Cancel()
			select {
			case <-f.ctx.Done():
				return
			case <-time.After(pollErrorBackoff):
			}
			continue
		}
		if logrus.IsLevelEnabled(logrus.TraceLevel) {
			logrus.Tracef("AFTER POLL lastRev=%d => res=%v", currentRev, len(events))
			for _, event := range events {
				logrus.Tracef("AFTER POLL EVENT key=%s create=%v delete=%v lastRev=%d", event.KV.Key, event.Create, event.Delete, event.KV.ModRevision)
			}
		}

		if len(events) > 0 {
			lastRev := events[len(events)-1].KV.ModRevision
			f.counts.apply(events)
			// The cursor moves first: kine itself holds back progress for a
			// revision until every watcher has been sent it.
			f.lastWatchRev.Store(lastRev)
			select {
			case result <- server.EventBatch{Events: events, CurrentRev: lastRev}:
			case <-f.ctx.Done():
				watchFuture.Cancel()
				return
			}
			watchFuture.Cancel()
		} else {
			// Nothing new, and the cursor stays where it is: a revision is
			// only ever the commit of a write.
			var timer *time.Timer
			var floor <-chan time.Time
			if PollIntervalFloor > 0 {
				timer = time.NewTimer(PollIntervalFloor)
				floor = timer.C
			}
			select {
			case <-f.ctx.Done():
				if timer != nil {
					timer.Stop()
				}
				watchFuture.Cancel()
				return
			case <-f.pollKick:
				watchFuture.Cancel()
			case <-floor:
				watchFuture.Cancel()
			case err := <-WaitForFutureNil(watchFuture):
				if err != nil {
					logrus.Errorf("Error waiting for a watch err=%v", err)
				}
			}
			if timer != nil {
				timer.Stop()
			}
		}
	}
}

type afterCollector struct {
	// input
	f           *FDB
	limit       int
	minRevision int64
	// initial is set for the read a watch starts with, which spans several
	// transactions: it is bounded by the latest revision of the first one and
	// fails when the revisions it starts from have been compacted. The poll
	// loop reads one batch from a cursor that is never behind compaction.
	initial bool
	// output
	batchEvents     []*server.Event
	events          []*server.Event
	compactRevision int64
	batchCompactRev int64
	latestRev       int64
	batchLatestRev  int64
}

func newAfterCollector(f *FDB, minRevision int64, initial bool, limit int) *afterCollector {
	capacity := limit
	if capacity == 0 {
		capacity = 100
	}
	return &afterCollector{
		f:           f,
		limit:       limit,
		minRevision: minRevision,
		initial:     initial,
		batchEvents: make([]*server.Event, 0, capacity),
		events:      make([]*server.Event, 0, capacity),
	}
}

func (c *afterCollector) startBatch() {
	c.batchEvents = c.batchEvents[len(c.batchEvents):]
	c.batchLatestRev = 0
	c.batchCompactRev = 0
}

func (c *afterCollector) next(tr *fdb.Transaction, it *fdb.RangeIterator) (fdb.Key, bool, error) {
	rev, record, err := c.f.byRevision.GetFromIterator(it)
	if err != nil {
		return nil, false, err
	}
	if rev == nil {
		return nil, false, nil
	}

	if c.latestRev != 0 && VersionstampToInt64(*rev) > c.latestRev {
		return c.f.byRevision.GetSubspace().Pack(tuple.Tuple{*rev, math.MaxInt64}), false, nil
	}

	event := revRecordToEvent(&RevRecord{Rev: *rev, Record: record})

	if record.PrevRevision != dummyVersionstamp {
		prevRecord, err := c.f.byRevision.Get(tr, record.PrevRevision)
		if err != nil {
			return nil, false, err
		}
		if prevRecord != nil {
			event.PrevKV = revRecordToEvent(&RevRecord{Rev: record.PrevRevision, Record: prevRecord}).KV
		} else {
			// Previous record has been compacted
			event.PrevKV = nil
		}
	}

	c.batchEvents = append(c.batchEvents, event)

	return c.f.byRevision.GetSubspace().Pack(tuple.Tuple{*rev, math.MaxInt64}), c.needMore(), nil
}

func (c *afterCollector) needMore() bool {
	return c.limit == 0 || len(c.batchEvents)+len(c.events) < c.limit
}

func (c *afterCollector) endBatch(tr *fdb.Transaction, _ bool) error {
	if !c.initial {
		return nil
	}
	c.batchLatestRev = c.latestRev
	if c.latestRev == 0 {
		if latestRevF, err := c.f.rev.GetLatestRev(tr); err != nil {
			return err
		} else if latestRev, err := latestRevF.Get(); err != nil {
			return err
		} else {
			c.batchLatestRev = latestRev
		}
	}

	// Compaction drops superseded revisions up to and including the
	// watermark, so the events from a revision at or below it are incomplete.
	compactRev, err := c.f.compactRev.Get(tr)
	if err != nil {
		return err
	}
	if c.minRevision < VersionstampToInt64(compactRev) {
		c.batchCompactRev = VersionstampToInt64(compactRev)
		return server.ErrCompacted
	}
	return nil
}

func (c *afterCollector) postBatch() {
	c.events = append(c.events, c.batchEvents...)
	c.latestRev = c.batchLatestRev
	c.compactRevision = c.batchCompactRev
}

func (f *FDB) afterAll(minRevision int64) (AfterResult, error) {
	selector := f.afterRevisionSelector(minRevision)

	collector := newAfterCollector(f, minRevision, true, 0)
	err := processRange(f.db, selector, collector)
	currentRevision := collector.latestRev
	if len(collector.events) > 0 {
		currentRevision = collector.events[len(collector.events)-1].KV.ModRevision
	}
	return AfterResult{
		currentRevision: currentRevision,
		compactRevision: collector.compactRevision,
		events:          collector.events,
	}, err
}

func (f *FDB) afterBatch(minRevision int64) ([]*server.Event, error) {
	selector := f.afterRevisionSelector(minRevision)

	collector := newAfterCollector(f, minRevision, false, maxBatchSize)
	_, err := processBatch(f.db, selector, collector)
	return collector.events, err
}

func (f *FDB) afterRevisionSelector(minRevision int64) fdb.SelectorRange {
	begin := f.byRevision.GetSubspace().Pack(tuple.Tuple{int64ToVersionstamp(minRevision), math.MaxInt64})
	_, end := f.byRevision.GetSubspace().FDBRangeKeySelectors()

	// https://forums.foundationdb.org/t/ranges-without-explicit-end-go/773/11
	// https://forums.foundationdb.org/t/foundation-db-go-lang-pagination/1305/17
	// https://forums.foundationdb.org/t/cant-get-last-pair-in-fdbkeyvalue-array/1252/2
	selector := fdb.SelectorRange{
		Begin: fdb.FirstGreaterThan(begin),
		End:   end,
	}
	return selector
}
