package fdb

import (
	"context"
	"fmt"
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
	"math"
)

type compactProcessor struct {
	f              *FDB
	endRev         int64
	batchCompacted tuple.Versionstamp
}

func newCompactProcessor(f *FDB, endRev int64) *compactProcessor {
	return &compactProcessor{
		f:      f,
		endRev: endRev,
	}
}

func (c *compactProcessor) startBatch() {
	c.batchCompacted = dummyVersionstamp
}

func (c *compactProcessor) next(tr *fdb.Transaction, it *fdb.RangeIterator) (fdb.Key, bool, error) {
	rev, record, err := c.f.byRevision.GetFromIterator(it)
	if err != nil {
		return nil, false, err
	}
	if rev == nil {
		return nil, false, nil
	}

	// As in etcd, compacting to endRev keeps, per key, the newest revision
	// at or below endRev (unless it is a tombstone) and everything newer.
	// That revision is what a read pinned between endRev and the key's next
	// change returns, such as the later pages of a paginated list, so a
	// newer revision above endRev does not make it removable.
	lastRecord, err := c.f.getLastAtOrBefore(tr, record.Key, c.endRev)
	if err != nil {
		return nil, false, err
	}

	if lastRecord == nil || lastRecord.Key.Rev != *rev || record.IsDelete {
		c.f.byKeyAndRevision.Delete(tr, &KeyAndRevision{Key: record.Key, Rev: *rev})
		if err := c.f.byRevision.Delete(tr, *rev); err != nil {
			return nil, false, err
		}
	}
	c.batchCompacted = *rev
	return c.f.byRevision.GetSubspace().Pack(tuple.Tuple{*rev, math.MaxInt64}), true, nil
}

// endBatch moves the compaction watermark in the transaction that removes the
// revisions below it. The watermark never moves back: a batch that is retried
// after it has committed, or a compaction to an already compacted revision,
// finds fewer revisions left to walk than the run that set it. Readers are
// told a revision is compacted from the watermark alone, so a lower one
// would hand out incomplete history without an error.
func (c *compactProcessor) endBatch(tr *fdb.Transaction, isLast bool) error {
	target := VersionstampToInt64(c.batchCompacted)
	if isLast {
		// everything up to the requested revision is compacted now, also
		// when no write sits exactly at it
		latestRevF, err := c.f.rev.GetLatestRev(tr)
		if err != nil {
			return err
		}
		latestRev, err := latestRevF.Get()
		if err != nil {
			return err
		}
		target = max(target, min(c.endRev, latestRev))
	}
	current, err := c.f.compactRev.Get(tr)
	if err != nil {
		return err
	}
	if target > VersionstampToInt64(current) {
		c.f.compactRev.Write(tr, int64ToVersionstamp(target))
	}
	return nil
}

func (c *compactProcessor) postBatch() {
}

func (c *compactProcessor) String() string {
	return fmt.Sprintf("compactProcessor{%s}", c.batchCompacted)
}

func (f *FDB) Compact(_ context.Context, endRev int64) (int64, error) {
	if UseSequentialId {
		return endRev, nil
	} else {
		begin, _ := f.byRevision.GetSubspace().FDBRangeKeySelectors()
		end := fdb.FirstGreaterThan(f.byRevision.GetSubspace().Pack(tuple.Tuple{int64ToVersionstamp(endRev)}))

		processor := newCompactProcessor(f, endRev)
		if err := processRange(f.db, fdb.SelectorRange{Begin: begin, End: end}, processor); err != nil {
			return 0, err
		}
		// the response carries the store revision, which compaction does
		// not change
		return f.latestRevision()
	}
}
