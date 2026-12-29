package fdb

import (
	"github.com/apple/foundationdb/bindings/go/src/fdb"
	"github.com/apple/foundationdb/bindings/go/src/fdb/directory"
	"github.com/apple/foundationdb/bindings/go/src/fdb/subspace"
	"github.com/apple/foundationdb/bindings/go/src/fdb/tuple"
)

type RevisionSubspace struct {
	subspace   subspace.Subspace
	byRevision *ByRevisionSubspace
	compactRev *CompactRevisionSubspace
}

func CreateRevisionSubspace(directory directory.DirectorySubspace, byRevision *ByRevisionSubspace, compactRev *CompactRevisionSubspace) *RevisionSubspace {
	if UseSequentialId {
		return &RevisionSubspace{subspace: directory.Sub("latestRev")}
	} else {
		return &RevisionSubspace{byRevision: byRevision, compactRev: compactRev}
	}
}

func (s *RevisionSubspace) IncrementAndGet(tr *fdb.Transaction) (tuple.Versionstamp, fdb.FutureKey, error) {
	if UseSequentialId {
		value, err := tr.Get(s.subspace).Get()
		if err != nil {
			return int64ToVersionstamp(-1), nil, err
		}
		id := int64(1)
		if value != nil {
			if t, err := tuple.Unpack(value); err != nil {
				return int64ToVersionstamp(-1), nil, err
			} else {
				id = t[0].(int64)
			}
		}
		id++
		tr.Set(s.subspace, tuple.Tuple{id}.Pack())
		versionstamp := int64ToVersionstamp(id)
		return versionstamp, ConstKeyFuture{versionstamp}, nil
	} else {
		return tuple.IncompleteVersionstamp(0), tr.GetVersionstamp(), nil
	}
}

// GetLatestRev returns the revision of the newest write committed to this
// directory, as seen by tr. Like etcd's store revision it only advances on
// writes. The transaction's read version is not used: it advances with time
// and with writes to other directories of the same cluster, so a revision
// taken from it would never be one a watcher has been sent, and kine sends
// watch progress notifications only for such revisions.
func (s *RevisionSubspace) GetLatestRev(tr *fdb.Transaction) (fdb.FutureInt64, error) {
	if UseSequentialId {
		return s.lastSequentialId(tr)
	}
	// The newest write is the last key of the revision log. Compaction removes
	// a tombstone that sits at the tail and records it in the compaction
	// watermark, so the maximum of the two never goes backwards. Snapshot
	// reads: writers call this too, and a conflict range on the tail of the
	// log would make every write conflict with every other one.
	_, end := s.byRevision.GetSubspace().FDBRangeKeySelectors()
	return latestRevFuture{
		byRevision: s.byRevision.GetSubspace(),
		tail:       tr.Snapshot().GetKey(fdb.LastLessThan(end.FDBKeySelector().Key)),
		compact:    tr.Snapshot().Get(s.compactRev.subspace),
	}, nil
}

// emptyStoreRevision is reported before the first write, as the sequential
// test mode does.
const emptyStoreRevision = 1

type latestRevFuture struct {
	byRevision subspace.Subspace
	tail       fdb.FutureKey
	compact    fdb.FutureByteSlice
}

func (l latestRevFuture) Get() (int64, error) {
	rev := int64(0)
	tailKey, err := l.tail.Get()
	if err != nil {
		return 0, err
	}
	// an empty log resolves to a key of whatever precedes it in the keyspace
	if l.byRevision.Contains(tailKey) {
		t, err := l.byRevision.Unpack(tailKey)
		if err != nil {
			return 0, err
		}
		rev = VersionstampToInt64(t[0].(tuple.Versionstamp))
	}
	value, err := l.compact.Get()
	if err != nil {
		return 0, err
	}
	if value != nil {
		t, err := tuple.Unpack(value)
		if err != nil {
			return 0, err
		}
		rev = max(rev, VersionstampToInt64(t[0].(tuple.Versionstamp)))
	}
	if rev == 0 {
		return emptyStoreRevision, nil
	}
	return rev, nil
}

func (l latestRevFuture) MustGet() int64 {
	rev, err := l.Get()
	if err != nil {
		panic(err)
	}
	return rev
}

func (l latestRevFuture) BlockUntilReady() {
	l.tail.BlockUntilReady()
	l.compact.BlockUntilReady()
}

func (l latestRevFuture) IsReady() bool { return l.tail.IsReady() && l.compact.IsReady() }

func (l latestRevFuture) Cancel() {
	l.tail.Cancel()
	l.compact.Cancel()
}

func (s *RevisionSubspace) lastSequentialId(tr *fdb.Transaction) (fdb.FutureInt64, error) {
	value, err := tr.Get(s.subspace).Get()
	if err != nil {
		return ConstInt64Future{-1}, err
	}
	if value == nil {
		return ConstInt64Future{1}, nil
	}
	t, err := tuple.Unpack(value)
	if err != nil {
		return ConstInt64Future{-1}, err
	}

	return ConstInt64Future{t[0].(int64)}, nil
}

type PackKey = func(t tuple.Tuple) (fdb.Key, error)
type SetValue = func(fdb.KeyConvertible, []byte)

func GetWriteOps(tr *fdb.Transaction, subspace subspace.Subspace) (PackKey, SetValue) {
	if UseSequentialId {
		return func(t tuple.Tuple) (fdb.Key, error) {
			return subspace.Pack(t), nil
		}, tr.Set
	} else {
		return subspace.PackWithVersionstamp, tr.SetVersionstampedKey
	}
}
