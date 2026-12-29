package fdb

import (
	"context"
	"strings"

	"github.com/k3s-io/kine/pkg/server"
)

// rangeOf turns "the keys under prefix that sort after startKey" (or the
// single key, for a prefix without a trailing slash) into the etcd range the
// apiserver sends for it.
func rangeOf(prefix, startKey string) (key, end string) {
	if !strings.HasSuffix(prefix, "/") {
		return prefix, ""
	}
	end = prefix[:len(prefix)-1] + "0"
	if startKey <= prefix {
		return prefix, end
	}
	return startKey + "\x00", end
}

func listPrefix(ctx context.Context, f server.Backend, prefix, startKey string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	key, end := rangeOf(prefix, startKey)
	return f.List(ctx, key, end, limit, revision, keysOnly)
}

func countPrefix(ctx context.Context, f server.Backend, prefix, startKey string, revision int64) (int64, int64, error) {
	key, end := rangeOf(prefix, startKey)
	return f.Count(ctx, key, end, revision)
}

// rangeWatch is a backend watch narrowed to a key range, the way kine narrows
// it for each watcher.
type rangeWatch struct {
	CurrentRevision int64
	CompactRevision int64
	Events          <-chan []*server.Event
	Errorc          <-chan error
}

func watchRange(ctx context.Context, f server.Backend, prefix string, revision int64) rangeWatch {
	key, end := rangeOf(prefix, prefix)
	wr := f.Watch(ctx, revision)
	events := make(chan []*server.Event, 100)
	go func() {
		defer close(events)
		for batch := range wr.Eventc {
			var filtered []*server.Event
			for _, event := range batch.Events {
				if event.InRange(key, end) && event.KV.ModRevision >= revision {
					filtered = append(filtered, event)
				}
			}
			if len(filtered) > 0 {
				events <- filtered
			}
		}
	}()
	return rangeWatch{
		CurrentRevision: wr.CurrentRevision,
		CompactRevision: wr.CompactRevision,
		Events:          events,
		Errorc:          wr.Errorc,
	}
}
