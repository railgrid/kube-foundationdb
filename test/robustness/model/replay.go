// Copyright 2023 The etcd Authors
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package model

import (
	"fmt"
	"go.etcd.io/etcd/tests/v3/robustness/model"
	"maps"
	"slices"

	"github.com/anishathalye/porcupine"
)

func NewReplayFromOperations(ops []porcupine.Operation) *EtcdReplay {
	requests := []model.EtcdRequest{}
	for _, op := range ops {
		requests = append(requests, op.Input.(model.EtcdRequest))
	}
	return NewReplay(requests)
}

func NewReplay(persistedRequests []model.EtcdRequest) *EtcdReplay {
	keys := keysFromRequests(persistedRequests)
	state := freshEtcdState(keys)
	// Padding for index 0 and 1, so the index matches the revision.
	revisionToEtcdState := []EtcdState{state, state}
	var events []model.PersistedEvent
	for _, request := range persistedRequests {
		newState, response := state.Step(request)
		if state.Revision != newState.Revision {
			revisionToEtcdState = append(revisionToEtcdState, newState)
		}
		events = append(events, toWatchEvents(&state, request, response)...)
		state = newState
	}
	return &EtcdReplay{
		revisionToEtcdState: revisionToEtcdState,
		Events:              events,
		PersistedRequests:   persistedRequests,
	}
}

type EtcdReplay struct {
	revisionToEtcdState []EtcdState
	Events              []model.PersistedEvent
	PersistedRequests   []model.EtcdRequest
}

func (r *EtcdReplay) StateForRevision(revision int64) (EtcdState, error) {
	if int(revision) >= len(r.revisionToEtcdState) {
		return EtcdState{}, fmt.Errorf("requested revision %d, higher than observed in replay %d", revision, len(r.revisionToEtcdState)-1)
	}
	return r.revisionToEtcdState[revision], nil
}

func (r *EtcdReplay) EventsForWatch(watch model.WatchRequest) (events []model.PersistedEvent) {
	for _, e := range r.Events {
		if e.Revision < watch.Revision || !e.Match(watch) {
			continue
		}
		events = append(events, e)
	}
	return events
}

func toWatchEvents(prevState *EtcdState, request model.EtcdRequest, response model.MaybeEtcdResponse) (events []model.PersistedEvent) {
	if response.Error != "" {
		return events
	}

	switch request.Type {
	case model.Txn:
		var ops []model.EtcdOperation
		if response.Txn.Failure {
			ops = request.Txn.OperationsOnFailure
		} else {
			ops = request.Txn.OperationsOnSuccess
		}
		for i, op := range ops {
			switch op.Type {
			case model.RangeOperation:
			case model.DeleteOperation:
				e := model.PersistedEvent{
					Event: model.Event{
						Type: op.Type,
						Key:  op.Delete.Key,
					},
					Revision: response.Revision,
				}
				if response.Txn.Results[i].Deleted != 0 {
					events = append(events, e)
				}
			case model.PutOperation:
				leaseExists := prevState.leaseExists(op.Put.LeaseID)
				if op.Put.LeaseID != 0 && !leaseExists {
					break
				}

				e := model.PersistedEvent{
					Event: model.Event{
						Type:  op.Type,
						Key:   op.Put.Key,
						Value: op.Put.Value,
					},
					Revision: response.Revision,
				}
				if _, ok := prevState.GetValue(op.Put.Key); !ok {
					e.IsCreate = true
				}
				events = append(events, e)
			default:
				panic(fmt.Sprintf("unsupported operation type: %v", op))
			}
		}
	case model.LeaseRevoke:
		for _, key := range prevState.leaseKeys(request.LeaseRevoke.LeaseID) {
			e := model.PersistedEvent{
				Event: model.Event{
					Type: model.DeleteOperation,
					Key:  key,
				},
				Revision: response.Revision,
			}
			events = append(events, e)
		}
	}
	return events
}

func ModelKeys(operations []porcupine.Operation) []string {
	requests := []model.EtcdRequest{}
	for _, op := range operations {
		requests = append(requests, op.Input.(model.EtcdRequest))
	}
	return keysFromRequests(requests)
}

func keysFromRequests(requests []model.EtcdRequest) []string {
	keysMap := map[string]bool{}
	for _, request := range requests {
		switch request.Type {
		case model.Range:
			keysMap[request.Range.Start] = true
			if request.Range.End != "" {
				keysMap[request.Range.End] = true
			}
		case model.Txn:
			for _, op := range slices.Concat(request.Txn.OperationsOnSuccess, request.Txn.OperationsOnFailure) {
				switch op.Type {
				case model.RangeOperation:
					keysMap[op.Range.Start] = true
					if op.Range.End != "" {
						keysMap[op.Range.End] = true
					}
				case model.PutOperation:
					keysMap[op.Put.Key] = true
				case model.DeleteOperation:
					keysMap[op.Delete.Key] = true
				}
			}
		}
	}
	keys := slices.Collect(maps.Keys(keysMap))
	slices.Sort(keys)
	return keys
}
