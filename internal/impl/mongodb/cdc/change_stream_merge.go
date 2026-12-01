// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"github.com/Jeffail/shutdown"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// mergedChangeStream is one changeStream made of one sub-stream per
// collection. A collection-level stream needs find and changeStream only on
// its collection, where a database-level stream needs them on the whole
// database.
//
// It returns the events of all sub-streams in the order mergeOrder gives,
// which is the order of a database-level stream. An event is held until
// every sub-stream is past it, so it can wait for up to the sub-streams'
// maxAwaitTime, the time an idle sub-stream takes to report a new position.
//
// One goroutine per sub-stream polls it, because an empty poll blocks for
// maxAwaitTime and polling the sub-streams in turn would add those waits up.
// Every other method runs on the caller's goroutine, which must be one
// goroutine at a time, as for *mongo.ChangeStream.
type mergedChangeStream struct {
	subs    []changeStream
	updates chan streamUpdate
	// credits[i] holds one value per event of sub-stream i in the merge, from
	// its poll until order returns or drops it. Its capacity bounds the events
	// a sub-stream buffers while another one holds the merge back. The
	// sub-stream that holds the merge back has no event in the merge, so it
	// never waits for a credit.
	credits []chan struct{}
	order   *mergeOrder
	// polled records the sub-streams with an empty poll since TryNext last
	// returned false, so that idle sub-streams make TryNext return false
	// about once per maxAwaitTime instead of once per sub-stream.
	polled []bool
	err    error
	closed bool

	// shutSig stops the goroutines, and reports when they all returned. A
	// soft stop ends them after their current poll. A hard stop also
	// interrupts the poll, which Close does only at its deadline: the driver
	// then sends killCursors with the cancelled context, so the cursor stays
	// on the server until it times out.
	shutSig   *shutdown.Signaller
	closeOnce sync.Once
	closeErr  error
}

// streamUpdate is what a sub-stream's goroutine sends for each poll.
type streamUpdate struct {
	sub int
	// event is the change event, nil for an empty poll.
	event bson.Raw
	// token is the event's _id, or the post-batch resume token.
	token  bson.Raw
	err    error
	closed bool
}

// newMergedChangeStream merges subs and drops their events at or before
// start. start is nil on a first start. maxPending is the number of events a
// sub-stream may buffer in the merge, and the most events one batch holds. On
// success the merge owns subs, and its Close closes them. On error the caller
// still owns them.
func newMergedChangeStream(subs []changeStream, start bson.Raw, maxPending int) (*mergedChangeStream, error) {
	// At least 1: a poll takes a credit before it hands an event over, so
	// with none it would block on its first event.
	maxPending = max(maxPending, 1)
	opening := make([]bson.Raw, len(subs))
	for i, s := range subs {
		// The token of the opening aggregate, if the server sent one.
		opening[i] = s.ResumeToken()
	}
	order, err := newMergeOrder(start, opening, maxPending)
	if err != nil {
		return nil, err
	}
	m := &mergedChangeStream{
		subs:    subs,
		updates: make(chan streamUpdate, len(subs)),
		credits: make([]chan struct{}, len(subs)),
		order:   order,
		polled:  make([]bool, len(subs)),
	}
	for i := range subs {
		m.credits[i] = make(chan struct{}, maxPending)
	}

	m.shutSig = shutdown.NewSignaller()
	// The hard stop that Close always triggers ends this context.
	ctx, _ := m.shutSig.HardStopCtx(context.Background())
	var wg sync.WaitGroup
	for i := range subs {
		wg.Go(func() { m.poll(ctx, i) })
	}
	go func() {
		wg.Wait()
		m.shutSig.TriggerHasStopped()
	}()
	return m, nil
}

func (m *mergedChangeStream) poll(ctx context.Context, i int) {
	s := m.subs[i]
	for {
		select {
		case <-m.shutSig.SoftStopChan():
			return
		default:
		}
		var u streamUpdate
		switch {
		case s.TryNext(ctx):
			raw := slices.Clone(s.Current())
			token, ok := raw.Lookup("_id").DocumentOK()
			if !ok {
				u = streamUpdate{sub: i, err: errors.New("change event has no resume token"), closed: true}
				break
			}
			select {
			case m.credits[i] <- struct{}{}:
			case <-m.shutSig.SoftStopChan():
				return
			}
			u = streamUpdate{sub: i, event: raw, token: token}
		case s.Err() != nil || s.Closed():
			u = streamUpdate{sub: i, err: s.Err(), closed: true}
		default:
			u = streamUpdate{sub: i, token: slices.Clone(s.ResumeToken())}
		}
		select {
		case m.updates <- u:
		case <-m.shutSig.SoftStopChan():
			return
		}
		if u.closed {
			return
		}
	}
}

// TryNext reports whether an event is available as Current. It returns false
// when the merged position moved without a new event, when every sub-stream
// had an empty poll, or when the stream ended.
func (m *mergedChangeStream) TryNext(ctx context.Context) bool {
	if m.err != nil {
		return false
	}
	if m.next() {
		return true
	}
	if m.closed {
		return false
	}
	for {
		select {
		case u := <-m.updates:
			moved := m.apply(u)
			if m.err != nil {
				return false
			}
			if m.next() {
				return true
			}
			if m.closed || moved || !slices.Contains(m.polled, false) {
				clear(m.polled)
				return false
			}
		case <-ctx.Done():
			// Like the driver: a cancelled context ends the stream.
			m.err = ctx.Err()
			return false
		}
	}
}

// next makes the next released event Current, if any, and returns its credit.
func (m *mergedChangeStream) next() bool {
	sub, ok := m.order.next()
	if ok {
		<-m.credits[sub]
	}
	return ok
}

// apply records u and reports whether the merged position moved.
func (m *mergedChangeStream) apply(u streamUpdate) bool {
	switch {
	case u.closed:
		if u.err != nil {
			m.err = fmt.Errorf("reading change stream %d: %w", u.sub, u.err)
		}
		m.closed = true
		return false
	case u.event == nil:
		m.polled[u.sub] = true
		moved, err := m.order.addPosition(u.sub, u.token)
		m.err = err
		return moved
	default:
		moved, dropped, err := m.order.addEvent(u.sub, u.event, u.token)
		if dropped {
			<-m.credits[u.sub]
		}
		m.err = err
		return moved
	}
}

func (m *mergedChangeStream) Current() bson.Raw { return m.order.current() }

// ResumeToken is the position mergeOrder reports: the current event's token
// inside a batch, as the driver's is, and the merged post-batch position past
// it.
func (m *mergedChangeStream) ResumeToken() bson.Raw { return m.order.resumeToken() }

func (m *mergedChangeStream) RemainingBatchLength() int { return m.order.remaining() }

func (m *mergedChangeStream) Err() error { return m.err }

// Closed reports whether a sub-stream was closed by the server. The merge
// cannot order events past a sub-stream that ended, so it ends too.
func (m *mergedChangeStream) Closed() bool { return m.closed }

// Close stops the goroutines and closes every sub-stream. It waits for the
// current polls to return, up to maxAwaitTime, so that each sub-stream can
// kill its cursor, and interrupts them when ctx is done.
func (m *mergedChangeStream) Close(ctx context.Context) error {
	m.closeOnce.Do(func() {
		m.shutSig.TriggerSoftStop()
		select {
		case <-m.shutSig.HasStoppedChan():
		case <-ctx.Done():
			m.shutSig.TriggerHardStop()
			<-m.shutSig.HasStoppedChan()
		}
		// Ends the context of the polls, which have all returned.
		m.shutSig.TriggerHardStop()
		var errs []error
		for _, s := range m.subs {
			errs = append(errs, s.Close(ctx))
		}
		m.closeErr = errors.Join(errs...)
	})
	return m.closeErr
}
