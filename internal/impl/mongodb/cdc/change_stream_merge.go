// Copyright 2026 Redpanda Data, Inc.
//
// Licensed as a Redpanda Enterprise file under the Redpanda Community
// License (the "License"); you may not use this file except in compliance with
// the License. You may obtain a copy of the License at
//
// https://github.com/redpanda-data/connect/v4/blob/main/licenses/rcl.md

package cdc

import (
	"bytes"
	"container/heap"
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mergedChangeStream is one changeStream made of one sub-stream per
// collection. A collection-level stream needs find and changeStream only on
// its collection, where a database-level stream needs them on the whole
// database.
//
// It returns the events of all sub-streams in resume token order, which is
// the order a database-level stream returns them in, transactions that span
// collections included: a token's KeyString starts with the cluster time and
// then the transaction op index. An event is held until every sub-stream is
// past it, as proven by a later event or post-batch resume token. So an event
// can wait for up to the sub-streams' maxAwaitTime, the time an idle
// sub-stream takes to report a new position.
//
// One goroutine per sub-stream polls it, because an empty poll blocks for
// maxAwaitTime and polling the sub-streams in turn would add those waits up.
// Every other method runs on the caller's goroutine, which must be one
// goroutine at a time, as for *mongo.ChangeStream.
type mergedChangeStream struct {
	subs    []changeStream
	updates chan streamUpdate
	// credits[i] holds one value per event of sub-stream i in the merge. Its
	// capacity bounds the events a sub-stream buffers while another one holds
	// the merge back. The sub-stream that holds the merge back has no event
	// in the merge, so it never waits for a credit.
	credits []chan struct{}
	// maxPending is the capacity of each credits channel, and the most events
	// one batch of the merge holds.
	maxPending int
	// stop ends the goroutines after their current poll. cancel also
	// interrupts the poll, which Close does only at its deadline: the driver
	// then sends killCursors with the cancelled context, so the cursor stays
	// on the server until it times out.
	stop      chan struct{}
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	closeOnce sync.Once
	closeErr  error

	// start is the position the merge resumes after: events at or before it
	// are dropped. The sub-streams start at its cluster time, which is
	// inclusive, so they return it and its transaction peers again.
	start mergePosition
	// positions[i] is the position sub-stream i is through: its last event or
	// post-batch resume token. Zero until the sub-stream reports one.
	positions []mergePosition
	// low is the lowest of positions: no sub-stream can still return an event
	// at or before it, so the pending events at or before it are released.
	low     mergePosition
	pending mergeHeap
	// ready is the current batch: up to maxPending released events, in
	// order, that TryNext has not returned yet. next takes the next batch from
	// pending once it is empty, so a batch does not grow with the number of
	// sub-streams that release events at once.
	ready   []mergedEvent
	current mergedEvent
	// polled records the sub-streams with an empty poll since TryNext last
	// returned false, so that idle sub-streams make TryNext return false
	// about once per maxAwaitTime instead of once per sub-stream.
	polled []bool
	err    error
	closed bool
}

// mergePosition is a resume token and its KeyString, which orders it. The
// zero value sorts before every token.
type mergePosition struct {
	token     bson.Raw
	keyString []byte
}

func newMergePosition(token bson.Raw) (mergePosition, error) {
	keyString, err := resumeTokenKeyString(token)
	if err != nil {
		return mergePosition{}, err
	}
	return mergePosition{token: token, keyString: keyString}, nil
}

func (p mergePosition) isZero() bool { return p.keyString == nil }

func (p mergePosition) after(o mergePosition) bool {
	return bytes.Compare(p.keyString, o.keyString) > 0
}

// mergedEvent is a change event of sub-stream sub, positioned by its token.
type mergedEvent struct {
	sub int
	pos mergePosition
	raw bson.Raw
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

type mergeHeap []mergedEvent

func (h mergeHeap) Len() int           { return len(h) }
func (h mergeHeap) Less(i, j int) bool { return h[j].pos.after(h[i].pos) }
func (h mergeHeap) Swap(i, j int)      { h[i], h[j] = h[j], h[i] }
func (h *mergeHeap) Push(x any)        { *h = append(*h, x.(mergedEvent)) }

func (h *mergeHeap) Pop() any {
	old := *h
	e := old[len(old)-1]
	*h = old[:len(old)-1]
	return e
}

// newMergedChangeStream merges subs and drops their events at or before
// start. start is nil on a first start. maxPending is the number of events a
// sub-stream may buffer in the merge. On success the merge owns subs, and its
// Close closes them. On error the caller still owns them.
func newMergedChangeStream(subs []changeStream, start bson.Raw, maxPending int) (*mergedChangeStream, error) {
	m := &mergedChangeStream{
		subs:       subs,
		updates:    make(chan streamUpdate, len(subs)),
		maxPending: max(maxPending, 1),
		credits:    make([]chan struct{}, len(subs)),
		positions:  make([]mergePosition, len(subs)),
		polled:     make([]bool, len(subs)),
	}
	if start != nil {
		var err error
		if m.start, err = newMergePosition(slices.Clone(start)); err != nil {
			return nil, fmt.Errorf("parsing start position: %w", err)
		}
	}
	for i, s := range subs {
		// The token of the opening aggregate, if the server sent one.
		if token := s.ResumeToken(); token != nil {
			pos, err := newMergePosition(slices.Clone(token))
			if err != nil {
				return nil, fmt.Errorf("parsing change stream %d position: %w", i, err)
			}
			m.positions[i] = pos
		}
		// At least 1: a poll takes a credit before it hands an event over, so
		// with none it would block on its first event.
		m.credits[i] = make(chan struct{}, m.maxPending)
	}
	m.advanceLow()

	ctx, cancel := context.WithCancel(context.Background())
	m.stop, m.cancel = make(chan struct{}), cancel
	for i := range subs {
		m.wg.Add(1)
		go m.poll(ctx, i)
	}
	return m, nil
}

func (m *mergedChangeStream) poll(ctx context.Context, i int) {
	defer m.wg.Done()
	s := m.subs[i]
	for {
		select {
		case <-m.stop:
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
			case <-m.stop:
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
		case <-m.stop:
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

// next makes the next released event Current, if any.
func (m *mergedChangeStream) next() bool {
	if len(m.ready) == 0 {
		for len(m.ready) < m.maxPending && m.released() {
			m.ready = append(m.ready, heap.Pop(&m.pending).(mergedEvent))
		}
		if len(m.ready) == 0 {
			return false
		}
	}
	m.current = m.ready[0]
	// Clear the slot and drop a drained array, so that the array does not
	// keep returned events alive.
	m.ready[0] = mergedEvent{}
	m.ready = m.ready[1:]
	if len(m.ready) == 0 {
		m.ready = nil
	}
	<-m.credits[m.current.sub]
	return true
}

// apply records u and reports whether low moved.
func (m *mergedChangeStream) apply(u streamUpdate) bool {
	if u.closed {
		if u.err != nil {
			m.err = fmt.Errorf("reading change stream %d: %w", u.sub, u.err)
		}
		m.closed = true
		return false
	}
	pos, err := newMergePosition(u.token)
	if err != nil {
		m.err = fmt.Errorf("parsing change stream %d position: %w", u.sub, err)
		return false
	}
	switch {
	case u.event == nil:
		m.polled[u.sub] = true
	case !pos.after(m.start):
		<-m.credits[u.sub]
	default:
		heap.Push(&m.pending, mergedEvent{sub: u.sub, pos: pos, raw: u.event})
	}
	if pos.after(m.positions[u.sub]) {
		m.positions[u.sub] = pos
	}
	return m.advanceLow()
}

// advanceLow moves low to the lowest sub-stream position, which releases the
// pending events at or before it. It reports whether low moved.
func (m *mergedChangeStream) advanceLow() bool {
	var low mergePosition
	for _, p := range m.positions {
		if p.isZero() {
			// A sub-stream without a position may still return any event.
			return false
		}
		if low.isZero() || low.after(p) {
			low = p
		}
	}
	if !low.after(m.low) {
		return false
	}
	m.low = low
	return true
}

// released reports whether a pending event is at or before low.
func (m *mergedChangeStream) released() bool {
	return m.pending.Len() > 0 && !m.pending[0].pos.after(m.low)
}

func (m *mergedChangeStream) Current() bson.Raw { return m.current.raw }

// ResumeToken is the current event's token while released events remain, as
// the driver's is inside a batch. Past them it is low, the merged post-batch
// position, but never before the start or the current event.
func (m *mergedChangeStream) ResumeToken() bson.Raw {
	pos := m.start
	if m.current.pos.after(pos) {
		pos = m.current.pos
	}
	if len(m.ready) == 0 && !m.released() && m.low.after(pos) {
		pos = m.low
	}
	return pos.token
}

func (m *mergedChangeStream) RemainingBatchLength() int { return len(m.ready) }

func (m *mergedChangeStream) Err() error { return m.err }

// Closed reports whether a sub-stream was closed by the server. The merge
// cannot order events past a sub-stream that ended, so it ends too.
func (m *mergedChangeStream) Closed() bool { return m.closed }

// Close stops the goroutines and closes every sub-stream. It waits for the
// current polls to return, up to maxAwaitTime, so that each sub-stream can
// kill its cursor, and interrupts them when ctx is done.
func (m *mergedChangeStream) Close(ctx context.Context) error {
	m.closeOnce.Do(func() {
		close(m.stop)
		stopped := make(chan struct{})
		go func() {
			m.wg.Wait()
			close(stopped)
		}()
		select {
		case <-stopped:
		case <-ctx.Done():
			m.cancel()
			<-stopped
		}
		defer m.cancel()
		var errs []error
		for _, s := range m.subs {
			errs = append(errs, s.Close(ctx))
		}
		m.closeErr = errors.Join(errs...)
	})
	return m.closeErr
}
