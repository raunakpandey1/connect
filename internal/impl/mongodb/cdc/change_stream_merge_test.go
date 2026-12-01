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
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
)

// fakeStep is one result of fakeStream.TryNext: an event, an empty poll that
// moves the post-batch token, an error, or a server-side close.
type fakeStep struct {
	event  bson.Raw
	token  bson.Raw
	err    error
	closed bool
}

// fakeStream is a changeStream that returns the steps the test sends, and
// blocks like an idle cursor when there are none.
type fakeStream struct {
	steps      chan fakeStep
	current    bson.Raw
	token      bson.Raw
	err        error
	closed     bool
	closeCalls atomic.Int32
	// waiting is 1 while TryNext blocks for a step.
	waiting atomic.Int32
}

func newFakeStream(token bson.Raw) *fakeStream {
	return &fakeStream{steps: make(chan fakeStep, 100), token: token}
}

func (f *fakeStream) TryNext(ctx context.Context) bool {
	f.waiting.Store(1)
	defer f.waiting.Store(0)
	select {
	case s := <-f.steps:
		switch {
		case s.event != nil:
			f.current = s.event
			f.token = s.event.Lookup("_id").Document()
			return true
		case s.err != nil:
			f.err = s.err
		case s.closed:
			f.closed = true
		default:
			f.token = s.token
		}
		return false
	case <-ctx.Done():
		f.err = ctx.Err()
		return false
	}
}

func (f *fakeStream) Current() bson.Raw           { return f.current }
func (f *fakeStream) ResumeToken() bson.Raw       { return f.token }
func (*fakeStream) RemainingBatchLength() int     { return 0 }
func (f *fakeStream) Err() error                  { return f.err }
func (f *fakeStream) Closed() bool                { return f.closed }
func (f *fakeStream) Close(context.Context) error { f.closeCalls.Add(1); return nil }

func (f *fakeStream) event(data, coll string) { f.steps <- fakeStep{event: changeEvent(data, coll)} }
func (f *fakeStream) poll(data string)        { f.steps <- fakeStep{token: resumeToken(data)} }

func resumeToken(data string) bson.Raw {
	raw, err := bson.Marshal(bson.D{{Key: "_data", Value: data}})
	if err != nil {
		panic(err)
	}
	return raw
}

func changeEvent(data, coll string) bson.Raw {
	raw, err := bson.Marshal(bson.D{
		{Key: "_id", Value: bson.D{{Key: "_data", Value: data}}},
		{Key: "operationType", Value: "insert"},
		{Key: "ns", Value: bson.D{{Key: "coll", Value: coll}}},
	})
	if err != nil {
		panic(err)
	}
	return raw
}

// The token _data values in these tests are KeyStrings: 82, then the cluster
// time T and I as 4 bytes each, then (for events) the transaction op index
// and more. Only their byte order matters to the merge.

// beforeAll is a post-batch token before every event in these tests.
const beforeAll = "820000000500000001"

func newTestMerge(t *testing.T, start bson.Raw, maxPending int, subs ...*fakeStream) *mergedChangeStream {
	t.Helper()
	streams := make([]changeStream, len(subs))
	for i, s := range subs {
		streams[i] = s
	}
	m, err := newMergedChangeStream(streams, start, maxPending)
	require.NoError(t, err)
	t.Cleanup(func() {
		// The fakes block until a step or a cancel, like an idle getMore that
		// never returns, so stop them at a deadline.
		ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
		defer cancel()
		_ = m.Close(ctx)
	})
	return m
}

// nextEvent calls TryNext until it returns an event, and returns the event's
// _data.
func nextEvent(t *testing.T, m *mergedChangeStream) string {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for !m.TryNext(ctx) {
		require.NoError(t, m.Err())
		require.False(t, m.Closed())
	}
	return m.Current().Lookup("_id", "_data").StringValue()
}

func resumeTokenData(m *mergedChangeStream) string {
	return m.ResumeToken().Lookup("_data").StringValue()
}

func TestMergedChangeStreamOrdersEventsAcrossStreams(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	orders.event("820000000A000000012B0204", "orders")
	orders.event("820000001E000000012B0204", "orders")
	users.event("8200000014000000012B0204", "users")
	orders.poll("8200000028000000010004")
	users.poll("8200000028000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
	assert.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
	assert.Equal(t, "820000001E000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamHoldsEventsUntilEveryStreamIsPastThem(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	orders.event("8200000014000000012B0204", "orders")
	users.poll("820000000F000000010004")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for resumeTokenData(m) != "820000000F000000010004" {
		require.False(t, m.TryNext(ctx), "users may still have an event before the orders event")
		require.NoError(t, m.Err())
	}

	users.poll("8200000019000000010004")
	assert.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamKeepsTransactionOrder(t *testing.T) {
	// One transaction: every event has the same cluster time, and the op index
	// (2B00, 2B02, 2B04) orders them. A post-batch token at that cluster time
	// sorts before all of them, so it releases none.
	stories := newFakeStream(resumeToken("820000000A00000001"))
	applicants := newFakeStream(resumeToken("820000000A00000001"))
	m := newTestMerge(t, nil, 10, stories, applicants)

	stories.event("820000000A000000012B0004", "stories")
	stories.event("820000000A000000012B0404", "stories")
	applicants.event("820000000A000000012B0204", "applicants")
	stories.poll("820000000B000000010004")
	applicants.poll("820000000B000000010004")

	assert.Equal(t, "820000000A000000012B0004", nextEvent(t, m))
	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
	assert.Equal(t, "820000000A000000012B0404", nextEvent(t, m))
}

func TestMergedChangeStreamSkipsEventsAtOrBeforeStart(t *testing.T) {
	// A stream that starts at the start token's cluster time delivers the
	// start event and its transaction peers again: the start is inclusive.
	orders := newFakeStream(resumeToken("820000000A00000001"))
	m := newTestMerge(t, resumeToken("8200000014000000012B0204"), 10, orders)

	orders.event("820000000A000000012B0204", "orders")
	orders.event("8200000014000000012B0204", "orders")
	orders.event("820000001E000000012B0204", "orders")
	orders.poll("8200000028000000010004")

	assert.Equal(t, "820000001E000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamResumeTokenNeverPrecedesStart(t *testing.T) {
	orders := newFakeStream(resumeToken("820000000A00000001"))
	m := newTestMerge(t, resumeToken("8200000014000000012B0204"), 10, orders)

	assert.Equal(t, "8200000014000000012B0204", resumeTokenData(m))
}

func TestMergedChangeStreamResumeToken(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	// Both orders events wait in the merge until users moves past them, so
	// one position update releases them as one batch.
	orders.event("820000000A000000012B0204", "orders")
	orders.event("8200000014000000012B0204", "orders")
	require.Eventually(t, func() bool { return len(m.updates) == 2 }, 5*time.Second, time.Millisecond)
	users.poll("820000001E000000010004")

	// Inside the batch, like the driver: the event just read.
	require.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
	require.Equal(t, 1, m.RemainingBatchLength())
	assert.Equal(t, "820000000A000000012B0204", resumeTokenData(m))

	// Past the batch: the lowest position of the sub-streams, here the orders
	// event, as orders has not polled past it yet.
	require.Equal(t, "8200000014000000012B0204", nextEvent(t, m))
	require.Equal(t, 0, m.RemainingBatchLength())
	assert.Equal(t, "8200000014000000012B0204", resumeTokenData(m))

	orders.poll("820000001E000000010004")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for resumeTokenData(m) != "820000001E000000010004" {
		require.False(t, m.TryNext(ctx))
		require.NoError(t, m.Err())
	}
}

func TestMergedChangeStreamEndsBatchesAtMaxPending(t *testing.T) {
	// Several sub-streams can release up to maxPending events each in one
	// step. The input sends one message batch per batch of the stream, so a
	// batch must not grow with the number of sub-streams.
	m := &mergedChangeStream{maxPending: 2, credits: []chan struct{}{make(chan struct{}, 5)}}
	for _, data := range []string{
		"820000000A000000012B0204",
		"8200000014000000012B0204",
		"820000001E000000012B0204",
		"8200000028000000012B0204",
		"8200000032000000012B0204",
	} {
		pos, err := newMergePosition(resumeToken(data))
		require.NoError(t, err)
		heap.Push(&m.pending, mergedEvent{pos: pos})
		m.credits[0] <- struct{}{}
	}
	var err error
	m.low, err = newMergePosition(resumeToken("8200000064000000010004"))
	require.NoError(t, err)

	var remaining []int
	var tokens []string
	for m.next() {
		remaining = append(remaining, m.RemainingBatchLength())
		tokens = append(tokens, resumeTokenData(m))
	}
	assert.Equal(t, []int{1, 0, 1, 0, 0}, remaining)
	// At a batch end with released events left, the position is the event
	// just read, not low, which is past the events not returned yet.
	assert.Equal(t, []string{
		"820000000A000000012B0204",
		"8200000014000000012B0204",
		"820000001E000000012B0204",
		"8200000028000000012B0204",
		"8200000064000000010004",
	}, tokens)
}

func TestMergedChangeStreamReturnsSubStreamError(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	errBoom := errors.New("boom")
	users.steps <- fakeStep{err: errBoom}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for m.Err() == nil {
		require.False(t, m.TryNext(ctx))
	}
	assert.ErrorIs(t, m.Err(), errBoom)
	assert.False(t, m.TryNext(ctx))
}

func TestMergedChangeStreamReportsServerSideClose(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)

	users.steps <- fakeStep{closed: true}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	for !m.Closed() {
		require.False(t, m.TryNext(ctx))
		require.NoError(t, m.Err())
	}
}

func TestMergedChangeStreamTryNextEndsWithContext(t *testing.T) {
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders)

	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	assert.False(t, m.TryNext(ctx))
	assert.ErrorIs(t, m.Err(), context.Canceled)
}

func TestMergedChangeStreamBoundsEventsHeldBack(t *testing.T) {
	// users holds the merge back at T=1, so orders events pile up. With room
	// for 2, orders hands over 2, reads a 3rd and waits.
	orders := newFakeStream(resumeToken("820000000100000001"))
	users := newFakeStream(resumeToken("820000000100000001"))
	m := newTestMerge(t, nil, 2, orders, users)

	events := []string{
		"820000000A000000012B0204",
		"8200000014000000012B0204",
		"820000001E000000012B0204",
		"8200000028000000012B0204",
		"8200000032000000012B0204",
	}
	for _, e := range events {
		orders.event(e, "orders")
	}
	require.Eventually(t, func() bool { return len(orders.steps) == 2 }, 5*time.Second, time.Millisecond)
	require.Never(t, func() bool { return len(orders.steps) < 2 }, 50*time.Millisecond, time.Millisecond)

	users.poll("8200000064000000010004")
	orders.poll("8200000064000000010004")
	for _, want := range events {
		require.Equal(t, want, nextEvent(t, m))
	}
}

func TestMergedChangeStreamReturnsEventsWithMaxPendingZero(t *testing.T) {
	// read_batch_size sets maxPending, and nothing stops a user from setting
	// it to 0.
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 0, orders)

	orders.event("820000000A000000012B0204", "orders")
	orders.poll("8200000028000000010004")

	assert.Equal(t, "820000000A000000012B0204", nextEvent(t, m))
}

func TestMergedChangeStreamCloseLetsPollsFinish(t *testing.T) {
	// The driver sends killCursors with the context of a TryNext it
	// interrupts, so a cancelled poll leaves its cursor on the server. Close
	// waits for the current poll to return instead.
	orders := newFakeStream(resumeToken(beforeAll))
	users := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders, users)
	require.Eventually(t, func() bool {
		return orders.waiting.Load() == 1 && users.waiting.Load() == 1
	}, 5*time.Second, time.Millisecond)

	closed := make(chan error, 1)
	go func() { closed <- m.Close(t.Context()) }()
	require.Never(t, func() bool { return len(closed) > 0 }, 50*time.Millisecond, time.Millisecond)

	orders.poll("820000000A000000010004")
	users.poll("820000000A000000010004")
	require.NoError(t, <-closed)
	assert.NoError(t, orders.Err())
	assert.NoError(t, users.Err())
	assert.Equal(t, int32(1), orders.closeCalls.Load())
	assert.Equal(t, int32(1), users.closeCalls.Load())
	require.NoError(t, m.Close(t.Context()))
	assert.Equal(t, int32(1), orders.closeCalls.Load())
}

func TestMergedChangeStreamCloseCancelsPollsAtDeadline(t *testing.T) {
	// The fake's poll returns only when cancelled, so Close returns only if
	// it cancels the poll at its deadline.
	orders := newFakeStream(resumeToken(beforeAll))
	m := newTestMerge(t, nil, 10, orders)

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	require.NoError(t, m.Close(ctx))
	assert.Equal(t, int32(1), orders.closeCalls.Load())
}

func TestMergePositionOrder(t *testing.T) {
	tests := []struct {
		name string
		a    bson.Raw
		b    bson.Raw
		want int
	}{
		{
			name: "later cluster time",
			a:    resumeToken("8200000014000000012B0204"),
			b:    resumeToken("820000000A000000012B0204"),
			want: 1,
		},
		{
			name: "earlier op index in one transaction",
			a:    resumeToken("820000000A000000012B0204"),
			b:    resumeToken("820000000A000000012B0404"),
			want: -1,
		},
		{
			name: "post-batch token before events at its cluster time",
			a:    resumeToken("820000000A00000001"),
			b:    resumeToken("820000000A000000012B0004"),
			want: -1,
		},
		{
			name: "hex case does not matter",
			a:    resumeToken("820000000A000000012B0204"),
			b:    resumeToken("820000000a000000012b0204"),
			want: 0,
		},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			a, err := newMergePosition(tc.a)
			require.NoError(t, err)
			b, err := newMergePosition(tc.b)
			require.NoError(t, err)
			assert.Equal(t, tc.want, bytes.Compare(a.keyString, b.keyString))
		})
	}
}
