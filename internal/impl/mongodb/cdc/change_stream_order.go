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
	"fmt"
	"slices"

	"go.mongodb.org/mongo-driver/v2/bson"
)

// mergeOrder puts the events of the sub-streams of a mergedChangeStream in
// resume token order, which is the order a database-level stream returns
// them in, transactions that span collections included: a token's KeyString
// starts with the cluster time and then the transaction op index.
//
// It holds an event until every sub-stream is past it, as proven by a later
// event or post-batch resume token of that sub-stream, and then releases it.
// It is synchronous: mergedChangeStream feeds it what its poll goroutines
// read, on the goroutine that calls TryNext.
type mergeOrder struct {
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
	// order, that next has not returned yet. next takes the next batch from
	// pending once it is empty, so a batch does not grow with the number of
	// sub-streams that release events at once.
	ready []mergedEvent
	// last is the event next returned last.
	last       mergedEvent
	maxPending int
}

// newMergeOrder orders the events of len(opening) sub-streams. start is the
// position to resume after, nil on a first start. opening[i] is the token
// sub-stream i opened at, nil if the server sent none. maxPending is the
// most events one batch holds.
func newMergeOrder(start bson.Raw, opening []bson.Raw, maxPending int) (*mergeOrder, error) {
	o := &mergeOrder{
		positions:  make([]mergePosition, len(opening)),
		maxPending: max(maxPending, 1),
	}
	if start != nil {
		var err error
		if o.start, err = newMergePosition(slices.Clone(start)); err != nil {
			return nil, fmt.Errorf("parsing start position: %w", err)
		}
	}
	for i, token := range opening {
		if token == nil {
			continue
		}
		if _, err := o.record(i, slices.Clone(token)); err != nil {
			return nil, err
		}
	}
	o.advanceLow()
	return o, nil
}

// addEvent adds an event of sub-stream sub, whose _id is token. It reports
// whether low moved, and whether the event was dropped because it is at or
// before the start.
func (o *mergeOrder) addEvent(sub int, raw, token bson.Raw) (moved, dropped bool, err error) {
	pos, err := o.record(sub, token)
	if err != nil {
		return false, false, err
	}
	if dropped = !pos.after(o.start); !dropped {
		heap.Push(&o.pending, mergedEvent{sub: sub, pos: pos, raw: raw})
	}
	return o.advanceLow(), dropped, nil
}

// addPosition adds the post-batch resume token of an empty poll of
// sub-stream sub. It reports whether low moved.
func (o *mergeOrder) addPosition(sub int, token bson.Raw) (moved bool, err error) {
	if _, err := o.record(sub, token); err != nil {
		return false, err
	}
	return o.advanceLow(), nil
}

// record parses token and makes it the position of sub-stream sub, if it is
// later.
func (o *mergeOrder) record(sub int, token bson.Raw) (mergePosition, error) {
	pos, err := newMergePosition(token)
	if err != nil {
		return mergePosition{}, fmt.Errorf("parsing change stream %d position: %w", sub, err)
	}
	if pos.after(o.positions[sub]) {
		o.positions[sub] = pos
	}
	return pos, nil
}

// advanceLow moves low to the lowest sub-stream position, which releases the
// pending events at or before it. It reports whether low moved.
func (o *mergeOrder) advanceLow() bool {
	var low mergePosition
	for _, p := range o.positions {
		if p.isZero() {
			// A sub-stream without a position may still return any event.
			return false
		}
		if low.isZero() || low.after(p) {
			low = p
		}
	}
	if !low.after(o.low) {
		return false
	}
	o.low = low
	return true
}

// released reports whether a pending event is at or before low.
func (o *mergeOrder) released() bool {
	return o.pending.Len() > 0 && !o.pending[0].pos.after(o.low)
}

// next makes the next released event current, if any, and returns its
// sub-stream.
func (o *mergeOrder) next() (sub int, ok bool) {
	if len(o.ready) == 0 {
		for len(o.ready) < o.maxPending && o.released() {
			o.ready = append(o.ready, heap.Pop(&o.pending).(mergedEvent))
		}
		if len(o.ready) == 0 {
			return 0, false
		}
	}
	o.last = o.ready[0]
	// Clear the slot and drop a drained array, so that the array does not
	// keep returned events alive.
	o.ready[0] = mergedEvent{}
	o.ready = o.ready[1:]
	if len(o.ready) == 0 {
		o.ready = nil
	}
	return o.last.sub, true
}

// current is the event next returned last.
func (o *mergeOrder) current() bson.Raw { return o.last.raw }

// resumeToken is the current event's token while released events remain, as
// the driver's is inside a batch. Past them it is low, the merged post-batch
// position, but never before the start or the current event.
func (o *mergeOrder) resumeToken() bson.Raw {
	pos := o.start
	if o.last.pos.after(pos) {
		pos = o.last.pos
	}
	if len(o.ready) == 0 && !o.released() && o.low.after(pos) {
		pos = o.low
	}
	return pos.token
}

// remaining is the number of events left in the current batch.
func (o *mergeOrder) remaining() int { return len(o.ready) }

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
