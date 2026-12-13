package imap2

import (
	"strconv"
	"testing"

	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueDiscard(t *testing.T) {
	q := &updateQueue{}
	assert.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))
	q.discard()
	assert.Empty(t, snapshot(q))
}

// snapshot copies the queue in order. These tests drive no second goroutine, so
// the copy is not needed for safety today; taking the lock keeps the helpers
// from depending on that.
func snapshot(q *updateQueue) []backend.Update {
	q.lock.Lock()
	defer q.lock.Unlock()
	return append([]backend.Update(nil), q.upds...)
}

// seqNums returns the sequence numbers of q.upds in queue order. Every queued
// update must be an expunge, otherwise the ordering assertions below would
// silently skip entries.
func seqNums(t *testing.T, q *updateQueue) []uint32 {
	t.Helper()

	upds := snapshot(q)
	n := make([]uint32, len(upds))
	for i, upd := range upds {
		e, ok := upd.(*backend.ExpungeUpdate)
		require.True(t, ok, "queue entry %d is %T, want *backend.ExpungeUpdate", i, upd)
		n[i] = e.SeqNum
	}
	return n
}

// queueShape describes every queued update in order, so a queue mixing expunges
// with other updates can be asserted without weakening seqNums' expunge-only
// check.
func queueShape(t *testing.T, q *updateQueue) []string {
	t.Helper()

	upds := snapshot(q)
	shape := make([]string, len(upds))
	for i, upd := range upds {
		switch u := upd.(type) {
		case *backend.ExpungeUpdate:
			shape[i] = "expunge " + strconv.FormatUint(uint64(u.SeqNum), 10)
		case *backend.MessageUpdate:
			require.NotNil(t, u.Message, "queue entry %d", i)
			shape[i] = "message " + strconv.FormatUint(uint64(u.Message.SeqNum), 10)
		default:
			t.Fatalf("queue entry %d is %T, want *backend.ExpungeUpdate or *backend.MessageUpdate", i, upd)
		}
	}
	return shape
}

// A nil *imapserver.UpdateWriter is usable only while nothing is written,
// which is exactly the gated case: a retained expunge never reaches the writer.
//
// The second drain repeats the sequence, so this covers both "one expunge is
// retained, not dropped" and "a retained expunge stays ahead of the next one".
func TestQueueRetainsExpungeWhenGated(t *testing.T) {
	q := &updateQueue{}
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 5}))

	// *imapserver.UpdateWriter has no constructible fake, so these assertions
	// stop at the queue: the dispatch to the wire is covered end-to-end by the
	// delivery tests in Tasks 10 and 13 rather than here.
	require.NoError(t, q.drain(nil, false))
	assert.Equal(t, []uint32{3, 5}, seqNums(t, q), "gated expunges must survive in queue order")

	// A second drain cycle must keep the earlier retained expunge ahead of
	// the newer one. (Only TestQueueReinsertPrepends, below, can observe the
	// prepend direction itself: with a nil writer no update can arrive while
	// a drain is running.)
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 7}))
	require.NoError(t, q.drain(nil, false))
	assert.Equal(t, []uint32{3, 5, 7}, seqNums(t, q))
}

// TestQueueTruncatesAtGatedExpunge pins that a gated drain retains the first
// expunge and everything queued after it, rather than filtering expunges out
// and writing the updates between them. A message update queued after a
// withheld expunge describes a mailbox the client cannot derive from what it
// holds, so it must not reach the wire ahead of that expunge.
func TestQueueTruncatesAtGatedExpunge(t *testing.T) {
	q := &updateQueue{}
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))
	require.NoError(t, q.SendUpdate(&backend.MessageUpdate{
		Message: &v1.Message{SeqNum: 4},
	}))
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 7}))

	require.NoError(t, q.drain(nil, false))
	assert.Equal(t, []string{"expunge 3", "message 4", "expunge 7"}, queueShape(t, q),
		"gated drain must retain the tail starting at the first expunge, in order")
}

// TestQueueReinsertPrepends exercises the re-prepend direction directly. drain
// only re-inserts after unwinding the whole queue, so with a nil writer nothing
// can arrive mid-drain and the retained-expunge test above cannot distinguish
// prepend from append. Verified by mutation: replacing the prepend with an
// append to q.upds leaves that test green.
func TestQueueReinsertPrepends(t *testing.T) {
	q := &updateQueue{}
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 7}))

	q.reinsert([]backend.Update{
		&backend.ExpungeUpdate{SeqNum: 3},
		&backend.ExpungeUpdate{SeqNum: 5},
	})
	assert.Equal(t, []uint32{3, 5, 7}, seqNums(t, q),
		"retained updates must precede arrivals from the drain")
}
