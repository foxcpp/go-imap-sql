package imap2

import (
	"testing"

	"github.com/emersion/go-imap/backend"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestQueueDiscard(t *testing.T) {
	q := &updateQueue{}
	assert.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))
	q.discard()
	assert.Empty(t, q.upds)
}

// seqNums returns the sequence numbers of q.upds in queue order. Every queued
// update must be an expunge, otherwise the ordering assertions below would
// silently skip entries.
func seqNums(t *testing.T, q *updateQueue) []uint32 {
	t.Helper()

	n := make([]uint32, len(q.upds))
	for i, upd := range q.upds {
		e, ok := upd.(*backend.ExpungeUpdate)
		require.True(t, ok, "queue entry %d is %T, want *backend.ExpungeUpdate", i, upd)
		n[i] = e.SeqNum
	}
	return n
}

// A nil *imapserver.UpdateWriter is usable only while nothing is written,
// which is exactly the gated case: retained expunges never reach the writer.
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

// TestQueueRetainsExpungeAcrossDrains pins that a retained expunge survives
// repeated gated drains, not just one, and that the two queues stay ordered.
// A real Sync boundary requires a live mailbox; the sync-level case is covered
// end-to-end by Task 13.
func TestQueueRetainsExpungeAcrossDrains(t *testing.T) {
	q := &updateQueue{}
	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))

	require.NoError(t, q.drain(nil, false))
	require.Equal(t, []uint32{3}, seqNums(t, q))

	require.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 5}))
	require.NoError(t, q.drain(nil, false))
	assert.Equal(t, []uint32{3, 5}, seqNums(t, q), "both expunges must survive in order")
}

// TestQueueReinsertPrepends exercises the re-prepend direction directly. drain
// only re-inserts after unwinding the whole queue, so with a nil writer nothing
// can arrive mid-drain and the two-queue test above cannot distinguish prepend
// from append. Verified by mutation: replacing the prepend with an append to
// q.upds leaves that test green.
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
