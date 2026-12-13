package imap2

import (
	"testing"

	"github.com/emersion/go-imap/backend"
	"github.com/stretchr/testify/assert"
)

func TestQueueDiscard(t *testing.T) {
	q := &updateQueue{}
	assert.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))
	q.discard()
	assert.Empty(t, q.upds)
}

func TestQueueRetainsExpungeWhenGated(t *testing.T) {
	q := &updateQueue{}
	assert.NoError(t, q.SendUpdate(&backend.ExpungeUpdate{SeqNum: 3}))

	// A nil UpdateWriter is usable only while nothing is written, which is
	// exactly the gated case: the expunge must be retained instead of
	// handed to the writer.
	assert.NoError(t, q.drain(nil, false))
	assert.Len(t, q.upds, 1, "gated expunge must survive for a later poll")
}
