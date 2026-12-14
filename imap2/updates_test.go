package imap2_test

import (
	"strings"
	"testing"
	"time"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestDeliveryWhileIdleEmitsExists(t *testing.T) {
	// IDLE delivers EXISTS through the client's unilateral data handler:
	// IdleCommand.Wait() returns only an error.
	exists := make(chan *imapclient.UnilateralDataMailbox, 4)
	bkd, c := startServerWithHandler(t, &imapclient.UnilateralDataHandler{
		Mailbox: func(data *imapclient.UnilateralDataMailbox) {
			select {
			case exists <- data:
			default:
			}
		},
	})
	require.NoError(t, c.Login("u", "p").Wait())
	mustSelect(t, c, "INBOX")

	idleCmd, err := c.Idle()
	require.NoError(t, err)

	// Append outside the selected session, via the shared backend.
	u, err := bkd.GetOrCreateUser("u") // note: single argument
	require.NoError(t, err)
	raw := "Subject: x\r\n\r\nx\r\n"
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		v1literal(strings.NewReader(raw), len(raw)), nil))

	select {
	case data := <-exists:
		require.NotNil(t, data.NumMessages, "EXISTS must carry the new message count")
		assert.Equal(t, uint32(1), *data.NumMessages)
	case <-time.After(5 * time.Second):
		t.Fatal("expected an EXISTS notification while idling")
	}
	require.NoError(t, idleCmd.Close())
}

func TestGatedFetchDoesNotExpunge(t *testing.T) {
	// FETCH polls with allowExpunge=false, so a \Deleted message must survive
	// it. Asserting only that a later EXPUNGE succeeds cannot distinguish a
	// withheld-and-retained expunge from a dropped one, because EXPUNGE
	// re-derives the set from the database; the message count is the observable
	// consequence instead.
	//
	// Distinguishing retained-vs-dropped for an expunge queued by *this* session
	// has no client-reachable construction (nothing queues an expunge during
	// FETCH), so the truncation mechanism itself is pinned at the unit level by
	// TestQueueTruncatesAtGatedExpunge in conn_test.go. A cross-session expunge
	// withheld during a gated poll IS reachable — both that it is not applied
	// and that it is delivered on the next ungated poll are pinned by
	// TestGatedFetchDoesNotSyncAwayCrossSessionExpunge below.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	mustSelect(t, c, "INBOX")
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Contains(t, msgs[0].Flags, v2.FlagDeleted,
		"precondition: the STORE must have set \\Deleted")

	st, err := c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	require.NotNil(t, st.NumMessages)
	assert.Equal(t, uint32(1), *st.NumMessages, "a gated FETCH must not expunge")

	require.NoError(t, c.Expunge().Close())
}

func TestGatedFetchDoesNotSyncAwayCrossSessionExpunge(t *testing.T) {
	// A gated FETCH must forward allowExpunge=false to Mailbox.Poll, not just
	// gate its own drain. If it calls Mailbox.Poll(true) the mess handle applies
	// the expunge to its uidMap while the client has received no EXPUNGE, so
	// every sequence number past it shifts by one: STORE 2 then resolves to
	// nothing and is swallowed as an empty store (with three messages it would
	// hit the wrong message). This is the only client-reachable construction
	// that pins the forwarding — drain-level retention has its own construction
	// in TestFailedMoveRetainsPendingExpungeAcrossGatedFetch below and its unit
	// pins in conn_test.go. The withheld expunge must also still be DELIVERED
	// on the next ungated poll, so a drop (or an always-gated Poll) cannot pass.
	bkd := newTestBackend(t)
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil) // uid 1
	seedMsg(t, bkd, "INBOX", "Subject: b\r\n\r\nb\r\n", nil) // uid 2

	dial := startServerOn(t, bkd)

	expunged := make(chan uint32, 4)
	a := dial(&imapclient.UnilateralDataHandler{
		// Non-blocking: imapclient runs the handler synchronously on its
		// decode goroutine, so a duplicate event must never wedge the client
		// for the rest of the test.
		Expunge: func(seqNum uint32) {
			select {
			case expunged <- seqNum:
			default:
			}
		},
	})
	require.NoError(t, a.Login("u", "p").Wait())
	require.Equal(t, uint32(2), mustSelect(t, a, "INBOX").NumMessages)

	// A second session expunges uid 1; session A is not told.
	b := dial(nil)
	require.NoError(t, b.Login("u", "p").Wait())
	mustSelect(t, b, "INBOX")
	require.NoError(t, b.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())
	require.NoError(t, b.Expunge().Close())

	// Gated FETCH on A: the expunge must be retained, so A's sequence numbers
	// still mean what they meant at SELECT.
	_, err := a.Fetch(v2.SeqSetNum(2), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)

	_, err = a.Store(v2.SeqSetNum(2), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil).Collect()
	require.NoError(t, err)

	// Verify from a third session that A's "2" still means uid 2.
	c := dial(nil)
	require.NoError(t, c.Login("u", "p").Wait())
	mustSelect(t, c, "INBOX")
	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true, UID: true}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, v2.UID(2), msgs[0].UID)
	assert.Contains(t, msgs[0].Flags, v2.FlagFlagged,
		"a gated FETCH must not resync the handle and shift sequence numbers")

	// The expunge withheld during the gated FETCH must be retained, not
	// dropped: an ungated poll on A must now deliver it with its SELECT-time
	// sequence number.
	require.NoError(t, a.Noop().Wait())
	select {
	case seq := <-expunged:
		assert.Equal(t, uint32(1), seq,
			"the withheld expunge must arrive with its SELECT-time sequence number")
	case <-time.After(5 * time.Second):
		t.Fatal("withheld cross-session expunge was dropped, not retained")
	}
}

func TestFailedMoveRetainsPendingExpungeAcrossGatedFetch(t *testing.T) {
	// A failed MOVE still runs the backend's deferred handle.Sync(true), which
	// turns a queued cross-session expunge into an ExpungeUpdate on this
	// session's updateQueue. v2 skips its post-command poll when a handler
	// returns an error, so the update sits queued until the next poll. A gated
	// FETCH's drain must truncate at that expunge and retain it (not drop it),
	// and the following NOOP must deliver it. This is the client-reachable
	// construction that pins drain-level retention end to end; it complements
	// the unit pins in conn_test.go.
	bkd := newTestBackend(t)
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil) // uid 1
	seedMsg(t, bkd, "INBOX", "Subject: b\r\n\r\nb\r\n", nil) // uid 2

	dial := startServerOn(t, bkd)

	expunged := make(chan uint32, 4)
	a := dial(&imapclient.UnilateralDataHandler{
		Expunge: func(seqNum uint32) {
			select {
			case expunged <- seqNum:
			default:
			}
		},
	})
	require.NoError(t, a.Login("u", "p").Wait())
	require.Equal(t, uint32(2), mustSelect(t, a, "INBOX").NumMessages)

	// Another session expunges uid 1.
	b := dial(nil)
	require.NoError(t, b.Login("u", "p").Wait())
	mustSelect(t, b, "INBOX")
	require.NoError(t, b.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())
	require.NoError(t, b.Expunge().Close())

	// MOVE to a nonexistent mailbox fails, but the backend's deferred
	// Sync(true) has already moved the withheld expunge into this session's
	// updateQueue. The error path skips the post-command poll.
	_, err := a.Move(v2.SeqSetNum(2), "NoSuchMailbox").Wait()
	require.Error(t, err)

	// Gated FETCH: the drain must retain the queued expunge, not drop it.
	_, err = a.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)

	// Ungated poll on A delivers the retained expunge.
	require.NoError(t, a.Noop().Wait())
	select {
	case seq := <-expunged:
		assert.Equal(t, uint32(1), seq,
			"the retained expunge must arrive with its SELECT-time sequence number")
	case <-time.After(5 * time.Second):
		t.Fatal("a failed MOVE's pending expunge was dropped by the gated drain")
	}
}
