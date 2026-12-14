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
	// Retention across a gated poll has no client-reachable construction: only
	// EXPUNGE and MOVE queue expunge updates, and both poll ungated. The
	// truncation mechanism itself is pinned at the unit level by
	// TestQueueTruncatesAtGatedExpunge in conn_test.go.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	mustSelect(t, c, "INBOX")
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())

	_, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)

	st, err := c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	require.NotNil(t, st.NumMessages)
	assert.Equal(t, uint32(1), *st.NumMessages, "a gated FETCH must not expunge")

	require.NoError(t, c.Expunge().Close())
}
