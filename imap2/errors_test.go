package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// selectOpts selects mailbox with explicit options. Needed because
// SelectCommand.Wait returns (data, error) and cannot be passed to
// require.NoError, and because a read-only selection needs non-nil options.
func selectOpts(t *testing.T, c *imapclient.Client, mailbox string, options *v2.SelectOptions) *v2.SelectData {
	t.Helper()
	data, err := c.Select(mailbox, options).Wait()
	require.NoError(t, err)
	return data
}

// requireExamineRefused pins the exact status line the adapter is specified to
// answer for a write on a read-only selection. Asserting only that the text
// contains "NO" would also pass for NONEXISTENT and would not distinguish a BAD
// from a NO, leaving the response code itself untested.
func requireExamineRefused(t *testing.T, err error) {
	t.Helper()
	require.Error(t, err)
	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.StatusResponseTypeNo, imapErr.Type)
	assert.Equal(t, v2.ResponseCodeNoPerm, imapErr.Code)
}

func TestExamineThenStoreRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	selectOpts(t, c, "INBOX", &v2.SelectOptions{ReadOnly: true})

	err := c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close()
	requireExamineRefused(t, err)

	// Re-select read-write (SELECT, not CLOSE, so nothing is expunged) and read
	// the flags back: a server that applies the change and *then* answers NO is
	// still broken and the assertion above cannot see it.
	selectOpts(t, c, "INBOX", nil)
	flags, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)
	require.Len(t, flags, 1)
	assert.NotContains(t, flags[0].Flags, v2.FlagDeleted,
		"a refused STORE must not have applied the flag change")
}

func TestExamineThenExpungeRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	// The message carries \Deleted, so a refused EXPUNGE has something it could
	// have destroyed. Without that seed "it did not expunge" is unobservable and
	// a server that expunges before answering NO would pass.
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", []string{"\\Deleted"})
	selectOpts(t, c, "INBOX", &v2.SelectOptions{ReadOnly: true})

	requireExamineRefused(t, c.Expunge().Close())

	selectOpts(t, c, "INBOX", nil)
	st, err := c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), *st.NumMessages,
		"a refused EXPUNGE must not delete the \\Deleted message")
}

func TestExamineThenMoveRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	selectOpts(t, c, "INBOX", &v2.SelectOptions{ReadOnly: true})

	_, err := c.Move(v2.SeqSetNum(1), "Archive").Wait()
	requireExamineRefused(t, err)

	st, err := c.Status("Archive", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(0), *st.NumMessages, "a refused MOVE must not copy the message")
}

func TestExamineDoesNotExpunge(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	// Two messages, the second \Deleted: EXAMINE must not expunge it, so a later
	// read-write SELECT still sees both. Without the \Deleted seed this test
	// cannot detect a server that expunges from EXAMINE — there is nothing to
	// delete.
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	seedMsg(t, bkd, "INBOX", "Subject: b\r\n\r\nb\r\n", []string{"\\Deleted"})

	selectOpts(t, c, "INBOX", &v2.SelectOptions{ReadOnly: true})

	sel := selectOpts(t, c, "INBOX", nil)
	assert.Equal(t, uint32(2), sel.NumMessages, "EXAMINE must not expunge the \\Deleted message")
}

func TestExamineDoesNotSetSeen(t *testing.T) {
	// EXAMINE must pass readOnly=true into the backend, not merely remember it
	// locally. A mutant that opens the mailbox read-write for an EXAMINE request
	// would leave every other test in this file green, so pin the one observable
	// consequence: a non-peek body fetch must not set \Seen.
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)

	selectOpts(t, c, "INBOX", &v2.SelectOptions{ReadOnly: true})
	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{}},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	selectOpts(t, c, "INBOX", nil)
	msgs, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.NotContains(t, msgs[0].Flags, v2.FlagSeen,
		"a body fetch on an EXAMINE selection must not set \\Seen")
}

// TestExamineDoesNotExpunge and TestExamineThenExpungeRejected deliberately do
// NOT assert on RECENT: imapclient drops the `* n RECENT` line entirely
// (client.go:998 `case "RECENT": // ignore`), so SelectData.NumRecent is always
// 0 over the wire. The \Recent pin that a write-capable EXAMINE would break is
// TestExamineDoesNotSetSeen above (readOnly reaching the backend at all) plus
// the internal TestSelectPinsNumRecent in session_internal_test.go.
