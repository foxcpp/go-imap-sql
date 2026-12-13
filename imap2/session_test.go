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

func TestSelectThenUnselect(t *testing.T) {
	c := startServer(t) // helper from imap2/testsupport_test.go (Task 2)

	require.NoError(t, c.Login("u", "p").Wait())
	sel, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	require.Equal(t, uint32(0), sel.NumMessages)

	require.NoError(t, c.Unselect().Wait())
	require.NoError(t, c.Logout().Wait())
}

// TestSelectReportsSelectData pins the status -> SelectData mapping. The
// message is delivered through the backend because APPEND only arrives in a
// later task.
//
// NumRecent is not asserted: v2 documents it as server-only and imapclient
// leaves it zero, so a client-driven test cannot observe it.
func TestSelectReportsSelectData(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())

	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		v1literal(strings.NewReader("Subject: a\r\n\r\na\r\n"), 22), nil))

	sel, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), sel.NumMessages)
	assert.Equal(t, v2.UID(2), sel.UIDNext)
	assert.NotZero(t, sel.UIDValidity)
	assert.Contains(t, sel.Flags, v2.FlagDeleted)
	assert.Contains(t, sel.PermanentFlags, v2.Flag(`\*`))
	assert.False(t, sel.ReadOnly)
}

func TestSelectMissingMailboxIsNonExistent(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	_, err := c.Select("NoSuchBox", nil).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NONEXISTENT")
}

// TestExamineMarksSelectionReadOnly covers the SelectData.ReadOnly path, which
// a SELECT cannot reach: it also pins that the flag is taken from the request,
// since go-imap-sql never fills in MailboxStatus.ReadOnly.
func TestExamineMarksSelectionReadOnly(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	sel, err := c.Select("INBOX", &v2.SelectOptions{ReadOnly: true}).Wait()
	require.NoError(t, err)
	assert.True(t, sel.ReadOnly)
}

func TestNoopReportsExternalAppend(t *testing.T) {
	// Observe the EXISTS on the wire, not via STATUS: STATUS reads the
	// database directly and would pass even if Poll never synced the handle.
	exists := make(chan *imapclient.UnilateralDataMailbox, 4)
	bkd, c := startServerWithHandler(t, &imapclient.UnilateralDataHandler{
		Mailbox: func(data *imapclient.UnilateralDataMailbox) {
			if data.NumMessages != nil {
				select {
				case exists <- data:
				default:
				}
			}
		},
	})
	require.NoError(t, c.Login("u", "p").Wait())
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	// Deliver through the backend, i.e. the LMTP path: go-imap-mess records
	// the new UID as pending on this session's handle. Only Poll ->
	// Mailbox.Poll (handle.Sync) turns that into an EXISTS on the wire; a
	// drain-only Poll leaves the client at 0 forever.
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		v1literal(strings.NewReader("Subject: a\r\n\r\na\r\n"), 22), nil))

	require.NoError(t, c.Noop().Wait())
	select {
	case data := <-exists:
		assert.Equal(t, uint32(1), *data.NumMessages)
	case <-time.After(5 * time.Second):
		t.Fatal("NOOP did not flush the externally appended message as EXISTS")
	}
}
