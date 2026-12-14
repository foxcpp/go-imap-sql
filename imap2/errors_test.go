package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestExamineThenStoreRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	_, err := c.Select("INBOX", &v2.SelectOptions{ReadOnly: true}).Wait()
	require.NoError(t, err)

	err = c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")
}

func TestExamineThenExpungeRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	_, err := c.Select("INBOX", &v2.SelectOptions{ReadOnly: true}).Wait()
	require.NoError(t, err)

	require.Error(t, c.Expunge().Close())
}

func TestExamineThenMoveRejected(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	_, err := c.Select("INBOX", &v2.SelectOptions{ReadOnly: true}).Wait()
	require.NoError(t, err)

	_, err = c.Move(v2.SeqSetNum(1), "Archive").Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")

	st, err := c.Status("Archive", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(0), *st.NumMessages, "a refused MOVE must not copy the message")
}

func TestExamineKeepsRecent(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)

	_, err := c.Select("INBOX", &v2.SelectOptions{ReadOnly: true}).Wait()
	require.NoError(t, err)

	sel, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	// The RECENT count is NOT observable through imapclient: the client drops
	// the `* n RECENT` line entirely (client.go:998 `case "RECENT": // ignore`),
	// so SelectData.NumRecent is always 0. The \Recent pin lives at the Select
	// boundary in the internal test TestSelectPinsNumRecent (session_internal_test.go)
	// instead. What a client CAN observe from a read-only selection is that it
	// did not expunge anything, which is what this asserts.
	assert.Equal(t, uint32(1), sel.NumMessages, "EXAMINE must not change the message count")
}
