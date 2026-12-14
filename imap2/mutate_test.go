package imap2_test

import (
	"sync/atomic"
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestStoreNonSilentEchoesBeforeOK(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	cmd := c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil)
	msgs, err := cmd.Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1, "non-silent STORE must echo a FETCH before the tagged OK")
	assert.Contains(t, msgs[0].Flags, v2.FlagFlagged)
}

func TestStoreSilentDoesNotEcho(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil).Collect()
	require.NoError(t, err)
	assert.Empty(t, msgs)
}

func TestExpungeRemovesDeleted(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())

	// Collect, not Close: the returned seq numbers are what makes a duplicate
	// EXPUNGE visible. Writing to the ExpungeWriter in addition to the update
	// queued by go-imap-sql would show up here as two entries for one message.
	expunged, err := c.Expunge().Collect()
	require.NoError(t, err)
	assert.Equal(t, []uint32{1}, expunged, "one expunged message must produce exactly one EXPUNGE")

	data, err := c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(0), *data.NumMessages)
}

func TestCloseExpungesAndEmitsNoPostCloseExpunge(t *testing.T) {
	// Note: this does NOT pin Unselect's queue.discard() — deleting that call
	// leaves this test green, because imapserver skips its poll once the
	// connection has left Selected state. TestUnselectDiscardsQueue in
	// session_internal_test.go is the fence for the discard itself.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close())
	require.NoError(t, c.UnselectAndExpunge().Wait())
	require.NoError(t, c.Noop().Wait())

	data, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(0), data.NumMessages)
}

func TestMoveToSelfAssignsNewUID(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	appendMsg(t, c, "INBOX", "Subject: b\r\n\r\nb\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Move(v2.SeqSetNum(1), "INBOX").Wait()
	require.NoError(t, err)

	data, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(2), data.NumMessages, "MOVE to the selected mailbox keeps the count")

	// RFC 6851 §3.3: moving a message into the mailbox it is already in must
	// assign it a new UID, so the surviving UIDs are the untouched message (2)
	// plus the re-added one (3) — never the original 1 and 2.
	msgs, err := c.Fetch(v2.UIDSet{{Start: 1, Stop: 0}}, &v2.FetchOptions{UID: true}).Collect()
	require.NoError(t, err)
	uids := make([]v2.UID, 0, len(msgs))
	for _, m := range msgs {
		uids = append(uids, m.UID)
	}
	assert.Equal(t, []v2.UID{2, 3}, uids, "MOVE to self must assign a new UID, not keep the old one")
}

func TestUIDExpungeRejected(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	err = c.UIDExpunge(v2.UIDSet{{Start: 1, Stop: 1}}).Close()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")
}

func TestAppendReportsNoUID(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	raw := "Subject: a\r\n\r\na\r\n"
	// The append command's Write returns (int, error), so the calls are
	// separate statements — chaining .Write(...).Close().Wait() cannot compile.
	cmd := c.Append("INBOX", int64(len(raw)), nil)
	n, err := cmd.Write([]byte(raw))
	require.NoError(t, err)
	assert.Equal(t, len(raw), n)
	require.NoError(t, cmd.Close())
	data, err := cmd.Wait()
	require.NoError(t, err)
	// AppendCommand.Wait always returns a non-nil *imap.AppendData; a zero UID
	// is what reports absence of APPENDUID (no UIDPLUS).
	require.NotNil(t, data)
	assert.Equal(t, v2.UID(0), data.UID, "APPENDUID is not supported")
	assert.Equal(t, uint32(0), data.UIDValidity)
}

func TestStoreSetReplacesExistingFlags(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil).Close())

	msgs, err := c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsSet, Flags: []v2.Flag{v2.FlagSeen},
	}, nil).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	// StoreFlagsSet replaces the whole flag list, so \Flagged must be gone.
	assert.Contains(t, msgs[0].Flags, v2.FlagSeen)
	assert.NotContains(t, msgs[0].Flags, v2.FlagFlagged)
}

func TestStoreRemoveFlags(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)
	require.NoError(t, c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil).Close())

	msgs, err := c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsDel, Flags: []v2.Flag{v2.FlagFlagged},
	}, nil).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.NotContains(t, msgs[0].Flags, v2.FlagFlagged)
}

func TestCopyMessage(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Copy(v2.SeqSetNum(1), "Archive").Wait()
	require.NoError(t, err)
	// UIDPLUS is out of scope, so no COPYUID is emitted. CopyCommand.Wait
	// always returns a non-nil *imap.CopyData, so absence shows as zero
	// fields rather than a nil pointer.
	require.NotNil(t, data)
	assert.Equal(t, uint32(0), data.UIDValidity, "COPYUID is not supported")

	st, err := c.Status("Archive", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), *st.NumMessages, "COPY must place the message in the destination")

	// The source mailbox keeps its message: COPY does not remove.
	st, err = c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), *st.NumMessages)
}

func TestCopyMissingMailboxIsTryCreate(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Copy(v2.SeqSetNum(1), "Nope").Wait()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "TRYCREATE", "a missing COPY destination must answer NO [TRYCREATE]")
}

func TestMoveMissingMailboxIsTryCreate(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Move(v2.SeqSetNum(1), "Nope").Wait()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "TRYCREATE", "a missing MOVE destination must answer NO [TRYCREATE]")
}

func TestMoveEmitsExactlyOneExpunge(t *testing.T) {
	// Move must not call MoveWriter.WriteExpunge: go-imap-mess already queues the
	// expunge and imapserver polls after the handler returns, so writing it here
	// delivers two EXPUNGE responses for one move and shifts every later sequence
	// number the client holds.
	var expunges atomic.Int32
	_, c := startServerWithHandler(t, &imapclient.UnilateralDataHandler{
		Expunge: func(uint32) { expunges.Add(1) },
	})
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Move(v2.SeqSetNum(1), "Archive").Wait()
	require.NoError(t, err)
	require.NoError(t, c.Noop().Wait())

	assert.Equal(t, int32(1), expunges.Load(), "one move must produce exactly one EXPUNGE response")
}

// TestStoreSearchResRejected pins that "$" is refused rather than answered with
// a silent no-op. SEARCHRES is not advertised, but imapserver parses the marker
// regardless; v2.SearchRes() is a zero-length UIDSet, so without the guard the
// store resolves to nothing and answers OK without changing a single flag.
func TestStoreSearchResRejected(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	err = c.Store(v2.SearchRes(), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagDeleted},
	}, nil).Close()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "SEARCHRES", "STORE $ must be refused, not silently ignored")
}

func TestMutatorsOnEmptyMailboxAreOK(t *testing.T) {
	// Review Focus: an empty selected mailbox makes mess.MailboxHandle.ResolveSeq
	// return ErrNoMessages, and go-imap-sql hands that straight out of
	// UpdateMessagesFlags, MoveMessages and DelMessages. Answering NO [SERVERBUG]
	// for "there was nothing to act on" is wrong: it is a successful command with
	// an empty result, exactly like FETCH and SEARCH on the same mailbox.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Store(v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Silent: true, Flags: []v2.Flag{v2.FlagSeen},
	}, nil).Collect()
	require.NoError(t, err, "STORE on an empty mailbox must be a tagged OK")

	_, err = c.Copy(v2.SeqSetNum(1), "Archive").Wait()
	require.NoError(t, err, "COPY on an empty mailbox must be a tagged OK")

	_, err = c.Move(v2.SeqSetNum(1), "Archive").Wait()
	require.NoError(t, err, "MOVE on an empty mailbox must be a tagged OK")
}
