package imap2_test

import (
	"strings"
	"testing"
	"time"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/foxcpp/go-imap-sql/imap2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestFetchFlagsAndUID(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\n\r\nbody\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		Flags: true, UID: true,
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, uint32(1), msgs[0].SeqNum)
	assert.Equal(t, v2.UID(1), msgs[0].UID)
	// FLAGS+UID alone must not set \Seen: go-imap-sql's shouldSetSeen only
	// returns true for a non-PEEK body section.
	assert.NotContains(t, msgs[0].Flags, v2.FlagSeen)
}

func TestFetchHeaderFieldsNot(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\nFrom: a@b\r\n\r\nbody\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{
			Specifier:       v2.PartSpecifierHeader,
			HeaderFieldsNot: []string{"From"},
			Peek:            true,
		}},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].BodySection, 1)
	body := string(msgs[0].BodySection[0].Bytes)
	assert.Contains(t, body, "Subject: hi")
	assert.NotContains(t, body, "From:")
}

func TestFetchBodyDoesNotSetSeenWithoutPeek(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\n\r\nbody\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{Specifier: v2.PartSpecifierHeader}},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].BodySection, 1)
	// Assert the header actually came back: a lookupBody miss would still set
	// \Seen, so the flag assertion alone cannot tell a working fetch from a
	// silently empty one.
	assert.Contains(t, string(msgs[0].BodySection[0].Bytes), "Subject: hi")

	msgs, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)
	assert.Contains(t, msgs[0].Flags, v2.FlagSeen)
}

func TestFetchPeekDoesNotSetSeen(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\n\r\nbody\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{Specifier: v2.PartSpecifierHeader, Peek: true}},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].BodySection, 1)
	// The Peek section must actually carry the header: a lookup that misses
	// (msg.Body is keyed by a pointer the backend parsed) would silently
	// return an empty literal.
	assert.Contains(t, string(msgs[0].BodySection[0].Bytes), "Subject: hi")

	msgs, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err)
	assert.NotContains(t, msgs[0].Flags, v2.FlagSeen)
}

func TestFetchBodyStructureExtendedMatchesRequest(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\nContent-Type: text/plain\r\n\r\nbody\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	// BODY (non-extended) must not panic and must parse as non-extended.
	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodyStructure: &v2.FetchItemBodyStructure{Extended: false},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.NotNil(t, msgs[0].BodyStructure)
	sp, ok := msgs[0].BodyStructure.(*v2.BodyStructureSinglePart)
	require.True(t, ok, "got %T, want a single-part structure", msgs[0].BodyStructure)
	assert.Nil(t, sp.Extended, "BODY must come back non-extended")

	// BODYSTRUCTURE (extended) must not panic and must parse as extended.
	msgs, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodyStructure: &v2.FetchItemBodyStructure{Extended: true},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.NotNil(t, msgs[0].BodyStructure)
	sp, ok = msgs[0].BodyStructure.(*v2.BodyStructureSinglePart)
	require.True(t, ok, "got %T, want a single-part structure", msgs[0].BodyStructure)
	require.NotNil(t, sp.Extended, "BODYSTRUCTURE must come back extended")
}

func TestFetchPartialReportsActualLength(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\n\r\n0123456789\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	// Partial applies to the section bytes. The section here is the whole
	// message (specifier none, no part), so its length is the full raw size
	// and offset 0/size 4 must yield exactly 4 bytes.
	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{
			Partial: &v2.SectionPartial{Offset: 0, Size: 4},
		}},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].BodySection, 1)
	assert.Len(t, msgs[0].BodySection[0].Bytes, 4)
}

func TestFetchEmptyMailboxIsOK(t *testing.T) {
	// Review Focus: mess.MailboxHandle.ResolveSeq returns ErrNoMessages on an
	// empty mailbox for a sequence-number set. That is an empty result, not a
	// NO, so it must be swallowed rather than returned as an error.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.NoError(t, err, "FETCH on an empty mailbox must be a tagged OK")
	assert.Empty(t, msgs)
}

func TestFetchUIDSuffixedStarIsOK(t *testing.T) {
	// Review Focus: out-of-range and '*' shapes.
	//
	// What this test actually pins is the CLIENT's view, not a server
	// guarantee. mess.MailboxHandle.ResolveSeq swaps a reversed UID range
	// (Start > Stop) into 1:Start, so `UID FETCH 900:*` makes go-imap-sql
	// return message 1 and the raw wire carries `* 1 FETCH (UID 1)`. imapclient
	// then drops it, because UIDSet{{900,0}}.Contains(1) is false. The
	// observable contract for a caller is still "no error, empty result", which
	// is what is asserted here; do not restate it as a server-side filter.
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.UIDSet{{Start: 1, Stop: 0}}, &v2.FetchOptions{UID: true}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	assert.Equal(t, v2.UID(1), msgs[0].UID)

	msgs, err = c.Fetch(v2.UIDSet{{Start: 900, Stop: 0}}, &v2.FetchOptions{UID: true}).Collect()
	require.NoError(t, err, "a UID range past the end must still be a tagged OK")
	assert.Empty(t, msgs, "the client filters the swapped range back out")
}

func TestFetchEnvelopeInternalDateAndSize(t *testing.T) {
	// ENVELOPE, INTERNALDATE and RFC822.SIZE are three separate item-selection
	// branches plus three separate writer calls. Nothing else in the suite
	// exercises them, so deleting any one would go unnoticed.
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	raw := "Date: Mon, 1 Jan 2024 00:00:00 +0000\r\n" +
		"Subject: subj\r\nFrom: Alice <alice@example.org>\r\n\r\nbody\r\n"
	seedMsg(t, bkd, "INBOX", raw, nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		Envelope: true, InternalDate: true, RFC822Size: true, UID: true,
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)

	require.NotNil(t, msgs[0].Envelope, "ENVELOPE was requested and must be returned")
	assert.Equal(t, "subj", msgs[0].Envelope.Subject)
	require.Len(t, msgs[0].Envelope.From, 1)
	assert.Equal(t, "alice", msgs[0].Envelope.From[0].Mailbox)
	assert.Equal(t, "example.org", msgs[0].Envelope.From[0].Host)
	assert.False(t, msgs[0].InternalDate.IsZero(), "INTERNALDATE was requested and must be returned")
	assert.Equal(t, int64(len(raw)), msgs[0].RFC822Size)
}

func TestFetchPartNumberedAndHeaderFields(t *testing.T) {
	// Positive HEADER.FIELDS (as opposed to the NOT variant) and a
	// part-numbered section both travel through a different branch of the v1
	// item synthesis than the plain HEADER case.
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	raw := "Subject: one\r\nFrom: a@b\r\n" +
		"Content-Type: multipart/mixed; boundary=b\r\n\r\n" +
		"--b\r\nContent-Type: text/plain\r\n\r\nfirst\r\n" +
		"--b\r\nContent-Type: text/plain\r\n\r\nsecond\r\n--b--\r\n"
	seedMsg(t, bkd, "INBOX", raw, nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{
			{Specifier: v2.PartSpecifierHeader, HeaderFields: []string{"Subject"}, Peek: true},
			{Part: []int{2}, Peek: true},
		},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, msgs, 1)
	require.Len(t, msgs[0].BodySection, 2)
	assert.Contains(t, string(msgs[0].BodySection[0].Bytes), "Subject: one")
	assert.NotContains(t, string(msgs[0].BodySection[0].Bytes), "From:")
	assert.Equal(t, "second", strings.TrimSpace(string(msgs[0].BodySection[1].Bytes)))
}

func TestFetchWithoutSelectionIsClientBug(t *testing.T) {
	// This pins the wire-level BAD, which comes from imapserver's own
	// checkState(ConnStateSelected) — NOT from the adapter's checkSelected.
	// Deleting the adapter's nil guard leaves this test green; the guard is
	// pinned by TestFetchStaleSelectionIsClientBug below, which drives the
	// session directly because no wire command can reach that state.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	_, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
	require.Error(t, err)
	assert.Contains(t, err.Error(), "BAD")
}

func TestFetchReleasesWriterOnBodyWriteError(t *testing.T) {
	// CreateMessage takes the connection's encoder mutex and only Close
	// releases it. A write error in the middle of a body literal must therefore
	// still close the response writer: otherwise the tagged reply's
	// writeStatusResp blocks on the mutex forever and the connection goroutine,
	// the imapserver.Conn and the session leak. A write error mid-literal is
	// reachable in normal operation (peer RST, write timeout).
	bkd := newTestBackend(t)
	// The payload must exceed imapserver's 4 KiB bufio buffer, so the injected
	// write failure lands inside io.Copy and not in the final mw.Close. Below
	// that size no flush happens during the copy and the test passes whether or
	// not mw is closed.
	seedMsg(t, bkd, "INBOX", "Subject: big\r\n\r\n"+strings.Repeat("x", 64*1024)+"\r\n", nil)

	c, log := startRawServer(t, bkd)
	c.loginCmd("a1")
	c.selectInbox("a2")

	c.srv.failFutureWrites()
	c.write("a3 FETCH 1 (BODY[])")

	// Teardown is how the leak shows: the connection goroutine never reaches a
	// second command.
	require.Eventually(t, c.srv.isClosed, 5*time.Second, 10*time.Millisecond,
		"server never tore the connection down: the FETCH response writer was left open")
	// ...but teardown alone does NOT prove the writer was closed: imapserver's
	// serve() also closes the connection when it recovers a panic. Require that
	// no panic was recovered, so this test fails for a panic as well as for a leak.
	assert.False(t, log.sawPanic(), "connection ended in a recovered panic, not a clean close")
}

func TestFetchSearchResIsClientBug(t *testing.T) {
	// "$" is a zero-length UIDSet distinguished only by pointer identity.
	// toV1SeqSet would degrade it to an empty set, i.e. a silent no-op instead
	// of "last SEARCH result", so Fetch rejects it explicitly.
	bkd := newTestBackend(t)
	seedMsg(t, bkd, "INBOX", "Subject: hi\r\n\r\nbody\r\n", nil)

	c, _ := startRawServer(t, bkd)
	c.loginCmd("a1")
	c.selectInbox("a2")

	_, tagged := c.cmd("a3", "UID FETCH $ (UID)")
	assert.Contains(t, tagged, "BAD", "SEARCHRES must be rejected: %s", tagged)
	assert.Contains(t, tagged, "CLIENTBUG", "SEARCHRES must not report a server bug: %s", tagged)
}

func TestFetchStaleSelectionIsClientBug(t *testing.T) {
	// imapserver rejects FETCH outside Selected state itself, so checkSelected's
	// nil guard is unreachable over the wire — TestFetchWithoutSelectionIsClientBug
	// therefore passes with the guard deleted. The guard still matters: Fetch
	// takes the handle from the session, and the Idle goroutine can outlive its
	// command and race Unselect/Close. Pin it by calling the session directly,
	// with a nil writer — the guard fires before the writer is touched.
	bkd := newTestBackend(t)
	sess, _, err := imap2.New(bkd).NewSession(nil)
	require.NoError(t, err)

	var fetchErr *v2.Error
	err = sess.Fetch(nil, v2.SeqSetNum(1), &v2.FetchOptions{Flags: true})
	require.ErrorAs(t, err, &fetchErr)
	assert.Equal(t, v2.ResponseCodeClientBug, fetchErr.Code)
}
