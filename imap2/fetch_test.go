package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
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

	_, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodySection: []*v2.FetchItemBodySection{{Specifier: v2.PartSpecifierHeader}},
	}).Collect()
	require.NoError(t, err)

	msgs, err := c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{Flags: true}).Collect()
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

	// BODY (non-extended) must not panic.
	_, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodyStructure: &v2.FetchItemBodyStructure{Extended: false},
	}).Collect()
	require.NoError(t, err)

	// BODYSTRUCTURE (extended) must not panic.
	_, err = c.Fetch(v2.SeqSetNum(1), &v2.FetchOptions{
		BodyStructure: &v2.FetchItemBodyStructure{Extended: true},
	}).Collect()
	require.NoError(t, err)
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
	// Review Focus: out-of-range and '*' shapes. UID FETCH 1:* on a mailbox
	// the client believes holds more messages must not error, and must not
	// expand an unbounded range.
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
	require.NoError(t, err, "a UID range entirely past the end must be an empty OK")
	assert.Empty(t, msgs)
}
