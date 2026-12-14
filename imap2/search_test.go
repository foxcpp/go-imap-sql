package imap2_test

import (
	"strings"
	"testing"
	"time"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestSearchFlagCriteriaAndUIDMode(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())

	// STORE is not implemented until Task 10, so seed the flags through the
	// backend: one message flagged \Seen, one not. That keeps this task
	// runnable at its own boundary and avoids the \Seen / \\Seen string
	// comparison a wire assertion would need.
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	raw1 := "Subject: a\r\n\r\na\r\n"
	raw2 := "Subject: b\r\n\r\nb\r\n"
	require.NoError(t, u.CreateMessage("INBOX", []string{string(v2.FlagSeen)}, time.Time{},
		v1literal(strings.NewReader(raw1), len(raw1)), nil))
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		v1literal(strings.NewReader(raw2), len(raw2)), nil))

	_, err = c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Search(&v2.SearchCriteria{Flag: []v2.Flag{v2.FlagSeen}},
		&v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, []uint32{1}, data.AllSeqNums())

	uidData, err := c.UIDSearch(&v2.SearchCriteria{}, &v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	// AllSeqNums only decodes imap.SeqSet; a UID SEARCH result is an
	// imap.UIDSet, so use AllUIDs.
	assert.Equal(t, []v2.UID{1, 2}, uidData.AllUIDs())
}

func TestSearchHeaderAndBody(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: needme\r\n\r\nhaystack\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Search(&v2.SearchCriteria{
		Header: []v2.SearchCriteriaHeaderField{{Key: "Subject", Value: "needme"}},
	}, &v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, []uint32{1}, data.AllSeqNums())

	data, err = c.Search(&v2.SearchCriteria{Text: []string{"haystack"}},
		&v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, []uint32{1}, data.AllSeqNums())
}

func TestSearchCountOnly(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	seedMsg(t, bkd, "INBOX", "Subject: a\r\n\r\na\r\n", nil)
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Search(&v2.SearchCriteria{}, &v2.SearchOptions{ReturnCount: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, uint32(1), data.Count)
}

func TestSearchRepeatedUIDKeyIntersects(t *testing.T) {
	// RFC 3501 §6.4.4: multiple search keys are ANDed. Two UID keys must
	// therefore intersect, not union. imapclient.SearchCriteria.And builds
	// exactly this shape by appending to criteria.UID, so a client using the
	// bundled library can reach it.
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	for i := 0; i < 7; i++ {
		seedMsg(t, bkd, "INBOX", "Subject: m\r\n\r\nbody\r\n", nil)
	}
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.UIDSearch(&v2.SearchCriteria{
		UID: []v2.UIDSet{{{Start: 1, Stop: 5}}, {{Start: 3, Stop: 7}}},
	}, &v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, []v2.UID{3, 4, 5}, data.AllUIDs(),
		"repeated UID keys must intersect (3:7 AND 1:5), not union")
}

func TestSearchNotCriteria(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	for i := 0; i < 5; i++ {
		seedMsg(t, bkd, "INBOX", "Subject: m\r\n\r\nbody\r\n", nil)
	}
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Search(&v2.SearchCriteria{
		Not: []v2.SearchCriteria{{SeqNum: []v2.SeqSet{{{Start: 1, Stop: 4}}}}},
	}, &v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err)
	assert.Equal(t, []uint32{5}, data.AllSeqNums(), "NOT 1:4 must exclude 1-4")
}

func TestSearchReturnSaveIsClientBug(t *testing.T) {
	// SEARCHRES is not implemented and not advertised. Search rejects the input
	// side ("$"); the output side must be rejected the same way, or the server
	// acknowledges a save it never performed and the client's later FETCH $
	// fails. imapclient.Search never serialises SearchOptions.ReturnSave
	// (returnSearchOptions omits SAVE), so the command has to be written raw.
	bkd := newTestBackend(t)
	c, _ := startRawServer(t, bkd)
	c.loginCmd("a1")
	c.selectInbox("a2")

	_, tagged := c.cmd("a3", "SEARCH RETURN (SAVE) ALL")
	assert.Contains(t, tagged, "BAD", "RETURN (SAVE) must be rejected: %s", tagged)
	assert.Contains(t, tagged, "CLIENTBUG", "RETURN (SAVE) must not report a server bug: %s", tagged)
	assert.NotContains(t, tagged, "SERVERBUG")
}

func TestSearchEmptyMailboxIsOK(t *testing.T) {
	// Review Focus: ResolveSeq returns mess.ErrNoMessages on an empty mailbox.
	// SEARCH must treat that as an empty result, not a NO. The flag fast path
	// does not touch ResolveSeq at all, so search on a header to reach the
	// general path that does.
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	data, err := c.Search(&v2.SearchCriteria{
		Header: []v2.SearchCriteriaHeaderField{{Key: "Subject", Value: "x"}},
	}, &v2.SearchOptions{ReturnAll: true}).Wait()
	require.NoError(t, err, "SEARCH on an empty mailbox must be a tagged OK")
	assert.Empty(t, data.AllSeqNums())
}
