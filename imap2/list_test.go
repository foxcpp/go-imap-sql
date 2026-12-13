package imap2_test

import (
	"strings"
	"testing"
	"time"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestListPatternFiltering(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("A", nil).Wait())
	require.NoError(t, c.Create("A.B", nil).Wait())
	require.NoError(t, c.Create("C", nil).Wait())

	// '%' stops at the hierarchy delimiter, '*' does not. Delimiter is '.'.
	data, err := c.List("", "A%", nil).Collect()
	require.NoError(t, err)

	var names []string
	for _, d := range data {
		names = append(names, d.Mailbox)
	}
	assert.ElementsMatch(t, []string{"A"}, names)

	data, err = c.List("", "A*", nil).Collect()
	require.NoError(t, err)

	names = nil
	for _, d := range data {
		names = append(names, d.Mailbox)
	}
	assert.ElementsMatch(t, []string{"A", "A.B"}, names)
}

func TestListRootDelimiter(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	// LIST "" "" must yield exactly one \Noselect entry with the empty
	// mailbox name; imaptest binds $sep/$root from it.
	data, err := c.List("", "", nil).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1)
	assert.Equal(t, "", data[0].Mailbox)
	assert.Equal(t, '.', data[0].Delim)
	assert.Contains(t, data[0].Attrs, v2.MailboxAttrNoSelect)
}

func TestListSpecialUseFiltering(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("PlainBox", nil).Wait())
	require.NoError(t, c.Create("Sent", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrSent},
	}).Wait())
	require.NoError(t, c.Create("Junk", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrJunk},
	}).Wait())
	require.NoError(t, c.Create("Drafts", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrDrafts},
	}).Wait())
	require.NoError(t, c.Create("Trash", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrTrash},
	}).Wait())
	require.NoError(t, c.Create("Archive", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrArchive},
	}).Wait())
	// Five distinct roles, so an implementation that only recognises a subset
	// cannot pass. CreateMailboxSpecial rejects \All, \Flagged and \Important
	// (user.go), so those three can only be covered at unit level.

	data, err := c.List("", "*", &v2.ListOptions{SelectSpecialUse: true}).Collect()
	require.NoError(t, err)

	roles := map[string]v2.MailboxAttr{
		"Sent":    v2.MailboxAttrSent,
		"Junk":    v2.MailboxAttrJunk,
		"Drafts":  v2.MailboxAttrDrafts,
		"Trash":   v2.MailboxAttrTrash,
		"Archive": v2.MailboxAttrArchive,
	}
	var names []string
	for _, d := range data {
		names = append(names, d.Mailbox)
		want, ok := roles[d.Mailbox]
		require.True(t, ok, "mailbox %q has no role and must not be listed", d.Mailbox)
		// Exact role per mailbox: a mutant that stamps the same role on every
		// mailbox must fail here.
		assert.Contains(t, d.Attrs, want, "mailbox %q must carry its own role %q", d.Mailbox, want)
	}
	assert.ElementsMatch(t, []string{"Archive", "Drafts", "Junk", "Sent", "Trash"}, names)
}

func TestListSubscribedAttributeOnlyOnRequest(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())
	require.NoError(t, c.Subscribe("Box").Wait())

	// Plain LIST: no \Subscribed attribute, and no CHILDINFO extended item
	// (WriteList would append CHILDINFO whenever ChildInfo is non-nil, which
	// imaptest rejects as an extra argument).
	data, err := c.List("", "Box", nil).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1)
	assert.NotContains(t, data[0].Attrs, v2.MailboxAttrSubscribed)
	assert.Nil(t, data[0].ChildInfo)

	// RETURN (SUBSCRIBED) must surface it.
	data, err = c.List("", "Box", &v2.ListOptions{ReturnSubscribed: true}).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1)
	assert.Contains(t, data[0].Attrs, v2.MailboxAttrSubscribed)
}

func TestListSubscribedOnly(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())

	// go-imap-sql's createMbox omits the sub column, so the schema default
	// (sub INTEGER DEFAULT 1) makes every created mailbox subscribed. Unsubscribe
	// first to get a mailbox that is genuinely not subscribed.
	require.NoError(t, c.Unsubscribe("Box").Wait())

	// LIST (SUBSCRIBED) is a LIST-EXTENDED select option, which this adapter
	// does not advertise. The v2 server parses it regardless, and LSUB routes
	// to the same List method with SelectSubscribed + SelectRecursiveMatch, so
	// this exercises the subscribed-only path that LSUB depends on. The
	// pattern is "Box" rather than "*" because INBOX is always subscribed and
	// would show up in a wildcard listing.
	data, err := c.List("", "Box", &v2.ListOptions{SelectSubscribed: true}).Collect()
	require.NoError(t, err)
	assert.Empty(t, data)

	require.NoError(t, c.Subscribe("Box").Wait())
	data, err = c.List("", "Box", &v2.ListOptions{SelectSubscribed: true}).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1)
	assert.Equal(t, "Box", data[0].Mailbox)
	// SelectSubscribed means every returned mailbox is subscribed, so the
	// attribute must be attached without any Return option.
	assert.Contains(t, data[0].Attrs, v2.MailboxAttrSubscribed)
}

// TestListPlainIncludesUnsubscribed pins that the subscribed flag is only
// passed to ListMailboxes when the client asked for it: defaulting to the
// subscribed-only query would silently hide every unsubscribed mailbox.
func TestListPlainIncludesUnsubscribed(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())
	require.NoError(t, c.Unsubscribe("Box").Wait())

	data, err := c.List("", "Box", nil).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1, "a plain LIST must return unsubscribed mailboxes")
	assert.Equal(t, "Box", data[0].Mailbox)
	assert.NotContains(t, data[0].Attrs, v2.MailboxAttrSubscribed)
}

func TestStatusRequestedItemsOnly(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	data, err := c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	require.NotNil(t, data.NumMessages)
	assert.Equal(t, uint32(0), *data.NumMessages)
	// UIDNext is a non-pointer imap.UID, so it is always populated; only the
	// pointer fields reveal what the client actually asked for.
	assert.Nil(t, data.NumUnseen)
	assert.Nil(t, data.Size)
}

// TestStatusValues pins the value mapping, not just pointer presence: a
// swapped or mis-sourced field would silently break client resync.
func TestStatusValues(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	// Seeded through the backend because APPEND and STORE arrive in Task 10.
	seenRaw := "Subject: one\r\n\r\n1\r\n"
	unseenRaw := "Subject: two\r\n\r\n2\r\n"
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		v1literal(strings.NewReader(seenRaw), len(seenRaw)), nil))
	require.NoError(t, u.CreateMessage("INBOX", []string{string(v2.FlagSeen)}, time.Time{},
		v1literal(strings.NewReader(unseenRaw), len(unseenRaw)), nil))

	data, err := c.Status("INBOX", &v2.StatusOptions{
		NumMessages: true, NumUnseen: true, UIDNext: true, UIDValidity: true,
	}).Wait()
	require.NoError(t, err)
	require.NotNil(t, data.NumMessages)
	require.NotNil(t, data.NumUnseen)
	// NumRecent is never requested here, so st.Recent stays 0: a mutant that
	// sourced MESSAGES from st.Recent dies on this value only incidentally. The
	// test does not claim MESSAGES/RECENT provenance is independently pinned.
	assert.Equal(t, uint32(2), *data.NumMessages, "MESSAGES comes from st.Messages")
	assert.Equal(t, uint32(1), *data.NumUnseen, "UNSEEN comes from st.Unseen, not MESSAGES")
	// UIDNEXT is the next unused UID. A swap mutant puts a random uint32 here,
	// so this single assertion is what kills it; the UIDVALIDITY assertions
	// below are secondary and ride on a PRNG value (createMbox uses
	// prng.Uint32()), so do not rely on them alone.
	assert.Equal(t, v2.UID(3), data.UIDNext, "UIDNEXT is the next unused UID, not UIDVALIDITY")
	assert.NotZero(t, data.UIDValidity, "UIDVALIDITY must be populated")
	assert.NotEqual(t, v2.UID(data.UIDValidity), data.UIDNext,
		"UIDNEXT and UIDVALIDITY must not be swapped")
}

// TestStatusAppendLimitSkipsZero pins that a backend reporting no limit
// leaves the v2 field nil so the wire carries APPENDLIMIT NIL rather than
// APPENDLIMIT 0. The test server sets no Opts.MaxMsgBytes.
//
// The adaptor's nil is not directly visible through imapclient: readStatusAttVal
// decodes "APPENDLIMIT NIL" into a non-nil *uint32 holding ^uint32(0). Asserting
// that sentinel is the closest proxy available without a raw TCP connection, and
// it still distinguishes NIL from 0.
func TestStatusAppendLimitSkipsZero(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	data, err := c.Status("INBOX", &v2.StatusOptions{AppendLimit: true}).Wait()
	require.NoError(t, err)
	require.NotNil(t, data.AppendLimit)
	assert.Equal(t, ^uint32(0), *data.AppendLimit,
		"no configured limit must be encoded as APPENDLIMIT NIL, not 0")
}

// TestListReturnStatus pins that LIST's embedded STATUS uses the same builder
// as the Status command; dropping or mis-optioning it is otherwise invisible.
func TestListReturnStatus(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	boxRaw := "Subject: one\r\n\r\n1\r\n"
	require.NoError(t, u.CreateMessage("Box", nil, time.Time{},
		v1literal(strings.NewReader(boxRaw), len(boxRaw)), nil))

	data, err := c.List("", "Box", &v2.ListOptions{
		ReturnStatus: &v2.StatusOptions{NumMessages: true},
	}).Collect()
	require.NoError(t, err)
	require.Len(t, data, 1)
	require.NotNil(t, data[0].Status, "LIST RETURN (STATUS) must populate ListData.Status")
	require.NotNil(t, data[0].Status.NumMessages)
	assert.Equal(t, uint32(1), *data[0].Status.NumMessages)
}

func TestStatusMissingMailbox(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	_, err := c.Status("Nope", &v2.StatusOptions{NumMessages: true}).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NONEXISTENT")
}
