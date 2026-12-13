package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCreateSpecialUse(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Sent", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrSent},
	}).Wait())

	// Verified through the backend rather than LIST: the assertion is about
	// what CREATE stored, and going through the command layer would mix that
	// with LIST's attribute translation.
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)

	var found bool
	for _, info := range infos {
		if info.Name == "Sent" {
			found = true
			assert.Contains(t, info.Attributes, string(v2.MailboxAttrSent))
		}
	}
	assert.True(t, found, "Sent was not created")
}

func TestCreateDuplicateIsAlreadyExists(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())

	err := c.Create("Box", nil).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "ALREADYEXISTS")
}

func TestCreateMultipleSpecialUseIsNo(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())

	// go-imap-sql's CreateMailboxSpecial takes one attribute, so a multi-role
	// CREATE cannot be honoured. RFC 6154 §3 requires refusing the whole
	// command rather than creating a mailbox that is not what was asked for.
	err := c.Create("Mixed", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrDrafts, v2.MailboxAttrSent},
	}).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")

	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)
	require.Len(t, infos, 1, "a rejected CREATE must not create a mailbox")
	assert.Equal(t, "INBOX", infos[0].Name)
}

func TestCreateUnsupportedSpecialUseIsNo(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	// go-imap-sql supports only the five standard special-use attributes and
	// rejects the rest with ErrUnsupportedSpecialAttr. Asserting the mapped text
	// pins that the error went through translateErr rather than surfacing raw.
	err := c.Create("All", &v2.CreateOptions{
		SpecialUse: []v2.MailboxAttr{v2.MailboxAttrAll},
	}).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")
	require.Contains(t, err.Error(), "Special-use attribute is not supported")
}

func TestNamespace(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	ns, err := c.Namespace().Wait()
	require.NoError(t, err)
	require.Len(t, ns.Personal, 1)
	assert.Equal(t, "", ns.Personal[0].Prefix)
	// go-imap-sql's MailboxPathSep is ".", not "/".
	assert.Equal(t, '.', ns.Personal[0].Delim)
	// Unavailable namespace classes must be NIL, not an empty list. The v2
	// client cannot tell those apart (both decode to nil), so this only
	// documents intent; TestNamespaceAbsentClassesStayNil in
	// session_internal_test.go is what actually pins the conversion.
	assert.Nil(t, ns.Other)
	assert.Nil(t, ns.Shared)
}

func TestDeleteMailbox(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())
	require.NoError(t, c.Delete("Box").Wait())

	// Verified through the backend for the same reason as TestCreateSpecialUse:
	// the assertion is about what DELETE removed, not about LIST output.
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)
	require.Len(t, infos, 1, "only INBOX must remain")
	assert.Equal(t, "INBOX", infos[0].Name)
	for _, info := range infos {
		assert.NotEqual(t, "Box", info.Name, "Box survived DELETE")
	}
}

func TestRenameMovesMailbox(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Old", nil).Wait())
	require.NoError(t, c.Rename("Old", "New", nil).Wait())

	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)

	var names []string
	for _, info := range infos {
		names = append(names, info.Name)
	}
	assert.Contains(t, names, "New", "RENAME did not create the new name")
	assert.NotContains(t, names, "Old", "RENAME did not remove the old name")
}

func TestDeleteInboxIsRefused(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	// Core rejects this with a plain error, which would map to SERVERBUG;
	// the adapter refuses it up front instead.
	err := c.Delete("INBOX").Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")
	require.NotContains(t, err.Error(), "SERVERBUG")
}

// TestDeleteInboxCaseFoldMatchesCore pins that the adapter folds the name the
// same way core does. U+0130 "İNBOX" lowercases to "inbox" but is not EqualFold
// to "INBOX"; with the wrong comparison the request reaches core, which rejects
// it with a plain error that surfaces as NO [SERVERBUG].
func TestDeleteInboxCaseFoldMatchesCore(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	err := c.Delete("\u0130NBOX").Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NO")
	require.NotContains(t, err.Error(), "SERVERBUG")
}

func TestDeleteMissingMailboxIsNonExistent(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	err := c.Delete("Nope").Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "NONEXISTENT")
}

func TestSubscribeAndUnsubscribe(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())

	// createMbox omits the `sub` column and the schema defaults it to 1, so a
	// freshly created mailbox is already subscribed.
	require.NoError(t, c.Unsubscribe("Box").Wait())
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	subbed, err := u.ListMailboxes(true)
	require.NoError(t, err)
	for _, info := range subbed {
		assert.NotEqual(t, "Box", info.Name, "Box is still subscribed")
	}

	require.NoError(t, c.Subscribe("Box").Wait())
	subbed, err = u.ListMailboxes(true)
	require.NoError(t, err)
	var found bool
	for _, info := range subbed {
		if info.Name == "Box" {
			found = true
		}
	}
	assert.True(t, found, "Box is not subscribed after SUBSCRIBE")
}
