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

	// Verified through the backend, not LIST: List is not implemented until
	// Task 7, so an assertion via c.List would not compile at this boundary.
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
}

func TestDeleteMailbox(t *testing.T) {
	bkd, c := startServerWithHandler(t, nil)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Box", nil).Wait())
	require.NoError(t, c.Delete("Box").Wait())

	// Verified through the backend for the same reason as TestCreateSpecialUse:
	// LIST is not implemented until Task 7.
	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)
	for _, info := range infos {
		assert.NotEqual(t, "Box", info.Name, "Box survived DELETE")
	}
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
