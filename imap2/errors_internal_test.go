package imap2

import (
	"errors"
	"testing"

	imapv1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	v2 "github.com/emersion/go-imap/v2"
	imapsql "github.com/foxcpp/go-imap-sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestTranslateErr(t *testing.T) {
	cases := []struct {
		in   error
		code v2.ResponseCode
	}{
		{backend.ErrNoSuchMailbox, v2.ResponseCodeNonExistent},
		{backend.ErrMailboxAlreadyExists, v2.ResponseCodeAlreadyExists},
		{backend.ErrTooBig, v2.ResponseCodeTooBig},
		{backend.ErrInvalidCredentials, v2.ResponseCodeAuthenticationFailed},
	}
	for _, tc := range cases {
		var imapErr *v2.Error
		require.ErrorAs(t, translateErr(tc.in), &imapErr)
		assert.Equal(t, tc.code, imapErr.Code)
	}
}

func TestTranslateErrSerialization(t *testing.T) {
	in := imapsql.SerializationError{Err: errors.New("database is locked")}
	var imapErr *v2.Error
	require.ErrorAs(t, translateErr(in), &imapErr)
	assert.Equal(t, v2.ResponseCodeUnavailable, imapErr.Code)
}

// failingMailbox fails UpdateMessagesFlags with an error that is NOT
// mess.ErrNoMessages, so a swallow scoped only to that sentinel must let it
// through. Every other method is inherited from the embedded nil interface and
// would panic if Store called it, which pins the one call that matters.
type failingMailbox struct{ backend.Mailbox }

func (failingMailbox) UpdateMessagesFlags(uid bool, seqset *imapv1.SeqSet, op imapv1.FlagsOp, silent bool, flags []string) error {
	return errors.New("disk on fire")
}

func TestStoreSwallowsOnlyErrNoMessages(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Box", nil))
	_, err := s.Select("Box", nil)
	require.NoError(t, err)

	// Swap in a handle whose flag update fails for an unrelated reason. Store
	// calls ResolveSeq inside the backend before UpdateMessagesFlags, but the
	// swap replaces the whole handle, so this exercises the swallow branch.
	s.setSelection(failingMailbox{}, "Box", false)

	_, err = s.Store(nil, v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Flags: []v2.Flag{v2.FlagSeen},
	}, nil)
	require.Error(t, err, "a non-ErrNoMessages failure must not be swallowed")

	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.ResponseCodeServerBug, imapErr.Code,
		"an unexpected backend error maps through translateErr's default, not the empty-result branch")
}
