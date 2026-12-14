package imap2

import (
	"testing"

	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	mess "github.com/foxcpp/go-imap-mess"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToV1CriteriaLeavesAbsentFieldsNil(t *testing.T) {
	// go-imap-sql's searchNeedsBody treats a non-nil criteria.Header as "the
	// body is needed", so an empty-but-non-nil map would make every SEARCH read
	// and parse every message. Absent fields must stay nil.
	got := toV1Criteria(&v2.SearchCriteria{Flag: []v2.Flag{v2.FlagSeen}})

	assert.Nil(t, got.Header, "absent header criteria must stay nil")
	assert.Nil(t, got.Body)
	assert.Nil(t, got.Text)
	assert.Nil(t, got.SeqNum)
	assert.Nil(t, got.Uid)
	assert.Nil(t, got.Not)
	assert.Nil(t, got.Or)
	assert.Equal(t, []string{string(v2.FlagSeen)}, got.WithFlags)
}

// searchMailbox is a backend.Mailbox double that answers only SearchMessages.
// The embedded interface is nil, so any other call panics: Search must not
// touch the mailbox beyond the search itself.
type searchMailbox struct {
	backend.Mailbox

	res    []uint32
	err    error
	gotUID bool
	got    *v1.SearchCriteria
}

func (m *searchMailbox) SearchMessages(uid bool, criteria *v1.SearchCriteria) ([]uint32, error) {
	m.gotUID = uid
	m.got = criteria
	return m.res, m.err
}

// newSearchSession returns a session with mb installed as the selection.
func newSearchSession(mb backend.Mailbox) *session {
	s := &session{}
	s.setSelection(mb, "INBOX", false)
	return s
}

func TestSearchBuildsConcreteSetOfRequestedKind(t *testing.T) {
	// imapserver's writeSearch type-switches on the concrete type of
	// SearchData.All and fails the command on a dynamic set. A SeqSet and a
	// UIDSet carrying the same numbers are indistinguishable on the wire, so
	// only the in-process type pins the choice.
	criteria := &v2.SearchCriteria{Flag: []v2.Flag{v2.FlagSeen}}

	mb := &searchMailbox{res: []uint32{2, 4}}
	data, err := newSearchSession(mb).Search(imapserver.NumKindSeq, criteria, &v2.SearchOptions{ReturnAll: true})
	require.NoError(t, err)
	assert.False(t, mb.gotUID, "SEARCH must ask the backend for sequence numbers")
	seqSet, ok := data.All.(v2.SeqSet)
	require.True(t, ok, "All is %T, want imap.SeqSet", data.All)
	assert.Equal(t, []uint32{2, 4}, mustNums(t, seqSet))
	assert.Equal(t, []string{string(v2.FlagSeen)}, mb.got.WithFlags)

	uidMB := &searchMailbox{res: []uint32{2, 4}}
	data, err = newSearchSession(uidMB).Search(imapserver.NumKindUID, criteria, &v2.SearchOptions{ReturnAll: true})
	require.NoError(t, err)
	assert.True(t, uidMB.gotUID, "UID SEARCH must ask the backend for UIDs")
	uidSet, ok := data.All.(v2.UIDSet)
	require.True(t, ok, "All is %T, want imap.UIDSet", data.All)
	assert.Equal(t, []v2.UID{2, 4}, mustUIDs(t, uidSet))
}

// mustNums enumerates a concrete SeqSet, which is what writeSearch does.
func mustNums(t *testing.T, set v2.SeqSet) []uint32 {
	t.Helper()
	nums, ok := set.Nums()
	require.True(t, ok, "set is dynamic: %v", set)
	return nums
}

func mustUIDs(t *testing.T, set v2.UIDSet) []v2.UID {
	t.Helper()
	uids, ok := set.Nums()
	require.True(t, ok, "set is dynamic: %v", set)
	return uids
}

func TestSearchTreatsErrNoMessagesAsEmpty(t *testing.T) {
	// mess.MailboxHandle.ResolveSeq reports ErrNoMessages for an empty
	// mailbox. That is a search with no matches, not a NO. go-imap-sql's
	// current SearchMessages swallows the error inside ResolveCriteria, so no
	// wire test can reach this path; the mock makes the contract explicit.
	mb := &searchMailbox{err: mess.ErrNoMessages}

	data, err := newSearchSession(mb).Search(imapserver.NumKindSeq, &v2.SearchCriteria{},
		&v2.SearchOptions{ReturnAll: true})
	require.NoError(t, err)
	assert.Empty(t, data.AllSeqNums())
}

func TestSearchSetsCountMinMaxOnlyWhenRequested(t *testing.T) {
	criteria := &v2.SearchCriteria{}

	data, err := newSearchSession(&searchMailbox{res: []uint32{1, 3, 7}}).
		Search(imapserver.NumKindSeq, criteria, &v2.SearchOptions{ReturnAll: true})
	require.NoError(t, err)
	assert.Zero(t, data.Count, "COUNT must not be filled when RETURN (COUNT) was not sent")
	assert.Zero(t, data.Min, "MIN must not be filled when RETURN (MIN) was not sent")
	assert.Zero(t, data.Max, "MAX must not be filled when RETURN (MAX) was not sent")

	data, err = newSearchSession(&searchMailbox{res: []uint32{1, 3, 7}}).
		Search(imapserver.NumKindSeq, criteria, &v2.SearchOptions{ReturnCount: true, ReturnMin: true, ReturnMax: true})
	require.NoError(t, err)
	assert.Equal(t, uint32(3), data.Count)
	assert.Equal(t, uint32(1), data.Min)
	assert.Equal(t, uint32(7), data.Max)
}

func TestSearchWithoutSelectionIsClientBug(t *testing.T) {
	_, err := (&session{}).Search(imapserver.NumKindSeq, &v2.SearchCriteria{}, &v2.SearchOptions{})
	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.StatusResponseTypeBad, imapErr.Type)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)
}

func TestSearchResIsClientBug(t *testing.T) {
	// "$" is a zero-length UIDSet distinguished only by pointer identity, so
	// toV1Criteria would turn it into an empty set and answer "no matches"
	// instead of "the last SEARCH result". It must be rejected, not silently
	// degraded. The marker is regenerated by SearchRes, so a plain empty set
	// cannot trigger this.
	criteria := &v2.SearchCriteria{UID: []v2.UIDSet{v2.SearchRes()}}
	_, err := newSearchSession(&searchMailbox{res: []uint32{1}}).
		Search(imapserver.NumKindUID, criteria, &v2.SearchOptions{ReturnAll: true})
	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.StatusResponseTypeBad, imapErr.Type)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)

	// The guard recurses: UID is legal inside NOT.
	nested := &v2.SearchCriteria{Not: []v2.SearchCriteria{{UID: []v2.UIDSet{v2.SearchRes()}}}}
	_, err = newSearchSession(&searchMailbox{res: []uint32{1}}).
		Search(imapserver.NumKindUID, nested, &v2.SearchOptions{ReturnAll: true})
	require.ErrorAs(t, err, &imapErr)
}
