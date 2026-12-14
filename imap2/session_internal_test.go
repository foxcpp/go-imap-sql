package imap2

import (
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	imapv1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/foxcpp/go-imap-sql"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// newInternalSession builds a session against a throwaway database with no
// network connection, so unexported state can be asserted directly.
func newInternalSession(t *testing.T) *session {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "db.sqlite") + "?_fk=ON"
	bkd, err := imapsql.New("sqlite3", dsn,
		&imapsql.FSStore{Root: t.TempDir()}, imapsql.Opts{})
	require.NoError(t, err)
	t.Cleanup(func() { bkd.Close() })

	s := &session{bkd: bkd, queue: &updateQueue{}}
	require.NoError(t, s.Login("u", "p"))
	return s
}

func TestUnselectDiscardsQueue(t *testing.T) {
	s := newInternalSession(t)
	_, err := s.Select("INBOX", nil)
	require.NoError(t, err)

	require.NoError(t, s.queue.SendUpdate(&backend.ExpungeUpdate{SeqNum: 1}))
	require.NoError(t, s.Unselect())
	assert.True(t, s.queue.empty(), "a queued expunge must not outlive the selection")
}

func TestSelectPinsReadOnlyInSelectData(t *testing.T) {
	s := newInternalSession(t)

	data, err := s.Select("INBOX", &v2.SelectOptions{ReadOnly: true})
	require.NoError(t, err)
	assert.True(t, data.ReadOnly)
	assert.Error(t, s.checkWritable(), "an EXAMINE selection must reject writes")
}

func TestSelectPinsNumRecent(t *testing.T) {
	s := newInternalSession(t)

	u, err := s.bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	require.NoError(t, u.CreateMessage("INBOX", nil, time.Time{},
		literal{r: nopLiteral{strings.NewReader("Subject: a\r\n\r\na\r\n"), 22}}, nil))

	data, err := s.Select("INBOX", nil)
	require.NoError(t, err)
	assert.Equal(t, uint32(1), data.NumRecent, "SelectData must carry the recent count")
}

// fakeMailbox is a backend.Mailbox double. The embedded interface satisfies the
// type; any method outside the idle/poll/close trio panics on the nil value,
// which keeps an unexpected call from passing silently.
type fakeMailbox struct {
	backend.Mailbox

	closed atomic.Bool

	hold    chan struct{} // non-nil: Idle blocks on it after observing done
	idling  chan struct{} // closed on entering Idle
	stopped chan struct{} // closed once Idle observed done
	idled   chan struct{} // closed when Idle returned
}

func newFakeMailbox() *fakeMailbox {
	return &fakeMailbox{
		idling:  make(chan struct{}),
		stopped: make(chan struct{}),
		idled:   make(chan struct{}),
	}
}

func (m *fakeMailbox) Idle(done <-chan struct{}) {
	close(m.idling)
	<-done
	close(m.stopped)
	if m.hold != nil {
		<-m.hold
	}
	close(m.idled)
}

func (m *fakeMailbox) Poll(expunge bool) error { return nil }

func (m *fakeMailbox) Close() error {
	m.closed.Store(true)
	return nil
}

// TestSelectionAccessors pins the swap semantics later tasks rely on: the
// setters hand back the previous selection so only the caller closes it, and
// isSelected matches on the stored name.
func TestSelectionAccessors(t *testing.T) {
	s := newInternalSession(t)

	first := newFakeMailbox()
	require.Nil(t, s.setSelection(first, "INBOX", false))
	assert.False(t, s.isSelected("Archive"), "a different name must not match")

	second := newFakeMailbox()
	require.Same(t, first, s.setSelection(second, "Archive", true))
	assert.True(t, s.isSelected("Archive"))
	assert.False(t, s.isSelected("INBOX"), "the previous name must be replaced")

	mbox, readOnly := s.selected()
	require.Same(t, second, mbox)
	assert.True(t, readOnly)

	require.Same(t, second, s.clearSelection())
	_, ok := s.selected()
	assert.False(t, ok)
}

// TestCloseReleasesSelection pins that the backend mailbox handle is released.
// No client-side observer exists for the real handle (go-imap-mess keeps its
// registry behind imapsql.Backend), so a fake is the only way to see it.
func TestCloseReleasesSelection(t *testing.T) {
	s := newInternalSession(t)
	mbox := newFakeMailbox()
	require.Nil(t, s.setSelection(mbox, "INBOX", false))

	require.NoError(t, s.Close())
	assert.True(t, mbox.closed.Load(), "Close must release the backend mailbox handle")
	_, ok := s.selected()
	assert.False(t, ok, "Close must clear the selection")
}

// TestIdleWaitsForIdler pins that Idle does not return while its idler
// goroutine still runs. imapserver moves on to the next command (SELECT, CLOSE,
// teardown) as soon as stop closes, so an early return would let the connection
// goroutine release per-selection state with the idler still using it.
func TestIdleWaitsForIdler(t *testing.T) {
	s := newInternalSession(t)
	mbox := newFakeMailbox()
	mbox.hold = make(chan struct{})
	require.Nil(t, s.setSelection(mbox, "INBOX", false))

	stop := make(chan struct{})
	errc := make(chan error, 1)
	go func() { errc <- s.Idle(nil, stop) }()

	<-mbox.idling
	close(stop)
	<-mbox.stopped // the fake now blocks in Idle until released

	select {
	case err := <-errc:
		t.Fatalf("Idle returned (%v) while its idler goroutine was still running", err)
	case <-time.After(200 * time.Millisecond):
	}

	close(mbox.hold)
	require.NoError(t, <-errc)
}

// TestIdleRacesUnselect reproduces the real hazard: imapserver closes stop and
// returns from handleIdle without waiting for the session's Idle, so Unselect
// can clear the selection while that goroutine is still on its way in.
//
// The race detector is the assertion: without the mutexed accessors the entry
// read of the selection races with Unselect's write, and a nil read dereferences
// the interface outside imapserver's recover. The queue stays empty, so the nil
// UpdateWriter is never written to.
func TestIdleRacesUnselect(t *testing.T) {
	s := newInternalSession(t)

	for i := 0; i < 20; i++ {
		mbox := newFakeMailbox()
		require.Nil(t, s.setSelection(mbox, "INBOX", false))

		stop := make(chan struct{})
		errc := make(chan error, 1)
		unsel := make(chan error, 1)

		start := make(chan struct{})
		go func() {
			<-start
			errc <- s.Idle(nil, stop)
		}()
		go func() {
			<-start
			unsel <- s.Unselect()
		}()
		close(start)

		require.NoError(t, <-unsel)
		close(stop)
		require.NoError(t, <-errc)
	}
}

// TestRenameUpdatesSelectedName pins the bookkeeping a successful RENAME must
// preserve. RENAME deliberately does not unselect (v2 leaves the connection
// Selected across the command), so the adapter retargets its own record of the
// name instead of dropping the handle.
func TestRenameUpdatesSelectedName(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Old", nil))
	_, err := s.Select("Old", nil)
	require.NoError(t, err)

	require.NoError(t, s.Rename("Old", "New", nil))
	assert.True(t, s.isSelected("New"), "the selection must follow the rename")
	assert.False(t, s.isSelected("Old"))
}

func TestRenameUnrelatedMailboxKeepsSelection(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Other", nil))
	_, err := s.Select("INBOX", nil)
	require.NoError(t, err)

	require.NoError(t, s.Rename("Other", "Renamed", nil))
	assert.True(t, s.isSelected("INBOX"))
}

func TestRenameKeepsReadOnlyAndQueue(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Old", nil))
	_, err := s.Select("Old", &v2.SelectOptions{ReadOnly: true})
	require.NoError(t, err)
	require.NoError(t, s.queue.SendUpdate(&backend.ExpungeUpdate{SeqNum: 1}))

	require.NoError(t, s.Rename("Old", "New", nil))
	assert.True(t, s.isSelected("New"))
	// A rename must not change the access mode nor discard queued updates.
	assert.Error(t, s.checkWritable(), "the selection must still be read-only")
	assert.False(t, s.queue.empty(), "a rename must not discard the update queue")
}

// TestRenameAncestorRetargetsChild pins that an ancestor rename moves the
// selection. The selected name has to exist before the rename, so the mailboxes
// are created as "Foo.Bar": Create makes the "Foo" parent along the way, and
// core then rewrites the child row by prefix.
func TestRenameAncestorRetargetsChild(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Foo.Bar", nil))
	_, err := s.Select("Foo.Bar", nil)
	require.NoError(t, err)

	// Renaming an ancestor renames the selected child too: core rewrites the
	// child rows by prefix, so the adapter's record must follow.
	require.NoError(t, s.Rename("Foo", "Baz", nil))
	assert.True(t, s.isSelected("Baz.Bar"), "the selection must follow an ancestor rename")
}

// TestRenameTrailingDelimiterSiblingKeepsSelection pins that a RENAME only
// retargets the selection when core actually renamed the selected row. Core
// renames by exact name and "Foo." is a legal sibling of "Foo", so stripping a
// trailing delimiter from the source name would turn an unrelated rename into a
// retarget.
func TestRenameTrailingDelimiterSiblingKeepsSelection(t *testing.T) {
	s := newInternalSession(t)
	// Create("Foo.") also creates the "Foo" parent row.
	require.NoError(t, s.Create("Foo.", nil))
	_, err := s.Select("Foo", nil)
	require.NoError(t, err)

	require.NoError(t, s.Rename("Foo.", "Baz", nil))

	u, err := s.bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	infos, err := u.ListMailboxes(false)
	require.NoError(t, err)
	names := make([]string, 0, len(infos))
	for _, info := range infos {
		names = append(names, info.Name)
	}
	assert.Contains(t, names, "Foo", "the selected row must survive the sibling rename")
	assert.Contains(t, names, "Baz")
	assert.NotContains(t, names, "Foo.")

	assert.True(t, s.isSelected("Foo"), "the rename touched only Foo., so the selection stays on Foo")
}

// TestRenameToTrailingDelimiterKeepsDelimiter pins that the recorded name is the
// row core created. Renaming "Foo" to "Baz." makes core create a "Baz" parent
// alongside the renamed "Baz." row, so a stripped recording would point the
// selection at the parent instead of the mailbox it is open on.
func TestRenameToTrailingDelimiterKeepsDelimiter(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Foo", nil))
	_, err := s.Select("Foo", nil)
	require.NoError(t, err)

	require.NoError(t, s.Rename("Foo", "Baz.", nil))
	assert.True(t, s.isSelected("Baz."), "the selection must follow the renamed row")
	assert.False(t, s.isSelected("Baz"), "Baz is the parent core created for Baz., not the renamed row")
}

// TestRenameFailureKeepsSelection pins the ordering inside Rename: the recorded
// name may only move once core has committed the rename, or a rejected RENAME
// would leave the selection pointing at a mailbox that does not exist.
func TestRenameFailureKeepsSelection(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Old", nil))
	require.NoError(t, s.Create("Taken", nil))
	_, err := s.Select("Old", nil)
	require.NoError(t, err)

	require.Error(t, s.Rename("Old", "Taken", nil))
	assert.True(t, s.isSelected("Old"), "a failed rename must not retarget the selection")
}

// TestNamespaceAbsentClassesStayNil pins the wire shape of an absent namespace
// class. The v2 client decodes both "NIL" and "()" into a nil slice, so only the
// conversion can be asserted directly: RFC 2342 §5 requires NIL, and an empty
// slice would serialise as "()".
func TestNamespaceAbsentClassesStayNil(t *testing.T) {
	s := newInternalSession(t)

	ns, err := s.Namespace()
	require.NoError(t, err)
	assert.Nil(t, ns.Other, "an absent namespace class must be NIL, not an empty list")
	assert.Nil(t, ns.Shared)
	assert.Nil(t, toV2Namespaces(nil))
}

// statusFailingUser wraps a backend.User so Status fails for one mailbox name.
// Everything else delegates, so ListMailboxes still reports the mailbox and the
// failure happens only when List tries to attach its STATUS data.
type statusFailingUser struct {
	backend.User
	failName string
}

func (u statusFailingUser) Status(name string, items []imapv1.StatusItem) (*imapv1.MailboxStatus, error) {
	if name == u.failName {
		return nil, backend.ErrNoSuchMailbox
	}
	return u.User.Status(name, items)
}

// TestListStatusErrorPropagates fences the per-mailbox STATUS call inside LIST
// RETURN (STATUS): a failure there must abort the command rather than leave the
// mailbox out of the reply. The only reachable trigger through the real backend
// is a DELETE racing the LIST, so the user is wrapped instead.
func TestListStatusErrorPropagates(t *testing.T) {
	s := newInternalSession(t)
	require.NoError(t, s.Create("Box", &v2.CreateOptions{}))

	s.mu.Lock()
	s.user = statusFailingUser{User: s.user, failName: "Box"}
	s.mu.Unlock()

	// The pattern matches only the failing mailbox, so WriteList is never
	// reached and the nil ListWriter is safe; only the error path runs.
	err := s.List(nil, "", []string{"Box"}, &v2.ListOptions{
		ReturnStatus: &v2.StatusOptions{NumMessages: true},
	})
	require.Error(t, err, "a per-mailbox STATUS failure must abort LIST, not be swallowed")
}

// The four fences below pin checkSelected() in the mutators. imapserver rejects
// every one of these commands outside Selected state, so the guard is
// unreachable over the wire and a wire test cannot pin it — a mutant deleting
// the call survives. Driving the session directly is the seam that makes it
// observable. A nil writer is safe because checkSelected() runs first.

func TestStoreStaleSelectionIsClientBug(t *testing.T) {
	s := newInternalSession(t)
	_, err := s.Store(nil, v2.SeqSetNum(1), &v2.StoreFlags{
		Op: v2.StoreFlagsAdd, Flags: []v2.Flag{v2.FlagSeen},
	}, nil)
	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)
}

func TestCopyStaleSelectionIsClientBug(t *testing.T) {
	s := newInternalSession(t)
	_, err := s.Copy(v2.SeqSetNum(1), "Other")
	var imapErr *v2.Error
	require.ErrorAs(t, err, &imapErr)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)
}

// Expunge takes uids == nil: otherwise the UID-EXPUNGE rejection fires before
// the selection guard.
func TestExpungeStaleSelectionIsClientBug(t *testing.T) {
	s := newInternalSession(t)
	var imapErr *v2.Error
	require.ErrorAs(t, s.Expunge(nil, nil), &imapErr)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)
}

func TestMoveStaleSelectionIsClientBug(t *testing.T) {
	s := newInternalSession(t)
	var imapErr *v2.Error
	require.ErrorAs(t, s.Move(nil, v2.SeqSetNum(1), "Other"), &imapErr)
	assert.Equal(t, v2.ResponseCodeClientBug, imapErr.Code)
}
