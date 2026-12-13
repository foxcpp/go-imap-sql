package imap2

import (
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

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
