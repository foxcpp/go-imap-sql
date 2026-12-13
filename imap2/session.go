package imap2

import (
	"math"
	"time"

	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
)

var (
	_ imapserver.Session            = (*session)(nil)
	_ imapserver.SessionMove        = (*session)(nil)
	_ imapserver.SessionNamespace   = (*session)(nil)
	_ imapserver.SessionAppendLimit = (*session)(nil)
)

type session struct {
	bkd *imapsql.Backend

	conn *imapserver.Conn
	user backend.User

	mbox     backend.Mailbox
	mboxName string
	readOnly bool

	queue *updateQueue
}

// Commands not yet implemented return errUnimpl, a tagged NO, so a half-built
// adapter fails loudly instead of silently answering OK. Every method must at
// least be declared: imapserver refuses to serve a connection whose capability
// set advertises MOVE/NAMESPACE unless the session implements the matching
// optional interfaces, and every test helper passes Caps().

// Close releases the selected mailbox. imapserver calls it once, when the
// connection is torn down, so the per-selection state does not need resetting
// beyond clearing the handle.
func (s *session) Close() error {
	if s.mbox != nil {
		err := s.mbox.Close()
		s.mbox = nil
		return err
	}
	return nil
}

// Login is implemented here because every later test needs an authenticated
// connection before its own command can be exercised.
func (s *session) Login(username, password string) error {
	u, err := s.bkd.Login(nil, username, password)
	if err != nil {
		return translateErr(err)
	}
	s.user = u
	return nil
}

// Select implements the SELECT and EXAMINE commands. imapserver has already
// unselected a previously selected mailbox before calling this, but the
// lifecycle is also reachable through a session that selected directly.
func (s *session) Select(name string, options *imap.SelectOptions) (*imap.SelectData, error) {
	if s.mbox != nil {
		if err := s.Unselect(); err != nil {
			return nil, err
		}
	}

	// go-imap-sql never fills in MailboxStatus.ReadOnly (the v1 server derived
	// read-only from the command and ORed it in itself), so the request is the
	// only source of truth.
	readOnly := options != nil && options.ReadOnly
	status, mbox, err := s.user.GetMailbox(name, readOnly, s.queue)
	if err != nil {
		return nil, translateErr(err)
	}

	s.mbox = mbox
	s.mboxName = name
	s.readOnly = readOnly

	return &imap.SelectData{
		Flags:             toV2Flags(status.Flags),
		PermanentFlags:    toV2Flags(status.PermanentFlags),
		NumMessages:       status.Messages,
		FirstUnseenSeqNum: status.UnseenSeqNum,
		NumRecent:         status.Recent,
		UIDNext:           imap.UID(status.UidNext),
		UIDValidity:       status.UidValidity,
		NoModSeq:          true,
		ReadOnly:          readOnly,
	}, nil
}

func (s *session) Create(mailbox string, options *imap.CreateOptions) error {
	return errUnimpl("Create")
}

func (s *session) Delete(mailbox string) error { return errUnimpl("Delete") }

func (s *session) Rename(mailbox, newName string, options *imap.RenameOptions) error {
	return errUnimpl("Rename")
}

func (s *session) Subscribe(mailbox string) error   { return errUnimpl("Subscribe") }
func (s *session) Unsubscribe(mailbox string) error { return errUnimpl("Unsubscribe") }

func (s *session) List(w *imapserver.ListWriter, ref string, patterns []string, options *imap.ListOptions) error {
	return errUnimpl("List")
}

func (s *session) Status(mailbox string, options *imap.StatusOptions) (*imap.StatusData, error) {
	return nil, errUnimpl("Status")
}

func (s *session) Append(mailbox string, r imap.LiteralReader, options *imap.AppendOptions) (*imap.AppendData, error) {
	return nil, errUnimpl("Append")
}

// Poll synchronises the selected mailbox handle and flushes its updates.
//
// Mailbox.Poll is the handle's Sync: it turns go-imap-mess's pending state
// (pendingCreated, pendingFlags, pendingExpunge) into backend.Update values
// delivered to s.queue. Draining without it would leave NOOP and the
// post-command poll permanently silent about external deliveries.
//
// Sync(false) withholds expunges without clearing them, so a gated poll keeps
// them for a later ungated one.
func (s *session) Poll(w *imapserver.UpdateWriter, allowExpunge bool) error {
	if s.mbox == nil {
		s.queue.discard()
		return nil
	}
	if err := s.mbox.Poll(allowExpunge); err != nil {
		return err
	}
	return s.queue.drain(w, allowExpunge)
}

// Idle streams mailbox updates until stop is closed. imapserver runs it in a
// goroutine of its own and writes to w only from there, so draining on a
// ticker is safe.
func (s *session) Idle(w *imapserver.UpdateWriter, stop <-chan struct{}) error {
	if s.mbox == nil {
		return nil
	}

	// mbox.Idle syncs the handle on its own notifications and returns once stop
	// closes. Waiting for it before the final drain means updates produced on
	// the way out still reach the client.
	idled := make(chan struct{})
	mbox := s.mbox
	go func() {
		defer close(idled)
		mbox.Idle(stop)
	}()

	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-stop:
			<-idled
			return s.queue.drain(w, true)
		case <-ticker.C:
			if err := s.queue.drain(w, true); err != nil {
				return err
			}
		}
	}
}

func (s *session) Unselect() error {
	if s.mbox == nil {
		return nil
	}
	err := s.mbox.Close()
	s.mbox = nil
	s.mboxName = ""
	s.readOnly = false

	// CLOSE expunges before unselecting; a queued expunge would otherwise be
	// drained in Authenticated state, where it is meaningless.
	s.queue.discard()
	return err
}

func (s *session) Expunge(w *imapserver.ExpungeWriter, uids *imap.UIDSet) error {
	return errUnimpl("Expunge")
}

func (s *session) Search(kind imapserver.NumKind, criteria *imap.SearchCriteria, options *imap.SearchOptions) (*imap.SearchData, error) {
	return nil, errUnimpl("Search")
}

func (s *session) Fetch(w *imapserver.FetchWriter, numSet imap.NumSet, options *imap.FetchOptions) error {
	return errUnimpl("Fetch")
}

func (s *session) Store(w *imapserver.FetchWriter, numSet imap.NumSet, flags *imap.StoreFlags, options *imap.StoreOptions) (*imap.StoreData, error) {
	return nil, errUnimpl("Store")
}

func (s *session) Copy(numSet imap.NumSet, dest string) (*imap.CopyData, error) {
	return nil, errUnimpl("Copy")
}

func (s *session) Move(w *imapserver.MoveWriter, numSet imap.NumSet, dest string) error {
	return errUnimpl("Move")
}

func (s *session) Namespace() (*imap.NamespaceData, error) { return nil, errUnimpl("Namespace") }

// AppendLimit reports the backend-wide limit. Per-user and per-mailbox
// overrides are enforced by go-imap-sql itself; math.MaxUint32 means
// "unlimited" because v2 cannot express a NIL limit through this interface.
func (s *session) AppendLimit() uint32 {
	if l := s.bkd.CreateMessageLimit(); l != nil {
		return *l
	}
	return math.MaxUint32
}
