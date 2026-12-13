package imap2

import (
	"math"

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

// The method bodies below are placeholders replaced by later tasks. They exist
// now because imapserver refuses to serve a connection whose capability set
// advertises MOVE/NAMESPACE unless the session implements the matching
// optional interfaces, and every test helper passes Caps().

func (s *session) Close() error { return nil }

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

func (s *session) Select(mailbox string, options *imap.SelectOptions) (*imap.SelectData, error) {
	return nil, errUnimpl("Select")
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

// Poll and Idle are intentionally no-ops until Task 5. imapserver calls Poll
// after every successful command, outside its error-to-status path
// (imapserver/conn.go readCommand), so returning errUnimpl here would tear
// down the connection instead of failing one command.
func (s *session) Poll(w *imapserver.UpdateWriter, allowExpunge bool) error {
	// TODO(Task 5): drain s.queue into w.
	return nil
}

func (s *session) Idle(w *imapserver.UpdateWriter, stop <-chan struct{}) error {
	// TODO(Task 5): block on stop, draining s.queue into w.
	return nil
}

func (s *session) Unselect() error { return errUnimpl("Unselect") }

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
