package imap2

import (
	"math"
	"strings"
	"sync"
	"time"

	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-namespace"
	"github.com/foxcpp/go-imap-sql"
)

var (
	_ imapserver.Session            = (*session)(nil)
	_ imapserver.SessionMove        = (*session)(nil)
	_ imapserver.SessionNamespace   = (*session)(nil)
	_ imapserver.SessionAppendLimit = (*session)(nil)
)

// specialUseCreator is the CREATE-SPECIAL-USE extension go-imap-sql adds on top
// of the v1 backend.User interface.
type specialUseCreator interface {
	CreateMailboxSpecial(name, specialUseAttr string) error
}

// namespaceProvider is the NAMESPACE extension, likewise outside backend.User.
type namespaceProvider interface {
	Namespaces() ([]namespace.Namespace, []namespace.Namespace, []namespace.Namespace, error)
}

// pathSep is pathDelim in string form, for prefix arithmetic on mailbox names.
const pathSep = string(pathDelim)

type session struct {
	bkd *imapsql.Backend

	conn *imapserver.Conn
	user backend.User

	// mu guards the selection below. Idle runs on a goroutine imapserver
	// starts and does not join on every path (idle.go closes stop and returns
	// on EOF / a bad DONE line without waiting), so it can outlive its command
	// and overlap Unselect/Close on the connection goroutine. Never read the
	// fields directly; use selected/setSelection/clearSelection/isSelected.
	mu       sync.Mutex
	mbox     backend.Mailbox
	mboxName string
	readOnly bool

	queue *updateQueue
}

// selected returns the current selection. Safe to call from the Idle
// goroutine, which outlives its command.
func (s *session) selected() (backend.Mailbox, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mbox, s.readOnly
}

// setSelection installs a new selection and returns the previous one so the
// caller can close it.
func (s *session) setSelection(mbox backend.Mailbox, name string, readOnly bool) backend.Mailbox {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.mbox
	s.mbox, s.mboxName, s.readOnly = mbox, name, readOnly
	return old
}

// clearSelection drops the selection and returns it for closing. Doing the swap
// under the lock is what makes an in-flight Idle safe: the idler holds the
// handle it captured, and only the caller closes it.
func (s *session) clearSelection() backend.Mailbox {
	s.mu.Lock()
	defer s.mu.Unlock()
	old := s.mbox
	s.mbox, s.mboxName, s.readOnly = nil, "", false
	return old
}

// isSelected reports whether name is the currently selected mailbox.
func (s *session) isSelected(name string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.mbox != nil && s.mboxName == name
}

// noteRenamed retargets the recorded selection name after a successful RENAME.
// The handle and uidMap stay valid: go-imap-sql keys mailbox rows by name, but
// the open handle holds the numeric id, and v2 leaves the connection Selected
// across RENAME.
//
// The match covers the selected mailbox itself and any descendant, because core
// renames children too. It is a literal prefix test, which deliberately does
// not reproduce core's matching rule: core rewrites children with an unescaped
// `LIKE name || '.' || '%'`, and on SQLite LIKE is ASCII-case-insensitive with
// `_`/`%` as wildcards (PostgreSQL uses `=` semantics instead). A case-
// insensitive or wildcard-aware match here would retarget the selection to a
// name core may not have created, so those edge cases stay stale rather than
// guessed. Trailing delimiters are significant: core does not strip them, and
// `CREATE "Foo."` is legal, so no trimming happens either. A rename that does
// not touch the selection is a no-op.
func (s *session) noteRenamed(oldName, newName string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.mbox == nil {
		return
	}
	switch {
	case s.mboxName == oldName:
		s.mboxName = newName
	case strings.HasPrefix(s.mboxName, oldName+pathSep):
		s.mboxName = newName + strings.TrimPrefix(s.mboxName, oldName)
	}
}

// Commands not yet implemented return errUnimpl, a tagged NO, so a half-built
// adapter fails loudly instead of silently answering OK. Every method must at
// least be declared: imapserver refuses to serve a connection whose capability
// set advertises MOVE/NAMESPACE unless the session implements the matching
// optional interfaces, and every test helper passes Caps().

// Close releases the selected mailbox. imapserver calls it once, when the
// connection is torn down. Any goroutine still inside Idle holds its own
// reference to the handle, so clearing the selection here does not affect it.
func (s *session) Close() error {
	mbox := s.clearSelection()
	if mbox == nil {
		return nil
	}
	return mbox.Close()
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
	if mbox, _ := s.selected(); mbox != nil {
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

	s.setSelection(mbox, name, readOnly)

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

// Create implements the CREATE command. A special-use attribute is applied
// through CreateMailboxSpecial; go-imap-sql accepts only the five standard
// attributes and reports ErrUnsupportedSpecialAttr for the rest, which
// translateErr maps to a NO without a response code.
//
// CreateMailboxSpecial carries a single attribute, so a CREATE naming more than
// one is refused rather than creating a mailbox with only the first: RFC 6154 §3
// requires a NO when the server cannot honour the whole request.
func (s *session) Create(mailbox string, options *imap.CreateOptions) error {
	if options == nil || len(options.SpecialUse) == 0 {
		return translateErr(s.user.CreateMailbox(mailbox))
	}
	if len(options.SpecialUse) > 1 {
		return &imap.Error{
			Type: imap.StatusResponseTypeNo,
			Text: "CREATE with multiple special-use attributes is not supported",
		}
	}
	creator, ok := s.user.(specialUseCreator)
	if !ok {
		return &imap.Error{
			Type: imap.StatusResponseTypeNo,
			Code: imap.ResponseCodeServerBug,
			Text: "CREATE-SPECIAL-USE is not supported",
		}
	}
	return translateErr(creator.CreateMailboxSpecial(mailbox, string(options.SpecialUse[0])))
}

// Delete implements the DELETE command. INBOX is refused up front: core rejects
// it with a plain error, which translateErr would report as a server fault. The
// comparison mirrors core's rule in user.go; strings.EqualFold diverges on
// U+0130 "İ", which lowercases to "i" and would otherwise reach core.
func (s *session) Delete(mailbox string) error {
	if strings.ToLower(mailbox) == "inbox" {
		return &imap.Error{
			Type: imap.StatusResponseTypeNo,
			Text: "INBOX cannot be deleted",
		}
	}
	return translateErr(s.user.DeleteMailbox(mailbox))
}

// Rename renames the mailbox and retargets the recorded selection name. It does
// not unselect: v2 leaves the connection Selected across RENAME, and go-imap-sql
// keys the open handle by numeric id, so the selection survives under the new
// name.
func (s *session) Rename(mailbox, newName string, options *imap.RenameOptions) error {
	if err := s.user.RenameMailbox(mailbox, newName); err != nil {
		return translateErr(err)
	}
	s.noteRenamed(mailbox, newName)
	return nil
}

func (s *session) Subscribe(mailbox string) error {
	return translateErr(s.user.SetSubscribed(mailbox, true))
}

func (s *session) Unsubscribe(mailbox string) error {
	return translateErr(s.user.SetSubscribed(mailbox, false))
}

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
	mbox, _ := s.selected()
	if mbox == nil {
		s.queue.discard()
		return nil
	}
	if err := mbox.Poll(allowExpunge); err != nil {
		return err
	}
	return s.queue.drain(w, allowExpunge)
}

// Idle streams mailbox updates until stop is closed. imapserver runs it in a
// goroutine of its own and writes to w only from there, so draining on a
// ticker is safe.
func (s *session) Idle(w *imapserver.UpdateWriter, stop <-chan struct{}) error {
	// Read the selection once, under the accessor. imapserver starts this on a
	// goroutine it does not always join before the connection goroutine runs
	// SELECT or CLOSE, so the idler must own a captured handle and never look
	// at the session's selection again.
	mbox, _ := s.selected()
	if mbox == nil {
		return nil
	}

	// mbox.Idle syncs the handle on its own notifications and returns once stop
	// closes. Joining it before returning is what keeps the next SELECT/CLOSE
	// and connection teardown from releasing the handle underneath it; the
	// final drain then still delivers updates produced on the way out.
	idled := make(chan struct{})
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
	mbox := s.clearSelection()

	// CLOSE expunges before unselecting; a queued expunge would otherwise be
	// drained in Authenticated state, where it is meaningless.
	s.queue.discard()
	if mbox == nil {
		return nil
	}
	return mbox.Close()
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

func (s *session) Namespace() (*imap.NamespaceData, error) {
	// backend.User is the v1 interface; Namespaces is an extension. A backend
	// that does not implement it has no business advertising NAMESPACE, so this
	// is a server fault, the same shape Create uses for CREATE-SPECIAL-USE.
	nsUser, ok := s.user.(namespaceProvider)
	if !ok {
		return nil, &imap.Error{
			Type: imap.StatusResponseTypeNo,
			Code: imap.ResponseCodeServerBug,
			Text: "NAMESPACE is not supported",
		}
	}

	personal, other, shared, err := nsUser.Namespaces()
	if err != nil {
		return nil, translateErr(err)
	}

	return &imap.NamespaceData{
		Personal: toV2Namespaces(personal),
		Other:    toV2Namespaces(other),
		Shared:   toV2Namespaces(shared),
	}, nil
}

// delimRune converts a delimiter string to the rune v2 wants. An empty
// delimiter means "flat namespace" and v2 encodes 0 as NIL.
func delimRune(delim string) rune {
	if delim == "" {
		return 0
	}
	return []rune(delim)[0]
}

// toV2Namespaces converts the v1 namespace descriptors. A nil slice stays nil
// so v2 writes NIL for an absent namespace class.
func toV2Namespaces(ns []namespace.Namespace) []imap.NamespaceDescriptor {
	if ns == nil {
		return nil
	}
	res := make([]imap.NamespaceDescriptor, len(ns))
	for i, n := range ns {
		res[i] = imap.NamespaceDescriptor{Prefix: n.Prefix, Delim: delimRune(n.Delimiter)}
	}
	return res
}

// AppendLimit reports the backend-wide limit. Per-user and per-mailbox
// overrides are enforced by go-imap-sql itself; math.MaxUint32 means
// "unlimited" because v2 cannot express a NIL limit through this interface.
func (s *session) AppendLimit() uint32 {
	if l := s.bkd.CreateMessageLimit(); l != nil {
		return *l
	}
	return math.MaxUint32
}
