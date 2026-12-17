package imap2

import (
	"context"
	"errors"
	"io"
	"math"
	"net/textproto"
	"strings"
	"sync"
	"time"

	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	mess "github.com/foxcpp/go-imap-mess"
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

	loginCb func(ctx context.Context, username, password string) error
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

// checkSelected returns the selected mailbox, or a client-bug error when the
// session has no selection. Reads go through selected() so the Idle goroutine
// can never observe a torn field.
func (s *session) checkSelected() (backend.Mailbox, error) {
	mbox, _ := s.selected()
	if mbox == nil {
		return nil, &v2.Error{Type: v2.StatusResponseTypeBad, Code: v2.ResponseCodeClientBug, Text: "No mailbox selected"}
	}
	return mbox, nil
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

// Every Session method, and every optional interface Caps() advertises, must be
// declared: imapserver refuses to serve a connection whose capability set
// advertises MOVE/NAMESPACE unless the session implements the matching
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
	if s.loginCb != nil {
		return s.loginCb(context.Background(), username, password)
	}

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
func (s *session) Select(name string, options *v2.SelectOptions) (*v2.SelectData, error) {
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

	return &v2.SelectData{
		Flags:             toV2Flags(status.Flags),
		PermanentFlags:    toV2Flags(status.PermanentFlags),
		NumMessages:       status.Messages,
		FirstUnseenSeqNum: status.UnseenSeqNum,
		NumRecent:         status.Recent,
		UIDNext:           v2.UID(status.UidNext),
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
func (s *session) Create(mailbox string, options *v2.CreateOptions) error {
	if options == nil || len(options.SpecialUse) == 0 {
		return translateErr(s.user.CreateMailbox(mailbox))
	}
	if len(options.SpecialUse) > 1 {
		return &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Text: "CREATE with multiple special-use attributes is not supported",
		}
	}
	creator, ok := s.user.(specialUseCreator)
	if !ok {
		return &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Code: v2.ResponseCodeServerBug,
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
		return &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Text: "INBOX cannot be deleted",
		}
	}
	return translateErr(s.user.DeleteMailbox(mailbox))
}

// Rename renames the mailbox and retargets the recorded selection name. It does
// not unselect: v2 leaves the connection Selected across RENAME, and go-imap-sql
// keys the open handle by numeric id, so the selection survives under the new
// name.
func (s *session) Rename(mailbox, newName string, options *v2.RenameOptions) error {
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

// List implements LIST and LSUB. go-imap-sql's ListMailboxes already reports
// every mailbox, so the work here is matching patterns, filtering the
// SPECIAL-USE select option and translating attributes.
//
// SelectRecursiveMatch is not honoured. LSUB and LIST (SUBSCRIBED
// RECURSIVEMATCH) reach this method with only the subscribed mailboxes as
// input, so a non-subscribed parent of a subscribed child is never returned,
// with or without \NonExistent CHILDINFO marking; RFC 5258 §3.5 RECURSIVEMATCH
// selection would require that parent to be reported. Neither LIST-EXTENDED nor
// the \NonExistent attribute is advertised.
//
// LSUB output is not byte-identical to v1's: handleLSub sets
// SelectSubscribed, which makes the attribute rule below append \Subscribed
// unconditionally, so the wire carries
// `* LSUB (\HasChildren \Subscribed) "." "Parent"` where v1 emitted
// `* LSUB (\HasChildren) "." "Parent"`.
//
// ChildInfo is deliberately never set: imapserver appends CHILDINFO extended
// data to every reply whenever it is non-nil, and writeLSub reads
// ChildInfo.Subscribed as RFC 5258 §3.5 RECURSIVEMATCH intent and synthesises
// \Noselect parents. Both diverge from what v1 emits, so LSUB forwards
// \HasChildren/\HasNoChildren only.
func (s *session) List(w *imapserver.ListWriter, ref string, patterns []string, options *v2.ListOptions) error {
	if options == nil {
		options = &v2.ListOptions{}
	}

	// An empty pattern is the hierarchy-root query. v2's readListCmd drops
	// empty patterns, so `LIST "" ""` arrives as an empty slice; imaptest
	// binds $sep/$root from this single reply.
	if len(patterns) == 0 {
		return w.WriteList(&v2.ListData{
			Attrs: []v2.MailboxAttr{v2.MailboxAttrNoSelect},
			Delim: pathDelim,
		})
	}

	infos, err := s.user.ListMailboxes(options.SelectSubscribed)
	if err != nil {
		return translateErr(err)
	}

	// Core never reports subscription state on a mailbox, so RETURN
	// (SUBSCRIBED) needs a second query. Build the name set once, before the
	// loop, rather than asking per mailbox.
	var subscribed map[string]bool
	if options.ReturnSubscribed && !options.SelectSubscribed {
		names, err := s.user.ListMailboxes(true)
		if err != nil {
			return translateErr(err)
		}
		subscribed = make(map[string]bool, len(names))
		for _, info := range names {
			subscribed[info.Name] = true
		}
	}

	for _, info := range infos {
		// ListMailboxes returns every mailbox with its role attribute baked
		// in, so the select option needs explicit filtering or the advertised
		// SPECIAL-USE capability would be a lie.
		if options.SelectSpecialUse && !hasSpecialUse(info.Attributes) {
			continue
		}
		if !matchesAny(info.Name, ref, patterns) {
			continue
		}

		attrs := toV2ListAttrs(info.Attributes)
		// A LIST (SUBSCRIBED) result is subscribed by construction; on a plain
		// LIST only RETURN (SUBSCRIBED) asks for the attribute, and the map is
		// nil otherwise.
		if options.SelectSubscribed || subscribed[info.Name] {
			attrs = append(attrs, v2.MailboxAttrSubscribed)
		}

		data := &v2.ListData{
			Attrs:   attrs,
			Delim:   pathDelim,
			Mailbox: info.Name,
		}
		if options.ReturnStatus != nil {
			st, err := s.user.Status(info.Name, statusItems(options.ReturnStatus))
			if err != nil {
				return translateErr(err)
			}
			data.Status = toV2Status(info.Name, st, options.ReturnStatus)
		}

		if err := w.WriteList(data); err != nil {
			return err
		}
	}
	return nil
}

// matchesAny reports whether name matches at least one pattern, honouring the
// '.' hierarchy delimiter: '%' stops at it, '*' crosses it.
func matchesAny(name, ref string, patterns []string) bool {
	for _, pattern := range patterns {
		if imapserver.MatchList(name, pathDelim, ref, pattern) {
			return true
		}
	}
	return false
}

// hasSpecialUse reports whether the v1 attribute list carries an RFC 6154 (or
// RFC 8457) role attribute. go-imap-sql stores at most one role per mailbox,
// mixed with the \HasChildren/\HasNoChildren flag, so the list is scanned
// rather than compared against a single element.
func hasSpecialUse(attrs []string) bool {
	for _, attr := range attrs {
		switch v2.MailboxAttr(attr) {
		case v2.MailboxAttrAll, v2.MailboxAttrArchive, v2.MailboxAttrDrafts,
			v2.MailboxAttrFlagged, v2.MailboxAttrJunk, v2.MailboxAttrSent,
			v2.MailboxAttrTrash, v2.MailboxAttrImportant:
			return true
		}
	}
	return false
}

// statusItems converts v2 STATUS options into the v1 items to query.
//
// UIDNEXT and UIDVALIDITY are always requested: v2.StatusData carries them as
// non-pointer fields, so a zero there would report a nonexistent value rather
// than "not asked for". The remaining items are requested only when asked, as
// in v1, so the backend does not run queries whose results are then dropped.
func statusItems(options *v2.StatusOptions) []v1.StatusItem {
	items := []v1.StatusItem{v1.StatusUidNext, v1.StatusUidValidity}
	if options.NumMessages {
		items = append(items, v1.StatusMessages)
	}
	if options.NumRecent {
		items = append(items, v1.StatusRecent)
	}
	if options.NumUnseen {
		items = append(items, v1.StatusUnseen)
	}
	if options.AppendLimit {
		items = append(items, v1.StatusAppendLimit)
	}
	return items
}

// toV2Status maps a v1 mailbox status onto v2.
//
// It reads the struct fields, not st.Items: v2.NewMailboxStatus seeds Items
// with nil values, and only the fields ever hold real data.
//
// NumDeleted, Size and DeletedStorage have no backing query, so their pointers
// stay nil. That is not silently tolerated: imapserver's checkStatusData refuses
// to write a reply with a requested-but-nil item, so a client asking for
// DELETED or SIZE gets NO [SERVERBUG]. Only DELETED-STORAGE is gated earlier,
// by checkStatusOptions, which requires QUOTA=RES-STORAGE. STATUS=SIZE and QUOTA
// are not in Caps(), so a capability-respecting client asks for neither — but
// DELETED needs no capability (plain RFC 3501 §6.3.10), so any conformant
// IMAP4rev1 client can reach the SERVERBUG by asking for it. This is a known
// gap, not a mitigated one.
// HighestModSeq is a non-pointer field, always written as 0 when requested.
//
// A zero AppendLimit cannot be told apart from "no limit configured" through
// this API, and the latter is what v1's Capabilities reports, so the v2 field
// stays nil and the reply carries APPENDLIMIT NIL.
func toV2Status(mailbox string, st *v1.MailboxStatus, options *v2.StatusOptions) *v2.StatusData {
	data := &v2.StatusData{
		Mailbox:     mailbox,
		UIDNext:     v2.UID(st.UidNext),
		UIDValidity: st.UidValidity,
	}
	if options.NumMessages {
		data.NumMessages = &st.Messages
	}
	if options.NumRecent {
		data.NumRecent = &st.Recent
	}
	if options.NumUnseen {
		data.NumUnseen = &st.Unseen
	}
	if options.AppendLimit && st.AppendLimit != 0 {
		limit := st.AppendLimit
		data.AppendLimit = &limit
	}
	return data
}

// Status implements STATUS. The reply is built from the v1 struct fields and
// the requested items, never from st.Items, whose values are nil placeholders.
func (s *session) Status(mailbox string, options *v2.StatusOptions) (*v2.StatusData, error) {
	if options == nil {
		options = &v2.StatusOptions{}
	}

	st, err := s.user.Status(mailbox, statusItems(options))
	if err != nil {
		return nil, translateErr(err)
	}
	return toV2Status(mailbox, st, options), nil
}

// Append implements APPEND.
//
// go-imap-sql queues the new message on every handle watching the mailbox,
// including this session's own selection, so the EXISTS update reaches the
// client through the normal poll. nil data is what suppresses APPENDUID, which
// the adapter does not implement.
func (s *session) Append(mailbox string, r v2.LiteralReader, options *v2.AppendOptions) (*v2.AppendData, error) {
	if options == nil {
		options = &v2.AppendOptions{}
	}
	err := s.user.CreateMessage(mailbox, toV1Flags(options.Flags), options.Time, literal{r: r}, nil)
	return nil, translateErrCreate(err)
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

// Expunge implements EXPUNGE.
//
// UID EXPUNGE is refused rather than emulated: go-imap-sql has no UID-scoped
// expunge, and a STORE \Deleted + EXPUNGE pair would remove messages another
// session has flagged for deletion as well.
//
// Nothing is written to w. The EXPUNGE responses come from go-imap-sql through
// s.queue and are delivered by imapserver's poll after this returns.
func (s *session) Expunge(w *imapserver.ExpungeWriter, uids *v2.UIDSet) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	if uids != nil {
		return &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Text: "UID EXPUNGE is not supported",
		}
	}

	mbox, err := s.checkSelected()
	if err != nil {
		return err
	}
	return translateErr(mbox.Expunge())
}

// Search implements SEARCH and UID SEARCH. go-imap-sql returns ids in the
// numbering the call asked for (it converts msgIds to sequence numbers itself
// when uid is false), so the reply is built from res directly.
func (s *session) Search(kind imapserver.NumKind, criteria *v2.SearchCriteria, options *v2.SearchOptions) (*v2.SearchData, error) {
	if criteria == nil {
		criteria = &v2.SearchCriteria{}
	}
	// "$" (SEARCHRES) is a zero-length UIDSet distinguished only by pointer
	// identity. toV1Criteria cannot represent it, so it would degrade to an
	// empty set and answer "no matches" where the client asked for the last
	// SEARCH result. SEARCHRES is not advertised, so this only fires on a
	// client that sends it unprompted, as in Fetch.
	if hasSearchRes(criteria) {
		return nil, newClientBug("SEARCHRES is not supported")
	}
	if options == nil {
		options = &v2.SearchOptions{}
	}
	// RETURN (SAVE) (SEARCHRES) is accepted by imapserver without a capability
	// gate, but nothing here can store the result, so answering OK would
	// acknowledge a save that never happened and break the client's FETCH $.
	if options.ReturnSave {
		return nil, newClientBug("SEARCHRES is not supported")
	}

	mbox, err := s.checkSelected()
	if err != nil {
		return nil, err
	}

	uid := kind == imapserver.NumKindUID
	res, err := mbox.SearchMessages(uid, toV1Criteria(criteria))
	if errors.Is(err, mess.ErrNoMessages) {
		// An empty mailbox (or a set that resolves to nothing) is a successful
		// search with no matches, not a NO.
		res = nil
	} else if err != nil {
		return nil, translateErr(err)
	}

	// imapserver's writeSearch type-switches on the concrete set type and
	// fails the command on a dynamic one, so All must always be a non-dynamic
	// SeqSet or UIDSet of the matching kind. Count/Min/Max are tracked in the
	// same pass because buildSearchStmt has no ORDER BY: res is not promised to
	// be ascending, so indexing its ends would be wrong.
	data := &v2.SearchData{}
	var minID, maxID uint32
	if uid {
		set := v2.UIDSet{}
		for i, id := range res {
			set.AddNum(v2.UID(id))
			if i == 0 || id < minID {
				minID = id
			}
			if i == 0 || id > maxID {
				maxID = id
			}
		}
		data.All = set
	} else {
		set := v2.SeqSet{}
		for i, id := range res {
			set.AddNum(id)
			if i == 0 || id < minID {
				minID = id
			}
			if i == 0 || id > maxID {
				maxID = id
			}
		}
		data.All = set
	}

	if options.ReturnCount {
		data.Count = uint32(len(res))
	}
	if len(res) > 0 {
		if options.ReturnMin {
			data.Min = minID
		}
		if options.ReturnMax {
			data.Max = maxID
		}
	}
	return data, nil
}

// hasSearchRes reports whether any UID criterion in the tree is the SEARCHRES
// marker. The check recurses because UID is legal inside NOT and OR.
func hasSearchRes(criteria *v2.SearchCriteria) bool {
	for _, s := range criteria.UID {
		if v2.IsSearchRes(s) {
			return true
		}
	}
	for i := range criteria.Not {
		if hasSearchRes(&criteria.Not[i]) {
			return true
		}
	}
	for _, pair := range criteria.Or {
		if hasSearchRes(&pair[0]) || hasSearchRes(&pair[1]) {
			return true
		}
	}
	return false
}

// toV1Criteria converts v2 search criteria to the v1 form.
//
// Every field is left at its nil/zero value when the corresponding v2 list is
// empty. That is load-bearing, not cosmetic: go-imap-sql's searchNeedsBody
// treats a non-nil criteria.Header as "this search needs the body" and opens
// and parses every message in the mailbox to evaluate the criteria. Fresh
// slices are returned for the flag lists because flagSearch filters them in
// place with `s[:0]`.
//
// Repeated SeqNum/UID keys are ANDed (RFC 3501 §6.4.4) even though v1 carries a
// single set per criteria; see intersectAsNot.
//
// ModSeq is dropped. That is reachable, not theoretical: imapserver accepts
// ENABLE CONDSTORE unconditionally (handleEnable has no availability check), so
// a client can enable it and send SEARCH MODSEQ ..., which is then silently
// ignored and the result comes back unfiltered.
func toV1Criteria(criteria *v2.SearchCriteria) *v1.SearchCriteria {
	out := &v1.SearchCriteria{
		Since:      criteria.Since,
		Before:     criteria.Before,
		SentSince:  criteria.SentSince,
		SentBefore: criteria.SentBefore,
	}

	// A repeated key is a second constraint, not an extension of the first, so
	// the extra sets become negated-OR conjuncts rather than being unioned into
	// the first. They are collected here and merged with the client's own NOT
	// keys below.
	var extraNot []*v1.SearchCriteria
	if len(criteria.SeqNum) > 0 {
		sets := make([]*v1.SeqSet, len(criteria.SeqNum))
		for i, s := range criteria.SeqNum {
			sets[i] = seqSetToV1(s)
		}
		if len(sets) == 1 {
			out.SeqNum = sets[0]
		} else {
			extraNot = append(extraNot, intersectAsNot(sets, func(s *v1.SeqSet) *v1.SearchCriteria {
				return &v1.SearchCriteria{SeqNum: s}
			}))
		}
	}
	if len(criteria.UID) > 0 {
		sets := make([]*v1.SeqSet, len(criteria.UID))
		for i, s := range criteria.UID {
			sets[i] = uidSetToV1(s)
		}
		if len(sets) == 1 {
			out.Uid = sets[0]
		} else {
			extraNot = append(extraNot, intersectAsNot(sets, func(s *v1.SeqSet) *v1.SearchCriteria {
				return &v1.SearchCriteria{Uid: s}
			}))
		}
	}

	if len(criteria.Header) > 0 {
		hdr := make(textproto.MIMEHeader, len(criteria.Header))
		for _, field := range criteria.Header {
			// Add canonicalises and merges duplicate spellings, which keeps the
			// criteria map tidy. It is not required for matching:
			// backendutil.Match canonicalises the key it looks up and iterates
			// the message's own header map, so a raw assignment with a
			// non-canonical key would match just as well.
			hdr.Add(field.Key, field.Value)
		}
		out.Header = hdr
	}
	if len(criteria.Body) > 0 {
		out.Body = append([]string(nil), criteria.Body...)
	}
	if len(criteria.Text) > 0 {
		out.Text = append([]string(nil), criteria.Text...)
	}

	if len(criteria.Flag) > 0 {
		out.WithFlags = toV1Flags(criteria.Flag)
	}
	if len(criteria.NotFlag) > 0 {
		out.WithoutFlags = toV1Flags(criteria.NotFlag)
	}

	out.Larger = sizeToUint32(criteria.Larger)
	out.Smaller = sizeToUint32(criteria.Smaller)

	not := make([]*v1.SearchCriteria, 0, len(criteria.Not)+len(extraNot))
	not = append(not, extraNot...)
	for i := range criteria.Not {
		not = append(not, toV1Criteria(&criteria.Not[i]))
	}
	if len(not) > 0 {
		out.Not = not
	}
	if len(criteria.Or) > 0 {
		out.Or = make([][2]*v1.SearchCriteria, len(criteria.Or))
		for i, pair := range criteria.Or {
			out.Or[i] = [2]*v1.SearchCriteria{toV1Criteria(&pair[0]), toV1Criteria(&pair[1])}
		}
	}

	return out
}

// intersectAsNot returns the complement of the intersection of sets:
// (not A) or (not B) or ... -- De Morgan's form of A and B and ... . Appending
// the result to a criteria's Not list therefore adds "in every set" as an
// ANDed condition, which is how v1's single-set SeqNum/Uid fields express v2's
// repeated-key intersection.
//
// field projects one set onto the v1 field that carries it. Dynamics need no
// special handling: v1's SeqSet.Contains understands "*" and "n:*", and
// go-imap-sql's ResolveCriteria recurses into Not/Or.
func intersectAsNot(sets []*v1.SeqSet, field func(*v1.SeqSet) *v1.SearchCriteria) *v1.SearchCriteria {
	neg := &v1.SearchCriteria{Not: []*v1.SearchCriteria{field(sets[0])}}
	for _, set := range sets[1:] {
		neg = &v1.SearchCriteria{Or: [][2]*v1.SearchCriteria{{
			neg,
			{Not: []*v1.SearchCriteria{field(set)}},
		}}}
	}
	return neg
}

// seqSetToV1 converts one v2 sequence set to the v1 form. The zero value of a
// v1 SeqRange stop is "*", which is also how v2 encodes it.
func seqSetToV1(s v2.SeqSet) *v1.SeqSet {
	set := &v1.SeqSet{}
	for _, r := range s {
		set.AddRange(r.Start, r.Stop)
	}
	return set
}

// uidSetToV1 converts one v2 UID set to the v1 form.
func uidSetToV1(s v2.UIDSet) *v1.SeqSet {
	set := &v1.SeqSet{}
	for _, r := range s {
		set.AddRange(uint32(r.Start), uint32(r.Stop))
	}
	return set
}

// sizeToUint32 narrows a v2 message-size bound to the v1 uint32 field. A bound
// at or above MaxUint32 saturates, which keeps its meaning (no message is that
// large, every message is smaller) instead of wrapping to a small number. A
// negative bound is not representable and leaves the v1 field unset.
func sizeToUint32(n int64) uint32 {
	switch {
	case n < 0:
		return 0
	case n > math.MaxUint32:
		return math.MaxUint32
	default:
		return uint32(n)
	}
}

func (s *session) Fetch(w *imapserver.FetchWriter, numSet v2.NumSet, options *v2.FetchOptions) error {
	// "$" (SEARCHRES) is a zero-length UIDSet distinguished only by pointer
	// identity, and toV1SeqSet would degrade it to an empty set: a silent
	// no-op instead of "the last SEARCH result". SEARCHRES is not advertised,
	// so this only fires on a client that sends it unprompted.
	if v2.IsSearchRes(numSet) {
		return newClientBug("SEARCHRES is not supported")
	}
	if options == nil {
		options = &v2.FetchOptions{}
	}

	mbox, err := s.checkSelected()
	if err != nil {
		return err
	}

	seqset, uid := toV1SeqSet(numSet)

	items := make([]v1.FetchItem, 0, len(options.BodySection)+6)
	if options.UID {
		items = append(items, v1.FetchUid)
	}
	if options.Flags {
		items = append(items, v1.FetchFlags)
	}
	if options.InternalDate {
		items = append(items, v1.FetchInternalDate)
	}
	if options.RFC822Size {
		items = append(items, v1.FetchRFC822Size)
	}
	if options.Envelope {
		items = append(items, v1.FetchEnvelope)
	}
	if options.BodyStructure != nil {
		// The extended flag must match what the client asked for: v2's
		// WriteBodyStructure panics when an extended request is answered with
		// a non-extended structure, and the backend strips extension data for
		// FetchBody.
		if options.BodyStructure.Extended {
			items = append(items, v1.FetchBodyStructure)
		} else {
			items = append(items, v1.FetchBody)
		}
	}

	// v1 pairs one header-field list with a NotFields flag, while v2 keeps two
	// lists; the parallel slices keep the pairing with the v2 sections for the
	// response loop.
	v2Sections := make([]*v2.FetchItemBodySection, 0, len(options.BodySection))
	v1Sections := make([]*v1.BodySectionName, 0, len(options.BodySection))
	for _, section := range options.BodySection {
		fields := section.HeaderFields
		if len(fields) == 0 {
			fields = section.HeaderFieldsNot
		}
		v1Sect := &v1.BodySectionName{
			BodyPartName: v1.BodyPartName{
				Specifier: v1.PartSpecifier(section.Specifier),
				Path:      section.Part,
				Fields:    fields,
				NotFields: len(section.HeaderFieldsNot) > 0,
			},
			Peek:    section.Peek,
			Partial: partial(section.Partial),
		}
		items = append(items, v1Sect.FetchItem())
		v2Sections = append(v2Sections, section)
		v1Sections = append(v1Sections, v1Sect)
	}

	// Reaching these needs a capability the adapter does not advertise.
	if options.ModSeq || len(options.BinarySection) > 0 || len(options.BinarySectionSize) > 0 {
		return &v2.Error{Type: v2.StatusResponseTypeBad, Text: "unsupported fetch item"}
	}

	msgs := make(chan *v1.Message, 16)
	errCh := make(chan error, 1)
	go func() {
		errCh <- mbox.ListMessages(uid, seqset, items, msgs)
	}()

	var writeErr error
	for msg := range msgs {
		if writeErr != nil {
			// Keep draining: ListMessages blocks on the channel and leaks
			// otherwise, and the response is already broken.
			continue
		}
		writeErr = writeFetchMessage(w, msg, options, v2Sections, v1Sections)
	}

	if writeErr != nil {
		return writeErr
	}
	if err := <-errCh; !errors.Is(err, mess.ErrNoMessages) {
		return err
	}
	return nil
}

// writeFetchMessage writes one FETCH response. Items are written only when the
// client asked for them, except FLAGS: go-imap-sql adds FetchFlags to the item
// list whenever it sets \Seen, and RFC 3501 §7.4.2 requires the new flags to be
// reported, so a non-nil Flags slice is always written.
func writeFetchMessage(w *imapserver.FetchWriter, msg *v1.Message, options *v2.FetchOptions,
	v2Sections []*v2.FetchItemBodySection, v1Sections []*v1.BodySectionName) error {

	mw := w.CreateMessage(msg.SeqNum)

	// CreateMessage takes conn.encMutex and only Close releases it, so every
	// exit path from here on must close mw: leaving it open deadlocks the next
	// response on the same connection.

	if options.UID {
		mw.WriteUID(v2.UID(msg.Uid))
	}
	if msg.Flags != nil {
		mw.WriteFlags(toV2Flags(msg.Flags))
	}
	if options.InternalDate {
		mw.WriteInternalDate(msg.InternalDate)
	}
	if options.RFC822Size {
		mw.WriteRFC822Size(int64(msg.Size))
	}
	// The converters dereference their argument, so both sides must be
	// non-nil; the backend leaves them nil when it could not synthesise the
	// item.
	if options.Envelope && msg.Envelope != nil {
		mw.WriteEnvelope(toV2Envelope(msg.Envelope))
	}
	if options.BodyStructure != nil && msg.BodyStructure != nil {
		mw.WriteBodyStructure(toV2BodyStructure(msg.BodyStructure))
	}

	for i, section := range v2Sections {
		lit := lookupBody(msg, v1Sections[i])
		// The declared literal size must match the bytes written: v2's
		// literalWriter errors both on overflow and on a short close.
		bw := mw.WriteBodySection(section, int64(lit.Len()))
		_, err := io.Copy(bw, lit)
		if cerr := bw.Close(); err == nil {
			err = cerr
		}
		if err != nil {
			_ = mw.Close()
			return err
		}
	}

	return mw.Close()
}

// Store implements STORE and UID STORE.
//
// No flag echo is written and no re-query happens: the FETCH updates go-imap-sql
// emits for a non-silent store reach the client through s.queue, which
// imapserver drains in its own poll before writing the tagged OK.
//
// options.UnchangedSince is ignored. go-imap-sql has no CONDSTORE support, and
// MODIFIED is only written when the client enabled it; pretending to honour the
// modifier would acknowledge a conditional store that was applied
// unconditionally.
func (s *session) Store(w *imapserver.FetchWriter, numSet v2.NumSet, flags *v2.StoreFlags, options *v2.StoreOptions) (*v2.StoreData, error) {
	if err := s.checkWritable(); err != nil {
		return nil, err
	}
	mbox, err := s.checkSelected()
	if err != nil {
		return nil, err
	}
	// "$" (SEARCHRES) is a zero-length UIDSet, so it matches toV1SeqSet's
	// UIDSet arm rather than degrading to "1:*". Without this guard the store
	// would resolve to nothing, change no flags and still answer OK: a silent
	// no-op for an unadvertised feature, not a mailbox-wide store. Refusing it
	// explicitly matches Fetch and Search.
	if v2.IsSearchRes(numSet) {
		return nil, newClientBug("SEARCHRES is not supported")
	}

	var op v1.FlagsOp
	switch flags.Op {
	case v2.StoreFlagsSet:
		op = v1.SetFlags
	case v2.StoreFlagsAdd:
		op = v1.AddFlags
	case v2.StoreFlagsDel:
		op = v1.RemoveFlags
	}

	seqset, uid := toV1SeqSet(numSet)
	err = mbox.UpdateMessagesFlags(uid, seqset, op, flags.Silent, toV1Flags(flags.Flags))
	if errors.Is(err, mess.ErrNoMessages) {
		// UpdateMessagesFlags returns ResolveSeq's error unchanged, so an empty
		// selected mailbox surfaces here. Nothing matched is an empty result of
		// a successful command, exactly as in Fetch and Search.
		return &v2.StoreData{}, nil
	}
	return &v2.StoreData{}, translateErr(err)
}

// Copy implements COPY and UID COPY.
//
// There is deliberately no read-only check: copying out of an EXAMINE selection
// is legal, and v1's server had the same asymmetry.
//
// nil data on success is what suppresses COPYUID, which the adapter does not
// implement. imapserver only writes the response code when data is non-nil.
func (s *session) Copy(numSet v2.NumSet, dest string) (*v2.CopyData, error) {
	mbox, err := s.checkSelected()
	if err != nil {
		return nil, err
	}
	if v2.IsSearchRes(numSet) {
		return nil, newClientBug("SEARCHRES is not supported")
	}

	seqset, uid := toV1SeqSet(numSet)
	if err := mbox.CopyMessages(uid, seqset, dest); err != nil {
		// CopyMessages returns nil for an empty UID set but ErrNoMessages for
		// an empty sequence set, so both modes must be swallowed here or the
		// two disagree.
		if errors.Is(err, mess.ErrNoMessages) {
			return nil, nil
		}
		return nil, translateErrCreate(err)
	}
	return nil, nil
}

// Move implements MOVE and UID MOVE.
//
// Neither writer method is called: go-imap-sql queues the COPYUID and EXPUNGE
// updates through go-imap-mess, and imapserver only polls after a handler
// returns, so writing them here would duplicate every expunge.
func (s *session) Move(w *imapserver.MoveWriter, numSet v2.NumSet, dest string) error {
	if err := s.checkWritable(); err != nil {
		return err
	}
	if v2.IsSearchRes(numSet) {
		return newClientBug("SEARCHRES is not supported")
	}

	mbox, err := s.checkSelected()
	if err != nil {
		return err
	}
	seqset, uid := toV1SeqSet(numSet)

	mv, ok := mbox.(backend.MoveMailbox)
	if !ok {
		return &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Code: v2.ResponseCodeServerBug,
			Text: "MOVE is not supported",
		}
	}
	if err := mv.MoveMessages(uid, seqset, dest); err != nil {
		// MoveMessages returns ResolveSeq's error unchanged, so an empty
		// selected mailbox would otherwise answer NO [SERVERBUG] for a move
		// that had nothing to move.
		if errors.Is(err, mess.ErrNoMessages) {
			return nil
		}
		return translateErrCreate(err)
	}
	return nil
}

func (s *session) Namespace() (*v2.NamespaceData, error) {
	// backend.User is the v1 interface; Namespaces is an extension. A backend
	// that does not implement it has no business advertising NAMESPACE, so this
	// is a server fault, the same shape Create uses for CREATE-SPECIAL-USE.
	nsUser, ok := s.user.(namespaceProvider)
	if !ok {
		return nil, &v2.Error{
			Type: v2.StatusResponseTypeNo,
			Code: v2.ResponseCodeServerBug,
			Text: "NAMESPACE is not supported",
		}
	}

	personal, other, shared, err := nsUser.Namespaces()
	if err != nil {
		return nil, translateErr(err)
	}

	return &v2.NamespaceData{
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
func toV2Namespaces(ns []namespace.Namespace) []v2.NamespaceDescriptor {
	if ns == nil {
		return nil
	}
	res := make([]v2.NamespaceDescriptor, len(ns))
	for i, n := range ns {
		res[i] = v2.NamespaceDescriptor{Prefix: n.Prefix, Delim: delimRune(n.Delimiter)}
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
