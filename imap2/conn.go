package imap2

import (
	"sync"

	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/v2/imapserver"
)

// updateQueue is the backend.Conn handed to User.GetMailbox. go-imap-sql
// and go-imap-mess call SendUpdate while a backend method runs; the
// session drains it into the v2 writers.
type updateQueue struct {
	lock sync.Mutex
	upds []backend.Update
}

func (q *updateQueue) SendUpdate(upd backend.Update) error {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.upds = append(q.upds, upd)
	return nil
}

// drain writes queued updates to w. Expunge updates are retained in the queue
// when allowExpunge is false, because v2 forbids EXPUNGE responses in that
// context (FETCH, STORE, SEARCH) and they must survive until a context that
// permits them.
//
// Retention is safe only because no EXISTS sharing a queue with a withheld
// EXPUNGE can describe a mailbox the client does not already hold. Violating
// that makes the client remove the wrong message: EXISTS is a count, so an
// EXISTS taken after the expunge applied, followed by the withheld EXPUNGE,
// makes every later sequence number off by the number of withheld expunges.
// Three facts make the gated case safe:
//   - Poll must pass one allowExpunge to both the mailbox Sync and this drain,
//     so a drain that withholds expunges always follows a Sync that withheld
//     them too;
//   - go-imap-mess applies pending expunges to its uidMap only on its expunge
//     branch, so while expunges are withheld the EXISTS count still includes
//     them and matches what the client holds; when nothing was added it emits
//     no status at all;
//   - v2 clears allowExpunge only for the exact command names FETCH, STORE and
//     SEARCH; every UID variant polls with it set, so no gated command both
//     expunges and reports.
//
// drain is not retryable: a write error abandons the detached slice and any
// retained expunges, so callers must treat the error as fatal for the
// connection.
//
// drain must not be called concurrently.
func (q *updateQueue) drain(w *imapserver.UpdateWriter, allowExpunge bool) error {
	q.lock.Lock()
	upds := q.upds
	q.upds = nil
	q.lock.Unlock()

	var retained []backend.Update
	for _, upd := range upds {
		switch u := upd.(type) {
		case *backend.ExpungeUpdate:
			if !allowExpunge {
				retained = append(retained, upd)
				continue
			}
			if err := w.WriteExpunge(u.SeqNum); err != nil {
				return err
			}
		case *backend.MailboxUpdate:
			if u.MailboxStatus == nil {
				continue
			}
			// Dispatch on item presence, not on non-zero values. Defence in
			// depth, not a claim that a zero count is reachable today:
			// go-imap-mess syncUnlocked returns early when a snapshot shows no
			// added messages, and "* 0 EXISTS" otherwise reaches the wire only
			// from SELECT. Presence is what separates "not set" from "set to
			// zero" in a v1 MailboxStatus, so a zero is still forwarded rather
			// than dropped.
			if _, ok := u.MailboxStatus.Items[v1.StatusMessages]; ok {
				if err := w.WriteNumMessages(u.MailboxStatus.Messages); err != nil {
					return err
				}
			}
			if _, ok := u.MailboxStatus.Items[v1.StatusRecent]; ok {
				if err := w.WriteNumRecent(u.MailboxStatus.Recent); err != nil {
					return err
				}
			}
			if len(u.MailboxStatus.Flags) != 0 {
				if err := w.WriteMailboxFlags(toV2Flags(u.MailboxStatus.Flags)); err != nil {
					return err
				}
			}
		case *backend.MessageUpdate:
			if err := writeMessageUpdate(w, u.Message); err != nil {
				return err
			}
		default:
			// not produced by go-imap-mess today
		}
	}

	if len(retained) != 0 {
		q.reinsert(retained)
	}
	return nil
}

// reinsert puts retained updates back at the head of the queue. Prepending
// preserves mailbox order: updates queued while drain was running describe a
// mailbox state that post-dates the retained ones, so they must be written
// after them. Callers must not hold q.lock.
func (q *updateQueue) reinsert(retained []backend.Update) {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.upds = append(retained, q.upds...)
}

func (q *updateQueue) discard() {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.upds = nil
}

// TODO: remove if unused after Task 13.
func (q *updateQueue) empty() bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	return len(q.upds) == 0
}
