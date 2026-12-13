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

// drain writes queued updates to w. When allowExpunge is false it stops at the
// first ExpungeUpdate: that update and everything queued after it are retained
// and nothing from that point reaches w.
//
// Truncation, not filtering, is what makes the expunge gate sound. v2 forbids
// EXPUNGE responses in FETCH, STORE and SEARCH, so a withheld expunge must
// survive until an ungated poll; but once go-imap-mess has produced an
// ExpungeUpdate it has already removed the message from its uidMap, so any
// later update in the queue (in particular an EXISTS count) describes a mailbox
// the client cannot derive from what it holds. Writing such an update and then
// the withheld EXPUNGE makes the client remove the wrong message: EXISTS is a
// count, so every sequence number past the withheld expunge ends up off by the
// number of withheld expunges. Retention therefore has to be a suffix, which
// holds regardless of how go-imap-mess or v2 order updates and of whether v2
// skips a poll entirely (it does when a handler errors, while an expunge queued
// by that handler stays queued).
//
// Updates queued ahead of the first expunge are unaffected; with allowExpunge
// set the whole queue is written in order.
//
// drain is not retryable: a write error abandons the detached slice and any
// retained updates, so callers must treat the error as fatal for the
// connection.
//
// drain must not be called concurrently.
func (q *updateQueue) drain(w *imapserver.UpdateWriter, allowExpunge bool) error {
	q.lock.Lock()
	upds := q.upds
	q.upds = nil
	q.lock.Unlock()

	write, retained := upds, []backend.Update(nil)
	if !allowExpunge {
		if i := firstExpunge(upds); i >= 0 {
			write, retained = upds[:i], upds[i:]
		}
	}

	for _, upd := range write {
		switch u := upd.(type) {
		case *backend.ExpungeUpdate:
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
			// Dropping is deliberate, not an omission about what go-imap-mess
			// emits today. The remaining v1 update types are StatusUpdate and
			// MailboxInfoUpdate; neither is ever pushed through backend.Conn
			// (StatusUpdate is client-side; mailbox info comes from LIST/LSUB),
			// and v2 has no writer for them here. If one ever appears, failing
			// the drain would stick the queue behind the unhandled entry (drain
			// is not retryable) and block the expunges it holds.
		}
	}

	if len(retained) != 0 {
		q.reinsert(retained)
	}
	return nil
}

// firstExpunge returns the index of the first ExpungeUpdate in upds, or -1.
func firstExpunge(upds []backend.Update) int {
	for i, upd := range upds {
		if _, ok := upd.(*backend.ExpungeUpdate); ok {
			return i
		}
	}
	return -1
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
