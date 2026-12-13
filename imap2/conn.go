package imap2

import (
	"sync"

	"github.com/emersion/go-imap"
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

// drain writes queued updates to w. Expunge updates are retained when
// allowExpunge is false, because v2 forbids EXPUNGE responses in that
// context (FETCH, STORE, SEARCH) and they must survive until a context
// that permits them.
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
			// Dispatch on item presence, not on non-zero values: go-imap-mess
			// sends one status object per item (see its syncUnlocked), and a
			// zero message count after another session expunged everything is
			// a real update the client must see as "* 0 EXISTS".
			if _, ok := u.MailboxStatus.Items[imap.StatusMessages]; ok {
				if err := w.WriteNumMessages(u.MailboxStatus.Messages); err != nil {
					return err
				}
			}
			if _, ok := u.MailboxStatus.Items[imap.StatusRecent]; ok {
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
		}
	}

	if len(retained) != 0 {
		q.lock.Lock()
		q.upds = append(retained, q.upds...)
		q.lock.Unlock()
	}
	return nil
}

func (q *updateQueue) discard() {
	q.lock.Lock()
	defer q.lock.Unlock()
	q.upds = nil
}

func (q *updateQueue) empty() bool {
	q.lock.Lock()
	defer q.lock.Unlock()
	return len(q.upds) == 0
}
