package imap2

import (
	"sync"

	"github.com/emersion/go-imap/backend"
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
