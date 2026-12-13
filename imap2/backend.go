package imap2

import (
	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
)

// Backend constructs imapserver sessions backed by bkd.
type Backend struct {
	bkd *imapsql.Backend
}

// New wraps bkd.
func New(bkd *imapsql.Backend) *Backend {
	return &Backend{bkd: bkd}
}

// NewSession implements imapserver.Options.NewSession.
func (b *Backend) NewSession(c *imapserver.Conn) (imapserver.Session, *imapserver.GreetingData, error) {
	return &session{
		bkd:   b.bkd,
		conn:  c,
		queue: &updateQueue{},
	}, &imapserver.GreetingData{}, nil
}

// Close releases nothing today; it exists so embedders can treat *Backend as
// a uniform handle. The wrapped imapsql.Backend owns all resources.
func (b *Backend) Close() error { return nil }

// Caps is the imapserver.Options.Caps value this adapter requires.
//
// UNSELECT, ENABLE, IDLE, UTF8=ACCEPT, SASL-IR and LITERAL- are added by
// imapserver itself for IMAP4rev1 and must not be listed here.
// LITERAL+ must be listed: imapserver only adds it when the embedder's
// capability set contains it, and without it APPEND of large non-synchronizing
// literals is rejected (imapserver/conn.go acceptLiteral).
// APPENDLIMIT=<n> comes from SessionAppendLimit.
func Caps() imap.CapSet {
	return imap.CapSet{
		imap.CapIMAP4rev1:        {},
		imap.CapLiteralPlus:      {},
		imap.CapMove:             {},
		imap.CapNamespace:        {},
		imap.CapChildren:         {},
		imap.CapSpecialUse:       {},
		imap.CapCreateSpecialUse: {},
	}
}
