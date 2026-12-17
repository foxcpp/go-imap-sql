package imap2

import (
	"errors"

	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
)

// newClientBug reports a client-side protocol error.
func newClientBug(text string) error {
	return &imap.Error{
		Type: imap.StatusResponseTypeBad,
		Code: imap.ResponseCodeClientBug,
		Text: text,
	}
}

// translateErr maps go-imap-sql v1 errors onto v2 status responses.
//
// ErrNoSuchMailbox becomes NONEXISTENT; use translateErrCreate where the
// command is creating or addressing a target mailbox (APPEND, COPY, MOVE) and
// TRYCREATE is the correct hint.
func translateErr(err error) error {
	if err == nil {
		return nil
	}

	if _, ok := errors.AsType[*imap.Error](err); ok {
		return err
	}

	// go-imap-sql returns SerializationError by value, not *SerializationError,
	// so errors.As must target the value type.
	if _, ok := errors.AsType[imapsql.SerializationError](err); ok {
		return &imap.Error{
			Type: imap.StatusResponseTypeNo,
			Code: imap.ResponseCodeUnavailable,
			Text: "Server busy, try again",
		}
	}

	switch {
	case errors.Is(err, backend.ErrNoSuchMailbox):
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeNonExistent, Text: "No such mailbox"}
	case errors.Is(err, backend.ErrMailboxAlreadyExists):
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeAlreadyExists, Text: "Mailbox already exists"}
	case errors.Is(err, backend.ErrTooBig):
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeTooBig, Text: "Message size exceeds limit"}
	case errors.Is(err, backend.ErrInvalidCredentials):
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeAuthenticationFailed, Text: "Authentication failed"}
	case errors.Is(err, imapsql.ErrUnsupportedSpecialAttr):
		return &imap.Error{Type: imap.StatusResponseTypeNo, Text: "Special-use attribute is not supported"}
	case errors.Is(err, imapserver.ErrAuthFailed):
		return imapserver.ErrAuthFailed
	}

	// Never leak err.Error(): it can contain SQL and filesystem paths.
	return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeServerBug, Text: "Internal error"}
}

// translateErrCreate is translateErr with ErrNoSuchMailbox reported as
// TRYCREATE, per RFC 3501 for commands that name a destination mailbox.
func translateErrCreate(err error) error {
	if errors.Is(err, backend.ErrNoSuchMailbox) {
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeTryCreate, Text: "No such mailbox"}
	}
	return translateErr(err)
}

// checkWritable rejects mutating commands on a read-only (EXAMINE) selection
// and on a session with no selection at all. v2 leaves read-only enforcement
// to the session (imapserver/select.go has a TODO for it).
func (s *session) checkWritable() error {
	_, err := s.checkSelected()
	if err != nil {
		return err
	}
	if _, readOnly := s.selected(); readOnly {
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeNoPerm, Text: "Mailbox is read-only"}
	}
	return nil
}
