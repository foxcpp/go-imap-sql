package imap2

import (
	"errors"

	"github.com/emersion/go-imap/backend"
	"github.com/emersion/go-imap/v2"
	"github.com/foxcpp/go-imap-sql"
)

// errUnimpl marks a session method whose implementation is a later task.
// v2 maps it to a tagged NO, so a half-built adapter fails loudly in tests
// instead of silently answering OK.
func errUnimpl(method string) error {
	return &imap.Error{
		Type: imap.StatusResponseTypeNo,
		Code: imap.ResponseCodeServerBug,
		Text: "imap2: " + method + " is not implemented",
	}
}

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

	var imapErr *imap.Error
	if errors.As(err, &imapErr) {
		return err
	}

	// go-imap-sql returns SerializationError by value, not *SerializationError,
	// so errors.As must target the value type.
	var serr imapsql.SerializationError
	if errors.As(err, &serr) {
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
	mbox, readOnly := s.selected()
	if mbox == nil {
		return &imap.Error{Type: imap.StatusResponseTypeBad, Code: imap.ResponseCodeClientBug, Text: "No mailbox selected"}
	}
	if readOnly {
		return &imap.Error{Type: imap.StatusResponseTypeNo, Code: imap.ResponseCodeNoPerm, Text: "Mailbox is read-only"}
	}
	return nil
}
