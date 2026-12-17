package imap2

import (
	"context"

	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/emersion/go-sasl"
)

func (s *session) Conn() *imapserver.Conn {
	return s.conn
}

func (s *session) SetLoginCallback(callback func(ctx context.Context, username, password string) error) {
	s.loginCb = callback
}

type saslSession struct {
	*session
	mechanisms []string
	cb         func(mech string) (sasl.Server, error)
}

func (s *session) WithSASL(mechanisms []string, cb func(mech string) (sasl.Server, error)) imapserver.SessionSASL {
	return &saslSession{
		session:    s,
		mechanisms: mechanisms,
		cb:         cb,
	}
}

func (s saslSession) AuthenticateMechanisms() []string {
	return s.mechanisms
}

func (s saslSession) Authenticate(mech string) (sasl.Server, error) {
	return s.cb(mech)
}

func (s *session) SetAccount(ctx context.Context, accountID string) error {
	u, err := s.bkd.GetOrCreateUser(accountID)
	if err != nil {
		return err
	}
	s.user = u
	return nil
}

func (s *session) UnsetAccountID(ctx context.Context) error {
	if err := s.user.Logout(); err != nil {
		return translateErr(err)
	}
	s.user = nil
	return nil
}

func (s *session) Unauthenticate() error {
	return s.UnsetAccountID(context.Background())
}
