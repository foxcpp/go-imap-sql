package imap2_test

import (
	"path/filepath"
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
	"github.com/foxcpp/go-imap-sql/imap2"
	"github.com/stretchr/testify/require"
)

func TestNewSessionImplementsSession(t *testing.T) {
	// File DSN, not ":memory:": New rewrites memory DSNs and extra pooled
	// connections would not share the schema.
	dsn := filepath.Join(t.TempDir(), "db.sqlite") + "?_fk=ON"
	bkd, err := imapsql.New("sqlite3", dsn,
		&imapsql.FSStore{Root: t.TempDir()}, imapsql.Opts{})
	require.NoError(t, err)
	t.Cleanup(func() { bkd.Close() })

	b := imap2.New(bkd)
	require.NotNil(t, b)

	sess, greeting, err := b.NewSession(nil)
	require.NoError(t, err)
	require.NotNil(t, greeting)

	// imapserver panics at accept time when an advertised capability has no
	// matching optional interface, so the type assertions must hold before
	// any command is implemented.
	require.Implements(t, (*imapserver.Session)(nil), sess)
	require.Implements(t, (*imapserver.SessionMove)(nil), sess)
	require.Implements(t, (*imapserver.SessionNamespace)(nil), sess)
	require.Implements(t, (*imapserver.SessionAppendLimit)(nil), sess)

	caps := imap2.Caps()
	require.True(t, caps.Has(v2.CapMove))
	require.True(t, caps.Has(v2.CapNamespace))
	require.False(t, caps.Has(v2.CapUIDPlus))

	// Exact set, so an accidentally added or dropped capability is caught:
	// the wire also carries SASL-IR, LITERAL-, UNSELECT, ENABLE, IDLE,
	// UTF8=ACCEPT, LITERAL+ and APPENDLIMIT=<n>, which imapserver derives
	// from the interfaces or adds unconditionally.
	require.Equal(t, v2.CapSet{
		v2.CapIMAP4rev1:        {},
		v2.CapMove:             {},
		v2.CapNamespace:        {},
		v2.CapChildren:         {},
		v2.CapSpecialUse:       {},
		v2.CapCreateSpecialUse: {},
		v2.CapLiteralPlus:      {},
	}, caps)
}

// TestSkeletonRejectsUnimplemented drives one command to prove the stub
// methods return a tagged NO rather than a panic or a false OK.
func TestSkeletonRejectsUnimplemented(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	_, err := c.Select("INBOX", nil).Wait()
	require.Error(t, err)
	require.Contains(t, err.Error(), "imap2: Select is not implemented")
}

// TestSkeletonNoopKeepsConnectionAlive guards the Poll contract: imapserver
// calls Poll outside its error-to-status path, so a non-nil error there
// closes the socket instead of failing one command.
func TestSkeletonNoopKeepsConnectionAlive(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Noop().Wait())
}
