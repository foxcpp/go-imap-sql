package imap2_test

import (
	"io"
	"net"
	"path/filepath"
	"strings"
	"testing"
	"time"

	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
	"github.com/foxcpp/go-imap-sql/imap2"
	"github.com/stretchr/testify/require"
)

// startServerWithHandler starts a v2 server backed by a fresh SQLite go-imap-sql
// backend and returns both, so tests can deliver messages through the backend
// while a client is connected.
func startServerWithHandler(t *testing.T, h *imapclient.UnilateralDataHandler) (*imapsql.Backend, *imapclient.Client) {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "db.sqlite") + "?_fk=ON"
	bkd, err := imapsql.New("sqlite3", dsn,
		&imapsql.FSStore{Root: t.TempDir()}, imapsql.Opts{})
	require.NoError(t, err)
	t.Cleanup(func() { bkd.Close() })

	srv := imapserver.New(&imapserver.Options{
		NewSession:   imap2.New(bkd).NewSession,
		Caps:         imap2.Caps(),
		InsecureAuth: true,
	})

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	c, err := imapclient.DialInsecure(l.Addr().String(), &imapclient.Options{
		UnilateralDataHandler: h,
	})
	require.NoError(t, err)
	t.Cleanup(func() { _ = c.Close() })

	return bkd, c
}

func startServer(t *testing.T) *imapclient.Client {
	t.Helper()
	_, c := startServerWithHandler(t, nil)
	return c
}

// appendMsg appends one raw RFC 5322 message to mailbox and waits for the
// tagged OK.
func appendMsg(t *testing.T, c *imapclient.Client, mailbox, raw string) {
	t.Helper()
	cmd := c.Append(mailbox, int64(len(raw)), nil)
	if _, err := cmd.Write([]byte(raw)); err != nil {
		t.Fatalf("APPEND write: %v", err)
	}
	if err := cmd.Close(); err != nil {
		t.Fatalf("APPEND close: %v", err)
	}
	if _, err := cmd.Wait(); err != nil {
		t.Fatalf("APPEND failed: %v", err)
	}
}

// v1lit is a v1 imap.Literal over an arbitrary reader, for handing raw
// messages to the go-imap-sql backend directly (the LMTP delivery path).
type v1lit struct {
	r io.Reader
	n int
}

func (l v1lit) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l v1lit) Len() int                   { return l.n }

func v1literal(r io.Reader, n int) v1.Literal { return v1lit{r: r, n: n} }

// seedMsg delivers one raw RFC 5322 message through the backend instead of the
// wire, so tests runnable before APPEND exists can still populate a mailbox.
// flags are v1 flag strings (e.g. string(v2.FlagSeen)) or nil.
func seedMsg(t *testing.T, bkd *imapsql.Backend, mailbox, raw string, flags []string) {
	t.Helper()

	u, err := bkd.GetOrCreateUser("u")
	require.NoError(t, err)
	require.NoError(t, u.CreateMessage(mailbox, flags, time.Time{},
		v1literal(strings.NewReader(raw), len(raw)), nil))
}
