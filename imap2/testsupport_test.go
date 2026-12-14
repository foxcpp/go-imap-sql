package imap2_test

import (
	"bufio"
	"errors"
	"fmt"
	"io"
	"net"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	v1 "github.com/emersion/go-imap"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapclient"
	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
	"github.com/foxcpp/go-imap-sql/imap2"
	"github.com/stretchr/testify/require"
)

// newTestBackend returns a fresh SQLite-backed go-imap-sql backend, closed when
// the test ends.
func newTestBackend(t *testing.T) *imapsql.Backend {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "db.sqlite") + "?_fk=ON"
	bkd, err := imapsql.New("sqlite3", dsn,
		&imapsql.FSStore{Root: t.TempDir()}, imapsql.Opts{})
	require.NoError(t, err)
	t.Cleanup(func() { bkd.Close() })
	return bkd
}

// startServerWithHandler starts a v2 server backed by a fresh SQLite go-imap-sql
// backend and returns both, so tests can deliver messages through the backend
// while a client is connected.
func startServerWithHandler(t *testing.T, h *imapclient.UnilateralDataHandler) (*imapsql.Backend, *imapclient.Client) {
	t.Helper()

	bkd := newTestBackend(t)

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

// startServerOn starts a v2 server on an existing backend and returns a dialer
// that opens additional clients against it. Use it instead of
// startServerWithHandler when a test needs two sessions on the same mailbox.
func startServerOn(t *testing.T, bkd *imapsql.Backend) func(h *imapclient.UnilateralDataHandler) *imapclient.Client {
	t.Helper()

	srv := imapserver.New(&imapserver.Options{
		NewSession:   imap2.New(bkd).NewSession,
		Caps:         imap2.Caps(),
		InsecureAuth: true,
	})

	l, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	return func(h *imapclient.UnilateralDataHandler) *imapclient.Client {
		c, err := imapclient.DialInsecure(l.Addr().String(), &imapclient.Options{
			UnilateralDataHandler: h,
		})
		require.NoError(t, err)
		t.Cleanup(func() { _ = c.Close() })
		return c
	}
}

// recordingLogger silences imapserver's per-connection logging while remembering
// what it saw, so a test can prove the connection was NOT torn down by a panic.
// A logger that called t.Logf would panic if a leaked goroutine logged after its
// test ended.
type recordingLogger struct {
	mu    sync.Mutex
	lines []string
}

func (l *recordingLogger) Printf(format string, args ...any) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lines = append(l.lines, fmt.Sprintf(format, args...))
}

// sawPanic reports whether imapserver recovered a panic on any connection.
func (l *recordingLogger) sawPanic() bool {
	l.mu.Lock()
	defer l.mu.Unlock()
	for _, line := range l.lines {
		if strings.Contains(line, "panic handling command") {
			return true
		}
	}
	return false
}

// startFailingServer starts an imap2 server on a listener that hands out
// connections whose writes can be failed on demand, and returns the recorded
// log. The failure has to be injected on the server side of the socket, so a
// plain address is not enough.
func startFailingServer(t *testing.T, bkd *imapsql.Backend) (addr string, ln *failingListener, log *recordingLogger) {
	t.Helper()

	raw, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	ln = &failingListener{Listener: raw}
	log = &recordingLogger{}

	srv := imapserver.New(&imapserver.Options{
		NewSession:   imap2.New(bkd).NewSession,
		Caps:         imap2.Caps(),
		InsecureAuth: true,
		Logger:       log,
	})
	go func() { _ = srv.Serve(ln) }()
	t.Cleanup(func() { _ = srv.Close() })

	return raw.Addr().String(), ln, log
}

// rawClient speaks IMAP directly, for tests that need the exact wire bytes or a
// transport failure the v2 client cannot produce. It is already past the
// greeting when returned.
type rawClient struct {
	t    *testing.T
	conn net.Conn
	r    *bufio.Reader
	srv  *failingConn
}

// startRawServer starts an imap2 server and dials it with a rawClient, exposing
// the server side of the socket as c.srv and the server log as the second
// result.
func startRawServer(t *testing.T, bkd *imapsql.Backend) (*rawClient, *recordingLogger) {
	t.Helper()

	addr, ln, log := startFailingServer(t, bkd)
	conn, err := net.Dial("tcp", addr)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })

	c := &rawClient{t: t, conn: conn, r: bufio.NewReader(conn)}
	c.readUntil("*") // greeting
	require.Eventually(t, func() bool { return ln.lastConn() != nil }, 5*time.Second, 5*time.Millisecond,
		"listener never accepted the connection")
	c.srv = ln.lastConn()
	return c, log
}

// write sends one command line.
func (c *rawClient) write(line string) {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetWriteDeadline(time.Now().Add(5*time.Second)))
	_, err := io.WriteString(c.conn, line+"\r\n")
	require.NoError(c.t, err)
}

// readUntil reads response lines up to and including the one beginning with
// prefix, and returns them all.
func (c *rawClient) readUntil(prefix string) []string {
	c.t.Helper()
	require.NoError(c.t, c.conn.SetReadDeadline(time.Now().Add(5*time.Second)))
	var lines []string
	for {
		line, err := c.r.ReadString('\n')
		require.NoError(c.t, err)
		lines = append(lines, line)
		if strings.HasPrefix(line, prefix) {
			return lines
		}
	}
}

// cmd sends "tag line" and splits the response into untagged data lines and the
// tagged completion line.
func (c *rawClient) cmd(tag, line string) (untagged []string, tagged string) {
	c.t.Helper()
	c.write(tag + " " + line)
	for _, l := range c.readUntil(tag + " ") {
		if strings.HasPrefix(l, tag+" ") {
			tagged = l
		} else {
			untagged = append(untagged, l)
		}
	}
	return untagged, tagged
}

// loginCmd logs in and fails the test unless the server answers OK.
func (c *rawClient) loginCmd(tag string) {
	c.t.Helper()
	_, tagged := c.cmd(tag, "LOGIN u p")
	require.Contains(c.t, tagged, "OK", "LOGIN failed: %s", tagged)
}

// selectInbox selects INBOX and fails the test unless the server answers OK.
func (c *rawClient) selectInbox(tag string) {
	c.t.Helper()
	_, tagged := c.cmd(tag, "SELECT INBOX")
	require.Contains(c.t, tagged, "OK", "SELECT failed: %s", tagged)
}

// failingListener remembers the last accepted connection so a test can fail its
// writes and observe its teardown.
type failingListener struct {
	net.Listener

	mu   sync.Mutex
	conn *failingConn
}

func (l *failingListener) Accept() (net.Conn, error) {
	c, err := l.Listener.Accept()
	if err != nil {
		return nil, err
	}
	fc := &failingConn{Conn: c}
	l.mu.Lock()
	l.conn = fc
	l.mu.Unlock()
	return fc, nil
}

// lastConn returns the most recently accepted server-side connection. Tests
// dial at most one client, so that is the connection the client owns.
func (l *failingListener) lastConn() *failingConn {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.conn
}

// failingConn is a server-side net.Conn whose writes can be failed on demand.
type failingConn struct {
	net.Conn

	failWrites atomic.Bool
	closed     atomic.Bool
}

// failFutureWrites makes every subsequent write on c return an error.
func (c *failingConn) failFutureWrites() { c.failWrites.Store(true) }

// isClosed reports whether imapserver tore the connection down.
func (c *failingConn) isClosed() bool { return c.closed.Load() }

func (c *failingConn) Write(p []byte) (int, error) {
	if c.failWrites.Load() {
		return 0, errors.New("test: injected write failure")
	}
	return c.Conn.Write(p)
}

func (c *failingConn) Close() error {
	c.closed.Store(true)
	return c.Conn.Close()
}

func startServer(t *testing.T) *imapclient.Client {
	t.Helper()
	_, c := startServerWithHandler(t, nil)
	return c
}

// mustSelect selects mailbox and fails the test on error. A helper (not
// require.NoError(t, c.Select(...).Wait())) because SelectCommand.Wait returns
// (data, error): passing it to require.NoError is a multi-value expression in a
// single-value context and does not compile.
func mustSelect(t *testing.T, c *imapclient.Client, mailbox string) *v2.SelectData {
	t.Helper()
	data, err := c.Select(mailbox, nil).Wait()
	require.NoError(t, err)
	return data
}

// mustMove moves numSet to dest and fails the test on error, for the same
// reason as mustSelect: MoveCommand.Wait returns (data, error).
func mustMove(t *testing.T, c *imapclient.Client, numSet v2.NumSet, dest string) {
	t.Helper()
	_, err := c.Move(numSet, dest).Wait()
	require.NoError(t, err)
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
