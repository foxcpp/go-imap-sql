//go:build imaptest

package imap2_test

import (
	"flag"
	"net"
	"path/filepath"
	"testing"

	"github.com/emersion/go-imap/v2/imapserver"
	"github.com/foxcpp/go-imap-sql"
	"github.com/foxcpp/go-imap-sql/imap2"

	"github.com/foxcpp/go-imaptest"
)

// This package cannot see the root package's unexported flag variables or its
// setupTestBackend helper, so it declares its own.
var (
	imaptestBinary = flag.String("test.imaptest", "imaptest", "path to the imaptest binary")
	imaptestDir    = flag.String("test.imaptest-dir", "", "directory holding imaptest scripts")
)

func setupImaptestBackend(t testing.TB) *imapsql.Backend {
	t.Helper()

	dsn := filepath.Join(t.TempDir(), "db.sqlite") + "?_fk=ON"
	bkd, err := imapsql.New("sqlite3", dsn,
		&imapsql.FSStore{Root: t.TempDir()}, imapsql.Opts{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = bkd.Close() })
	return bkd
}

func provideImaptestServerV2(t testing.TB) imaptest.TestServer {
	bkd := setupImaptestBackend(t)
	if _, err := bkd.GetOrCreateUser("testuser"); err != nil {
		t.Fatal(err)
	}

	srv := imapserver.New(&imapserver.Options{
		NewSession:   imap2.New(bkd).NewSession,
		Caps:         imap2.Caps(),
		InsecureAuth: true,
	})
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	go func() { _ = srv.Serve(l) }()
	t.Cleanup(func() { _ = srv.Close() })

	return imaptest.TestServer{
		Host: "127.0.0.1", Port: l.Addr().(*net.TCPAddr).Port,
		Username: "testuser", Password: "password",
	}
}

func TestImaptestScriptedV2(t *testing.T) {
	if *imaptestDir == "" {
		t.Skip("-test.imaptest-dir not set")
	}
	imaptest.RunScriptedDir(t, imaptest.ScriptedConfig{
		ImaptestPath:     *imaptestBinary,
		Server:           provideImaptestServerV2,
		FailOnStateError: false,
	}, *imaptestDir)
}
