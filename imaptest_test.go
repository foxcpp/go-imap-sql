//go:build imaptest

package imapsql

import (
	"flag"
	"fmt"
	"net"
	"os"
	"testing"

	sortthread "github.com/emersion/go-imap-sortthread"
	"github.com/emersion/go-imap/server"
	"github.com/foxcpp/go-imaptest"
)

var (
	imaptestBinary = flag.String("test.imaptest", "", "Path to imaptest binary")
	imaptestDir    = flag.String("test.imaptest-dir", "", "Path to imaptest scripted tests directory")
	imaptestRawLog = flag.Bool("test.imaptest-rawlog", false, "Write rawlog")
)

func provideImaptestServer(t testing.TB) imaptest.TestServer {
	bkd := setupTestBackend(t)

	user := bkd.user()

	srv := server.New(bkd)
	defer srv.Close()

	srv.AllowInsecureAuth = true
	srv.Enable(sortthread.NewSortExtension())
	srv.Enable(sortthread.NewThreadExtension())

	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}

	port := l.Addr().(*net.TCPAddr).Port

	go func() {
		if err := srv.Serve(l); err != nil {
			fmt.Fprintf(os.Stderr, "%v\n", err)
		}
	}()

	t.Cleanup(func() {
		srv.Close()
	})

	return imaptest.TestServer{
		Host:     "127.0.0.1",
		Port:     port,
		Username: user.username,
		Password: "password",
	}
}

func TestImaptestScripted(t *testing.T) {
	if *imaptestDir == "" {
		t.Skip("No imaptest scripted tests directory specified")
	}

	imaptest.RunScriptedDir(t, imaptest.ScriptedConfig{
		ImaptestPath:     *imaptestBinary,
		Server:           provideImaptestServer,
		Rawlog:           *imaptestRawLog,
		FailOnStateError: false, // XXX: Need to fix used flag errors first.
	}, *imaptestDir)
}
