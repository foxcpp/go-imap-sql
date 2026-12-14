package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/require"
)

func TestProbeCopyMoveSearchRes(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())
	require.NoError(t, c.Create("Archive", nil).Wait())
	appendMsg(t, c, "INBOX", "Subject: a\r\n\r\na\r\n")
	_, err := c.Select("INBOX", nil).Wait()
	require.NoError(t, err)

	_, err = c.Copy(v2.SearchRes(), "Archive").Wait()
	t.Logf("COPY $ -> %v", err)
	st, err := c.Status("Archive", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	t.Logf("Archive count = %d", *st.NumMessages)

	_, err = c.Move(v2.SearchRes(), "Archive").Wait()
	t.Logf("MOVE $ -> %v", err)
	st, err = c.Status("Archive", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	t.Logf("Archive count after MOVE $ = %d", *st.NumMessages)
	st, err = c.Status("INBOX", &v2.StatusOptions{NumMessages: true}).Wait()
	require.NoError(t, err)
	t.Logf("INBOX count after MOVE $ = %d", *st.NumMessages)
}
