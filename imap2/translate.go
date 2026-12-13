package imap2

import (
	v1 "github.com/emersion/go-imap"
	"github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
)

func toV2Flags(flags []string) []imap.Flag {
	out := make([]imap.Flag, len(flags))
	for i, f := range flags {
		out[i] = imap.Flag(f)
	}
	return out
}

func writeMessageUpdate(w *imapserver.UpdateWriter, msg *v1.Message) error {
	if msg == nil {
		return nil
	}
	return w.WriteMessageFlags(msg.SeqNum, imap.UID(msg.Uid), toV2Flags(msg.Flags), 0)
}
