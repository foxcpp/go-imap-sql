// Package imap2 adapts go-imap-sql's go-imap v1 backend API to the
// go-imap/v2 imapserver.Session interface.
//
// The embedder must register a capability set (see Caps) and must wire
// mess.Manager's external update path when several Backend instances or
// processes share one database:
//
//	mngr := bkd.UpdateManager()
//	sink := make(chan mess.Update, 64)
//	mngr.SetExternalSink(sink)
//	go func() {
//		for upd := range sink {
//			mngr.ExternalUpdate(upd)
//		}
//	}()
//
// In a single process this is unnecessary: mess.Manager delivers updates to
// every local session handle directly.
package imap2
