// Package imap2 adapts go-imap-sql's go-imap v1 backend API to the
// go-imap/v2 imapserver.Session interface.
//
// # Wiring
//
// Pass imap2.New(bkd).NewSession and Caps to imapserver.New:
//
//	srv := imapserver.New(&imapserver.Options{
//		NewSession: imap2.New(bkd).NewSession,
//		Caps:       imap2.Caps(),
//	})
//
// Caps is the stack-specific capability set; imapserver itself adds the
// baseline IMAP4rev1 capabilities (SASL-IR, LITERAL-, UNSELECT, ENABLE, IDLE,
// UTF8=ACCEPT).
//
// # External updates
//
// Only when delivery can happen in another process, or through a second
// imapsql.Backend on the same database, wire mess.Manager's external sink:
//
//	mngr := bkd.UpdateManager()
//	sink := make(chan mess.Update, 64)
//	mngr.SetExternalSink(sink)
//	go func() {
//		for upd := range sink {
//			// Transport upd to the peer and call ExternalUpdate there.
//			mngr.ExternalUpdate(upd)
//		}
//	}()
//
// In a single process this is unnecessary: mess.Manager delivers updates to
// every local session handle directly, so deliveries made through the same
// Backend are visible to connected sessions without a sink.
//
// # Extensions
//
// Re-exposed over the v1 backend API: UNSELECT, MOVE, IDLE, NAMESPACE.
// Core features advertised alongside: CHILDREN, SPECIAL-USE, CREATE-SPECIAL-USE,
// APPENDLIMIT, LITERAL+.
//
// Accepted losses: UIDPLUS, COMPRESS, SORT, THREAD, I18NLEVEL, CONDSTORE.
// CONDSTORE is not advertised, but imapserver accepts ENABLE CONDSTORE anyway;
// a MODSEQ search criterion is silently discarded, yielding over-broad results.
package imap2
