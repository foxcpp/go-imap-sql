package imap2

import (
	"bytes"
	"math"
	"strings"

	v1 "github.com/emersion/go-imap"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/emersion/go-imap/v2/imapserver"
)

// pathDelim mirrors imapsql.MailboxPathSep. v2 stores the hierarchy
// separator as a rune and has no MailboxPathSep constant.
const pathDelim rune = '.'

// toV2Flags converts v1 flag strings, dropping empty entries. go-imap-sql
// splits an empty flag aggregate with strings.Split, which yields one empty
// string rather than no flags (see flags.go flagUpdates); an empty atom is not
// encodable and v2's flag writer rejects it. A no-flag message must therefore
// translate to an empty/nil slice.
func toV2Flags(flags []string) []v2.Flag {
	out := make([]v2.Flag, 0, len(flags))
	for _, f := range flags {
		if f == "" {
			continue
		}
		out = append(out, v2.Flag(f))
	}
	return out
}

func toV1Flags(flags []v2.Flag) []string {
	out := make([]string, len(flags))
	for i, f := range flags {
		out[i] = string(f)
	}
	return out
}

func writeMessageUpdate(w *imapserver.UpdateWriter, msg *v1.Message) error {
	if msg == nil {
		return nil
	}
	return w.WriteMessageFlags(msg.SeqNum, v2.UID(msg.Uid), toV2Flags(msg.Flags), 0)
}

// toV2BodyStructure converts a v1 body structure tree. A v1 multipart with no
// children becomes a single part: v2's writeBodyTypeMpart panics on an empty
// child list.
func toV2BodyStructure(src *v1.BodyStructure) v2.BodyStructure {
	if len(src.Parts) > 0 {
		mp := &v2.BodyStructureMultiPart{
			Children: make([]v2.BodyStructure, len(src.Parts)),
			Subtype:  src.MIMESubType,
		}
		for i, part := range src.Parts {
			mp.Children[i] = toV2BodyStructure(part)
		}

		if src.Extended {
			mp.Extended = &v2.BodyStructureMultiPartExt{
				Params:      src.Params,
				Disposition: toV2Disposition(src.Disposition, src.DispositionParams),
				Language:    src.Language,
				Location:    strings.Join(src.Location, ""),
			}
		}
		return mp
	}

	sp := &v2.BodyStructureSinglePart{
		Type:        src.MIMEType,
		Subtype:     src.MIMESubType,
		Params:      src.Params,
		ID:          src.Id,
		Description: src.Description,
		Encoding:    src.Encoding,
		Size:        src.Size,
	}

	// v2's writer dereferences MessageRFC822.BodyStructure and panics on a nil
	// one. The substitution is defensive only and unreachable from
	// go-imap-sql, which always sets both fields together
	// (backendutil.FetchBodyStructure). It does not make the shape
	// serialisable: an extended envelope-only part becomes a single part with
	// Extended == nil, and v2's extended-field block then dereferences a nil
	// Disposition.
	if src.Envelope != nil || src.BodyStructure != nil {
		sub := src.BodyStructure
		if sub == nil {
			sub = &v1.BodyStructure{}
		}
		sp.MessageRFC822 = &v2.BodyStructureMessageRFC822{
			Envelope:      toV2Envelope(src.Envelope),
			BodyStructure: toV2BodyStructure(sub),
			NumLines:      int64(src.Lines),
		}
	} else if strings.EqualFold(src.MIMEType, "text") {
		sp.Text = &v2.BodyStructureText{NumLines: int64(src.Lines)}
	}

	if src.Extended {
		sp.Extended = &v2.BodyStructureSinglePartExt{
			Disposition: toV2Disposition(src.Disposition, src.DispositionParams),
			Language:    src.Language,
			Location:    strings.Join(src.Location, ""),
		}
	}

	return sp
}

// toV2Disposition returns nil when the v1 disposition is unset: v1 emits NIL
// for an empty value and v2's writer would emit an empty string instead.
func toV2Disposition(value string, params map[string]string) *v2.BodyStructureDisposition {
	if value == "" {
		return nil
	}
	return &v2.BodyStructureDisposition{Value: value, Params: params}
}

// toV2Envelope converts a v1 envelope. Sender and ReplyTo are taken from the
// source as-is, including nil: v2's writeEnvelope falls back to From at
// serialization time.
func toV2Envelope(src *v1.Envelope) *v2.Envelope {
	if src == nil {
		return nil
	}

	return &v2.Envelope{
		Date:      src.Date,
		Subject:   src.Subject,
		From:      toV2AddressList(src.From),
		Sender:    toV2AddressList(src.Sender),
		ReplyTo:   toV2AddressList(src.ReplyTo),
		To:        toV2AddressList(src.To),
		Cc:        toV2AddressList(src.Cc),
		Bcc:       toV2AddressList(src.Bcc),
		InReplyTo: messageIDs(src.InReplyTo),
		MessageID: strings.Trim(src.MessageId, "<>"),
	}
}

func toV2AddressList(src []*v1.Address) []v2.Address {
	if len(src) == 0 {
		return nil
	}
	out := make([]v2.Address, len(src))
	for i, addr := range src {
		out[i] = v2.Address{
			Name:    addr.PersonalName,
			Mailbox: addr.MailboxName,
			Host:    addr.HostName,
		}
	}
	return out
}

// messageIDs extracts bare message identifiers from a v1 In-Reply-To value.
// v1 keeps the source's angle brackets and go-imap-sql joins repeated header
// fields with ", ".
func messageIDs(s string) []string {
	if s == "" {
		return nil
	}
	return strings.Fields(strings.NewReplacer("<", " ", ">", " ", ",", " ").Replace(s))
}

// toV1SeqSet converts a v2 number set to its v1 form, reporting whether it was
// a UID set. The zero value is never returned: an unrecognized set degrades to
// the whole mailbox ("1:*").
func toV1SeqSet(set v2.NumSet) (*v1.SeqSet, bool) {
	switch s := set.(type) {
	case v2.SeqSet:
		out := &v1.SeqSet{Set: make([]v1.Seq, len(s))}
		for i, r := range s {
			out.Set[i] = v1.Seq{Start: r.Start, Stop: r.Stop}
		}
		return out, false
	case v2.UIDSet:
		out := &v1.SeqSet{Set: make([]v1.Seq, len(s))}
		for i, r := range s {
			out.Set[i] = v1.Seq{Start: uint32(r.Start), Stop: uint32(r.Stop)}
		}
		return out, true
	default:
		return &v1.SeqSet{Set: []v1.Seq{{Start: 1, Stop: 0}}}, false
	}
}

func toV2ListAttrs(attrs []string) []v2.MailboxAttr {
	out := make([]v2.MailboxAttr, len(attrs))
	for i, a := range attrs {
		out[i] = v2.MailboxAttr(a)
	}
	return out
}

// literal adapts a v2 LiteralReader to v1's Literal contract.
type literal struct {
	r v2.LiteralReader
}

func (l literal) Read(p []byte) (int, error) { return l.r.Read(p) }
func (l literal) Len() int                   { return int(l.r.Size()) }

// partial converts a v2 section partial to v1's two-element form. Both bounds
// are clamped: v1's BodySectionName.ExtractPartial computes from+length
// without an overflow guard and panics on a negative bound, and a bare int
// narrowing turns an offset above MaxInt32 negative on 32-bit builds. Capping
// the size at MaxInt32-off keeps from+length inside int32 on every
// architecture.
func partial(p *v2.SectionPartial) []int {
	if p == nil {
		return nil
	}
	off := p.Offset
	if off < 0 {
		off = 0
	}
	if off > math.MaxInt32 {
		off = math.MaxInt32
	}
	size := p.Size
	if size < 0 {
		size = 0
	}
	if maxSize := int64(math.MaxInt32) - off; size > maxSize {
		size = maxSize
	}
	return []int{int(off), int(size)}
}

// lookupBody returns the literal stored for sect. The map is keyed by
// *BodySectionName values the backend parsed itself, so keys are compared with
// Equal instead of by identity. A stored nil literal is returned as an empty
// one, matching v1's GetBody: RFC 3501 requires an empty string, not a
// missing item.
func lookupBody(msg *v1.Message, sect *v1.BodySectionName) v1.Literal {
	for s, lit := range msg.Body {
		if sect.Equal(s) {
			if lit == nil {
				return bytes.NewReader(nil)
			}
			return lit
		}
	}
	return bytes.NewReader(nil)
}
