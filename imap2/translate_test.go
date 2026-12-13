package imap2

import (
	"io"
	"math"
	"strings"
	"testing"
	"time"

	v1 "github.com/emersion/go-imap"
	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestToV2BodyStructureNested(t *testing.T) {
	src := &v1.BodyStructure{
		MIMEType: "multipart", MIMESubType: "mixed",
		Parts: []*v1.BodyStructure{{
			MIMEType: "text", MIMESubType: "plain", Encoding: "7bit", Size: 12,
			Lines: 1, Extended: true,
			Disposition: "inline", Language: []string{"en"}, Location: []string{"x"},
		}},
		Extended: true, Language: []string{"en"},
	}
	got := toV2BodyStructure(src)
	mp, ok := got.(*v2.BodyStructureMultiPart)
	assert.True(t, ok)
	assert.Len(t, mp.Children, 1)
	assert.NotNil(t, mp.Extended)
	sp := mp.Children[0].(*v2.BodyStructureSinglePart)
	assert.Equal(t, "text", sp.Type)
	assert.Equal(t, uint32(12), sp.Size)
	if assert.NotNil(t, sp.Text) {
		assert.Equal(t, int64(1), sp.Text.NumLines)
	}
	if assert.NotNil(t, sp.Extended) {
		assert.Equal(t, "inline", sp.Extended.Disposition.Value)
		assert.Equal(t, []string{"en"}, sp.Extended.Language)
		assert.Equal(t, "x", sp.Extended.Location)
	}
}

func TestToV2BodyStructureNonExtended(t *testing.T) {
	src := &v1.BodyStructure{MIMEType: "text", MIMESubType: "plain", Size: 5, Lines: 1}
	sp, ok := toV2BodyStructure(src).(*v2.BodyStructureSinglePart)
	assert.True(t, ok)
	assert.Nil(t, sp.Extended)
}

// v1's formatter branches on MIMEType, not MIMESubType, so text/html and
// text/calendar also carry a Lines count.
func TestToV2BodyStructureTextNonPlain(t *testing.T) {
	src := &v1.BodyStructure{MIMEType: "text", MIMESubType: "html", Size: 9, Lines: 2}
	sp, ok := toV2BodyStructure(src).(*v2.BodyStructureSinglePart)
	require.True(t, ok)
	require.NotNil(t, sp.Text, "text/html must carry Text")
	assert.Equal(t, int64(2), sp.Text.NumLines)
}

// A v1 multipart with no children would make v2's writer panic, so it must be
// degraded to a single part instead.
func TestToV2BodyStructureChildlessMultipart(t *testing.T) {
	src := &v1.BodyStructure{MIMEType: "multipart", MIMESubType: "mixed"}
	sp, ok := toV2BodyStructure(src).(*v2.BodyStructureSinglePart)
	require.True(t, ok, "got %T, want single part", toV2BodyStructure(src))
	assert.Equal(t, "multipart", sp.Type)
	assert.Equal(t, "mixed", sp.Subtype)
}

func TestToV2EnvelopeSplitHeaderFields(t *testing.T) {
	src := &v1.Envelope{
		Date: time.Unix(0, 0), Subject: "s",
		InReplyTo: "<a@b> <c@d>", MessageId: "<m@n>",
		From: []*v1.Address{{MailboxName: "x", HostName: "y"}},
	}
	got := toV2Envelope(src)
	assert.Equal(t, []string{"a@b", "c@d"}, got.InReplyTo)
	assert.Equal(t, "m@n", got.MessageID)
	assert.Equal(t, "x", got.From[0].Mailbox)
	assert.Equal(t, "y", got.From[0].Host)
	// v2's writeEnvelope falls back to From at serialization time, so the
	// converter must not copy From into these fields itself.
	assert.Nil(t, got.Sender)
	assert.Nil(t, got.ReplyTo)
}

func TestToV1SeqSetFillsDynamic(t *testing.T) {
	set, uid := toV1SeqSet(v2.SeqSetNum(1, 2, 3))
	assert.False(t, uid)
	assert.Equal(t, 1, len(set.Set))

	set, uid = toV1SeqSet(v2.UIDSet{{Start: 1, Stop: 0}})
	assert.True(t, uid)
	assert.Equal(t, uint32(0), set.Set[0].Stop, "0 is v1's '*' sentinel")
	_ = set
}

// The v1 set must own its range slice: callers mutate Set in place.
func TestToV1SeqSetDoesNotAliasSource(t *testing.T) {
	src := v2.SeqSet{{Start: 2, Stop: 4}}
	set, _ := toV1SeqSet(src)
	src[0] = v2.SeqRange{Start: 9, Stop: 9}
	assert.Equal(t, v1.Seq{Start: 2, Stop: 4}, set.Set[0])
}

func TestToV2ListAttrs(t *testing.T) {
	got := toV2ListAttrs([]string{"\\HasChildren", "\\Noselect", "\\Sent"})
	assert.Equal(t, []v2.MailboxAttr{
		v2.MailboxAttrHasChildren, v2.MailboxAttrNoSelect, v2.MailboxAttrSent,
	}, got)
}

func TestToV1Flags(t *testing.T) {
	assert.Equal(t, []string{"\\Seen", "$Forwarded"},
		toV1Flags([]v2.Flag{v2.FlagSeen, v2.FlagForwarded}))
}

// v1 emits NIL for an unset disposition; v2 must not emit an empty string.
func TestToV2BodyStructureUnsetDisposition(t *testing.T) {
	src := &v1.BodyStructure{MIMEType: "text", MIMESubType: "plain", Extended: true}
	sp, ok := toV2BodyStructure(src).(*v2.BodyStructureSinglePart)
	require.True(t, ok)
	require.NotNil(t, sp.Extended)
	assert.Nil(t, sp.Extended.Disposition)
}

func TestToV2BodyStructureMessageRFC822(t *testing.T) {
	src := &v1.BodyStructure{
		MIMEType: "message", MIMESubType: "rfc822", Size: 40, Lines: 2,
		Envelope:      &v1.Envelope{Subject: "inner"},
		BodyStructure: &v1.BodyStructure{MIMEType: "text", MIMESubType: "plain", Size: 5, Lines: 1},
	}
	sp, ok := toV2BodyStructure(src).(*v2.BodyStructureSinglePart)
	require.True(t, ok)
	require.NotNil(t, sp.MessageRFC822)
	assert.Equal(t, int64(2), sp.MessageRFC822.NumLines)
	assert.Equal(t, "inner", sp.MessageRFC822.Envelope.Subject)
	inner, ok := sp.MessageRFC822.BodyStructure.(*v2.BodyStructureSinglePart)
	require.True(t, ok)
	assert.Equal(t, "text", inner.Type)
}

func TestToV2EnvelopeNil(t *testing.T) {
	assert.Nil(t, toV2Envelope(nil))
}

func TestLiteralImplementsV1Literal(t *testing.T) {
	l := literal{r: nopLiteral{strings.NewReader("abc"), 3}}
	var _ v1.Literal = l
	assert.Equal(t, 3, l.Len())
}

// v1's ExtractPartial computes from+length without overflow protection, so a
// huge size must never reach it.
func TestPartialClampsSize(t *testing.T) {
	assert.Nil(t, partial(nil))
	assert.Equal(t, []int{5, 3}, partial(&v2.SectionPartial{Offset: 5, Size: 3}))
	assert.Equal(t, []int{5, 0}, partial(&v2.SectionPartial{Offset: 5, Size: -1}))
	assert.Equal(t, []int{0, math.MaxInt32},
		partial(&v2.SectionPartial{Offset: 0, Size: math.MaxInt64}))
}

// The clamped value must survive the round trip into v1 and still extract
// without panicking on a short buffer.
func TestPartialDoesNotOverflowExtract(t *testing.T) {
	sect := &v1.BodySectionName{
		BodyPartName: v1.BodyPartName{Specifier: v1.EntireSpecifier},
		Partial:      partial(&v2.SectionPartial{Offset: 6, Size: math.MaxInt64}),
	}
	got := sect.ExtractPartial([]byte("hello world"))
	assert.Equal(t, []byte("world"), got)
}

// go-imap-sql stores body literals under a *imap.BodySectionName it parsed
// itself, so the map key is never the section the adapter built.
func TestLookupBodyMatchesEquivalentSection(t *testing.T) {
	for _, sect := range []*v1.BodySectionName{
		{BodyPartName: v1.BodyPartName{Specifier: v1.HeaderSpecifier}},
		{BodyPartName: v1.BodyPartName{Specifier: v1.HeaderSpecifier}, Peek: true},
		{BodyPartName: v1.BodyPartName{Specifier: v1.HeaderSpecifier}, Partial: []int{0, 4}},
		{BodyPartName: v1.BodyPartName{Specifier: v1.EntireSpecifier}},
		{BodyPartName: v1.BodyPartName{Specifier: v1.HeaderSpecifier, Fields: []string{"Subject"}}},
	} {
		item := sect.FetchItem()
		stored, err := v1.ParseBodySectionName(item)
		require.NoError(t, err)

		msg := v1.NewMessage(1, []v1.FetchItem{item})
		msg.Body[stored] = literal{r: nopLiteral{strings.NewReader("payload"), 7}}

		lit := lookupBody(msg, sect)
		require.NotNil(t, lit, "section %q", item)
		assert.Equal(t, 7, lit.Len(), "section %q", item)
	}
}

// nopLiteral is the minimal imap.LiteralReader double for unit tests.
type nopLiteral struct {
	io.Reader
	n int64
}

func (l nopLiteral) Size() int64 { return l.n }
