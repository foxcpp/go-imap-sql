package imap2_test

import (
	"testing"

	v2 "github.com/emersion/go-imap/v2"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

func TestCapabilities(t *testing.T) {
	c := startServer(t)
	require.NoError(t, c.Login("u", "p").Wait())

	caps, err := c.Capability().Wait()
	require.NoError(t, err)

	// The first group is what Caps() lists; the rest are added by imapserver
	// itself for IMAP4rev1 and must be present without any help from us.
	for _, want := range []v2.Cap{
		// listed in Caps()
		v2.CapIMAP4rev1, v2.CapMove, v2.CapNamespace, v2.CapChildren,
		v2.CapSpecialUse, v2.CapCreateSpecialUse, v2.CapLiteralPlus,
		// added by imapserver when IMAP4rev1 is available
		v2.CapUnselect, v2.CapIdle, v2.CapSASLIR,
	} {
		assert.True(t, caps.Has(want), "missing capability %q", want)
	}
	for _, absent := range []v2.Cap{
		v2.CapUIDPlus, v2.CapCondStore, v2.CapESearch, v2.CapSearchRes,
		v2.CapListExtended, v2.CapListStatus, v2.CapStatusSize,
		v2.CapBinary, v2.CapSort, v2.CapQuota, v2.CapIMAP4rev2,
	} {
		assert.False(t, caps.Has(absent), "unexpected capability %q", absent)
	}
}
