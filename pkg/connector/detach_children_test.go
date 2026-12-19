package connector

import (
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

// Only the space's own children are detached; a portal that belongs to another
// parent is left alone, and detaching clears the parent rather than deleting.
// It changes the portal in place (the cached portal the framework uses), so a
// later Save cannot write the old parent back.
func TestClearSpaceParentClearsOnlyThisSpacesLinks(t *testing.T) {
	space := networkid.PortalKey{ID: "team:t1", Receiver: "login"}
	child := &bridgev2.Portal{Portal: &database.Portal{
		PortalKey: networkid.PortalKey{ID: "c1", Receiver: "login"},
		ParentKey: space,
		InSpace:   true,
	}}
	other := &bridgev2.Portal{Portal: &database.Portal{
		PortalKey: networkid.PortalKey{ID: "c2", Receiver: "login"},
		ParentKey: networkid.PortalKey{ID: "team:t2", Receiver: "login"},
		InSpace:   true,
	}}

	if !clearSpaceParent(child, space) {
		t.Fatal("the space's child was not detached")
	}
	if child.ParentKey != (networkid.PortalKey{}) {
		t.Fatalf("child parent = %+v, want cleared", child.ParentKey)
	}
	if child.InSpace {
		t.Fatal("detached child is still marked as in the space")
	}
	if clearSpaceParent(other, space) {
		t.Fatal("another parent's child was detached")
	}
	if other.ParentKey.ID != "team:t2" || !other.InSpace {
		t.Fatalf("another parent's child was changed: %+v", other)
	}
	if clearSpaceParent(nil, space) {
		t.Fatal("nil child reported as detached")
	}
}
