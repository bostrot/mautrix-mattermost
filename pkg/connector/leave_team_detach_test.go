package connector

import (
	"context"
	"errors"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/bridgeconfig"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// A team's space cannot be deleted while its channel portals still point at it
// through the parent key: the delete fails with a foreign key error and the
// space survives. Leaving the team must therefore detach the children first,
// without deleting them, because their rooms are meant to survive.
func TestLeaveTeamDetachesSpaceChildrenBeforeDeleting(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{SplitPortals: true}}

	var order []string
	var detached networkid.PortalKey
	var deleted *simplevent.ChatDelete

	c.detachChildrenFn = func(_ context.Context, key networkid.PortalKey) error {
		order = append(order, "detach")
		detached = key
		return nil
	}
	c.queueTeamFn = func(ev bridgev2.RemoteEvent) {
		order = append(order, "queue")
		del, ok := ev.(*simplevent.ChatDelete)
		if !ok {
			t.Fatalf("queued %#v, want a ChatDelete", ev)
		}
		deleted = del
	}

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "me"})

	if detached.ID != "team:t1" || detached.Receiver != "login" {
		t.Fatalf("detached parent = %+v, want team:t1 for this login", detached)
	}
	if len(order) != 2 || order[0] != "detach" || order[1] != "queue" {
		t.Fatalf("order = %v, want detach before queue", order)
	}
	if deleted == nil || !deleted.DeleteOnlyForMe() || deleted.DeleteChildren() {
		t.Fatal("must delete only this login's space and keep the channel rooms")
	}
}

// Without split portals the space is shared. While another login remains in
// it, ChatDelete(OnlyForMe) only removes this login: the space and its
// channels stay for the others, so detaching them here would empty their
// space. Only the last login leaving may detach them.
func TestLeaveTeamKeepsChannelsWhenAnotherLoginSharesSpace(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}

	detached, queued := 0, 0
	var checkedKey networkid.PortalKey
	var deleted *simplevent.ChatDelete
	c.spaceHasOtherLoginsFn = func(_ context.Context, key networkid.PortalKey) (bool, error) {
		checkedKey = key
		return true, nil
	}
	c.detachChildrenFn = func(context.Context, networkid.PortalKey) error { detached++; return nil }
	c.queueTeamFn = func(ev bridgev2.RemoteEvent) {
		queued++
		deleted, _ = ev.(*simplevent.ChatDelete)
	}

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "me"})

	if detached != 0 {
		t.Fatalf("detached %d times while another login keeps the shared space; want 0", detached)
	}
	if queued != 1 || deleted == nil || deleted.PortalKey != (networkid.PortalKey{ID: "team:t1"}) {
		t.Fatalf("queued=%d event=%#v, want one shared-space ChatDelete", queued, deleted)
	}
	if checkedKey != (networkid.PortalKey{ID: "team:t1"}) {
		t.Fatalf("checked space = %+v, want the shared team space", checkedKey)
	}
}

func TestLeaveTeamDetachesChannelsWhenLastSharedLoginLeaves(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}

	var order []string
	c.spaceHasOtherLoginsFn = func(context.Context, networkid.PortalKey) (bool, error) { return false, nil }
	c.detachChildrenFn = func(_ context.Context, key networkid.PortalKey) error {
		order = append(order, "detach")
		if key != (networkid.PortalKey{ID: "team:t1"}) {
			t.Fatalf("detached key = %+v", key)
		}
		return nil
	}
	c.queueTeamFn = func(bridgev2.RemoteEvent) { order = append(order, "queue") }

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "me"})

	if len(order) != 2 || order[0] != "detach" || order[1] != "queue" {
		t.Fatalf("order = %v, want detach before queue when the space goes away", order)
	}
}

// If other logins cannot be checked, the channels stay attached: wrongly
// detaching could empty a shared space for logins that remain.
func TestLeaveTeamSkipsDetachWhenSharedSpaceCheckFails(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}

	detached, queued := 0, 0
	c.spaceHasOtherLoginsFn = func(context.Context, networkid.PortalKey) (bool, error) {
		return false, errors.New("database is locked")
	}
	c.detachChildrenFn = func(context.Context, networkid.PortalKey) error { detached++; return nil }
	c.queueTeamFn = func(bridgev2.RemoteEvent) { queued++ }

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "me"})

	if detached != 0 || queued != 1 {
		t.Fatalf("detached=%d queued=%d, want 0 detached and 1 delete", detached, queued)
	}
}

// Detaching is best effort: if it fails the delete is still queued, so the
// failure shows up in the log instead of the space being silently kept.
func TestLeaveTeamQueuesDeleteWhenDetachFails(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{SplitPortals: true}}

	queued := 0
	c.detachChildrenFn = func(context.Context, networkid.PortalKey) error {
		return errors.New("database is locked")
	}
	c.queueTeamFn = func(bridgev2.RemoteEvent) { queued++ }

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "me"})

	if queued != 1 {
		t.Fatalf("queued %d deletes, want 1", queued)
	}
}

// Another login's departure must not touch this login's space.
func TestLeaveTeamIgnoresOtherUsers(t *testing.T) {
	c := teamClient("http://unused")
	c.UserLogin.Bridge = &bridgev2.Bridge{Config: &bridgeconfig.BridgeConfig{}}

	detached, queued := 0, 0
	c.detachChildrenFn = func(context.Context, networkid.PortalKey) error { detached++; return nil }
	c.queueTeamFn = func(bridgev2.RemoteEvent) { queued++ }

	c.handleLeaveTeam(&mattermost.LeaveTeamEvent{TeamID: "t1", UserID: "someone-else"})

	if detached != 0 || queued != 0 {
		t.Fatalf("detached=%d queued=%d, want no work for another user", detached, queued)
	}
}
