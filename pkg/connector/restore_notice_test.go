package connector

import (
	"context"
	"testing"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/event"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// A restore notice arrives as a system_channel_restored post. If the cache
// still has the channel archived, the resync must be queued before the notice
// so the portal lifts the read-only overrides first, including when the user
// who restored the channel is the logged-in account.
func TestRestoreNoticeQueuesResyncBeforeNotice(t *testing.T) {
	for _, actor := range []string{"me", "admin"} {
		t.Run(actor, func(t *testing.T) {
			c := &MattermostClient{
				UserID:    "me",
				Token:     "tok",
				baseURL:   "http://unused",
				UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
				channels: map[string]*mattermost.Channel{
					"c1": {ID: "c1", TeamID: "t1", Type: "O", DisplayName: "Town Square", DeleteAt: 123},
				},
				channelMembersFn: func(string) ([]*mattermost.ChannelMember, error) { return nil, nil },
				usersByIDsFn:     func([]string) ([]*mattermost.User, error) { return nil, nil },
			}
			var order []string
			var resync *simplevent.ChatResync
			c.queueChannelFn = func(ev bridgev2.RemoteEvent) {
				order = append(order, "resync")
				rs, _ := ev.(*simplevent.ChatResync)
				resync = rs
			}
			c.queuePostedFn = func(bridgev2.RemoteEvent) { order = append(order, "message") }

			feed := make(chan any, 1)
			feed <- &mattermost.PostedEvent{
				Post: &mattermost.Post{
					ID: "p1", UserID: actor, ChannelID: "c1", Type: "system_channel_restored",
					Message: "Town Square was unarchived", CreateAt: 1000,
				},
				ChannelID: "c1",
			}
			close(feed)
			c.processEvents(context.Background(), feed, nil, nil)

			if len(order) != 2 || order[0] != "resync" || order[1] != "message" {
				t.Fatalf("order = %v, want resync before message", order)
			}
			if c.channels["c1"].DeleteAt != 0 {
				t.Fatalf("cache DeleteAt = %d, want cleared", c.channels["c1"].DeleteAt)
			}
			if resync == nil || resync.PortalKey != (networkid.PortalKey{ID: "c1", Receiver: "login"}) {
				t.Fatalf("resync = %#v", resync)
			}
			info, err := resync.GetChatInfo(context.Background(), nil)
			if err != nil {
				t.Fatal(err)
			}
			if info == nil || info.Members == nil || info.Members.PowerLevels == nil {
				t.Fatalf("no power overrides: %+v", info)
			}
			pl := &event.PowerLevelsEventContent{}
			info.Members.PowerLevels.Apply("", pl)
			if pl.EventsDefault != 0 || pl.GetEventLevel(event.EventMessage) != 0 {
				t.Fatalf("power levels after restoring: %+v", pl)
			}
		})
	}
}
