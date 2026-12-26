package connector

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/rs/zerolog"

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

// After a bridge restart the channel cache usually has no entry for a channel
// archived while the bridge was down (the sync does not list archived
// channels). The restore notice must still fetch the channel once and queue
// its resync before the notice, rather than letting the notice bounce.
func TestRestoreNoticeAfterRestartFetchesChannel(t *testing.T) {
	for _, tc := range []struct {
		name     string
		channels map[string]*mattermost.Channel
	}{
		{name: "cache missing"},
		{name: "stale active cache", channels: map[string]*mattermost.Channel{
			"c1": {ID: "c1", Type: "O", DisplayName: "Old Name"},
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			fetches := 0
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path != "/api/v4/channels/c1" {
					http.NotFound(w, r)
					return
				}
				fetches++
				w.Header().Set("Content-Type", "application/json")
				fmt.Fprint(w, `{"id":"c1","team_id":"t1","type":"O","name":"town-square","display_name":"Town Square"}`)
			}))
			defer srv.Close()

			c := &MattermostClient{
				UserID:    "me",
				Token:     "tok",
				baseURL:   srv.URL,
				UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
				channels:  tc.channels,
			}
			var order []string
			c.queueChannelFn = func(ev bridgev2.RemoteEvent) { order = append(order, "resync") }
			c.queuePostedFn = func(bridgev2.RemoteEvent) { order = append(order, "message") }

			feed := make(chan any, 1)
			feed <- &mattermost.PostedEvent{
				Post: &mattermost.Post{
					ID: "p1", UserID: "me", ChannelID: "c1", Type: "system_channel_restored",
					Message: "Town Square was unarchived", CreateAt: 1000,
				},
				ChannelID: "c1", ChannelType: "O", ChannelName: "town-square",
			}
			close(feed)
			c.processEvents(context.Background(), feed, nil, nil)

			if fetches != 1 {
				t.Fatalf("channel fetches = %d, want 1", fetches)
			}
			if len(order) != 2 || order[0] != "resync" || order[1] != "message" {
				t.Fatalf("order = %v, want resync before message", order)
			}
			ch := c.channels["c1"]
			if ch == nil || ch.DisplayName != "Town Square" || ch.DeleteAt != 0 {
				t.Fatalf("cached channel = %+v, want fetched active channel", ch)
			}
		})
	}
}

// The fetch after a restore notice runs on the event loop, so a server that
// does not answer must not hold up other messages past the limit. The notice
// itself is still queued after a failed fetch, and the failure is logged
// without the response body, message text or token.
func TestRestoreNoticeFailedFetch(t *testing.T) {
	for _, tc := range []struct {
		name    string
		handler http.HandlerFunc
		warning string
	}{
		{
			name:    "hanging server",
			handler: func(_ http.ResponseWriter, r *http.Request) { <-r.Context().Done() },
			warning: "Could not fetch restored channel",
		},
		{
			name: "server error",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				http.Error(w, "response-body", http.StatusInternalServerError)
			},
			warning: "Could not fetch restored channel",
		},
		{
			name: "still archived",
			handler: func(w http.ResponseWriter, _ *http.Request) {
				fmt.Fprint(w, `{"id":"c1","type":"O","delete_at":123}`)
			},
			warning: "Channel is still archived after restore notice",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(tc.handler)
			defer srv.Close()

			c := &MattermostClient{
				UserID:              "me",
				Token:               "secret-token",
				baseURL:             srv.URL,
				UserLogin:           &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
				restoreFetchTimeout: 100 * time.Millisecond,
			}
			var queued []networkid.MessageID
			resyncs := 0
			c.queueChannelFn = func(bridgev2.RemoteEvent) { resyncs++ }
			c.queuePostedFn = func(ev bridgev2.RemoteEvent) {
				queued = append(queued, ev.(bridgev2.RemoteMessage).GetID())
			}

			feed := make(chan any, 2)
			feed <- &mattermost.PostedEvent{
				Post: &mattermost.Post{
					ID: "p1", UserID: "me", ChannelID: "c1", Type: "system_channel_restored",
					Message: "message-text", CreateAt: 1000,
				},
				ChannelID: "c1",
			}
			feed <- &mattermost.PostedEvent{
				Post:      &mattermost.Post{ID: "p2", UserID: "me", ChannelID: "c2", CreateAt: 1001},
				ChannelID: "c2",
			}
			close(feed)

			var logs strings.Builder
			logger := zerolog.New(&logs)
			start := time.Now()
			c.processEvents(logger.WithContext(context.Background()), feed, nil, nil)

			// Far below the 30 s HTTP client timeout, with slack for slow runners.
			if elapsed := time.Since(start); elapsed > 3*time.Second {
				t.Fatalf("events took %s, want about the fetch limit", elapsed)
			}
			if len(queued) != 2 || queued[0] != "p1" || queued[1] != "p2" {
				t.Fatalf("queued = %v, want the notice and the next message", queued)
			}
			if resyncs != 0 {
				t.Fatalf("resyncs = %d, want 0", resyncs)
			}
			out := logs.String()
			for _, want := range []string{`"level":"warn"`, `"channel_id":"c1"`, tc.warning} {
				if !strings.Contains(out, want) {
					t.Fatalf("log %q does not contain %q", out, want)
				}
			}
			for _, secret := range []string{"secret-token", "message-text", "response-body"} {
				if strings.Contains(out, secret) {
					t.Fatalf("log %q contains %q", out, secret)
				}
			}
		})
	}
}
