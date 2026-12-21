package connector

import (
	"encoding/json"
	"testing"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

func TestUserAvatarIDFollowsPictureUpdates(t *testing.T) {
	c := &MattermostClient{baseURL: "https://mm.example.com", Token: "fixture"}
	never := c.userInfo(&mattermost.User{ID: "u1", Username: "alice"}).Avatar.ID
	if never != "u1_avatar" {
		t.Fatalf("unchanged picture: got %q, want the ID older bridges used", never)
	}
	first := c.userInfo(&mattermost.User{ID: "u1", Username: "alice", LastPictureUpdate: 1700000000000}).Avatar.ID
	second := c.userInfo(&mattermost.User{ID: "u1", Username: "alice", LastPictureUpdate: 1700000005000}).Avatar.ID
	reset := c.userInfo(&mattermost.User{ID: "u1", Username: "alice", LastPictureUpdate: -1700000009000}).Avatar.ID
	if first == never || second == first || reset == second || reset == never {
		t.Fatalf("every picture change needs a new ID: %q %q %q %q", never, first, second, reset)
	}
	if again := c.userInfo(&mattermost.User{ID: "u1", Username: "alice", LastPictureUpdate: 1700000005000}).Avatar.ID; again != second {
		t.Fatalf("same picture got a new ID: %q vs %q", again, second)
	}
}

func TestUserDecodesLastPictureUpdate(t *testing.T) {
	var u mattermost.User
	if err := json.Unmarshal([]byte(`{"id":"u1","last_picture_update":1700000000000}`), &u); err != nil {
		t.Fatal(err)
	}
	if u.LastPictureUpdate != 1700000000000 {
		t.Fatalf("got %d", u.LastPictureUpdate)
	}
}
