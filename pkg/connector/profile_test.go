package connector

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

var pngBytes = []byte("\x89PNG\r\n\x1a\n\x00\x00\x00\rIHDR fake png")

type profileBot struct {
	bridgev2.MatrixAPI
	data []byte
	got  id.ContentURIString
}

func (b *profileBot) DownloadMedia(_ context.Context, uri id.ContentURIString, _ *event.EncryptedFileInfo) ([]byte, error) {
	b.got = uri
	return b.data, nil
}

// profileServer records the profile requests a client makes and answers
// them with status, or 200 when status is 0.
type profileServer struct {
	*httptest.Server
	mu       sync.Mutex
	requests []string
	partType string
	patch    map[string]any
	status   int
	body     string
}

func newProfileServer(t *testing.T) *profileServer {
	t.Helper()
	ps := &profileServer{}
	ps.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ps.mu.Lock()
		defer ps.mu.Unlock()
		ps.requests = append(ps.requests, r.Method+" "+r.URL.Path)
		if ps.status != 0 && r.Method != http.MethodGet {
			w.WriteHeader(ps.status)
			_, _ = w.Write([]byte(ps.body))
			return
		}
		switch {
		case r.Method == http.MethodPost && r.URL.Path == "/api/v4/users/me1/image":
			if _, h, err := r.FormFile("image"); err == nil {
				ps.partType = h.Header.Get("Content-Type")
			}
			_, _ = io.WriteString(w, `{"status":"OK"}`)
		case r.Method == http.MethodPut && r.URL.Path == "/api/v4/users/me1/patch":
			_ = json.NewDecoder(r.Body).Decode(&ps.patch)
			_, _ = io.WriteString(w, `{"id":"me1","username":"me","nickname":"New Nick"}`)
		case r.Method == http.MethodGet && r.URL.Path == "/api/v4/users/me1":
			_, _ = io.WriteString(w, `{"id":"me1","username":"me","last_picture_update":1700000000000}`)
		default:
			_, _ = io.WriteString(w, `{"status":"OK"}`)
		}
	}))
	t.Cleanup(ps.Close)
	return ps
}

func (ps *profileServer) seen() []string {
	ps.mu.Lock()
	defer ps.mu.Unlock()
	return append([]string(nil), ps.requests...)
}

func newProfileClient(ps *profileServer, bot *profileBot) (*MattermostClient, chan *mattermost.User) {
	refreshed := make(chan *mattermost.User, 4)
	c := &MattermostClient{
		UserLogin: &bridgev2.UserLogin{Bridge: &bridgev2.Bridge{Bot: bot}},
		UserID:    "me1",
		Token:     "fixture",
		baseURL:   ps.URL,
	}
	c.refreshGhostFn = func(u *mattermost.User) { refreshed <- u }
	return c, refreshed
}

func waitRefresh(t *testing.T, ch chan *mattermost.User) *mattermost.User {
	t.Helper()
	select {
	case u := <-ch:
		return u
	case <-time.After(2 * time.Second):
		t.Fatal("own ghost was not refreshed")
		return nil
	}
}

func avatarParam(s string) *bridgev2.ProfileUpdateParams {
	a := id.ContentURIString(s)
	return &bridgev2.ProfileUpdateParams{Avatar: &a}
}

func TestUpdateProfileUploadsPicture(t *testing.T) {
	ps := newProfileServer(t)
	bot := &profileBot{data: pngBytes}
	c, refreshed := newProfileClient(ps, bot)

	if err := c.UpdateProfile(context.Background(), avatarParam("mxc://example.org/pic")); err != nil {
		t.Fatal(err)
	}
	if bot.got != "mxc://example.org/pic" {
		t.Fatalf("downloaded %q", bot.got)
	}
	if ps.partType != "image/png" {
		t.Fatalf("uploaded as %q", ps.partType)
	}
	if u := waitRefresh(t, refreshed); u.ID != "me1" || u.LastPictureUpdate == 0 {
		t.Fatalf("refreshed with %+v", u)
	}
	if got := ps.seen(); len(got) != 2 || got[0] != "POST /api/v4/users/me1/image" || got[1] != "GET /api/v4/users/me1" {
		t.Fatalf("requests %v", got)
	}
}

func TestUpdateProfileEmptyAvatarResetsPicture(t *testing.T) {
	ps := newProfileServer(t)
	c, refreshed := newProfileClient(ps, &profileBot{})
	if err := c.UpdateProfile(context.Background(), avatarParam("")); err != nil {
		t.Fatal(err)
	}
	waitRefresh(t, refreshed)
	if got := ps.seen(); got[0] != "DELETE /api/v4/users/me1/image" {
		t.Fatalf("requests %v", got)
	}
}

func TestUpdateProfileNameSetsNickname(t *testing.T) {
	ps := newProfileServer(t)
	c, refreshed := newProfileClient(ps, &profileBot{})
	name := "New Nick"
	if err := c.UpdateProfile(context.Background(), &bridgev2.ProfileUpdateParams{Name: &name}); err != nil {
		t.Fatal(err)
	}
	if len(ps.patch) != 1 || ps.patch["nickname"] != "New Nick" {
		t.Fatalf("patch %v", ps.patch)
	}
	if u := waitRefresh(t, refreshed); u.Nickname != "New Nick" {
		t.Fatalf("refreshed with %+v", u)
	}
}

func TestUpdateProfileRejectsUnsupportedFormat(t *testing.T) {
	ps := newProfileServer(t)
	webp := []byte("RIFF\x00\x00\x00\x00WEBPVP8 ")
	c, _ := newProfileClient(ps, &profileBot{data: webp})
	err := c.UpdateProfile(context.Background(), avatarParam("mxc://example.org/pic"))
	assertRespError(t, err, mautrix.MInvalidParam.ErrCode)
	if got := ps.seen(); len(got) != 0 {
		t.Fatalf("nothing should reach Mattermost: %v", got)
	}
}

func TestUpdateProfileMapsMattermostErrors(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
		body   string
		code   string
	}{
		{"directory-managed", http.StatusConflict, `{"id":"api.user.upload_profile_user.login_provider_attribute_set.app_error"}`, mautrix.MForbidden.ErrCode},
		{"expired session", http.StatusUnauthorized, `{"id":"api.context.session_expired.app_error"}`, mautrix.MForbidden.ErrCode},
		{"no permission", http.StatusForbidden, `{"id":"api.context.permissions.app_error"}`, mautrix.MForbidden.ErrCode},
		{"too large", http.StatusRequestEntityTooLarge, `{"id":"api.user.upload_profile_user.too_large.app_error"}`, mautrix.MTooLarge.ErrCode},
		{"bad image", http.StatusBadRequest, `{"id":"api.user.upload_profile_user.decode.app_error"}`, mautrix.MInvalidParam.ErrCode},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ps := newProfileServer(t)
			ps.status, ps.body = tc.status, tc.body
			c, _ := newProfileClient(ps, &profileBot{data: pngBytes})
			assertRespError(t, c.UpdateProfile(context.Background(), avatarParam("mxc://example.org/pic")), tc.code)
		})
	}
}

func TestUpdateProfileServerErrorStaysGeneric(t *testing.T) {
	ps := newProfileServer(t)
	ps.status, ps.body = http.StatusInternalServerError, `{"id":"app.user.update.app_error"}`
	c, _ := newProfileClient(ps, &profileBot{})
	name := "x"
	err := c.UpdateProfile(context.Background(), &bridgev2.ProfileUpdateParams{Name: &name})
	var respErr bridgev2.RespError
	if err == nil || errors.As(err, &respErr) {
		t.Fatalf("got %v", err)
	}
}

func TestCapabilitiesAdvertiseProfileUpdate(t *testing.T) {
	if !(&MattermostConnector{}).GetCapabilities().Provisioning.ProfileUpdate {
		t.Fatal("profile_update must be advertised")
	}
}

func assertRespError(t *testing.T, err error, code string) {
	t.Helper()
	var respErr bridgev2.RespError
	if !errors.As(err, &respErr) || respErr.ErrCode != code {
		t.Fatalf("got %v, want %s", err, code)
	}
}
