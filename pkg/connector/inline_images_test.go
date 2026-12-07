package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"maunium.net/go/mautrix/event"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

var testGIF = []byte("GIF89a\x02\x00\x02\x00\x00\x00\x00;")

// gifServer serves testGIF at /ok.gif and 404 elsewhere, and lets the inline
// image client reach it although it listens on loopback.
func gifServer(t *testing.T) *httptest.Server {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/ok.gif" {
			http.NotFound(w, r)
			return
		}
		_, _ = w.Write(testGIF)
	}))
	t.Cleanup(srv.Close)
	previous := inlineImageClient
	inlineImageClient = srv.Client()
	t.Cleanup(func() { inlineImageClient = previous })
	return srv
}

func gifPost(message string, urls ...string) *mattermost.Post {
	images := make(map[string]*mattermost.PostImage, len(urls))
	for _, u := range urls {
		images[u] = &mattermost.PostImage{Width: 200, Height: 150, Format: "gif", FrameCount: 68}
	}
	return &mattermost.Post{ID: "post", Message: message, Metadata: &mattermost.PostMetadata{Images: images}}
}

func TestConvertPostMirrorsGIFPickerImage(t *testing.T) {
	srv := gifServer(t)
	url := srv.URL + "/ok.gif?cid=abc&ct=g"
	post := gifPost("![Uffff Wow GIF by SAP]("+url+") ", url)

	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 1 {
		t.Fatalf("got %d parts, want 1", len(result.Parts))
	}
	part := result.Parts[0]
	c := part.Content
	if part.ID != "" || c.MsgType != event.MsgImage || c.URL != "mxc://example/test" {
		t.Fatalf("part = %q %s %s", part.ID, c.MsgType, c.URL)
	}
	if c.Body != "Uffff Wow GIF by SAP.gif" || c.FileName != "" || c.FormattedBody != "" {
		t.Errorf("body %q, filename %q, formatted %q", c.Body, c.FileName, c.FormattedBody)
	}
	if c.Info.MimeType != "image/gif" || c.Info.Width != 200 || c.Info.Height != 150 || c.Info.Size != len(testGIF) {
		t.Errorf("info = %+v", c.Info)
	}
}

func TestConvertPostInlineImageWithTextBecomesCaption(t *testing.T) {
	srv := gifServer(t)
	url := srv.URL + "/ok.gif"
	post := gifPost("look at this\n\n![3D Printer GIF by planeprint]("+url+")", url)

	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 1 {
		t.Fatalf("got %d parts, want 1", len(result.Parts))
	}
	c := result.Parts[0].Content
	if c.MsgType != event.MsgImage || c.Body != "look at this" || c.FileName != "3D Printer GIF by planeprint.gif" {
		t.Errorf("msgtype %s, body %q, filename %q", c.MsgType, c.Body, c.FileName)
	}
}

func TestConvertPostInlineImageAfterFileGetsOwnPart(t *testing.T) {
	srv := gifServer(t)
	fakeThreadHTTP(t, func(req *http.Request) (int, string) { return 200, "file" })
	url := srv.URL + "/ok.gif"
	post := gifPost("![gif]("+url+")", url)
	post.FileIDs = []string{"first-file"}

	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 2 || result.Parts[0].ID != "" || result.Parts[1].ID != "img_0" {
		t.Fatalf("parts = %d", len(result.Parts))
	}
	if result.Parts[1].Content.MsgType != event.MsgImage {
		t.Errorf("second part is %s", result.Parts[1].Content.MsgType)
	}
}

func TestConvertPostUnmirroredImageBecomesLink(t *testing.T) {
	srv := gifServer(t)
	url := srv.URL + "/missing.gif"
	post := gifPost("![Pollution River Clean Up GIF by euronews]("+url+")", url)

	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	c := result.Parts[0].Content
	if c.MsgType != event.MsgText || !strings.Contains(c.FormattedBody, `<a href="`+url+`">Pollution River Clean Up GIF by euronews</a>`) {
		t.Errorf("msgtype %s, formatted %q", c.MsgType, c.FormattedBody)
	}
	if strings.Contains(c.FormattedBody, "<img") {
		t.Errorf("still an <img>: %q", c.FormattedBody)
	}
}

func TestConvertPostLeavesUnconfirmedImagesAlone(t *testing.T) {
	message := "`![x](https://example.com/a.gif)`"
	post := &mattermost.Post{ID: "post", Message: message}
	result, err := newThreadTestClient().convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if c := result.Parts[0].Content; c.MsgType != event.MsgText || c.Body != message {
		t.Errorf("msgtype %s, body %q", c.MsgType, c.Body)
	}
}

func TestInlineImageClientRefusesLoopback(t *testing.T) {
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write(testGIF)
	}))
	defer srv.Close()
	if _, err := fetchInlineImage(context.Background(), srv.URL+"/ok.gif"); err == nil || !strings.Contains(err.Error(), "refusing") {
		t.Errorf("err = %v, want a refusal", err)
	}
}

func TestInlineImageFilename(t *testing.T) {
	for _, tc := range []struct{ alt, mime, want string }{
		{"Uffff Wow GIF by SAP", "image/gif", "Uffff Wow GIF by SAP.gif"},
		{"", "image/jpeg", "image.jpg"},
		{"a/b: c?", "image/png", "ab c.png"},
		{"vector", "image/svg+xml", "vector.svg"},
	} {
		if got := inlineImageFilename(tc.alt, tc.mime); got != tc.want {
			t.Errorf("inlineImageFilename(%q, %q) = %q, want %q", tc.alt, tc.mime, got, tc.want)
		}
	}
}
