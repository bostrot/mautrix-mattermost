package connector

import (
	"bytes"
	"context"
	"encoding/base64"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/matrix"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/id"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Mattermost IDs are 26 characters.
const (
	testLoginID = "u1234567890abcdefghijklmno"
	testFileID  = "f1234567890abcdefghijklmno"
)

func TestDirectMediaIDRoundTrip(t *testing.T) {
	f := &directMediaFile{UserLoginID: testLoginID, FileID: testFileID}
	mediaID := f.MediaID()
	if !bytes.Equal(mediaID, f.MediaID()) {
		t.Fatal("media ID is not stable")
	}
	want := append([]byte{1, 26}, testLoginID...)
	want = append(append(want, 26), testFileID...)
	if !bytes.Equal(mediaID, want) {
		t.Fatalf("media ID = %q, want %q", mediaID, want)
	}
	parsed, err := parseMediaID(mediaID)
	if err != nil {
		t.Fatal(err)
	}
	if *parsed != *f {
		t.Fatalf("parsed %+v, want %+v", parsed, f)
	}
	// The mxc must fit the 255 character limit with the bridgev2 prefix and hash.
	encoded := base64.RawURLEncoding.EncodedLen(len(matrix.MediaIDPrefix) + len(mediaID) + matrix.MediaIDTruncatedHashLength)
	if l := len("mxc://mattermost-media.example.com/") + encoded; l > matrix.ContentURIMaxLength {
		t.Fatalf("content URI length %d over the limit", l)
	}
}

func TestDirectMediaIDRejectsInvalid(t *testing.T) {
	if id := (&directMediaFile{FileID: testFileID}).MediaID(); id != nil {
		t.Errorf("media ID without login = %q", id)
	}
	if id := (&directMediaFile{UserLoginID: testLoginID, FileID: strings.Repeat("x", 256)}).MediaID(); id != nil {
		t.Errorf("media ID with long file ID = %q", id)
	}
	valid := (&directMediaFile{UserLoginID: testLoginID, FileID: testFileID}).MediaID()
	for name, mediaID := range map[string][]byte{
		"empty":         nil,
		"unknown type":  append([]byte{9}, valid[1:]...),
		"truncated":     valid[:len(valid)-1],
		"trailing data": append(append([]byte{}, valid...), 'x'),
		"no file":       valid[:2+len(testLoginID)],
		"zero length":   {1, 0, 0},
	} {
		if parsed, err := parseMediaID(mediaID); err == nil {
			t.Errorf("%s: parsed %+v", name, parsed)
		}
	}
}

type testDirectMediaMatrix struct {
	bridgev2.MatrixConnector
	err error
}

func (m testDirectMediaMatrix) GenerateContentURI(_ context.Context, mediaID networkid.MediaID) (id.ContentURIString, error) {
	if m.err != nil {
		return "", m.err
	}
	return id.ContentURIString("mxc://mattermost-media.example/" + base64.RawURLEncoding.EncodeToString(mediaID)), nil
}

func newDirectMediaTestClient(directMedia bool, matrixErr error) *MattermostClient {
	c := newThreadTestClient()
	br := &bridgev2.Bridge{
		Matrix:  testDirectMediaMatrix{err: matrixErr},
		Network: &MattermostConnector{directMedia: directMedia},
	}
	c.UserLogin = &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: testLoginID}, Bridge: br}
	return c
}

func expectedMXC(fileID string) id.ContentURIString {
	mediaID := (&directMediaFile{UserLoginID: testLoginID, FileID: fileID}).MediaID()
	return id.ContentURIString("mxc://mattermost-media.example/" + base64.RawURLEncoding.EncodeToString(mediaID))
}

func TestConvertPostUsesDirectMedia(t *testing.T) {
	fakeThreadHTTP(t, func(req *http.Request) (int, string) {
		t.Errorf("unexpected request %s %s: direct media must not download", req.Method, req.URL.Path)
		return 500, ""
	})
	post := &mattermost.Post{ID: "post", Message: "look", Metadata: &mattermost.PostMetadata{Files: []*mattermost.FileInfo{
		{ID: "photo", Name: "photo.png", Size: 1234, MimeType: "image/png", Width: 640, Height: 480},
		{ID: "doc", Name: "doc.pdf", Size: 99, MimeType: "application/pdf"},
	}}}
	c := newDirectMediaTestClient(true, nil)
	result, err := c.convertPost(context.Background(), testUploadIntent{failFilename: "photo.png"}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if len(result.Parts) != 2 {
		t.Fatalf("got %d parts, want 2", len(result.Parts))
	}
	photo, doc := result.Parts[0], result.Parts[1]
	if photo.ID != "" || doc.ID != "att_doc" {
		t.Errorf("part IDs = %q, %q", photo.ID, doc.ID)
	}
	if photo.Content.URL != expectedMXC("photo") || photo.Content.File != nil {
		t.Errorf("photo URL = %q, file %v", photo.Content.URL, photo.Content.File)
	}
	if photo.Content.MsgType != "m.image" || photo.Content.Info.MimeType != "image/png" || photo.Content.Info.Size != 1234 ||
		photo.Content.Info.Width != 640 || photo.Content.Info.Height != 480 {
		t.Errorf("photo content = %+v, info %+v", photo.Content, photo.Content.Info)
	}
	if photo.Content.Body != "look" || photo.Content.FileName != "photo.png" {
		t.Errorf("caption: body %q, filename %q", photo.Content.Body, photo.Content.FileName)
	}
	if doc.Content.URL != expectedMXC("doc") || doc.Content.MsgType != "m.file" || doc.Content.Body != "doc.pdf" {
		t.Errorf("doc content = %+v", doc.Content)
	}
}

func TestConvertPostDirectMediaFetchesMissingFileInfo(t *testing.T) {
	var infos int
	fakeThreadHTTP(t, func(req *http.Request) (int, string) {
		switch req.Method + " " + req.URL.Path {
		case "GET /api/v4/files/clip/info":
			infos++
			return 200, `{"id":"clip","name":"clip.mp4","size":5000,"mime_type":"video/mp4"}`
		case "GET /api/v4/files/gone/info":
			return 404, `{}`
		case "GET /api/v4/files/gone":
			return 200, "GIF89a fallback"
		default:
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
			return 404, ""
		}
	})
	post := &mattermost.Post{ID: "post", FileIDs: []string{"clip", "gone"}}
	c := newDirectMediaTestClient(true, nil)
	result, err := c.convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
	if err != nil {
		t.Fatal(err)
	}
	if infos != 1 || len(result.Parts) != 2 {
		t.Fatalf("info requests %d, parts %d", infos, len(result.Parts))
	}
	clip := result.Parts[0].Content
	if clip.URL != expectedMXC("clip") || clip.MsgType != "m.video" || clip.Body != "clip.mp4" || clip.Info.Size != 5000 {
		t.Errorf("clip content = %+v", clip)
	}
	// Without file info the file is copied as before.
	if gone := result.Parts[1].Content; gone.URL != "mxc://example/test" || gone.Info.MimeType != "image/gif" {
		t.Errorf("fallback content = %+v", gone)
	}
}

func TestConvertPostCopiesFilesWithoutDirectMedia(t *testing.T) {
	for name, c := range map[string]*MattermostClient{
		"disabled":       newDirectMediaTestClient(false, nil),
		"uri generation": newDirectMediaTestClient(true, bridgev2.ErrDirectMediaNotEnabled),
	} {
		t.Run(name, func(t *testing.T) {
			var downloads int
			fakeThreadHTTP(t, func(req *http.Request) (int, string) {
				if req.URL.Path != "/api/v4/files/photo" {
					t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
					return 404, ""
				}
				downloads++
				return 200, "\x89PNG...."
			})
			post := &mattermost.Post{ID: "post", Metadata: &mattermost.PostMetadata{Files: []*mattermost.FileInfo{
				{ID: "photo", Name: "photo.png", MimeType: "image/png"},
			}}}
			result, err := c.convertPost(context.Background(), testUploadIntent{}, "!room:example", post)
			if err != nil {
				t.Fatal(err)
			}
			if downloads != 1 || result.Parts[0].Content.URL != "mxc://example/test" {
				t.Errorf("downloads %d, URL %q", downloads, result.Parts[0].Content.URL)
			}
		})
	}
}

func newDownloadTestConnector(login *bridgev2.UserLogin) *MattermostConnector {
	return &MattermostConnector{
		directMedia: true,
		getUserLogin: func(_ context.Context, loginID networkid.UserLoginID) (*bridgev2.UserLogin, error) {
			if login != nil && login.ID == loginID {
				return login, nil
			}
			return nil, nil
		},
	}
}

func TestDirectMediaDownload(t *testing.T) {
	const gif = "GIF89a-animated"
	fakeThreadHTTP(t, func(req *http.Request) (int, string) {
		if got := req.Header.Get("Authorization"); got != "Bearer test-token" {
			t.Errorf("Authorization = %q", got)
		}
		switch req.URL.Path {
		case "/api/v4/files/" + testFileID:
			return 200, gif
		case "/api/v4/files/missing":
			return 404, `{"id":"app.file_info.get.app_error"}`
		case "/api/v4/files/private":
			return 403, `{}`
		case "/api/v4/files/busy":
			return 429, `{}`
		case "/api/v4/files/broken":
			return 500, `{}`
		default:
			t.Errorf("unexpected request %s %s", req.Method, req.URL.Path)
			return 404, ""
		}
	})
	client := newThreadTestClient()
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: testLoginID}, Client: client}
	m := newDownloadTestConnector(login)
	ctx := context.Background()

	resp, err := m.Download(ctx, (&directMediaFile{UserLoginID: testLoginID, FileID: testFileID}).MediaID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	data, ok := resp.(*mediaproxy.GetMediaResponseData)
	if !ok {
		t.Fatalf("response type %T", resp)
	}
	body, err := io.ReadAll(data.Reader)
	data.Reader.Close()
	if err != nil || string(body) != gif {
		t.Fatalf("body %q, err %v", body, err)
	}
	if data.ContentType != "image/gif" {
		t.Errorf("content type %q, want image/gif", data.ContentType)
	}

	for fileID, want := range map[string]mautrix.RespError{
		"missing": mautrix.MNotFound,
		"private": mautrix.MForbidden,
		"busy":    mautrix.MLimitExceeded,
		"broken":  mautrix.MUnknown,
	} {
		_, err := m.Download(ctx, (&directMediaFile{UserLoginID: testLoginID, FileID: fileID}).MediaID(), nil)
		var respErr mautrix.RespError
		if !errors.As(err, &respErr) || respErr.ErrCode != want.ErrCode {
			t.Errorf("%s: error %v, want %s", fileID, err, want.ErrCode)
		}
	}

	_, err = m.Download(ctx, (&directMediaFile{UserLoginID: "other", FileID: testFileID}).MediaID(), nil)
	var respErr mautrix.RespError
	if !errors.As(err, &respErr) || respErr.ErrCode != mautrix.MNotFound.ErrCode {
		t.Errorf("unknown login: error %v", err)
	}
	if _, err := m.Download(ctx, networkid.MediaID("junk"), nil); !errors.Is(err, mediaproxy.ErrInvalidMediaIDSyntax) {
		t.Errorf("invalid media ID: error %v", err)
	}
}

func TestDirectMediaDownloadKeepsServerContentType(t *testing.T) {
	previous := http.DefaultTransport
	http.DefaultTransport = threadTestTransport(func(req *http.Request) (*http.Response, error) {
		return &http.Response{
			StatusCode:    200,
			Body:          io.NopCloser(strings.NewReader("%PDF-1.7")),
			Header:        http.Header{"Content-Type": {"application/pdf"}},
			ContentLength: 8,
		}, nil
	})
	t.Cleanup(func() { http.DefaultTransport = previous })
	login := &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: testLoginID}, Client: newThreadTestClient()}
	resp, err := newDownloadTestConnector(login).Download(context.Background(), (&directMediaFile{UserLoginID: testLoginID, FileID: testFileID}).MediaID(), nil)
	if err != nil {
		t.Fatal(err)
	}
	data := resp.(*mediaproxy.GetMediaResponseData)
	defer data.Reader.Close()
	if data.ContentType != "application/pdf" || data.ContentLength != 8 {
		t.Errorf("content type %q, length %d", data.ContentType, data.ContentLength)
	}
}
