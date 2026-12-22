package connector

import (
	"bufio"
	"cmp"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/mediaproxy"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Direct media: with `direct_media` enabled in the bridge config, Mattermost
// file attachments are not copied to the homeserver. The bridge sends a
// custom mxc:// URI instead and streams the file from Mattermost's file API
// when the homeserver asks for it.

var _ bridgev2.DirectMediableNetwork = (*MattermostConnector)(nil)

// mediaIDTypeFile marks a media ID for a Mattermost file attachment. The
// type byte lets other kinds of media IDs be added later.
const mediaIDTypeFile byte = 1

// directMediaFile identifies a Mattermost file and the login whose session
// downloads it. The same file seen by the same login always gets the same
// media ID, so the homeserver can cache it.
type directMediaFile struct {
	UserLoginID networkid.UserLoginID
	FileID      string
}

// MediaID encodes the file as: type byte, then the login ID and the file ID,
// each prefixed with a one-byte length. It returns nil if a part is empty or
// too long.
func (f *directMediaFile) MediaID() networkid.MediaID {
	if f.UserLoginID == "" || f.FileID == "" || len(f.UserLoginID) > 255 || len(f.FileID) > 255 {
		return nil
	}
	id := make([]byte, 0, 3+len(f.UserLoginID)+len(f.FileID))
	id = append(id, mediaIDTypeFile)
	id = append(id, byte(len(f.UserLoginID)))
	id = append(id, f.UserLoginID...)
	id = append(id, byte(len(f.FileID)))
	id = append(id, f.FileID...)
	return id
}

func readShortString(data []byte) (string, []byte, error) {
	if len(data) == 0 {
		return "", nil, fmt.Errorf("missing length byte")
	}
	n := int(data[0])
	if n == 0 || len(data) < 1+n {
		return "", nil, fmt.Errorf("invalid length %d", n)
	}
	return string(data[1 : 1+n]), data[1+n:], nil
}

func parseMediaID(mediaID networkid.MediaID) (*directMediaFile, error) {
	if len(mediaID) == 0 {
		return nil, fmt.Errorf("empty media ID")
	}
	if mediaID[0] != mediaIDTypeFile {
		return nil, fmt.Errorf("unknown media ID type %d", mediaID[0])
	}
	loginID, rest, err := readShortString(mediaID[1:])
	if err != nil {
		return nil, fmt.Errorf("failed to read user login ID: %w", err)
	}
	fileID, rest, err := readShortString(rest)
	if err != nil {
		return nil, fmt.Errorf("failed to read file ID: %w", err)
	}
	if len(rest) != 0 {
		return nil, fmt.Errorf("%d trailing bytes", len(rest))
	}
	return &directMediaFile{UserLoginID: networkid.UserLoginID(loginID), FileID: fileID}, nil
}

// SetUseDirectMedia is called by bridgev2 when direct media is enabled.
func (m *MattermostConnector) SetUseDirectMedia() {
	m.directMedia = true
}

// Download streams a Mattermost file to the homeserver's media proxy request.
func (m *MattermostConnector) Download(ctx context.Context, mediaID networkid.MediaID, _ map[string]string) (mediaproxy.GetMediaResponse, error) {
	file, err := parseMediaID(mediaID)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", mediaproxy.ErrInvalidMediaIDSyntax, err)
	}
	getLogin := m.getUserLogin
	if getLogin == nil {
		getLogin = m.Bridge.GetExistingUserLoginByID
	}
	login, err := getLogin(ctx, file.UserLoginID)
	if err != nil {
		return nil, fmt.Errorf("failed to get user login: %w", err)
	} else if login == nil {
		return nil, mautrix.MNotFound.WithMessage("Direct media login not found")
	}
	client, ok := login.Client.(*MattermostClient)
	if !ok || client.Token == "" || client.serverURL() == "" {
		return nil, mautrix.MNotFound.WithMessage("Direct media login is not logged in")
	}
	return client.downloadFile(ctx, file.FileID)
}

// downloadFile opens a Mattermost file with the login's session.
func (c *MattermostClient) downloadFile(ctx context.Context, fileID string) (mediaproxy.GetMediaResponse, error) {
	fileURL := c.serverURL() + "/api/v4/files/" + url.PathEscape(fileID)
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fileURL, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("Authorization", "Bearer "+c.Token)
	// No overall timeout: large videos are streamed for as long as the
	// homeserver keeps reading. The request context ends with its request.
	resp, err := (&http.Client{}).Do(req)
	if err != nil {
		return nil, mautrix.MUnknown.WithMessage("Failed to reach Mattermost").WithStatus(http.StatusBadGateway).WithCanRetry(true)
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		zerolog.Ctx(ctx).Debug().Int("status", resp.StatusCode).Str("file_id", fileID).Msg("Mattermost refused direct media download")
		return nil, downloadStatusError(resp.StatusCode)
	}
	// Mattermost serves some files as application/octet-stream; detect the
	// common media types from the first bytes like the upload path does.
	body := bufio.NewReader(resp.Body)
	head, _ := body.Peek(512)
	return &mediaproxy.GetMediaResponseData{
		Reader:        readCloser{Reader: body, Closer: resp.Body},
		ContentType:   cmp.Or(sniffMimeType(head), resp.Header.Get("Content-Type"), "application/octet-stream"),
		ContentLength: max(resp.ContentLength, 0),
	}, nil
}

type readCloser struct {
	io.Reader
	io.Closer
}

func downloadStatusError(status int) error {
	var mapped mautrix.RespError
	switch status {
	case http.StatusNotFound, http.StatusGone:
		mapped = mautrix.MNotFound.WithMessage("File not found on Mattermost")
	case http.StatusUnauthorized, http.StatusForbidden:
		mapped = mautrix.MForbidden.WithMessage("Mattermost denied access to the file")
	case http.StatusTooManyRequests:
		mapped = mautrix.MLimitExceeded.WithMessage("Mattermost is rate limiting file downloads").WithCanRetry(true)
	default:
		mapped = mautrix.MUnknown.WithMessage("Mattermost failed to serve the file").WithStatus(http.StatusBadGateway).WithCanRetry(true)
	}
	return fmt.Errorf("%w: status %d", mapped, status)
}

// directMediaEnabled reports whether bridgev2 enabled direct media.
func (c *MattermostClient) directMediaEnabled() bool {
	if c.UserLogin == nil || c.UserLogin.Bridge == nil || c.UserLogin.Bridge.Matrix == nil {
		return false
	}
	mc, ok := c.UserLogin.Bridge.Network.(*MattermostConnector)
	return ok && mc.directMedia
}

// directMediaContent builds the message content for a file attachment that
// points at a direct media URI. It returns nil when the file can't be sent
// that way; the caller then copies the file to the homeserver as before.
func (c *MattermostClient) directMediaContent(ctx context.Context, fi *mattermost.FileInfo) *event.MessageEventContent {
	log := zerolog.Ctx(ctx)
	if fi.MimeType == "" {
		// Posts without metadata only list file IDs.
		info, err := mattermost.GetFileInfo(c.serverURL(), c.Token, fi.ID)
		if err != nil || info.ID != fi.ID {
			log.Debug().Err(err).Str("file_id", fi.ID).Msg("No file info for direct media, copying the file instead")
			return nil
		}
		fi = info
	}
	mediaID := (&directMediaFile{UserLoginID: c.UserLogin.ID, FileID: fi.ID}).MediaID()
	if mediaID == nil {
		return nil
	}
	mxc, err := c.UserLogin.Bridge.Matrix.GenerateContentURI(ctx, mediaID)
	if err != nil {
		log.Err(err).Str("file_id", fi.ID).Msg("Failed to generate direct media URI, copying the file instead")
		return nil
	}
	filename := cmp.Or(fi.Name, fi.ID)
	content := &event.MessageEventContent{
		MsgType: mediaMsgType(fi.MimeType),
		Body:    filename,
		URL:     mxc,
		Info: &event.FileInfo{
			MimeType: fi.MimeType,
			Size:     int(fi.Size),
		},
	}
	if fi.Width > 0 {
		content.Info.Width = fi.Width
	}
	if fi.Height > 0 {
		content.Info.Height = fi.Height
	}
	return content
}
