package connector

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"regexp"
	"strings"
	"syscall"
	"time"

	"github.com/rs/zerolog"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// Mattermost's GIF picker attaches no file. It posts Markdown,
//
//	![Uffff Wow GIF by SAP](https://media2.giphy.com/media/…/200.gif)
//
// and the server lists the URL under metadata.images once it has checked that
// it is an image. Rendered for Matrix that is an <img> with an https src,
// which clients refuse to load (only mxc:// is allowed), so readers saw the
// alt text alone. The bridge downloads such images and sends them as m.image
// parts instead: the GIF arrives as media, and readers' clients never contact
// the image host.

const (
	// maxInlineImages bounds the downloads done for one post.
	maxInlineImages = 4
	// maxInlineImageBytes caps one download. Giphy's originals stay well
	// below it; Sennit animates GIFs up to 8 MiB in place.
	maxInlineImageBytes = 16 << 20
)

// markdownImage matches ![alt](url) and ![alt](url "title") with an http(s) URL.
var markdownImage = regexp.MustCompile(`!\[([^\]]*)\]\((https?://[^\s()]+)(?:\s+"[^"]*")?\)`)

// inlineImage is one Markdown image in a post's message.
type inlineImage struct {
	Alt, URL   string
	Start, End int // byte offsets of the Markdown in the message
	Info       *mattermost.PostImage
}

// findInlineImages lists the Markdown images in a post's message that the
// server confirmed in metadata.images. Anything else (an image inside a code
// block, a URL that did not resolve to an image) stays text.
func findInlineImages(post *mattermost.Post) []inlineImage {
	if post.Metadata == nil || len(post.Metadata.Images) == 0 {
		return nil
	}
	var out []inlineImage
	for _, m := range markdownImage.FindAllStringSubmatchIndex(post.Message, -1) {
		url := post.Message[m[4]:m[5]]
		info, ok := post.Metadata.Images[url]
		if !ok {
			continue
		}
		out = append(out, inlineImage{
			Alt:   post.Message[m[2]:m[3]],
			URL:   url,
			Start: m[0],
			End:   m[1],
			Info:  info,
		})
		if len(out) == maxInlineImages {
			break
		}
	}
	return out
}

// replaceInlineImages returns message with each image's Markdown replaced by
// replace(image).
func replaceInlineImages(message string, images []inlineImage, replace func(inlineImage) string) string {
	var b strings.Builder
	last := 0
	for _, img := range images {
		b.WriteString(message[last:img.Start])
		b.WriteString(replace(img))
		last = img.End
	}
	b.WriteString(message[last:])
	return b.String()
}

// convertInlineImages mirrors a post's inline images into Matrix. It returns
// one m.image part per image it could upload, and the message with those
// images taken out. An image that could not be mirrored becomes a plain link,
// so the reader still has the URL instead of only its alt text.
func convertInlineImages(ctx context.Context, intent bridgev2.MatrixAPI, roomID id.RoomID, post *mattermost.Post) ([]*event.MessageEventContent, string) {
	images := findInlineImages(post)
	if len(images) == 0 {
		return nil, post.Message
	}
	var contents []*event.MessageEventContent
	mirrored := make(map[int]bool, len(images))
	for i, img := range images {
		if intent == nil {
			break // no uploads without an intent (unit tests)
		}
		content, err := mirrorInlineImage(ctx, intent, roomID, img)
		if err != nil {
			zerolog.Ctx(ctx).Warn().Err(err).Str("post_id", post.ID).Msg("Failed to mirror inline image")
			continue
		}
		contents = append(contents, content)
		mirrored[i] = true
	}
	i := -1
	message := replaceInlineImages(post.Message, images, func(img inlineImage) string {
		i++
		if mirrored[i] {
			return ""
		}
		if strings.TrimSpace(img.Alt) == "" {
			return "<" + img.URL + ">"
		}
		return mdLink(img.Alt, img.URL)
	})
	return contents, strings.TrimSpace(message)
}

func mirrorInlineImage(ctx context.Context, intent bridgev2.MatrixAPI, roomID id.RoomID, img inlineImage) (*event.MessageEventContent, error) {
	data, err := fetchInlineImage(ctx, img.URL)
	if err != nil {
		return nil, err
	}
	mimeType := sniffMimeType(data)
	if mimeType == "" {
		mimeType = http.DetectContentType(data)
	}
	if !strings.HasPrefix(mimeType, "image/") {
		return nil, fmt.Errorf("not an image: %s", mimeType)
	}
	filename := inlineImageFilename(img.Alt, mimeType)
	mxc, file, err := intent.UploadMedia(ctx, roomID, data, filename, mimeType)
	if err != nil {
		return nil, err
	}
	content := &event.MessageEventContent{
		MsgType: event.MsgImage,
		Body:    filename,
		URL:     mxc,
		File:    file,
		Info: &event.FileInfo{
			MimeType: mimeType,
			Size:     len(data),
		},
	}
	if img.Info != nil {
		content.Info.Width = img.Info.Width
		content.Info.Height = img.Info.Height
	}
	return content, nil
}

// inlineImageFilename names a mirrored image after its alt text, which for
// the GIF picker is the GIF's title.
func inlineImageFilename(alt, mimeType string) string {
	name := strings.Map(func(r rune) rune {
		if r < 0x20 || strings.ContainsRune(`/\:*?"<>|`, r) {
			return -1
		}
		return r
	}, strings.TrimSpace(alt))
	if len(name) > 100 {
		name = strings.TrimSpace(name[:100])
	}
	if name == "" {
		name = "image"
	}
	ext := strings.TrimPrefix(mimeType, "image/")
	if ext == "jpeg" {
		ext = "jpg"
	}
	if i := strings.IndexAny(ext, "+;"); i >= 0 {
		ext = ext[:i]
	}
	return name + "." + ext
}

// inlineImageClient fetches images from the open internet. The URL comes
// from whoever wrote the post, so it may only reach public addresses.
var inlineImageClient = &http.Client{
	Timeout: 30 * time.Second,
	Transport: &http.Transport{
		Proxy: http.ProxyFromEnvironment,
		DialContext: (&net.Dialer{
			Timeout: 10 * time.Second,
			Control: publicAddressesOnly,
		}).DialContext,
		TLSHandshakeTimeout: 10 * time.Second,
	},
	CheckRedirect: func(req *http.Request, via []*http.Request) error {
		if len(via) >= 3 {
			return errors.New("too many redirects")
		}
		if req.URL.Scheme != "https" && req.URL.Scheme != "http" {
			return fmt.Errorf("redirect to %s", req.URL.Scheme)
		}
		return nil
	},
}

// sharedAddressSpace is the carrier-grade NAT range (RFC 6598), which
// net.IP.IsPrivate does not cover.
var sharedAddressSpace = &net.IPNet{IP: net.IPv4(100, 64, 0, 0), Mask: net.CIDRMask(10, 32)}

// publicAddressesOnly refuses connections to loopback, private, link-local
// and other non-public addresses.
func publicAddressesOnly(_, address string, _ syscall.RawConn) error {
	host, _, err := net.SplitHostPort(address)
	if err != nil {
		return err
	}
	ip := net.ParseIP(host)
	if ip == nil || ip.IsLoopback() || ip.IsPrivate() || ip.IsUnspecified() ||
		ip.IsLinkLocalUnicast() || ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsInterfaceLocalMulticast() ||
		sharedAddressSpace.Contains(ip) {
		return fmt.Errorf("refusing to fetch from %s", host)
	}
	return nil
}

func fetchInlineImage(ctx context.Context, url string) ([]byte, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, err
	}
	req.Header.Set("User-Agent", "mautrix-mattermost")
	resp, err := inlineImageClient.Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxInlineImageBytes+1))
	if err != nil {
		return nil, err
	}
	if len(data) > maxInlineImageBytes {
		return nil, fmt.Errorf("image larger than %d bytes", maxInlineImageBytes)
	}
	return data, nil
}
