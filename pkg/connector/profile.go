package connector

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"maunium.net/go/mautrix"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

var _ bridgev2.ProfileUpdatingNetworkAPI = (*MattermostClient)(nil)

// maxProfileImageSize bounds the picture sent to Mattermost. The server has
// its own limit (FileSettings.MaxFileSize, 100 MB by default); a profile
// picture is far smaller.
const maxProfileImageSize = 50 << 20

// profileImageTypes are the formats Mattermost reads for a profile picture,
// with the file name sent for each.
var profileImageTypes = map[string]string{
	"image/jpeg": "profile.jpg",
	"image/png":  "profile.png",
	"image/gif":  "profile.gif",
}

// UpdateProfile changes the logged-in user's own Mattermost profile: the
// picture (an empty avatar resets it to Mattermost's generated one) and the
// name, which goes to the nickname so the real first and last name stay.
func (c *MattermostClient) UpdateProfile(ctx context.Context, params *bridgev2.ProfileUpdateParams) error {
	if params.Avatar != nil {
		if err := c.updateProfileImage(ctx, *params.Avatar); err != nil {
			return c.profileError(err, "picture")
		}
	}
	if params.Name != nil {
		u, err := mattermost.PatchUser(ctx, c.serverURL(), c.Token, c.UserID, mattermost.UserPatch{Nickname: params.Name})
		if err != nil {
			return c.profileError(err, "name")
		}
		c.handleUserUpdated(u)
	} else if params.Avatar != nil {
		// The websocket's user_updated would bring the new picture too, but
		// the caller expects the own ghost to show it now.
		if u, err := mattermost.GetUser(c.serverURL(), c.Token, c.UserID); err == nil {
			c.handleUserUpdated(u)
		}
	}
	return nil
}

func (c *MattermostClient) updateProfileImage(ctx context.Context, avatar id.ContentURIString) error {
	if avatar == "" {
		return mattermost.DeleteProfileImage(ctx, c.serverURL(), c.Token, c.UserID)
	}
	data, err := c.UserLogin.Bridge.Bot.DownloadMedia(ctx, avatar, nil)
	if err != nil {
		return fmt.Errorf("download avatar: %w", err)
	}
	if len(data) > maxProfileImageSize {
		return bridgev2.RespError(mautrix.MTooLarge.WithMessage("The picture is too large for Mattermost"))
	}
	mimeType := http.DetectContentType(data)
	filename, ok := profileImageTypes[mimeType]
	if !ok {
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Mattermost takes JPEG, PNG or GIF pictures, not %s", mimeType))
	}
	return mattermost.SetProfileImage(ctx, c.serverURL(), c.Token, c.UserID, data, filename, mimeType)
}

// profileError turns a failed profile change into an answer the caller can
// act on. field is "picture" or "name".
func (c *MattermostClient) profileError(err error, field string) error {
	var respErr bridgev2.RespError
	if errors.As(err, &respErr) {
		return err
	}
	var httpErr *mattermost.HTTPError
	switch {
	case mattermost.IsLoginProviderManaged(err):
		return bridgev2.RespError(mautrix.MForbidden.WithMessage("Your Mattermost server takes your %s from your company directory, so it cannot be changed here", field))
	case errors.Is(err, mattermost.ErrUnauthorized):
		if c.UserLogin != nil && c.UserLogin.BridgeState != nil {
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      "mm-token-invalid",
				Message:    "Mattermost session expired or was revoked, please log in again",
			})
		}
		return bridgev2.RespError(mautrix.MForbidden.WithMessage("Your Mattermost session expired, please log in again"))
	case errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusRequestEntityTooLarge:
		return bridgev2.RespError(mautrix.MTooLarge.WithMessage("The picture is too large for this Mattermost server"))
	case errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusForbidden:
		return bridgev2.RespError(mautrix.MForbidden.WithMessage("This Mattermost server does not let you change your %s", field))
	case errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusBadRequest:
		return bridgev2.RespError(mautrix.MInvalidParam.WithMessage("Mattermost did not accept the %s (%s)", field, httpErr.ErrorID))
	}
	return fmt.Errorf("update Mattermost %s: %w", field, err)
}
