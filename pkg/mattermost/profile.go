package mattermost

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/textproto"
	"strings"
)

// ErrIDLoginProviderAttributeSet marks Mattermost's answer when a profile
// field is synced from a login provider (LDAP, SAML) and so cannot be
// changed by the user. Mattermost uses it, with different prefixes, for the
// picture and for names.
const ErrIDLoginProviderAttributeSet = "login_provider_attribute_set"

// IsLoginProviderManaged reports whether err is Mattermost refusing a
// profile change because the field comes from LDAP or SAML.
func IsLoginProviderManaged(err error) bool {
	var httpErr *HTTPError
	return errors.As(err, &httpErr) && strings.Contains(httpErr.ErrorID, ErrIDLoginProviderAttributeSet)
}

// UserPatch is the part of a user profile PatchUser changes. Nil fields are
// left as they are; an empty string clears the field.
type UserPatch struct {
	FirstName *string `json:"first_name,omitempty"`
	LastName  *string `json:"last_name,omitempty"`
	Nickname  *string `json:"nickname,omitempty"`
}

// SetProfileImage replaces the user's profile picture
// (POST /api/v4/users/{id}/image, multipart field "image").
func SetProfileImage(ctx context.Context, serverURL, token, userID string, data []byte, filename, mimeType string) error {
	var buf bytes.Buffer
	w := multipart.NewWriter(&buf)
	h := make(textproto.MIMEHeader)
	h.Set("Content-Disposition", fmt.Sprintf(`form-data; name="image"; filename=%q`, filename))
	h.Set("Content-Type", mimeType)
	part, err := w.CreatePart(h)
	if err != nil {
		return err
	}
	if _, err = part.Write(data); err != nil {
		return err
	}
	if err = w.Close(); err != nil {
		return err
	}
	return doRequest(ctx, http.MethodPost, serverURL, token, userImagePath(userID), w.FormDataContentType(), &buf, nil)
}

// DeleteProfileImage resets the user's picture to the one Mattermost
// generates (DELETE /api/v4/users/{id}/image).
func DeleteProfileImage(ctx context.Context, serverURL, token, userID string) error {
	return doRequest(ctx, http.MethodDelete, serverURL, token, userImagePath(userID), "", nil, nil)
}

// PatchUser changes the fields set in patch (PUT /api/v4/users/{id}/patch)
// and returns the updated profile.
func PatchUser(ctx context.Context, serverURL, token, userID string, patch UserPatch) (*User, error) {
	body, err := json.Marshal(patch)
	if err != nil {
		return nil, err
	}
	var u User
	if err := doRequest(ctx, http.MethodPut, serverURL, token, "/api/v4/users/"+userID+"/patch", "application/json", bytes.NewReader(body), &u); err != nil {
		return nil, err
	}
	return &u, nil
}

func userImagePath(userID string) string {
	return "/api/v4/users/" + userID + "/image"
}

// doRequest sends one authenticated request and answers any non-2xx status
// with an *HTTPError carrying Mattermost's error id.
func doRequest(ctx context.Context, method, serverURL, token, path, contentType string, body io.Reader, out any) error {
	req, err := http.NewRequestWithContext(ctx, method, normalizeURL(serverURL)+path, body)
	if err != nil {
		return err
	}
	req.Header.Set("Authorization", "Bearer "+token)
	if contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	resp, err := newClient().Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	respBody, err := io.ReadAll(resp.Body)
	if err != nil {
		return err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		httpErr := &HTTPError{StatusCode: resp.StatusCode, Path: path, Body: string(respBody)}
		var payload struct {
			ID         string `json:"id"`
			StatusCode int    `json:"status_code"`
		}
		if json.Unmarshal(respBody, &payload) == nil {
			httpErr.ErrorID = payload.ID
			httpErr.BodyStatusCode = payload.StatusCode
		}
		return httpErr
	}
	if out != nil {
		if err := json.Unmarshal(respBody, out); err != nil {
			return fmt.Errorf("decode error from %s: %w", path, err)
		}
	}
	return nil
}
