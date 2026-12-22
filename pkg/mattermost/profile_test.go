package mattermost

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

func TestSetProfileImageSendsMultipartImage(t *testing.T) {
	var gotPath, gotAuth, gotType, gotName string
	var gotData []byte
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			t.Errorf("method %s", r.Method)
		}
		gotPath, gotAuth = r.URL.Path, r.Header.Get("Authorization")
		f, h, err := r.FormFile("image")
		if err != nil {
			t.Errorf("no image part: %v", err)
			return
		}
		gotType, gotName = h.Header.Get("Content-Type"), h.Filename
		gotData, _ = io.ReadAll(f)
		_, _ = w.Write([]byte(`{"status":"OK"}`))
	}))
	defer srv.Close()

	if err := SetProfileImage(context.Background(), srv.URL, "tok", "u1", []byte("png-bytes"), "profile.png", "image/png"); err != nil {
		t.Fatal(err)
	}
	if gotPath != "/api/v4/users/u1/image" || gotAuth != "Bearer tok" {
		t.Fatalf("path %q auth %q", gotPath, gotAuth)
	}
	if gotType != "image/png" || gotName != "profile.png" || string(gotData) != "png-bytes" {
		t.Fatalf("part type %q name %q data %q", gotType, gotName, gotData)
	}
}

func TestDeleteProfileImage(t *testing.T) {
	var got string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		got = r.Method + " " + r.URL.Path
		_, _ = w.Write([]byte(`{"status":"OK"}`))
	}))
	defer srv.Close()
	if err := DeleteProfileImage(context.Background(), srv.URL, "tok", "u1"); err != nil {
		t.Fatal(err)
	}
	if got != "DELETE /api/v4/users/u1/image" {
		t.Fatalf("got %q", got)
	}
}

func TestPatchUserSendsOnlySetFields(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPut || r.URL.Path != "/api/v4/users/u1/patch" {
			t.Errorf("got %s %s", r.Method, r.URL.Path)
		}
		_ = json.NewDecoder(r.Body).Decode(&body)
		_, _ = w.Write([]byte(`{"id":"u1","nickname":"Al","last_picture_update":5}`))
	}))
	defer srv.Close()

	nick := "Al"
	u, err := PatchUser(context.Background(), srv.URL, "tok", "u1", UserPatch{Nickname: &nick})
	if err != nil {
		t.Fatal(err)
	}
	if len(body) != 1 || body["nickname"] != "Al" {
		t.Fatalf("body %v", body)
	}
	if u.Nickname != "Al" || u.LastPictureUpdate != 5 {
		t.Fatalf("user %+v", u)
	}

	empty := ""
	if _, err := PatchUser(context.Background(), srv.URL, "tok", "u1", UserPatch{Nickname: &empty}); err != nil {
		t.Fatal(err)
	}
	if v, ok := body["nickname"]; !ok || v != "" {
		t.Fatalf("clearing the nickname must send it empty: %v", body)
	}
}

func TestProfileErrorsKeepMattermostErrorID(t *testing.T) {
	for _, tc := range []struct {
		status  int
		body    string
		managed bool
		unauth  bool
	}{
		{status: http.StatusConflict, body: `{"id":"api.user.upload_profile_user.login_provider_attribute_set.app_error","status_code":409}`, managed: true},
		{status: http.StatusBadRequest, body: `{"id":"api.user.update_user.login_provider_attribute_set.app_error","status_code":400}`, managed: true},
		{status: http.StatusUnauthorized, body: `{"id":"api.context.session_expired.app_error"}`, unauth: true},
		{status: http.StatusBadRequest, body: `not json`},
	} {
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			w.WriteHeader(tc.status)
			_, _ = w.Write([]byte(tc.body))
		}))
		err := DeleteProfileImage(context.Background(), srv.URL, "tok", "u1")
		srv.Close()
		var httpErr *HTTPError
		if !errors.As(err, &httpErr) || httpErr.StatusCode != tc.status {
			t.Fatalf("%s: got %v", tc.body, err)
		}
		if IsLoginProviderManaged(err) != tc.managed {
			t.Errorf("%s: managed = %v", tc.body, !tc.managed)
		}
		if errors.Is(err, ErrUnauthorized) != tc.unauth {
			t.Errorf("%s: unauthorized = %v", tc.body, !tc.unauth)
		}
	}
}
