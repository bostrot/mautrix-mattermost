package mattermost

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
)

// A new post must not carry create_at. Mattermost honours a client-supplied
// create_at, so a bridge host whose clock runs slow stamps every message it
// sends in the past: the post lands in the channel above messages that were
// really written before it. Leaving the field out lets the server stamp the
// post when it is actually stored.
func TestSendPostLetsTheServerSetCreateAt(t *testing.T) {
	var body map[string]any
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		if err := json.Unmarshal(raw, &body); err != nil {
			t.Errorf("request body is not JSON: %v", err)
		}
		w.WriteHeader(http.StatusCreated)
		_, _ = w.Write([]byte(`{"id":"p1","channel_id":"c1","create_at":123}`))
	}))
	defer srv.Close()

	id, err := SendPost(srv.URL, "tok", "c1", "hi", "r1")
	if err != nil {
		t.Fatalf("send post: %v", err)
	}
	if _, ok := body["create_at"]; ok {
		t.Fatalf("request set create_at=%v; the server must stamp the post", body["create_at"])
	}
	if body["channel_id"] != "c1" || body["message"] != "hi" || body["root_id"] != "r1" {
		t.Fatalf("request lost its fields: %v", body)
	}
	if id != "p1" {
		t.Fatalf("post id = %q, want p1", id)
	}
}
