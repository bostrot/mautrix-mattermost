package connector

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

func disconnectClient() (*MattermostClient, context.Context, chan struct{}) {
	ctx, cancel := context.WithCancel(context.Background())
	loopDone := make(chan struct{})
	c := &MattermostClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
		cancel:    cancel,
		loopDone:  loopDone,
	}
	return c, ctx, loopDone
}

// Disconnect must not return while the old loop is still running, or a
// replacement client can overlap with it.
func TestDisconnectWaitsForConnectionLoop(t *testing.T) {
	c, ctx, loopDone := disconnectClient()
	exited := make(chan struct{})
	go func() {
		<-ctx.Done()
		time.Sleep(100 * time.Millisecond) // e.g. a sync still winding down
		close(exited)
		close(loopDone)
	}()
	c.Disconnect()
	select {
	case <-exited:
	default:
		t.Fatal("Disconnect returned before the connection loop exited")
	}
}

func TestDisconnectGivesUpOnStuckLoop(t *testing.T) {
	old := disconnectWait
	disconnectWait = 50 * time.Millisecond
	defer func() { disconnectWait = old }()
	c, _, _ := disconnectClient() // loopDone is never closed
	done := make(chan struct{})
	go func() { c.Disconnect(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("Disconnect hung on a loop that never stops")
	}
}

func TestDisconnectWithoutConnectionIsNoop(t *testing.T) {
	c := &MattermostClient{UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{}}}
	c.Disconnect()
}

// An auth error is handled inside the loop, which cannot wait for itself.
func TestAuthErrorStopsConnectionWithoutWaiting(t *testing.T) {
	old := disconnectWait
	disconnectWait = time.Minute
	defer func() { disconnectWait = old }()
	c, ctx, _ := disconnectClient() // loopDone is never closed
	feed := make(chan any, 1)
	feed <- &mattermost.AuthErrorEvent{Message: "expired"}
	close(feed)
	done := make(chan struct{})
	go func() { c.processEvents(context.Background(), feed, nil, nil); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("processEvents blocked waiting for its own loop")
	}
	if ctx.Err() == nil {
		t.Fatal("auth error did not cancel the connection")
	}
}

// End to end through the real Connect/connectLoop: once Disconnect returns the
// loop and its workers are gone, not merely told to stop.
func TestDisconnectStopsRealConnectionLoop(t *testing.T) {
	c := &MattermostClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
		Token:     "tok", UserID: "me", baseURL: "http://127.0.0.1:1", // refuses connections
	}
	c.Connect(context.Background())
	c.Disconnect()
	c.mu.RLock()
	running := c.cancel != nil
	c.mu.RUnlock()
	if running {
		t.Fatal("connection loop still registered after Disconnect returned")
	}
}

// A hello starts a channel sync. If the server is slow to answer the teams
// request, Disconnect must cancel it and wait for it: nothing may be queued
// from that sync after Disconnect returns.
func TestDisconnectCancelsHelloChannelSync(t *testing.T) {
	upgrader := websocket.Upgrader{}
	var teamsOnce, releaseOnce sync.Once
	teamsRequested := make(chan struct{})
	release := make(chan struct{})
	releaseServer := func() { releaseOnce.Do(func() { close(release) }) }

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/v4/websocket":
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			if _, _, err := conn.ReadMessage(); err != nil { // auth challenge
				return
			}
			_ = conn.WriteMessage(websocket.TextMessage, []byte(`{"event":"hello","data":{"server_version":"test"}}`))
			for {
				if _, _, err := conn.ReadMessage(); err != nil {
					return
				}
			}
		case "/api/v4/users/me/teams":
			teamsOnce.Do(func() { close(teamsRequested) })
			<-release // slow server; ignores the cancelled request until released
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`[{"id":"t1","display_name":"Team"}]`))
		default:
			http.NotFound(w, r)
		}
	}))
	defer func() {
		releaseServer()
		srv.Close()
	}()

	var mu sync.Mutex
	queued := 0
	c := &MattermostClient{
		UserLogin: &bridgev2.UserLogin{UserLogin: &database.UserLogin{ID: "login"}},
		Token:     "tok", UserID: "me", baseURL: srv.URL,
	}
	c.displayNamesFn = func() string { return "nickname" }
	c.queueTeamFn = func(bridgev2.RemoteEvent) { mu.Lock(); queued++; mu.Unlock() }
	c.queueChannelFn = func(bridgev2.RemoteEvent) { mu.Lock(); queued++; mu.Unlock() }

	c.Connect(context.Background())
	select {
	case <-teamsRequested:
	case <-time.After(3 * time.Second):
		t.Fatal("hello did not start a channel sync")
	}

	done := make(chan struct{})
	go func() { c.Disconnect(); close(done) }()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
		t.Fatal("Disconnect did not cancel the slow hello sync")
	}
	mu.Lock()
	got := queued
	mu.Unlock()
	if got != 0 {
		t.Fatalf("queued %d resyncs during Disconnect, want 0", got)
	}

	// Let the slow server answer; an old, uncancelled sync would now queue.
	releaseServer()
	time.Sleep(100 * time.Millisecond)
	mu.Lock()
	got = queued
	mu.Unlock()
	if got != 0 {
		t.Fatalf("queued %d resyncs after the slow server answered", got)
	}
}
