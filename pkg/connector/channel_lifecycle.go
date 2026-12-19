package connector

import (
	"context"
	"errors"
	"net/http"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/networkid"
)

type channelLifecycleHint struct {
	channelID   string
	allowDelete bool
}

// A single worker keeps REST probes off the websocket event loop.
func (c *MattermostClient) runChannelLifecycle(ctx context.Context, hints <-chan channelLifecycleHint) {
	reconnectPending := false
	for ctx.Err() == nil {
		select {
		case <-ctx.Done():
			return
		case hint := <-hints:
			if c.processLifecycleHint(ctx, hint, c.queueLifecycleEvent) {
				reconnectPending = true
			}
			// A batch of restore hints should cause one reconnect, once the
			// queue has drained: every reconnect triggers a full channel sync.
			if reconnectPending && len(hints) == 0 && ctx.Err() == nil {
				c.reconnectWebsocket()
				reconnectPending = false
			}
		}
	}
}

// reconnectWebsocket closes the current websocket so connectLoop opens a new
// one without reporting a disconnect. A new websocket starts with a fresh
// Mattermost membership cache, which a restored channel needs.
func (c *MattermostClient) reconnectWebsocket() {
	if c.reconnectFn != nil {
		c.reconnectFn()
		return
	}
	c.mu.RLock()
	client := c.client
	c.mu.RUnlock()
	if client != nil {
		client.CloseForReconnect()
	}
}

// processLifecycleHint reports whether the caller should reconnect the
// websocket now: a restore hint for a channel the client already knows, whose
// probe confirms it is active, needs a fresh Mattermost membership cache.
func (c *MattermostClient) processLifecycleHint(ctx context.Context, hint channelLifecycleHint, queue func(bridgev2.RemoteEvent)) bool {
	tracked := false
	if !hint.allowDelete {
		c.mu.RLock()
		_, tracked = c.channels[hint.channelID]
		c.mu.RUnlock()
	}
	outcome := c.handleChannelLifecycle(ctx, hint.channelID, hint.allowDelete, queue)
	// A restore announced over the websocket needs the same fresh connection
	// as one found by polling (see runLifecyclePoll). channel_restored is sent
	// to the whole team, so a channel this login never tracked does not need
	// one just because the probe returns active.
	return !hint.allowDelete && outcome == lifecycleActive && tracked && ctx.Err() == nil
}

func (c *MattermostClient) queueLifecycleEvent(evt bridgev2.RemoteEvent) {
	if c.queueLifecycleFn != nil {
		c.queueLifecycleFn(evt)
		return
	}
	c.UserLogin.QueueRemoteEvent(evt)
}

type channelLifecycleOutcome uint8

const (
	lifecycleInconclusive channelLifecycleOutcome = iota
	lifecycleActive
	lifecycleArchived
	lifecycleDeleted
	lifecycleAccessLost
)

func (c *MattermostClient) handleChannelLifecycle(ctx context.Context, channelID string, allowDelete bool, queue func(bridgev2.RemoteEvent)) channelLifecycleOutcome {
	ch, outcome := c.probeChannelLifecycle(ctx, channelID, allowDelete)
	switch outcome {
	case lifecycleActive, lifecycleArchived:
		c.resyncLifecycleChannel(ch, queue)
	case lifecycleDeleted:
		c.deleteLifecycleChannel(channelID, queue)
	}
	return outcome
}

// probeChannelLifecycle reads authoritative state without resyncing a room.
// Polling a channel absent from the membership listing must not recreate it.
func (c *MattermostClient) probeChannelLifecycle(ctx context.Context, channelID string, allowDelete bool) (*mattermost.Channel, channelLifecycleOutcome) {
	if channelID == "" || channelID == "." || channelID == ".." {
		return nil, lifecycleInconclusive
	}
	serverURL, token := c.serverURL(), c.Token
	if ctx.Err() != nil {
		return nil, lifecycleInconclusive
	}
	if allowDelete {
		self, _, err := mattermost.GetSelfContext(ctx, serverURL, token)
		if err != nil || self == "" || self != c.UserID {
			return nil, lifecycleInconclusive
		}
	}
	ch, err := mattermost.GetChannelContext(ctx, serverURL, token, channelID)
	if ctx.Err() != nil {
		return nil, lifecycleInconclusive
	}
	if err == nil && ch != nil && ch.ID == channelID {
		if ch.DeleteAt > 0 {
			return ch, lifecycleArchived
		}
		return ch, lifecycleActive
	}
	var httpErr *mattermost.HTTPError
	if allowDelete && errors.As(err, &httpErr) && httpErr.IsAuthoritativeChannelNotFound(channelID) {
		return nil, lifecycleDeleted
	}
	if errors.As(err, &httpErr) && httpErr.StatusCode == http.StatusForbidden &&
		(httpErr.BodyStatusCode == 0 || httpErr.BodyStatusCode == http.StatusForbidden) {
		return nil, lifecycleAccessLost
	}
	return nil, lifecycleInconclusive
}

func (c *MattermostClient) deleteLifecycleChannel(channelID string, queue func(bridgev2.RemoteEvent)) {
	c.mu.Lock()
	delete(c.channels, channelID)
	c.mu.Unlock()
	queue(&mmChatDeleteEvent{
		portalKey: networkid.PortalKey{ID: networkid.PortalID(channelID), Receiver: c.UserLogin.ID},
	})
}

func (c *MattermostClient) resyncLifecycleChannel(ch *mattermost.Channel, queue func(bridgev2.RemoteEvent)) {
	c.mu.Lock()
	if c.channels == nil {
		c.channels = make(map[string]*mattermost.Channel)
	}
	c.channels[ch.ID] = ch
	c.mu.Unlock()
	queue(c.channelResyncEvent(ch))
}
