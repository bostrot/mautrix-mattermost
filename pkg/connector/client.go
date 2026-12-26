package connector

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/rs/zerolog"

	"maunium.net/go/mautrix/bridgev2"
	"maunium.net/go/mautrix/bridgev2/database"
	"maunium.net/go/mautrix/bridgev2/networkid"
	"maunium.net/go/mautrix/bridgev2/simplevent"
	"maunium.net/go/mautrix/bridgev2/status"
	"maunium.net/go/mautrix/event"
	"maunium.net/go/mautrix/id"

	"github.com/bostrot/mautrix-mattermost/pkg/mattermost"
)

// MattermostClient implements bridgev2.NetworkAPI for a single Mattermost user login.
type MattermostClient struct {
	UserLogin *bridgev2.UserLogin
	Username  string
	Token     string
	ServerURL string
	UserID    string // Mattermost user ID of the logged-in user

	// baseURL may be overridden in tests to point at a mock server.
	baseURL string

	client   *mattermost.Client
	mu       sync.RWMutex
	channels map[string]*mattermost.Channel // keyed by channel ID
	users    map[string]*mattermost.User    // keyed by user ID
	cancel   context.CancelFunc             // stops the current connection and its workers
	loopDone chan struct{}                  // closed when that connection's connectLoop has fully exited

	// previews caches resolved Mattermost permalink cards. A message must never
	// fail because a preview could not be built, so failures are cached too.
	previewMu sync.Mutex
	previews  map[string]cachedPreview

	// viewedAt is how far each channel is known read (see readsync.go).
	// Guarded by mu.
	viewedAt map[string]time.Time
	// viewChannelFn, markThreadReadFn, threadRootFn, readNowFn and
	// queueReceiptFn override the read sync requests, thread lookup, clock
	// and event delivery in tests.
	viewChannelFn    func(channelID string) error
	markThreadReadFn func(teamID, rootID string, ms int64) error
	threadRootFn     func(threadMXID string) string
	readNowFn        func() time.Time
	reconnectFn      func()
	queueLifecycleFn func(bridgev2.RemoteEvent)
	queueReceiptFn   func(bridgev2.RemoteEvent)
	queuePostedFn    func(bridgev2.RemoteEvent)
	// detachChildrenFn overrides clearing the parent link of a space's
	// children in tests.
	detachChildrenFn func(context.Context, networkid.PortalKey) error
	// spaceHasOtherLoginsFn overrides checking whether another login shares
	// a team space in tests.
	spaceHasOtherLoginsFn func(context.Context, networkid.PortalKey) (bool, error)

	// mentions caches username lookups for @mentions (see mentions.go).
	mentions mentionCache
	// ghostMXIDFn and parseGhostFn override the ghost <-> Matrix ID mapping in
	// tests. When nil, the bridge's Matrix connector is used.
	ghostMXIDFn  func(mmUserID string) id.UserID
	parseGhostFn func(mxid id.UserID) string
	// ghostNameFn overrides reading a ghost's Matrix name in tests.
	ghostNameFn func(mmUserID string) string
	// usersByIDsFn and refreshGhostFn override profile fetches and ghost
	// updates in tests.
	usersByIDsFn   func(ids []string) ([]*mattermost.User, error)
	refreshGhostFn func(u *mattermost.User)
	// nameFormat is the Mattermost name format in use (see displaynames.go).
	// Guarded by mu.
	nameFormat string
	// displayNamesFn overrides network.display_names in tests.
	displayNamesFn func() string
	// channelMembersFn overrides the channel member fetch in tests.
	channelMembersFn func(channelID string) ([]*mattermost.ChannelMember, error)

	// getTeamFn and queueTeamFn override the team fetch and event delivery
	// in tests (teams.go).
	getTeamFn   func(teamID string) (*mattermost.Team, error)
	queueTeamFn func(bridgev2.RemoteEvent)
	// queueChannelFn overrides channel resync delivery in tests.
	queueChannelFn func(bridgev2.RemoteEvent)
	// restoreFetchTimeout overrides defaultRestoreFetchTimeout in tests.
	restoreFetchTimeout time.Duration
}

var _ bridgev2.NetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.BackfillingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.RedactionHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.ReactionHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.TypingHandlingNetworkAPI = (*MattermostClient)(nil)
var _ bridgev2.EditHandlingNetworkAPI = (*MattermostClient)(nil)

// mmTypingEvent is a minimal bridgev2.RemoteTyping implementation.
type mmTypingEvent struct {
	channelID networkid.PortalID
	receiver  networkid.UserLoginID
	senderID  string
}

func (e *mmTypingEvent) GetPortalKey() networkid.PortalKey {
	return networkid.PortalKey{ID: e.channelID, Receiver: e.receiver}
}
func (e *mmTypingEvent) AddLogContext(c zerolog.Context) zerolog.Context { return c }
func (e *mmTypingEvent) GetSender() bridgev2.EventSender {
	return bridgev2.EventSender{Sender: networkid.UserID(e.senderID)}
}
func (e *mmTypingEvent) GetType() bridgev2.RemoteEventType { return bridgev2.RemoteEventTyping }
func (e *mmTypingEvent) ShouldCreatePortal() bool          { return false }
func (e *mmTypingEvent) GetTimeout() time.Duration         { return 10 * time.Second }

// mmChatDeleteEvent fires when a Mattermost channel is deleted.
type mmChatDeleteEvent struct {
	portalKey networkid.PortalKey
}

func (e *mmChatDeleteEvent) GetType() bridgev2.RemoteEventType {
	return bridgev2.RemoteEventChatDelete
}
func (e *mmChatDeleteEvent) GetPortalKey() networkid.PortalKey               { return e.portalKey }
func (e *mmChatDeleteEvent) AddLogContext(c zerolog.Context) zerolog.Context { return c }
func (e *mmChatDeleteEvent) GetSender() bridgev2.EventSender                 { return bridgev2.EventSender{} }
func (e *mmChatDeleteEvent) DeleteOnlyForMe() bool                           { return false }

// serverURL returns the effective REST base URL (may be overridden in tests).
func (c *MattermostClient) serverURL() string {
	if c.baseURL != "" {
		return c.baseURL
	}
	return c.ServerURL
}

// queueChannelResync queues a ChatResync event for a single Mattermost channel.
func (c *MattermostClient) queueChannelResync(ch *mattermost.Channel) {
	ev := c.channelResyncEvent(ch)
	if c.queueChannelFn != nil {
		c.queueChannelFn(ev)
		return
	}
	c.UserLogin.QueueRemoteEvent(ev)
}

// channelResyncEvent builds the ChatResync that creates or refreshes a
// channel's room.
func (c *MattermostClient) channelResyncEvent(ch *mattermost.Channel) *simplevent.ChatResync {
	roomType := database.RoomTypeDefault
	switch {
	case ch.IsDM():
		roomType = database.RoomTypeDM
	case ch.IsGroupDM():
		roomType = database.RoomTypeGroupDM
	}

	var name *string
	if ch.DisplayName != "" {
		n := ch.DisplayName
		name = &n
	}

	// For DMs, name the room after the other participant.
	if ch.IsDM() && name == nil {
		if otherID := dmOtherUserID(ch.Name, c.UserID); otherID != "" {
			c.mu.RLock()
			if u, ok := c.users[otherID]; ok {
				n := c.displayName(u)
				name = &n
			}
			c.mu.RUnlock()
		}
	}

	return &simplevent.ChatResync{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventChatResync,
			CreatePortal: true,
			PortalKey:    networkid.PortalKey{ID: networkid.PortalID(ch.ID), Receiver: c.UserLogin.ID},
			LogContext:   func(z zerolog.Context) zerolog.Context { return z },
		},
		// Fetch members when the portal handles the event so the websocket
		// loop never waits on the members request.
		GetChatInfoFunc: func(ctx context.Context, _ *bridgev2.Portal) (*bridgev2.ChatInfo, error) {
			members := c.chatMembers(ctx, ch)
			members.PowerLevels = channelPowerLevels(ch)
			return &bridgev2.ChatInfo{
				Name:        name,
				Type:        &roomType,
				Members:     members,
				CanBackfill: true,
				ParentID:    channelParent(ch),
			}, nil
		},
		CheckNeedsBackfillFunc: func(_ context.Context, _ *database.Message) (bool, error) { return true, nil },
	}
}

func (c *MattermostClient) Connect(ctx context.Context) {
	interval, err := c.networkConfig().channelPollInterval()
	if err != nil {
		c.UserLogin.Log.Error().Err(err).Msg("Invalid Mattermost poll configuration")
		return
	}
	// Interactive logins pass a request context. Use the bridge lifetime so
	// returning the login response does not stop the connection or poller.
	if bridge := c.UserLogin.Bridge; bridge != nil && bridge.BackgroundCtx != nil {
		ctx = c.UserLogin.Log.WithContext(bridge.BackgroundCtx)
	}
	c.mu.Lock()
	// A Disconnect that timed out leaves cancel set until the old loop exits;
	// until then a second loop is not started on this client.
	if c.cancel != nil {
		c.mu.Unlock()
		return
	}
	ctx, cancel := context.WithCancel(ctx)
	c.cancel = cancel
	loopDone := make(chan struct{})
	c.loopDone = loopDone
	c.mu.Unlock()
	if c.UserID == "" {
		id, _, err := mattermost.GetSelfContext(ctx, c.serverURL(), c.Token)
		if err == nil {
			c.UserID = id
		}
	}
	// Before anything is synced, so names come out in the right format.
	c.resolveNameFormat(c.UserLogin.Log)
	go c.connectLoop(ctx, cancel, interval, loopDone)
}

func (c *MattermostClient) connectLoop(ctx context.Context, cancel context.CancelFunc, interval time.Duration, loopDone chan<- struct{}) {
	var workers sync.WaitGroup
	defer func() {
		cancel()
		workers.Wait()
		c.mu.Lock()
		c.cancel = nil
		c.mu.Unlock()
		close(loopDone)
	}()
	hints := make(chan channelLifecycleHint, 100)
	workers.Go(func() { c.runChannelLifecycle(ctx, hints) })
	if interval > 0 {
		workers.Go(func() { c.runLifecyclePoll(ctx, interval) })
	}
	submit := func(hint channelLifecycleHint) {
		select {
		case hints <- hint:
		default:
			c.UserLogin.Log.Warn().Str("channel_id", hint.channelID).Msg("Channel lifecycle queue full")
		}
	}
	backoff := 5 * time.Second
	failures := 0
	for ctx.Err() == nil {
		cl := mattermost.NewClient(c.serverURL(), c.Token)
		if err := cl.ConnectContext(ctx); err != nil {
			if ctx.Err() != nil {
				return
			}
			failures++
			c.UserLogin.BridgeState.Send(connectFailedState(failures, err))
		} else {
			failures = 0
			c.mu.Lock()
			c.client = cl
			c.mu.Unlock()
			stopClose := context.AfterFunc(ctx, cl.Close)
			// run under the loop's worker group so Disconnect waits for a
			// channel sync it started, and give it the loop's context.
			spawn := func(task func()) { workers.Go(task) }
			c.processEvents(ctx, cl.Events, submit, spawn) // blocks until WS closes
			stopClose()
			if ctx.Err() != nil {
				return
			}
			backoff = 5 * time.Second
			if cl.ReconnectRequested() {
				continue
			}
			c.UserLogin.BridgeState.Send(websocketDisconnectedState())
		}
		// Mattermost closes the WebSocket without an auth error event when the
		// token is expired or revoked, so check the token over REST before retrying.
		if _, _, err := mattermost.GetSelfContext(ctx, c.serverURL(), c.Token); errors.Is(err, mattermost.ErrUnauthorized) {
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      "mm-token-invalid",
				Message:    "Mattermost session expired or was revoked, please log in again",
			})
			return
		}
		select {
		case <-ctx.Done():
			return
		case <-time.After(backoff):
			if backoff < 5*time.Minute {
				backoff *= 2
			}
		}
	}
}

func (c *MattermostClient) processEvents(ctx context.Context, events <-chan any, submitLifecycle func(channelLifecycleHint), spawn func(func())) {
	for raw := range events {
		if ctx.Err() != nil {
			continue // drain the socket reader on shutdown
		}
		switch evt := raw.(type) {
		case *mattermost.HelloEvent:
			// When connected, load all channels and queue resyncs.
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateConnected,
			})
			runSync := func() { c.syncChannels(ctx) }
			if spawn != nil {
				spawn(runSync)
			} else {
				go runSync()
			}

		case *mattermost.PostedEvent:
			if evt.Post == nil {
				continue
			}
			// A restore notice can arrive before the lifecycle resync lifts
			// the archive overrides. Queue the resync first, for whichever
			// account restored the channel, so the notice is not refused.
			// The channel is fetched unless the cache has it as archived,
			// so both a missing and an active cache entry trigger a fetch.
			if restored := c.restoreChannelFromNotice(ctx, evt.Post.Type, evt.ChannelID); restored != nil {
				c.queueChannelResync(restored)
			}
			// Pre-seed the channel cache from the inline WS metadata so that
			// GetChatInfo never races against a concurrent REST fetch.
			if evt.ChannelType != "" && evt.ChannelName != "" {
				c.mu.Lock()
				if c.channels == nil {
					c.channels = make(map[string]*mattermost.Channel)
				}
				if _, exists := c.channels[evt.ChannelID]; !exists {
					c.channels[evt.ChannelID] = &mattermost.Channel{
						ID:   evt.ChannelID,
						Type: evt.ChannelType,
						Name: evt.ChannelName,
					}
				}
				c.mu.Unlock()
			}
			isFromMe := c.UserID != "" && evt.Post.UserID == c.UserID
			sender := bridgev2.EventSender{
				Sender:   networkid.UserID(evt.Post.UserID),
				IsFromMe: isFromMe,
			}
			if isFromMe {
				sender.SenderLogin = c.UserLogin.ID
			}
			msg := &simplevent.Message[*mattermost.Post]{
				EventMeta: simplevent.EventMeta{
					Type:         bridgev2.RemoteEventMessage,
					CreatePortal: true,
					PortalKey:    networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Timestamp:    evt.Post.Timestamp(),
					Sender:       sender,
					LogContext:   func(z zerolog.Context) zerolog.Context { return z },
				},
				ID:   networkid.MessageID(evt.Post.ID),
				Data: evt.Post,
				ConvertMessageFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, data *mattermost.Post) (*bridgev2.ConvertedMessage, error) {
					return c.convertPost(ctx, intent, portal.MXID, data)
				},
			}
			if c.queuePostedFn != nil {
				c.queuePostedFn(msg)
			} else {
				c.UserLogin.QueueRemoteEvent(msg)
			}

		case *mattermost.PostEditedEvent:
			if evt.Post == nil {
				continue
			}
			isFromMe := evt.Post.UserID == c.UserID
			editSender := bridgev2.EventSender{
				Sender:   networkid.UserID(evt.Post.UserID),
				IsFromMe: isFromMe,
			}
			if isFromMe {
				editSender.SenderLogin = c.UserLogin.ID
			}
			c.UserLogin.QueueRemoteEvent(&simplevent.Message[*mattermost.Post]{
				EventMeta: simplevent.EventMeta{
					Type:       bridgev2.RemoteEventEdit,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Timestamp:  evt.Post.Timestamp(),
					Sender:     editSender,
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				TargetMessage: networkid.MessageID(evt.Post.ID),
				Data:          evt.Post,
				ConvertEditFunc: func(ctx context.Context, portal *bridgev2.Portal, intent bridgev2.MatrixAPI, existing []*database.Message, data *mattermost.Post) (*bridgev2.ConvertedEdit, error) {
					var parts []*bridgev2.ConvertedEditPart
					for _, dbMsg := range existing {
						content := c.editContent(ctx, data)
						parts = append(parts, &bridgev2.ConvertedEditPart{
							Part:    dbMsg,
							Type:    event.EventMessage,
							Content: content,
						})
						break // only edit the first/text part
					}
					return &bridgev2.ConvertedEdit{ModifiedParts: parts}, nil
				},
			})

		case *mattermost.PostDeletedEvent:
			if evt.Post == nil {
				continue
			}
			c.UserLogin.QueueRemoteEvent(&simplevent.MessageRemove{
				EventMeta: simplevent.EventMeta{
					Type:       bridgev2.RemoteEventMessageRemove,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Sender:     c.eventSender(evt.Post.UserID),
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				TargetMessage: networkid.MessageID(evt.Post.ID),
			})

		case *mattermost.ReactionEvent:
			evtType := bridgev2.RemoteEventReaction
			if !evt.IsAdd {
				evtType = bridgev2.RemoteEventReactionRemove
			}
			c.UserLogin.QueueRemoteEvent(&simplevent.Reaction{
				EventMeta: simplevent.EventMeta{
					Type:       evtType,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.ChannelID), Receiver: c.UserLogin.ID},
					Sender:     c.eventSender(evt.Reaction.UserID),
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				TargetMessage: networkid.MessageID(evt.Reaction.PostID),
				EmojiID:       networkid.EmojiID(evt.Reaction.EmojiName),
				Emoji:         mmEmojiToUnicode(evt.Reaction.EmojiName),
			})

		case *mattermost.TypingEvent:
			if evt.UserID == c.UserID {
				continue // don't echo own typing
			}
			// Read state comes from Mattermost itself (ChannelsViewedEvent),
			// not from someone else typing.
			c.UserLogin.QueueRemoteEvent(&mmTypingEvent{
				channelID: networkid.PortalID(evt.ChannelID),
				receiver:  c.UserLogin.ID,
				senderID:  evt.UserID,
			})

		case *mattermost.ChannelCreatedEvent:
			if evt.Channel == nil {
				continue
			}
			c.mu.Lock()
			if c.channels == nil {
				c.channels = make(map[string]*mattermost.Channel)
			}
			c.channels[evt.Channel.ID] = evt.Channel
			c.mu.Unlock()
			c.queueChannelResync(evt.Channel)

		case *mattermost.ChannelUpdatedEvent:
			if evt.Channel == nil {
				continue
			}
			c.mu.Lock()
			if c.channels != nil {
				c.channels[evt.Channel.ID] = evt.Channel
			}
			c.mu.Unlock()
			newName := evt.Channel.DisplayName
			c.UserLogin.QueueRemoteEvent(&simplevent.ChatInfoChange{
				EventMeta: simplevent.EventMeta{
					Type:       bridgev2.RemoteEventChatInfoChange,
					PortalKey:  networkid.PortalKey{ID: networkid.PortalID(evt.Channel.ID), Receiver: c.UserLogin.ID},
					LogContext: func(z zerolog.Context) zerolog.Context { return z },
				},
				ChatInfoChange: &bridgev2.ChatInfoChange{
					ChatInfo: &bridgev2.ChatInfo{Name: &newName},
				},
			})

		case *mattermost.ChannelDeletedEvent:
			submitLifecycle(channelLifecycleHint{channelID: evt.ChannelID, allowDelete: true})

		case *mattermost.ChannelRestoredEvent:
			submitLifecycle(channelLifecycleHint{channelID: evt.ChannelID})

		case *mattermost.ChannelMemberEvent:
			c.handleChannelMemberEvent(evt)

		case *mattermost.DirectAddedEvent:
			// A new DM was opened. Fetch channel info and queue a resync.
			go func(chanID string) {
				ch, err := mattermost.GetChannel(c.serverURL(), c.Token, chanID)
				if err != nil {
					return
				}
				c.mu.Lock()
				if c.channels == nil {
					c.channels = make(map[string]*mattermost.Channel)
				}
				c.channels[ch.ID] = ch
				c.mu.Unlock()
				c.queueChannelResync(ch)
			}(evt.ChannelID)

		case *mattermost.TeamUpdatedEvent:
			c.queueTeamResync(evt.Team)

		case *mattermost.LeaveTeamEvent:
			c.handleLeaveTeam(evt)

		case *mattermost.UserUpdatedEvent:
			if evt.User == nil {
				continue
			}
			c.handleUserUpdated(evt.User)

		case *mattermost.ChannelsViewedEvent:
			c.handleChannelsViewed(evt)

		case *mattermost.AuthErrorEvent:
			c.UserLogin.BridgeState.Send(status.BridgeState{
				StateEvent: status.StateBadCredentials,
				Error:      "mm-auth-error",
				Message:    evt.Message,
			})
			// Called from the loop itself, so it cannot wait for the loop.
			c.stopConnection(false)
		}
	}

}

// syncChannels fetches all teams + channels for the user and queues ChatResync
// events. ctx is the connection loop's context: cancellation stops the sync
// and nothing is queued after it.
func (c *MattermostClient) syncChannels(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}
	teams, err := mattermost.GetTeamsContext(ctx, c.serverURL(), c.Token, c.UserID)
	if err != nil || ctx.Err() != nil {
		return
	}

	seenChannels := make(map[string]bool)

	// Spaces first, so channels have their parent space when they sync.
	for _, team := range teams {
		if ctx.Err() != nil {
			return
		}
		c.queueTeamResync(team)
	}

	for _, team := range teams {
		if ctx.Err() != nil {
			return
		}
		channels, err := mattermost.GetChannelsForUserContext(ctx, c.serverURL(), c.Token, c.UserID, team.ID)
		if err != nil {
			continue
		}
		if ctx.Err() != nil {
			return
		}

		c.mu.Lock()
		if c.channels == nil {
			c.channels = make(map[string]*mattermost.Channel, len(channels))
		}
		for _, ch := range channels {
			c.channels[ch.ID] = ch
		}
		c.mu.Unlock()

		for _, ch := range channels {
			if ctx.Err() != nil {
				return
			}
			if seenChannels[ch.ID] {
				continue // DMs appear in multiple teams
			}
			seenChannels[ch.ID] = true
			c.queueChannelResync(ch)
		}
	}
}

// disconnectWait bounds how long Disconnect waits for the connection loop to
// stop. A handler stuck in a request without a context must not hang the
// bridge, so a timeout is logged instead.
var disconnectWait = 10 * time.Second

// Disconnect stops the connection and waits for its loop and workers to exit,
// so that when bridgev2 replaces this client the old loop is no longer
// syncing channels or handling events next to the new one.
func (c *MattermostClient) Disconnect() {
	c.stopConnection(true)
}

// stopConnection cancels the connection. It only waits for the loop to exit
// when wait is set; the loop itself must not wait for itself.
func (c *MattermostClient) stopConnection(wait bool) {
	c.mu.RLock()
	cancel, loopDone := c.cancel, c.loopDone
	c.mu.RUnlock()
	if cancel == nil {
		return
	}
	cancel()
	if !wait || loopDone == nil {
		return
	}
	select {
	case <-loopDone:
	case <-time.After(disconnectWait):
		c.UserLogin.Log.Warn().Dur("timeout", disconnectWait).Msg("Mattermost connection loop did not stop in time")
	}
}

func (c *MattermostClient) IsLoggedIn() bool {
	return c.Token != ""
}

func (c *MattermostClient) LogoutRemote(ctx context.Context) {
	c.Disconnect()
}

func (c *MattermostClient) IsThisUser(ctx context.Context, userID networkid.UserID) bool {
	if c.UserID != "" {
		return string(userID) == c.UserID
	}
	// UserID hasn't been resolved yet (e.g. during early login); fall back to
	// comparing against Username so self-detection still works.
	return string(userID) == c.Username
}

// dmOtherUserID extracts the other participant's ID from a DM channel name.
// Mattermost DM channel names are "<userID1>__<userID2>".
func dmOtherUserID(channelName, ownUserID string) string {
	part1, part2, ok := strings.Cut(channelName, "__")
	if !ok || part1 == "" || part2 == "" || strings.Contains(part2, "__") {
		return ""
	}
	switch ownUserID {
	case part1:
		return part2
	case part2:
		return part1
	}
	// Neither half is us: guessing would name the DM after the wrong person.
	return ""
}

// dmOtherUser returns the other participant of a DM, asking the server for
// the channel's members when the channel name does not tell.
func (c *MattermostClient) dmOtherUser(ch *mattermost.Channel) string {
	if id := dmOtherUserID(ch.Name, c.UserID); id != "" {
		return id
	}
	members, err := c.fetchChannelMembers(ch.ID)
	if err != nil {
		return ""
	}
	for _, m := range members {
		if m.UserID != "" && m.UserID != c.UserID {
			return m.UserID
		}
	}
	return ""
}

// eventSender attributes a Mattermost user's action, marking the logged-in
// user's own reactions and deletions as theirs so they are double-puppeted
// rather than sent by a ghost of themselves.
func (c *MattermostClient) eventSender(userID string) bridgev2.EventSender {
	sender := bridgev2.EventSender{Sender: networkid.UserID(userID)}
	if c.UserID != "" && userID == c.UserID {
		sender.IsFromMe = true
		if c.UserLogin != nil {
			sender.SenderLogin = c.UserLogin.ID
		}
	}
	return sender
}

// resolveDisplayName returns a cached or freshly fetched display name for a Mattermost user.
func (c *MattermostClient) resolveDisplayName(userID string) string {
	c.mu.RLock()
	u, ok := c.users[userID]
	c.mu.RUnlock()
	if ok {
		return c.displayName(u)
	}
	// Fetch and cache.
	fetched, err := mattermost.GetUser(c.serverURL(), c.Token, userID)
	if err != nil {
		return userID
	}
	c.mu.Lock()
	if c.users == nil {
		c.users = make(map[string]*mattermost.User)
	}
	c.users[userID] = fetched
	c.mu.Unlock()
	return c.displayName(fetched)
}

// sendNotice queues a notice m.text event into a channel portal.
func (c *MattermostClient) sendNotice(channelID networkid.PortalID, body string) {
	c.UserLogin.QueueRemoteEvent(&simplevent.Message[string]{
		EventMeta: simplevent.EventMeta{
			Type:         bridgev2.RemoteEventMessage,
			CreatePortal: false,
			PortalKey:    networkid.PortalKey{ID: channelID, Receiver: c.UserLogin.ID},
			Timestamp:    time.Now(),
			Sender:       bridgev2.EventSender{},
			LogContext:   func(z zerolog.Context) zerolog.Context { return z },
		},
		ID:   networkid.MessageID(fmt.Sprintf("notice:%s:%d", channelID, time.Now().UnixMilli())),
		Data: body,
		ConvertMessageFunc: func(_ context.Context, _ *bridgev2.Portal, _ bridgev2.MatrixAPI, text string) (*bridgev2.ConvertedMessage, error) {
			return &bridgev2.ConvertedMessage{Parts: []*bridgev2.ConvertedMessagePart{{
				ID:   networkid.PartID(""),
				Type: event.EventMessage,
				Content: &event.MessageEventContent{
					MsgType: event.MsgNotice,
					Body:    text,
				},
			}}}, nil
		},
	})
}

// editContent is the new content for an edited post. Linked posts are quoted
// again, so an edit does not drop the quote the original message carried.
func (c *MattermostClient) editContent(ctx context.Context, post *mattermost.Post) *event.MessageEventContent {
	// Same rendering as new posts: Markdown and mentions.
	rendered := c.renderPost(ctx, post)
	content := &rendered
	c.attachPermalinkQuotes(ctx, content, post.Message)
	return content
}
