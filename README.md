# mautrix-mattermost
[![License](https://img.shields.io/github/license/bostrot/mautrix-mattermost.svg)](LICENSE)

A Matrix–[Mattermost](https://mattermost.com) bridge built on the [mautrix bridgev2](https://github.com/mautrix/go) framework.

Bridges text, media, reactions, edits, deletions, replies, threads, emoji shortcodes, typing notifications, and backfill. Supports Personal Access Token (PAT), email+password and browser (SSO) login. All teams, channels, and DMs are bridged automatically on login.

Leaving a Mattermost team can leave its Matrix space visible.

## Requirements

- Go 1.26+ (for building from source)
- A Matrix homeserver
- SQLite (default) or PostgreSQL
- A Mattermost server with API v4

## Installation

```sh
git clone https://github.com/bostrot/mautrix-mattermost.git
cd mautrix-mattermost
./build.sh          # produces ./mautrix-mattermost
```

## Setup

### With Beeper / bbctl

```sh
bbctl config --type bridgev2 sh-mymattermost -o config.yaml
./build.sh && ./mautrix-mattermost -c config.yaml
```

### Standalone

```sh
# 1. Generate config
./mautrix-mattermost -e -c config.yaml   # or: cp example-config.yaml config.yaml

# 2. Edit config.yaml — set homeserver.address, homeserver.domain,
#    appservice.address, bridge.permissions, database.uri

# 3. Generate registration and add it to your homeserver
./mautrix-mattermost -g -c config.yaml -r registration.yaml

# 4. Run
./mautrix-mattermost -c config.yaml
```

See [docs.mau.fi — Registering appservices](https://docs.mau.fi/bridges/general/registering-appservices.html) for homeserver-specific registration steps.

## Logging in

Send `login` to the bridge bot. These methods are available:

| Flow ID | Method |
|---|---|
| `mm-login-pat` | **Personal Access Token**: server URL + PAT (recommended; generate one in Mattermost under *Profile → Security → Personal Access Tokens*) |
| `mm-login-password` | **Email & password**: server URL + email + password (may be blocked by Cloudflare or disabled by the server admin) |
| `mm-login-cookie` | **Browser cookie**: server URL + the `MMAUTHTOKEN` cookie copied out of a signed-in browser (for SSO/GitLab/OIDC accounts) |
| `mm-login-webview` | **Browser window**: server URL, then a `cookies` step for clients with a built-in browser (provisioning API only). The client opens `<server>/login`, waits for `<server>/<team>/channels/…`, `…/messages/…`, or `/select_team` for someone in no team yet, and hands back the `MMAUTHTOKEN` cookie, so SSO works without DevTools |

The server URL may be typed without a scheme (`https://` is assumed), and a trailing
`/login` is ignored. Servers under a subpath (`https://example.com/mattermost`) work.

## Threads

Mattermost thread replies appear in Matrix threads, including replies imported
through channel backfill. For Matrix replies with no known thread root, the
bridge looks up the target post in Mattermost and uses its thread root when
available. If the lookup fails, the bridge sends the reply using the target
post ID. Thanks to @ljlongwing for the reply lookup in [PR #4](https://github.com/bostrot/mautrix-mattermost/pull/4).

For newly bridged posts with files, the first successful attachment upload
uses an empty part ID so the attachment can serve as a thread root. This applies
even if an earlier upload failed. Existing attachment part IDs are not migrated.

## Names and mentions

`network.display_names` sets how Mattermost people are named in Matrix: their names and
the text of `@mention` pills. Mentions themselves always go out and are matched by
username, whatever is displayed.

| Value | Name shown |
|---|---|
| `nickname` (default) | Nickname, then full name, then username, as the bridge has always named people |
| `username` | `alice` |
| `full_name` | `Alice Example`; falls back to the username |
| `server` | As Mattermost shows them to you: your own *Display → Teammate Name Display* preference, else the server's setting (unless the server locks it) |

The setting is read at connect, and every member's name is refreshed on the startup
sync, so a change applies to existing names at the next restart. An unknown value
stops the bridge at startup with an error naming the option.

## Your own profile

You can change your own Mattermost profile picture and nickname from Matrix,
with the `set-profile` command in the bridge bot's room or the provisioning
API (`POST /_matrix/provision/v3/profile`):

```
set-profile <login ID> avatar mxc://example.org/abc   # set the picture (JPEG, PNG or GIF)
set-profile <login ID> avatar                         # back to Mattermost's default picture
set-profile <login ID> name Alex                      # set the nickname
```

The name goes to the Mattermost nickname, so your first and last name stay
as they are. A field your server syncs from LDAP or SAML cannot be changed
this way.

## Network icon

`network.space_avatar` takes an MXC URI (`mxc://example.org/abc123`) to use as the
Mattermost network icon, which clients show as the avatar of your personal Mattermost
space. Empty (the default) sets none.

## Direct media

By default the bridge copies every Mattermost file attachment to the homeserver.
With direct media the homeserver stores nothing up front: the bridge sends a custom
`mxc://` URI and fetches the file from Mattermost's file API, with the session of
the login that received it, when a client first opens it. The homeserver caches it
as remote media and can drop it again later. If the file is deleted on Mattermost
or that login is logged out, the file can no longer be loaded.

It is set in the bridge's main config (not under `network:`):

```yaml
direct_media:
    enabled: true
    # A name that delegates to the bridge, see below.
    server_name: mattermost-media.example.com
    # Defaults to server_name:443.
    well_known_response:
    media_id_prefix:
    allow_proxy: true
    # Generated on first start. Never change it afterwards: it signs the
    # mxc:// URIs, so a new key breaks all files sent before.
    server_key: generate
```

Homeservers fetch these files over federation, so `server_name` must reach the
bridge's appservice listener on port 443, either directly or through
`/.well-known/matrix/server`. Only these paths need to be public:
`/.well-known/matrix/server`, `/_matrix/key/v2/` and `/_matrix/federation/v1/media/`
(plus `/_matrix/federation/v1/version` for federation testers). Inline images
from Markdown (GIF picker posts) are still copied to the homeserver.

## Archived channels

When a Mattermost channel is archived, its Matrix room becomes read-only for
ordinary members: the bridge raises the room's default event power level and
the `m.room.message` and `m.room.encrypted` levels to 50, so existing history
stays visible but new messages are refused. Restoring the channel sets those
levels back to 0. The bridge's own user keeps a higher power level and keeps
syncing.

## Channel lifecycle polling

Set `network.channel_poll_interval` to a positive duration such as `1m`
to detect archive and restore transitions missed by the Mattermost websocket.
The default empty string disables polling. The bridge uses the first complete
listing as a baseline and keeps it if a later listing is incomplete. A channel
that disappears from the listing is checked with the same authenticated
deletion probe used for websocket events. If the channel still exists, or access
is forbidden after authenticating the same user, it is dropped from the poll
baseline without resyncing or deleting its room: the user may have left or been
removed. Rejoining adds it to the baseline again. Network failures and ambiguous
responses remain eligible for retry; only a canonical, authenticated channel-not-found
response queues deletion.

Use the final, non-redirecting server URL when logging in (`server_url` in stored
login metadata). The safety probes deliberately refuse redirects, so a redirecting
URL leaves absent-channel probes inconclusive even if ordinary requests succeed.

## Development

```sh
# Live reload
air

# Tests
go test -tags goolm ./...
```

The `air.toml` rebuilds with `-tags goolm` (pure-Go olm, no C dependency).

### Structure

```
cmd/mautrix-mattermost/   entry point
pkg/connector/            bridgev2 NetworkConnector + NetworkAPI
pkg/mattermost/           Mattermost HTTP REST + WebSocket client
example-config.yaml       config template
build.sh                  release build
Dockerfile                production image
```

## License

[Apache 2.0](LICENSE)
