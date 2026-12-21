<p align="center"><img src="../assets/qqbot.jpg" alt="QQ Bot: official Hermes Agent plugin" width="100%"></p>

# QQ Bot for Hermes Agent

> Part of the [Hermes Official Plugins](../README.md), Nous Research's official plugins for Hermes Agent. Formerly built into [Hermes Agent](https://github.com/NousResearch/hermes-agent) core (`plugins/platforms/qqbot`); this directory carries its full history.

Connect Hermes to QQ through the **official QQ Bot API (v2)** with private (C2C) chats, groups, guild
text channels and channel private messages. Supported chat surfaces receive events over QQ's bot gateway
and send replies over REST. Forum notifications can also be enabled for read-only intake.

Hermes installs this plugin automatically for profiles that used the built-in QQ Bot platform.
Existing QQ credentials, DM and group settings, and home channel variables carry over. Channel
subscriptions and access are configured separately.

This plugin is **installed and enabled by default on every Hermes home** (catalog `default: true`). It does
nothing until you configure it: with no `QQ_APP_ID` / `QQ_CLIENT_SECRET` the gateway never starts the adapter.

## Install

```bash
hermes plugins install qqbot
```

Installs on Hermes 0.23.4 and later (stable and canary). While a Hermes core still ships its own QQ Bot
support, that support keeps serving and the plugin stays inactive: it registers nothing and logs one debug line
(`the plugin stays inactive until core drops it`). The first Hermes without the built-in QQ Bot loads the
plugin's adapter instead, with the same settings.

Dependencies (`aiohttp`, `httpx`, `qrcode`) are declared in `pyproject.toml`. SILK voice notes need `pilk`
(the optional `silk` extra); without it a SILK note is transcribed only when QQ's own ASR has text for it.

## Setup

### 1. Create a QQ Bot application

Register at [q.qq.com](https://q.qq.com): create an application, note its **App ID** and **App Secret**, and
enable the intents you need (C2C messages, group @-messages, guild messages). A bot in sandbox mode only
receives messages from QQ's sandbox test channel; publish it for production.

### 2. Run the setup wizard

```bash
hermes gateway setup
```

Select **QQ Bot**. You can scan a QR code with QQ on your phone to create and bind a bot automatically
(recommended), or enter an existing App ID and App Secret. The wizard then asks how DMs are authorized (pairing
approval, open, or an allowlist), which channel messages to receive, and for a home channel.

### 3. Or configure by hand

In `~/.hermes/.env` (or your profile's `.env`):

```bash
QQ_APP_ID=your-app-id
QQ_CLIENT_SECRET=your-app-secret
```

| Variable | Description | Default |
|---|---|---|
| `QQ_APP_ID` | QQ Bot App ID (required) | — |
| `QQ_CLIENT_SECRET` | QQ Bot App Secret (required) | — |
| `QQBOT_HOME_CHANNEL` | OpenID for cron/notification delivery (legacy name `QQ_HOME_CHANNEL` still works) | — |
| `QQBOT_HOME_CHANNEL_NAME` | Display name for the home channel | `Home` |
| `QQBOT_HOME_CHANNEL_THREAD_ID` | Thread id when the home target is a thread | — |
| `QQ_ALLOWED_USERS` | Comma-separated user OpenIDs for DM access | — |
| `QQ_GROUP_ALLOWED_USERS` | Comma-separated group OpenIDs for group access | — |
| `QQ_ALLOW_ALL_USERS` | `true` to allow all users (required for an `open` policy) | `false` |
| `QQ_PORTAL_HOST` | QQ portal host used by scan-to-configure (`sandbox.q.qq.com` for sandbox) | `q.qq.com` |
| `QQ_STT_API_KEY` | API key for the fallback voice transcription provider | — |
| `QQ_STT_BASE_URL` | Base URL of that provider | Zhipu GLM-ASR |
| `QQ_STT_MODEL` | STT model name | `glm-asr` |

Fine-grained settings live in `config.yaml`:

```yaml
streaming:
  enabled: true                  # global Hermes switch for model deltas
  transport: auto
platforms:
  qqbot:
    enabled: true
    typing_indicator: true       # Hermes typing switch
    extra:
      app_id: "your-app-id"
      client_secret: "your-secret"
      markdown_support: true       # QQ markdown (msg_type 2); config only
      typing_enabled: true
      input_second: 60
      refresh_interval: 15
      native_streaming: true
      input_mode: append
      admin_groups: []             # group OpenIDs eligible for 50 replies
      dm_policy: "pairing"         # pairing | open | allowlist | disabled
      allow_from: ["user_openid_1"]
      group_policy: "allowlist"    # open | allowlist | disabled
      group_allow_from: ["group_openid_1"]
      stt:
        provider: "zai"            # zai / glm (GLM-ASR) or openai (Whisper)
        baseUrl: "https://open.bigmodel.cn/api/coding/paas/v4"
        apiKey: "your-stt-key"
        model: "glm-asr"
        timeout: 60                # seconds per transcription request
```

An `open` DM or group policy without `QQ_ALLOW_ALL_USERS=true` (or `GATEWAY_ALLOW_ALL_USERS=true`) makes the
gateway refuse to start. With an allowlist set, strangers get no pairing codes.

#### Production example for QQ channels

The following `config.yaml` settings receive public channel @-mentions from one allowed guild
while QQ group chats are disabled. Replace the quoted guild ID with the ID from the channel's
QQ event.

```yaml
platforms:
  qqbot:
    enabled: true
    extra:
      group_policy: disabled
      guild_message_mode: mentions
      guild_policy: allowlist
      guild_allow_from: ["123456789012345678"]
```

| Setting | Default | Behavior |
|---|---|---|
| `guild_message_mode` | `disabled` | `mentions` subscribes to public channel @-mentions with `PUBLIC_GUILD_MESSAGES` (`1 << 30`). `all` subscribes to private-domain channel messages with `GUILD_MESSAGES` (`1 << 9`). Use one mode per bot. |
| `guild_at_events` | `[AT_MESSAGE_CREATE, GUILD_AT_MESSAGE_CREATE]` | Event names accepted in `mentions` mode. |
| `guild_message_events` | `[MESSAGE_CREATE, GUILD_MESSAGE_CREATE]` | Event names accepted in `all` mode. |
| `guild_policy` | `disabled` | `allowlist` admits listed guild IDs. `open` requires `QQ_ALLOW_ALL_USERS=true` or `GATEWAY_ALLOW_ALL_USERS=true`. `inherit` uses the existing `group_policy` and `group_allow_from` (including `QQ_GROUP_ALLOWED_USERS`). |
| `guild_allow_from` | `[]` | List of quoted IDs for `allowlist`. When a payload includes `guild_id`, the allowlist applies to the entire guild. For payloads without it, the bot checks `channel_id`. |

These settings also work under `plugins.entries.qqbot.settings`. Explicit platform settings take
precedence. Both the subscription and access policy must allow channel messages. Bot-authored
messages are ignored. The two lists retain the legacy channel event aliases.
For an existing deployment that shares one allowlist between groups and channels, select the
appropriate channel subscription mode and set `guild_policy: inherit`.

Confirm the application type and enabled intents in the QQ Open Platform. Public bots receive
only messages that @-mention the bot. Select `all` only for a private-domain application with
permission to receive all channel messages. [QQ official SDK intent definitions](https://github.com/tencent-connect/botpy/blob/master/botpy/flags.py)

#### Group full intake, channel private messages, and forum notifications

The following example keeps group access disabled, enables private replies to one channel DM user,
and observes open forum notifications from one subchannel. Credential and C2C settings can stay in
the same configuration. Use the IDs from the respective QQ event payloads.

```yaml
platforms:
  qqbot:
    enabled: true
    extra:
      group_policy: disabled
      guild_dm_policy: allowlist
      guild_dm_allow_from:
        - user_id: "144115218182563108"
      open_forum_policy: allowlist
      open_forum_allow_from:
        - guild_id: "47129941624960822"
          channel_id: "1661124"
      private_forum_policy: disabled
```

| Setting | Default | Behavior |
|---|---|---|
| `c2c_events` | `[C2C_MESSAGE_CREATE]` | C2C creation events. An empty list disables C2C intake. |
| `group_message_mode` | `mentions` | `disabled`, `mentions`, or `all`. Enable **Receive all messages** in the QQ dashboard before using `all`. Group intake also requires the existing `group_policy` and `group_allow_from` configuration. |
| `group_at_events` | `[GROUP_AT_MESSAGE_CREATE]` | Group creation events in mentions mode. |
| `group_message_events` | `[GROUP_MESSAGE_CREATE]` | Group creation events in full mode. C2C and both group modes share `1 << 25`. |
| `guild_dm_policy` | `disabled` | `allowlist` or `open` enables the channel DM intent (`1 << 12`). |
| `guild_dm_events` | `[DIRECT_MESSAGE_CREATE]` | Channel DM creation events. |
| `guild_dm_allow_from` | `[]` | Channel DM access rules. The event's `guild_id` is the **private conversation ID**. |
| `open_forum_policy` | `disabled` | `allowlist` or `open` enables open forum notifications (`1 << 18`). |
| `open_forum_events` | `OPEN_FORUM_THREAD_CREATE: thread`, `OPEN_FORUM_POST_CREATE: post`, `OPEN_FORUM_REPLY_CREATE: reply` | Event names mapped to the payload type. |
| `open_forum_allow_from` | `[]` | Open forum access rules. |
| `private_forum_policy` | `disabled` | `allowlist` or `open` enables private-domain forum notifications (`1 << 28`). Requires a private-domain bot. |
| `private_forum_events` | `FORUM_THREAD_CREATE: thread`, `FORUM_POST_CREATE: post`, `FORUM_REPLY_CREATE: reply` | Event names mapped to the payload type. |
| `private_forum_allow_from` | `[]` | Private-domain forum access rules. |

Each new access rule is a mapping with one or more of `guild_id`, `channel_id`, and `user_id`.
All entries in a rule must match, and any one matching rule grants access. Quote IDs in YAML.
`open` requires `QQ_ALLOW_ALL_USERS=true` or `GATEWAY_ALLOW_ALL_USERS=true`.
These settings are also available in `plugins.entries.qqbot.settings`. Settings in
`platforms.qqbot.extra` take precedence. Disabled optional scenes do not subscribe to their intents.
If QQ returns WebSocket close code `4014`, the adapter logs the requested intents and which
optional subscriptions to review before restarting the gateway.

- **Channel private messages.** QQ documents the intent without a private-domain-only restriction.
  The application still needs channel DM capability, and QQ does not deliver these events in sandbox.
  Each reply requires the triggering message ID and uses the original private conversation ID.
  The durable queue rechecks the current channel DM allowlist for messages authorized through that
  list. A direct Hermes user or pairing grant is an independent authorization in the queue.
  [QQ channel DM event](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/message/dms/direct_message.md)
  [QQ channel DM send API](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/message/dms/post_dms_messages.md)
- **Forum and post plaza.** Tencent documents open forum notifications and does not mark that intent
  private-domain-only. Event availability still depends on the bot's account and platform grants.
  Open notifications can contain only the guild, channel and author IDs. The adapter parses content
  and attachment references when included. The public documentation exposes no Bot API for replying
  to an existing topic, comment, or reply. The documented private-domain write operation creates a
  new topic. Forum events are therefore logged after access checks without starting a model turn.
  Scheduled-event subchannels expose schedule operations, with no documented chat event and reply pair.
  [QQ open forum events](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/channel/content/forum/open_forum.md)
  [QQ forum topic creation](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/channel/content/forum/put_thread.md)
  [QQ schedule API](https://github.com/tencent-connect/bot-docs/blob/main/docs/develop/api-v2/server-inter/channel/content/schedule/post_schedule.md)

### 4. Start the gateway

```bash
hermes gateway
```

## Typing, long tasks and streaming

In a private chat, send a question that requires a tool. Hermes starts the QQ typing indicator when it
accepts the turn, renews it while the model or tool is working and pauses it during approval waits.
The first streamed text takes over the indicator. Completion, interruption, cancellation and errors stop
renewals. [QQ's input notification](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_messages.post.html)
defines only a start duration. The client can keep showing the last notice until that duration expires.
Each new question gets its own immediate notification, subject to QQ rate limits.

The six plugin settings below work in `platforms.qqbot.extra` or `plugins.entries.qqbot.settings`.
Explicit platform settings take precedence. Restart the gateway after changing them.

| Setting | Default | Behavior |
|---|---|---|
| `typing_enabled` | `true` | Enable private typing notices. Hermes also requires `platforms.qqbot.typing_indicator` to be enabled. |
| `input_second` | `60` | Integer notice duration in seconds, from 2 to 60 and greater than `refresh_interval`. |
| `refresh_interval` | `15` | Positive integer seconds below `input_second`. Renewal runs on the next Hermes typing tick. |
| `native_streaming` | `true` | Allow native private replies. Set to `false` for clients unable to display streams. |
| `input_mode` | `append` | Send the new suffix with `append` or the cumulative text with `replace`. Both preserve the accepted prefix. |
| `admin_groups` | `[]` | List only group OpenIDs where the bot developer is an owner or administrator. This setting grants no permissions. |

Model streaming needs a Hermes version with the native stream consumer, global `streaming.enabled: true`
and a transport other than `off`. The global switch also affects other platforms.
With Hermes support for per-message native streams, each assistant message in a private chat gets its
own QQ stream. A tool boundary finishes the preceding message, and the next assistant message gets a
new stream and reply sequence. For Hermes checkouts without this support, apply
[`patches/hermes-native-stream-per-segment.patch`](patches/hermes-native-stream-per-segment.patch)
from the Hermes source directory. The patch enables this behavior for adapters that request it.

`display.platforms.qqbot.streaming: false` disables model deltas on QQ. Hermes controls tool progress
and interim commentary separately. For typing and answer text alone, set `tool_progress: "off"` and
`interim_assistant_messages: false` under `display.platforms.qqbot`. The plugin posts no periodic text.
[Group messages](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_groups_group_openid_messages.post.html)
and guild channels use ordinary delivery. Their APIs do not offer these C2C indicators.

### Delivery and limits

- The [C2C stream API](https://bot.q.qq.com/wiki/develop/api-v2/autogen/api/v2_users_user_openid_stream_messages.post.html)
  uses one reply sequence and a zero-based fragment index. Each continuation uses the previous response's
  `id`. The plugin sends Markdown by default, or plain text with `markdown_support: false`.
  It holds temporary code-fence endings and tool overlays. Symbol-led answers and text after a Markdown
  rule can appear at completion because Hermes delivers progress and answer text through the same callback.
- If QQ rejects streaming, the final answer goes through ordinary messages. After partial acceptance the
  plugin closes the stream and sends only the unconfirmed suffix. The same rule applies at QQ's
  `remain_msg_len` limit or 4,000 characters. Longer tails use Hermes Markdown chunking.
  If the final version of a message changes an accepted prefix, the plugin closes the stream and hands
  that message's complete corrected text to Hermes for ordinary delivery. Earlier assistant messages
  stay in the chat, and Hermes confirms the final reply using its own delivery result.
- [QQ reply limits](https://bot.q.qq.com/wiki/develop/api-v2/server-inter/message/overview.html)
  allow 4 private replies or 5 group replies per incoming message within 60 minutes, increased to 50
  for eligible groups. Input notices conservatively count toward the budget and leave one passive reply
  for content. Further renewals and replies use proactive delivery, which users can disable in QQ.
- The gateway budgets 50 stream requests and 100 ordinary requests per second. Proactive messages
  are limited to 20 per minute and 1,000 per rolling 24 hours per recipient. The adapter uses the
  unverified bot limits of 30 proactive messages per minute per chat type and 5 per second for private
  chats. Counters are local to the running adapter. Other processes, including standalone cron sends,
  share QQ's server quotas. Short transient failures retry with backoff and the same sequence.
  Longer rate limits are reported to Hermes. A denied proactive send or exhausted quota can prevent delivery.
- QQ acknowledges server acceptance. It supplies no client rendering receipt. A lost HTTP response
  leaves delivery uncertain, and a client that silently ignores a successful stream cannot be detected.
- Hermes uses `✅` to close a stream with no answer text. If the entire answer is exactly `✅` and
  no text has been streamed, QQ Bot treats it as that placeholder and sends no message.

## Inline approvals and update prompts

QQ Bot supports inline keyboards in private (C2C) chats and group chats. Command approval prompts show only the
choices that prompt allows:

- **允许一次**: approve this operation once. Omitted when the prompt only allows a denial.
- **始终允许**: always approve this command pattern when persistent approval is available. Omitted when the
  prompt only permits a one-time decision.
- **拒绝**: deny the operation. Always shown.

The buttons are mutually exclusive. Clicking a button sends an `INTERACTION_CREATE` event; Hermes acknowledges
the interaction via `PUT /interactions/{id}` and verifies that the clicking user matches the approval's session
before applying the decision, resolving the pending request without requiring `/approve` or `/deny`.

Gateway update prompts also use inline buttons:

- **确认**: yes.
- **取消**: no.

QQ guild/channel chats do not support inline keyboards through this adapter. For command approvals there, use
the text choices shown in the prompt, such as `/approve` or `/deny` (and `/approve always` only when the prompt
offers persistent approval).

## Voice messages

1. **QQ's built-in ASR** is tried first (`asr_refer_text` on the voice attachment, free).
2. If that has no text, the adapter converts the audio to WAV (`pilk` for SILK, else ffmpeg) and calls the
   configured OpenAI-compatible STT endpoint (`/audio/transcriptions`).

## Outbound media and files

QQ Bot supports native image, voice, video, and file sends for C2C and group chats. Guild channels do not use
this native upload path.

Hermes chooses the upload strategy from the media source, not the file size:

| Source | Upload path | Notes |
|---|---|---|
| HTTP(S) URL | `POST /v2/users/{id}/files` (C2C) or `POST /v2/groups/{id}/files` (group), with `url` | QQ fetches the hosted media directly. |
| Local file path | Chunked upload: `upload_prepare`, COS part `PUT`s, `upload_part_finish`, then `/files` with `upload_id` | Used for every local file, including small files. There is no size threshold for choosing this path. |

After either upload returns `file_info`, Hermes sends it in a native media message.

If QQ returns the daily cumulative upload quota error (`biz_code=40093002`) during local-file upload
preparation, Hermes returns a non-retryable send error (`QQ daily upload limit exceeded for <file> (<size>). Retry tomorrow.`).
Retry the next day rather than repeatedly resending the file.

Uploads remain subject to QQ's media restrictions. If QQ rejects a file because of its size, send a smaller file
or share a hosted link instead.

## Troubleshooting

- **Bot disconnects immediately:** wrong App ID / Secret, missing intents, or a sandbox-only bot.
- **Voice not transcribed:** check for `asr_refer_text`, then `QQ_STT_API_KEY` / `extra.stt`, then the gateway log.
- **Messages not delivered:** intents enabled at q.qq.com, `QQ_ALLOWED_USERS` / group policy, the bot
  @-mentioned in groups, `QQBOT_HOME_CHANNEL` for cron.
- **Connection errors:** reachability of `api.sgroup.qq.com` and the WebSocket gateway; proxy env vars
  (`WSS_PROXY` / `HTTPS_PROXY` / `ALL_PROXY`) are honoured.

## Disclosure

- The adapter talks to Tencent's QQ Bot endpoints: the access-token API (`https://bots.qq.com/app/getAppAccessToken`,
  App ID + App Secret), the REST API (`https://api.sgroup.qq.com`: messages, media uploads, `/gateway`), and the
  bot WebSocket URL that `/gateway` returns. Local files upload in parts to the pre-signed Tencent COS URLs
  the upload-prepare call hands back.
- Scan-to-configure setup (only when you choose it) posts to the QQ portal (`https://q.qq.com`, or
  `QQ_PORTAL_HOST`) to create and poll a bind task; the bot's secret comes back encrypted with a key generated
  on your machine. The QR code points to `https://q.qq.com/qqbot/openclaw/connect.html`.
- Voice transcription, when QQ's own ASR has no text and an STT key is configured, uploads the voice audio to
  the STT provider: `https://open.bigmodel.cn/api/coding/paas/v4` (Zhipu GLM-ASR, default) or
  `https://api.openai.com/v1` for provider `openai`, or the `baseUrl` / `QQ_STT_BASE_URL` you set.
- It downloads attachment URLs from received messages (images, voice, files) so the agent can see them. Those
  requests go to whatever host the URL names; private, loopback and link-local targets are refused. Media the
  agent sends by URL is fetched by QQ's servers, not by Hermes.
- Requests carry a `User-Agent` of `QQBotAdapter/<adapter version> (Python/<version>; <os name>;
  Hermes/<hermes-agent version>)`; no per-install identifier.
- Received media is cached in the profile's Hermes media cache; setup writes credentials, the access policy and
  the home channel to the profile's `.env`.
- No telemetry of its own.

## Tests

```bash
cd qqbot
HERMES_AGENT_REPO=../../hermes-agent PYTHONPATH=../../hermes-agent python -m pytest -q
```

On a core that still bundles QQ Bot the plugin is inert, and the tests that need the plugin's own registry
entry are skipped.

## License

MIT
