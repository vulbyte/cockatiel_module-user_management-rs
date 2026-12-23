# user-management

Pre-process chat-command module for inspecting users and changing a user's main
name color.

## Commands

- `!user info` — show your own public profile card.
- `!user info @user` / `!user info <platform-user-id>` — show another user's public profile card; accepts platform mentions (including display names with spaces) and platform-native user IDs.
- `!user set color <color>` — change your own primary user-info color (`head_background_color`).
- `!user set color @user <color>` — change another user's primary user-info color
  (moderator/admin/owner only; verified by the engine against the user DB).
- `!user set accent <color>` — change your own accent color (used for the username text and accent details).
- `!user set accent @user <color>` — change another user's accent color
  (moderator/admin/owner only).

Colors accept hex (`#rgb`, `#rrggbb`, `#rgba`, `#rrggbbaa`), `rgb(r,g,b)`, or
`rgba(r,g,b,a)`; alpha is ignored when stored as the hex `name_color` value.
`reset` / `default` / `none` clears the custom color.

The profile card is a formatted chat reply (not a native embed yet). Accent is
stored on the user profile as `Users.accent_color`; the engine includes it in
user CSS properties as `accent_color` for display clients that support it
(web-chat accent rendering is a follow-up).

## Permissions

- `userdb:read-profile` — read public profile fields through `userdb_get_profile`.
- `userdb:write-color` — write `head_background_color` (primary), `accent_color`, or legacy `name_color`
  (user profile field) through `userdb_set_color`; the engine rejects changes
  to another user unless the actor is mod/admin/owner.

## Config (`config.json`)

The command prefix is owned by the engine's global `command_token` (examples
use `!`, the fallback when no command context is available); `command_flag` is
no longer read.

| Key | Default | Meaning |
|-----|---------|---------|
| `reconnect_base_secs` / `reconnect_max_secs` | `1` / `30` | engine reconnect backoff |
