//! user-management — pre-process chat command for inspecting users and
//! changing name colors.
//!
//!   !user info [@user]
//!   !user set color [@user] <#rgb|#rrggbb|rgb(...)|rgba(...)|reset>
//!   !user set accent [@user] <#rgb|#rrggbb|rgb(...)|rgba(...)|reset>
//!
//! The engine's `userdb_get_profile` / `userdb_set_color` queries enforce the
//! module permissions and the mod/admin/owner gate for changing another user.

use futures_util::{SinkExt, StreamExt};
use prost::Message;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use tokio::sync::Mutex as AsyncMutex;
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};
use tokio_tungstenite::tungstenite::protocol::Message as WsMessage;
use tracing::{info, warn};
use tracing_subscriber::FmtSubscriber;

use cockatiel_client::proto::container_for_engine::Payload as EnginePayload;
use cockatiel_client::proto::container_for_module::Payload as ModulePayload;
use cockatiel_client::proto::*;
use cockatiel_client::CockatielClient;

type WsWriteHalf = futures_util::stream::SplitSink<
    tokio_tungstenite::WebSocketStream<
        tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>,
    >,
    WsMessage,
>;

const COMMAND_NAME: &str = "user";
const DEFAULT_FLAG: &str = "!";
const DEFAULT_RECONNECT_BASE_SECS: u32 = 1;
const DEFAULT_RECONNECT_MAX_SECS: u32 = 30;

#[derive(Debug, Clone)]
struct ModuleSettings {
    reconnect_base_secs: u32,
    reconnect_max_secs: u32,
}

fn ensure_defaults() -> ModuleSettings {
    let root: Option<serde_json::Value> = std::fs::read_to_string("config.json")
        .ok()
        .and_then(|data| serde_json::from_str(&data).ok());
    let ms = root
        .as_ref()
        .and_then(|r| r.get("module_specific"))
        .and_then(|ms| ms.as_object())
        .cloned()
        .unwrap_or_default();
    let reconnect_base_secs = ms
        .get("reconnect_base_secs")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
        .unwrap_or(DEFAULT_RECONNECT_BASE_SECS);
    let reconnect_max_secs = ms
        .get("reconnect_max_secs")
        .and_then(|v| v.as_u64())
        .map(|v| v as u32)
        .unwrap_or(DEFAULT_RECONNECT_MAX_SECS);
    if let Some(mut root) = root {
        if let Some(obj) = root.as_object_mut() {
            if let Some(ms) = obj
                .entry("module_specific".to_string())
                .or_insert_with(|| serde_json::json!({}))
                .as_object_mut()
            {
                ms.entry("reconnect_base_secs".to_string())
                    .or_insert_with(|| serde_json::json!(reconnect_base_secs));
                ms.entry("reconnect_max_secs".to_string())
                    .or_insert_with(|| serde_json::json!(reconnect_max_secs));
            }
            let _ = std::fs::write("config.json", serde_json::to_string_pretty(&root).unwrap());
        }
    }
    ModuleSettings {
        reconnect_base_secs,
        reconnect_max_secs,
    }
}

// ── Pure command parsing ───────────────────────────────────────────────────

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ColorField {
    Primary,
    Accent,
}

impl ColorField {
    fn query_name(self) -> &'static str {
        match self {
            ColorField::Primary => "head_background_color",
            ColorField::Accent => "accent_color",
        }
    }

    fn label(self) -> &'static str {
        match self {
            ColorField::Primary => "primary color",
            ColorField::Accent => "accent color",
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum UserAction {
    Info { target: Option<String> },
    SetColor { target: Option<String>, color: String, field: ColorField },
    Help,
}

fn usage(flag: &str) -> String {
    format!("Usage: {flag}{COMMAND_NAME} info [@user] · {flag}{COMMAND_NAME} set color [@user] <color> (user-info/primary) · {flag}{COMMAND_NAME} set accent [@user] <color> (name/accent) (colors: #rrggbb, #rgb, rgb(...), rgba(...), or reset)")
}

fn command_flag(cmd: &Command) -> &str {
    if cmd.command_flag.is_empty() {
        DEFAULT_FLAG
    } else {
        cmd.command_flag.as_str()
    }
}

fn chat_flag(chat: &ChatMessage) -> &str {
    chat.command.as_ref().map(command_flag).unwrap_or(DEFAULT_FLAG)
}

fn split_first_word(s: &str) -> (&str, &str) {
    let s = s.trim_start();
    match s.find(char::is_whitespace) {
        Some(idx) => (&s[..idx], s[idx..].trim_start()),
        None => (s, ""),
    }
}

fn parse_user_args(args: &str, flag: &str) -> Result<UserAction, String> {
    let (head, tail) = split_first_word(args);
    match head.to_ascii_lowercase().as_str() {
        "" | "help" => Ok(UserAction::Help),
        "info" => {
            let target = tail.trim();
            Ok(UserAction::Info {
                target: (!target.is_empty()).then(|| target.to_string()),
            })
        }
        "set" => {
            let (sub, rest) = split_first_word(tail);
            let (field, rest) = if sub.eq_ignore_ascii_case("color") {
                (ColorField::Primary, rest)
            } else if sub.eq_ignore_ascii_case("accent") {
                let (maybe, after) = split_first_word(rest);
                if maybe.eq_ignore_ascii_case("color") {
                    (ColorField::Accent, after)
                } else {
                    (ColorField::Accent, rest)
                }
            } else {
                return Err(usage(flag));
            };
            let rest = rest.trim();
            if rest.is_empty() {
                return Err(usage(flag));
            }
            let (target, color) = split_target_and_color(rest);
            if color.is_empty() {
                return Err(usage(flag));
            }
            Ok(UserAction::SetColor {
                target,
                color: color.to_string(),
                field,
            })
        }
        _ => Err(usage(flag)),
    }
}

/// Split an optional `@target` / `<@mention>` from a trailing color value.
/// Allows display names containing spaces (Discord global names/nicknames).
fn split_target_and_color(rest: &str) -> (Option<String>, &str) {
    let rest = rest.trim();
    if let Some(after) = rest.strip_prefix('<') {
        if let Some(close) = after.find('>') {
            let target = &rest[..close + 2];
            let color = rest[close + 2..].trim();
            return (Some(target.to_string()), color);
        }
    }
    if rest.starts_with('@') {
        // Find the last standalone color-looking suffix; color always comes last.
        let lower = rest.to_ascii_lowercase();
        let mut candidate: Option<usize> = None;
        for marker in [" #", " rgb(", " rgba(", " reset", " default", " none"] {
            if let Some(pos) = lower.rfind(marker) {
                let is_end = pos + marker.len() == rest.len()
                    || marker.ends_with('(')
                    || pos + marker.len() <= rest.len();
                if is_end {
                    candidate = Some(candidate.map_or(pos, |c| c.max(pos)));
                }
            }
        }
        if let Some(pos) = candidate {
            let target = rest[..pos].trim();
            let color = rest[pos..].trim();
            if !target.is_empty() && !color.is_empty() {
                return (Some(target.to_string()), color);
            }
        }
        let (t, c) = split_first_word(rest);
        return (Some(t.to_string()), c.trim());
    }
    (None, rest)
}

/// Convert a hex/rgb/rgba/reset color into `#rrggbb` (or empty to reset).
/// Alpha is validated but dropped, since the renderers store/parse `#rrggbb`.
fn normalize_color(value: &str) -> Result<String, String> {
    let raw = value.trim().to_ascii_lowercase();
    if raw.is_empty() || matches!(raw.as_str(), "reset" | "default" | "none") {
        return Ok(String::new());
    }
    fn expand_hex(hex: &str) -> Option<String> {
        if !hex.bytes().all(|b| b.is_ascii_hexdigit()) {
            return None;
        }
        let chars: Vec<char> = hex.chars().collect();
        let rgb = match chars.len() {
            3 | 4 => vec![chars[0], chars[0], chars[1], chars[1], chars[2], chars[2]],
            6 | 8 => chars[..6].to_vec(),
            _ => return None,
        };
        Some(format!("#{}", rgb.into_iter().collect::<String>()))
    }
    if let Some(hex) = raw.strip_prefix('#') {
        return expand_hex(hex).ok_or_else(|| "invalid hex color".to_string());
    }
    let (inner, is_rgba) = if let Some(v) = raw.strip_prefix("rgb(").and_then(|v| v.strip_suffix(')')) {
        (v, false)
    } else if let Some(v) = raw.strip_prefix("rgba(").and_then(|v| v.strip_suffix(')')) {
        (v, true)
    } else {
        return Err("invalid color: use #rrggbb, #rgb, rgb(r,g,b), rgba(r,g,b,a), or reset".to_string());
    };
    let parts: Vec<&str> = inner
        .split(|c: char| c == ',' || c == '/' || c.is_whitespace())
        .filter(|s| !s.is_empty())
        .collect();
    let expected = if is_rgba { 4 } else { 3 };
    if parts.len() != expected {
        return Err("invalid rgb/rgba color".to_string());
    }
    let mut channels = Vec::with_capacity(3);
    for part in parts.iter().take(3) {
        let n: u32 = part.parse().map_err(|_| "invalid rgb channel".to_string())?;
        if n > 255 {
            return Err("rgb channels must be 0-255".to_string());
        }
        channels.push(n as u8);
    }
    if is_rgba {
        let alpha: f32 = parts[3].parse().map_err(|_| "invalid alpha".to_string())?;
        if !(0.0..=1.0).contains(&alpha) {
            return Err("alpha must be between 0 and 1".to_string());
        }
    }
    Ok(format!("#{:02x}{:02x}{:02x}", channels[0], channels[1], channels[2]))
}

fn clean_target(raw: &str) -> String {
    let t = raw.trim();
    if let Some(inner) = t.strip_prefix("<@") {
        let inner = inner.trim_end_matches('>');
        let inner = inner.trim_start_matches(['!', '&']);
        return inner.trim().to_string();
    }
    t.trim_start_matches('@').trim().to_string()
}

/// Resolve a Discord mention id to the linked username when possible; other
/// platforms / plain @handles pass through.
fn resolve_target_ref(chat: &ChatMessage, raw: &str) -> serde_json::Value {
    let raw = raw.trim();
    let cleaned = clean_target(raw);
    let mut handle = cleaned.clone();
    let mut platform_id = String::new();
    // Explicit mention syntax (`<@id>`, `<@!id>`) or a bare platform id.
    if raw.starts_with("<@") || (!cleaned.is_empty() && cleaned.bytes().all(|b| b.is_ascii_digit()))
    {
        platform_id = cleaned.clone();
    }
    if let Ok(v) = serde_json::from_slice::<serde_json::Value>(&chat.raw_data) {
        if let Some(mentions) = v.get("mentions").and_then(|m| m.as_array()) {
            for user in mentions {
                let id = user.get("id").and_then(|i| i.as_str()).unwrap_or("");
                let username = user.get("username").and_then(|u| u.as_str()).unwrap_or("");
                let matches_id = !cleaned.is_empty()
                    && !id.is_empty()
                    && (id.eq_ignore_ascii_case(&cleaned) || platform_id == id);
                let matches_name = [Some(username),
                    user.get("global_name").and_then(|u| u.as_str()),
                    user.get("member").and_then(|m| m.get("nick")).and_then(|n| n.as_str())]
                    .into_iter()
                    .flatten()
                    .filter(|n| !n.is_empty())
                    .any(|n| n.eq_ignore_ascii_case(&cleaned));
                if matches_id || matches_name {
                    if !username.is_empty() {
                        handle = username.to_string();
                    }
                    if !id.is_empty() {
                        platform_id = id.to_string();
                    }
                    break;
                }
            }
        }
    }
    let mut out = serde_json::json!({
        "platform": chat.platform,
        "handle": handle,
    });
    if !platform_id.is_empty() {
        out["platform_id"] = serde_json::json!(platform_id);
    }
    out
}
fn actor_identity(chat: &ChatMessage) -> serde_json::Value {
    let ud = chat.user_data.as_ref();
    let handle = ud
        .and_then(|u| (!u.username.trim().is_empty()).then(|| u.username.clone()))
        .or_else(|| (!chat.user_uuid7.trim().is_empty()).then(|| chat.user_uuid7.clone()))
        .unwrap_or_default();
    let uuid7 = ud
        .map(|u| u.uuid.clone())
        .unwrap_or_default();
    serde_json::json!({
        "uuid7": uuid7,
        "platform": chat.platform,
        "handle": handle,
    })
}

fn format_profile(user: &serde_json::Value) -> String {
    let s = |key: &str| user.get(key).and_then(|v| v.as_str()).unwrap_or("");
    let n = |key: &str| user.get(key).and_then(|v| v.as_i64()).unwrap_or(0);
    let username = {
        let name = s("username");
        if name.is_empty() { "Unknown" } else { name }
    };
    let rank = user.get("rank").and_then(|v| v.as_f64()).unwrap_or(0.0);
    let rank_name = s("rank_name");
    let rank_label = if rank_name.is_empty() {
        format!("{rank:.2}")
    } else {
        format!("{rank_name} ({rank:.2})")
    };
    let mut roles = Vec::new();
    if user.get("is_owner").and_then(|v| v.as_bool()).unwrap_or(false) {
        roles.push("Owner");
    }
    if user.get("is_admin").and_then(|v| v.as_bool()).unwrap_or(false) {
        roles.push("Admin");
    }
    if user.get("is_moderator").and_then(|v| v.as_bool()).unwrap_or(false) {
        roles.push("Mod");
    }
    if user.get("is_sponsor").and_then(|v| v.as_bool()).unwrap_or(false) {
        roles.push("Sponsor");
    }
    if roles.is_empty() {
        roles.push("User");
    }
    let color = {
        let c = s("head_background_color");
        if c.is_empty() { "default".to_string() } else { c.to_string() }
    };
    let accent = {
        let c = s("accent_color");
        if c.is_empty() { "default".to_string() } else { c.to_string() }
    };
    let channels: Vec<String> = user
        .get("channels")
        .and_then(|v| v.as_array())
        .map(|arr| {
            arr.iter()
                .filter_map(|c| {
                    let platform = c.get("platform").and_then(|v| v.as_str()).unwrap_or("");
                    let handle = c
                        .get("handle")
                        .and_then(|v| v.as_str())
                        .filter(|h| !h.is_empty())
                        .or_else(|| c.get("channel_id").and_then(|v| v.as_str()))
                        .unwrap_or("");
                    if platform.is_empty() || handle.is_empty() {
                        None
                    } else {
                        let label = format!("{platform}:{handle}");
                        Some(label)
                    }
                })
                .collect()
        })
        .unwrap_or_default();
    let mut unique_channels: Vec<String> = Vec::new();
    for channel in channels {
        if !unique_channels.contains(&channel) {
            unique_channels.push(channel);
        }
    }
    let platforms = if unique_channels.is_empty() {
        "—".to_string()
    } else {
        unique_channels.join(", ")
    };
    format!(
        "╭─ **{username}**\n│ Rank: {rank_label}\n│ Score: {score} (lifetime {total})\n│ Merits: {merits} · Demerits: {demerits}\n│ Roles: {roles}\n│ Primary: `{color}` · Accent: `{accent}`\n╰─ Platforms: {platforms}",
        score = n("score"),
        total = n("total_score"),
        merits = n("merits"),
        demerits = n("demerits"),
        roles = roles.join(", "),
    )
}

// ── Connection / message loop ──────────────────────────────────────────────

#[derive(Clone)]
struct EngineIdentity {
    auth: String,
    instance: String,
    module: String,
}

struct Work {
    chat: ChatMessage,
    action: UserAction,
}

async fn send_container(write_shared: &Arc<AsyncMutex<WsWriteHalf>>, container: ContainerForEngine) {
    let mut buf = Vec::new();
    if container.encode(&mut buf).is_ok() {
        let mut w = write_shared.lock().await;
        let _ = w.send(WsMessage::Binary(buf)).await;
    }
}

async fn register_commands(
    write_shared: &Arc<AsyncMutex<WsWriteHalf>>,
    identity: &Arc<AsyncMutex<EngineIdentity>>,
) {
    let id = identity.lock().await.clone();
    let commands = ContainerForEngine {
        version: 3,
        auth_token: id.auth,
        module_name: id.module,
        module_instance_uuid7: id.instance,
        payload: Some(EnginePayload::Commands(Commands {
            commands: vec![Command {
                command_name: COMMAND_NAME.to_string(),
                command_flag: String::new(),
                command_description: "inspect users and set user colors — !user info [@user] / !user set color [@user] <color> / !user set accent [@user] <color>".to_string(),
                command_flags: vec![],
                raw_args: String::new(),
            }],
            alert_on_unknown_command: false,
        })),
    };
    send_container(write_shared, commands).await;
    info!("registered !{} command", COMMAND_NAME);
}

fn base_send(id: &EngineIdentity, chat: &ChatMessage, msg: String) -> SendToPlatforms {
    let handle = chat
        .user_data
        .as_ref()
        .map(|u| u.username.clone())
        .unwrap_or_default();
    SendToPlatforms {
        msg,
        level: 0,
        module_uuid7: id.instance.clone(),
        pid: String::new(),
        platform: chat.platform.clone(),
        actor_platform: chat.platform.clone(),
        actor_handle: handle,
        actor_uuid7: chat.user_uuid7.clone(),
        channel_id: chat.channel_id.clone(),
        ..Default::default()
    }
}

fn reply_container(id: &EngineIdentity, chat: &ChatMessage, msg: String) -> ContainerForEngine {
    ContainerForEngine {
        version: 3,
        auth_token: id.auth.clone(),
        module_name: id.module.clone(),
        module_instance_uuid7: id.instance.clone(),
        payload: Some(EnginePayload::SendToPlatforms(base_send(id, chat, msg))),
    }
}

fn db_query_container(
    id: &EngineIdentity,
    query_id: String,
    payload: &serde_json::Value,
) -> ContainerForEngine {
    ContainerForEngine {
        version: 3,
        auth_token: id.auth.clone(),
        module_name: id.module.clone(),
        module_instance_uuid7: id.instance.clone(),
        payload: Some(EnginePayload::DatabaseQuery(DatabaseQuery {
            query_id,
            sql: payload.to_string(),
            params: vec![],
        })),
    }
}

async fn wait_for_result(
    result_rx: &mut UnboundedReceiver<DatabaseQueryResult>,
    query_id: &str,
) -> Option<DatabaseQueryResult> {
    let fut = async {
        while let Some(res) = result_rx.recv().await {
            if res.query_id == query_id {
                return Some(res);
            }
        }
        None
    };
    tokio::time::timeout(std::time::Duration::from_secs(10), fut)
        .await
        .ok()
        .flatten()
}

async fn run_worker(
    mut work_rx: UnboundedReceiver<Work>,
    mut result_rx: UnboundedReceiver<DatabaseQueryResult>,
    write_shared: Arc<AsyncMutex<WsWriteHalf>>,
    identity: Arc<AsyncMutex<EngineIdentity>>,
) {
    let counter = AtomicU64::new(1);
    while let Some(work) = work_rx.recv().await {
        let id = identity.lock().await.clone();
        let flag = chat_flag(&work.chat).to_string();
        match work.action {
            UserAction::Help => {
                send_container(&write_shared, reply_container(&id, &work.chat, usage(&flag)))
                    .await;
            }
            UserAction::Info { target } => {
                let target_ref = match target {
                    Some(raw) => resolve_target_ref(&work.chat, &raw),
                    None => actor_identity(&work.chat),
                };
                let query_id = format!(
                    "userdb_get_profile:{}:{}",
                    id.instance,
                    counter.fetch_add(1, Ordering::Relaxed)
                );
                let query = db_query_container(&id, query_id.clone(), &target_ref);
                send_container(&write_shared, query).await;
                let Some(res) = wait_for_result(&mut result_rx, &query_id).await else {
                    send_container(
                        &write_shared,
                        reply_container(&id, &work.chat, "User lookup timed out.".to_string()),
                    )
                    .await;
                    continue;
                };
                let msg = if res.success {
                    match serde_json::from_slice::<serde_json::Value>(&res.result_blob) {
                        Ok(v) => {
                            let user = v.get("user").cloned().unwrap_or_default();
                            format_profile(&user)
                        }
                        Err(_) => "Could not read user profile.".to_string(),
                    }
                } else if res.error.is_empty() {
                    "Could not find that user.".to_string()
                } else {
                    format!("Could not load user: {}", res.error)
                };
                send_container(&write_shared, reply_container(&id, &work.chat, msg)).await;
            }
            UserAction::SetColor { target, color, field } => {
                let normalized = match normalize_color(&color) {
                    Ok(c) => c,
                    Err(e) => {
                        send_container(
                            &write_shared,
                            reply_container(&id, &work.chat, format!("{e}\n{}", usage(&flag))),
                        )
                        .await;
                        continue;
                    }
                };
                let actor = actor_identity(&work.chat);
                let target_ref = match target {
                    Some(raw) => resolve_target_ref(&work.chat, &raw),
                    None => actor.clone(),
                };
                let payload = serde_json::json!({
                    "actor": actor,
                    "target": target_ref,
                    "field": field.query_name(),
                    "color": normalized,
                });
                let query_id = format!(
                    "userdb_set_color:{}:{}",
                    id.instance,
                    counter.fetch_add(1, Ordering::Relaxed)
                );
                let query = db_query_container(&id, query_id.clone(), &payload);
                send_container(&write_shared, query).await;
                let Some(res) = wait_for_result(&mut result_rx, &query_id).await else {
                    send_container(
                        &write_shared,
                        reply_container(&id, &work.chat, "Color update timed out.".to_string()),
                    )
                    .await;
                    continue;
                };
                let msg = if res.success {
                    let v: serde_json::Value =
                        serde_json::from_slice(&res.result_blob).unwrap_or_default();
                    let username = v
                        .get("username")
                        .and_then(|u| u.as_str())
                        .unwrap_or("user");
                    let stored = v.get("color").and_then(|c| c.as_str()).unwrap_or("");
                    if stored.is_empty() {
                        format!("Cleared the custom {} for **{username}**.", field.label())
                    } else {
                        format!("Set **{username}**'s {} to `{stored}`.", field.label())
                    }
                } else if res.error.is_empty() {
                    "Could not set that color.".to_string()
                } else {
                    format!("Could not set color: {}", res.error)
                };
                send_container(&write_shared, reply_container(&id, &work.chat, msg)).await;
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let subscriber = FmtSubscriber::builder()
        .with_max_level(tracing::Level::INFO)
        .with_ansi(false)
        .with_writer(std::io::stderr)
        .finish();
    tracing::subscriber::set_global_default(subscriber).unwrap();

    let client = CockatielClient::connect("config.json").await?;
    let (write, read) = client.stream.split();
    let write_shared: Arc<AsyncMutex<WsWriteHalf>> = Arc::new(AsyncMutex::new(write));
    let module_name = client.config.module_name.clone();
    info!("user-management module connected as '{}'", module_name);
    let identity: Arc<AsyncMutex<EngineIdentity>> = Arc::new(AsyncMutex::new(EngineIdentity {
        auth: client.auth_token.clone(),
        instance: client.instance_uuid7.clone(),
        module: module_name,
    }));

    let settings = ensure_defaults();
    let (work_tx, work_rx) = unbounded_channel::<Work>();
    let (result_tx, result_rx) = unbounded_channel::<DatabaseQueryResult>();

    tokio::spawn(run_worker(
        work_rx,
        result_rx,
        Arc::clone(&write_shared),
        Arc::clone(&identity),
    ));

    let write_for_task = Arc::clone(&write_shared);
    let identity_for_task = Arc::clone(&identity);
    let reconnect_base_secs = settings.reconnect_base_secs;
    let reconnect_max_secs = settings.reconnect_max_secs;
    tokio::spawn(async move {
        let mut read = read;
        loop {
            register_commands(&write_for_task, &identity_for_task).await;
            loop {
                let Some(msg) = read.next().await else { break };
                let data = match msg {
                    Ok(WsMessage::Binary(d)) => d,
                    Ok(WsMessage::Close(_)) => {
                        info!("Engine closed connection");
                        break;
                    }
                    Ok(_) => continue,
                    Err(e) => {
                        warn!("Engine WebSocket error: {}", e);
                        break;
                    }
                };
                let Ok(container) = ContainerForModule::decode(data.as_ref()) else { continue };
                let id = identity_for_task.lock().await.clone();
                match container.payload {
                    Some(ModulePayload::AuthVerify(_)) => {
                        let reply = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::AuthVerify(AuthVerify {
                                cur_auth: id.auth.clone(),
                            })),
                        };
                        send_container(&write_for_task, reply).await;
                    }
                    Some(ModulePayload::DatabaseQueryResult(res)) => {
                        let _ = result_tx.send(res);
                    }
                    Some(ModulePayload::MessagePreProcess(pre)) => {
                        let MessagePreProcess {
                            message_uuid7: uuid,
                            raw_message,
                            audio,
                            audio_type,
                        } = pre;
                        if !uuid.is_empty() {
                            let receipt = ContainerForEngine {
                                version: 3,
                                auth_token: id.auth.clone(),
                                module_name: id.module.clone(),
                                module_instance_uuid7: id.instance.clone(),
                                payload: Some(EnginePayload::MessageAck(MessageAck {
                                    message_uuid7: uuid.clone(),
                                })),
                            };
                            send_container(&write_for_task, receipt).await;
                        }
                        if let Some(chat) = &raw_message {
                            if let Some(cmd) = &chat.command {
                                if cmd.command_name == COMMAND_NAME {
                                    match parse_user_args(&cmd.raw_args, command_flag(cmd)) {
                                        Ok(action) => {
                                            let _ = work_tx.send(Work {
                                                chat: chat.clone(),
                                                action,
                                            });
                                        }
                                        Err(e) => {
                                            send_container(
                                                &write_for_task,
                                                reply_container(&id, chat, e),
                                            )
                                            .await;
                                        }
                                    }
                                }
                            }
                        }
                        let ack = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::MessagePreProcess(MessagePreProcess {
                                message_uuid7: uuid,
                                raw_message,
                                audio,
                                audio_type,
                            })),
                        };
                        send_container(&write_for_task, ack).await;
                    }
                    Some(ModulePayload::MessageInProcess(process)) => {
                        if !process.message_uuid7.is_empty() {
                            let receipt = ContainerForEngine {
                                version: 3,
                                auth_token: id.auth.clone(),
                                module_name: id.module.clone(),
                                module_instance_uuid7: id.instance.clone(),
                                payload: Some(EnginePayload::MessageAck(MessageAck {
                                    message_uuid7: process.message_uuid7.clone(),
                                })),
                            };
                            send_container(&write_for_task, receipt).await;
                        }
                        let ack = ContainerForEngine {
                            version: 3,
                            auth_token: id.auth.clone(),
                            module_name: id.module.clone(),
                            module_instance_uuid7: id.instance.clone(),
                            payload: Some(EnginePayload::MessageInProcess(MessageInProcess {
                                message_uuid7: process.message_uuid7,
                                raw_message: process.raw_message,
                                processed_message: process.processed_message,
                                abandon_message: process.abandon_message,
                                audio: process.audio,
                                audio_type: process.audio_type,
                            })),
                        };
                        send_container(&write_for_task, ack).await;
                    }
                    Some(ModulePayload::Shutdown(_)) => {
                        info!("Engine requested shutdown — exiting");
                        std::process::exit(0);
                    }
                    _ => {}
                }
            }

            info!("Engine disconnected — reconnecting...");
            let mut backoff = reconnect_base_secs;
            loop {
                tokio::time::sleep(std::time::Duration::from_secs(backoff as u64)).await;
                match CockatielClient::connect("config.json").await {
                    Ok(conn) => {
                        info!("Reconnected to engine");
                        let (w, r) = conn.stream.split();
                        *write_for_task.lock().await = w;
                        *identity_for_task.lock().await = EngineIdentity {
                            auth: conn.auth_token,
                            instance: conn.instance_uuid7,
                            module: conn.config.module_name,
                        };
                        read = r;
                        break;
                    }
                    Err(e) => {
                        warn!("Engine reconnect failed: {} — retrying in {}s", e, backoff);
                        backoff = (backoff * 2).min(reconnect_max_secs);
                    }
                }
            }
        }
    });

    // Keep main alive while the read task owns the connection.
    loop {
        tokio::time::sleep(std::time::Duration::from_secs(3600)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn parses_info_and_self_defaults() {
        assert_eq!(parse_user_args("info", DEFAULT_FLAG), Ok(UserAction::Info { target: None }));
        assert_eq!(
            parse_user_args("info @alice", DEFAULT_FLAG),
            Ok(UserAction::Info { target: Some("@alice".into()) })
        );
        assert_eq!(
            parse_user_args("info @Alice Smith", DEFAULT_FLAG),
            Ok(UserAction::Info { target: Some("@Alice Smith".into()) })
        );
        assert_eq!(parse_user_args("", DEFAULT_FLAG), Ok(UserAction::Help));
        assert!(parse_user_args("wat", DEFAULT_FLAG).is_err());
    }

    #[test]
    fn unknown_command_usage_uses_engine_flag() {
        assert_eq!(parse_user_args("wat", DEFAULT_FLAG), Err(usage(DEFAULT_FLAG)));
        assert_eq!(parse_user_args("wat", "/"), Err(usage("/")));
        assert!(usage("/").starts_with("Usage: /user"));
    }

    #[test]
    fn parses_set_color_self_and_other_with_spaces_in_rgb() {
        assert_eq!(
            parse_user_args("set color #ff00aa", DEFAULT_FLAG),
            Ok(UserAction::SetColor { target: None, color: "#ff00aa".into(), field: ColorField::Primary })
        );
        assert_eq!(
            parse_user_args("set color @alice rgb(255, 0, 128)", DEFAULT_FLAG),
            Ok(UserAction::SetColor {
                target: Some("@alice".into()),
                color: "rgb(255, 0, 128)".into(),
                field: ColorField::Primary
            })
        );
        assert_eq!(
            parse_user_args("set accent #00ffaa", DEFAULT_FLAG),
            Ok(UserAction::SetColor { target: None, color: "#00ffaa".into(), field: ColorField::Accent })
        );
        assert_eq!(
            parse_user_args("set accent color @bob rgba(0, 0, 255, 1)", DEFAULT_FLAG),
            Ok(UserAction::SetColor {
                target: Some("@bob".into()),
                color: "rgba(0, 0, 255, 1)".into(),
                field: ColorField::Accent
            })
        );
        assert!(parse_user_args("set color @alice", DEFAULT_FLAG).is_err());
    }

    #[test]
    fn normalizes_hex_rgb_rgba_and_reset() {
        assert_eq!(normalize_color("#f0a"), Ok("#ff00aa".into()));
        assert_eq!(normalize_color("#FF00AA"), Ok("#ff00aa".into()));
        assert_eq!(normalize_color("rgb(255, 0, 128)"), Ok("#ff0080".into()));
        assert_eq!(normalize_color("rgba(0, 255, 0, 0.5)"), Ok("#00ff00".into()));
        assert_eq!(normalize_color("reset"), Ok(String::new()));
        assert!(normalize_color("#gggggg").is_err());
        assert!(normalize_color("rgb(300,0,0)").is_err());
        assert!(normalize_color("rgba(0,0,0,2)").is_err());
    }

    #[test]
    fn formats_profile_card_with_roles_and_platforms() {
        let user = json!({
            "username": "tonywuff",
            "rank": 0.62,
            "rank_name": "Gold",
            "score": 1234,
            "total_score": 5678,
            "merits": 5,
            "demerits": 1,
            "is_sponsor": true,
            "is_moderator": false,
            "is_admin": false,
            "is_owner": false,
            "name_color": "#112233",
            "head_background_color": "#ff00aa",
            "accent_color": "#00ccff",
            "channels": [
                {"platform": "discord", "handle": "tonywuff"},
                {"platform": "youtube", "channel_id": "abc", "handle": "@tony"}
            ]
        });
        let card = format_profile(&user);
        assert!(card.contains("tonywuff"));
        assert!(card.contains("Gold (0.62)"));
        assert!(card.contains("Score: 1234 (lifetime 5678)"));
        assert!(card.contains("Merits: 5 · Demerits: 1"));
        assert!(card.contains("Sponsor"));
        assert!(card.contains("Primary: `#ff00aa`"));
        assert!(card.contains("Accent: `#00ccff`"));
        assert!(card.contains("discord:tonywuff"));
    }

    #[test]
    fn cleans_mentions_and_handles() {
        assert_eq!(clean_target("<@!123>"), "123");
        assert_eq!(clean_target("@alice"), "alice");
        assert_eq!(clean_target("bob"), "bob");
    }

    #[test]
    fn splits_target_with_spaces_from_color() {
        assert_eq!(
            split_target_and_color("@Alice Smith #ff00aa"),
            (Some("@Alice Smith".into()), "#ff00aa")
        );
        assert_eq!(
            split_target_and_color("<@!123> rgb(1, 2, 3)"),
            (Some("<@!123>".into()), "rgb(1, 2, 3)")
        );
        assert_eq!(
            split_target_and_color("#ff00aa"),
            (None, "#ff00aa")
        );
    }

    #[test]
    fn resolves_platform_mentions_and_ids() {
        let mut chat = ChatMessage {
            platform: "discord".into(),
            raw_data: br#"{"mentions":[{"id":"505946810175717385","username":"Vulbyte","global_name":"Vulby"}]}"#.to_vec(),
            ..Default::default()
        };
        let by_name = resolve_target_ref(&chat, "@Vulby");
        assert_eq!(by_name["platform"], "discord");
        assert_eq!(by_name["handle"], "Vulbyte");
        assert_eq!(by_name["platform_id"], "505946810175717385");
        let by_mention = resolve_target_ref(&chat, "<@505946810175717385>");
        assert_eq!(by_mention["handle"], "Vulbyte");
        assert_eq!(by_mention["platform_id"], "505946810175717385");
        let by_id = resolve_target_ref(&chat, "505946810175717385");
        assert_eq!(by_id["handle"], "Vulbyte");
        assert_eq!(by_id["platform_id"], "505946810175717385");
        let by_unknown_id = resolve_target_ref(&chat, "123456789012345678");
        assert_eq!(by_unknown_id["handle"], "123456789012345678");
        assert_eq!(by_unknown_id["platform_id"], "123456789012345678");
        chat.raw_data = b"{}".to_vec();
        let plain_at = resolve_target_ref(&chat, "@alice");
        assert_eq!(plain_at["handle"], "alice");
        assert!(plain_at.get("platform_id").is_none());
    }
}
