//! RESR-Script-rs: tokio SDK for the RESR (Redis Event Send & Receive) Paper bridge.
//!
//! Implements Wire Protocol v1 (see `PLAN.md`, section 3):
//!
//! * `resr:rules:<sid>`       Set of subscription rules (plain UTF-8 strings)
//! * `resr:rules:sync:<sid>`  Pub/Sub, `"RELOAD"` tells the plugin to re-read the Set
//! * `resr:events:<sid>`      Pub/Sub, plugin -> SDK, MessagePack
//! * `resr:actions:<sid>`     Pub/Sub, SDK -> plugin, MessagePack

use std::collections::{BTreeSet, HashMap};
use std::fmt;
use std::future::Future;
use std::pin::Pin;
use std::sync::Arc;
use std::time::{SystemTime, UNIX_EPOCH};

use futures_util::StreamExt;
use redis::aio::MultiplexedConnection;
use redis::AsyncCommands;
use serde::{Deserialize, Serialize};
use tokio::sync::Semaphore;

/// Error type used by the SDK and by handlers.
pub type Error = Box<dyn std::error::Error + Send + Sync>;
pub type Result<T = ()> = std::result::Result<T, Error>;

type BoxFuture = Pin<Box<dyn Future<Output = Result> + Send>>;
type Handler = Arc<dyn Fn(Event) -> BoxFuture + Send + Sync>;

/// A scalar from an event's `data` map.
#[derive(Debug, Clone, PartialEq, Deserialize)]
#[serde(untagged)]
pub enum Value {
    Nil,
    Bool(bool),
    Int(i64),
    Float(f64),
    Str(String),
}

impl Value {
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Value::Str(s) => Some(s),
            _ => None,
        }
    }

    pub fn as_i64(&self) -> Option<i64> {
        match self {
            Value::Int(i) => Some(*i),
            _ => None,
        }
    }
}

impl fmt::Display for Value {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Value::Nil => f.write_str("nil"),
            Value::Bool(b) => write!(f, "{b}"),
            Value::Int(i) => write!(f, "{i}"),
            Value::Float(x) => write!(f, "{x}"),
            Value::Str(s) => f.write_str(s),
        }
    }
}

/// Which `data` fields a rule's filter segments are compared against, per event type.
fn filter_fields(event: &str) -> &'static [&'static str] {
    match event {
        "interact" => &["block", "action"],
        "block_break" => &["block"],
        _ => &[],
    }
}

#[derive(Serialize)]
struct Action<'a, P: Serialize> {
    action: &'a str,
    #[serde(skip_serializing_if = "Option::is_none")]
    uuid: Option<&'a str>,
    payload: P,
}

#[derive(Serialize)]
struct MessagePayload<'a> {
    message: &'a str,
}

#[derive(Serialize)]
struct TitlePayload<'a> {
    title: &'a str,
    subtitle: &'a str,
    fade_in: u32,
    stay: u32,
    fade_out: u32,
}

#[derive(Serialize)]
struct ItemPayload<'a> {
    material: &'a str,
    amount: u32,
}

#[derive(Serialize)]
struct CommandPayload<'a> {
    command: &'a str,
    executor: &'a str,
}

/// Cheap, cloneable handle for publishing actions (Wire Protocol v1, section 3.3).
#[derive(Clone)]
pub struct ActionSender {
    conn: MultiplexedConnection,
    channel: Arc<str>,
}

impl ActionSender {
    /// Publishes a raw action; `uuid = None` omits the field (console commands).
    pub async fn send<P: Serialize>(&self, action: &str, uuid: Option<&str>, payload: P) -> Result {
        // `to_vec_named` keeps struct field names, i.e. encodes maps rather than arrays.
        let body = rmp_serde::to_vec_named(&Action { action, uuid, payload })?;
        let mut conn = self.conn.clone();
        let _: i64 = conn.publish(&*self.channel, body).await?;
        Ok(())
    }

    /// Sends a chat message (MiniMessage format) to everyone on the server.
    pub async fn broadcast(&self, message: &str) -> Result {
        self.send("BROADCAST_MESSAGE", Some("*"), MessagePayload { message }).await
    }

    /// Runs a command as the server console.
    pub async fn run_console_command(&self, command: &str) -> Result {
        self.send("RUN_COMMAND", None, CommandPayload { command, executor: "CONSOLE" }).await
    }
}

/// The player an event is about; its methods publish actions back to the server.
#[derive(Clone)]
pub struct Player {
    pub uuid: String,
    pub name: String,
    actions: ActionSender,
}

impl Player {
    /// Sends a chat message (MiniMessage format).
    pub async fn send_message(&self, message: &str) -> Result {
        self.actions.send("SEND_MESSAGE", Some(&self.uuid), MessagePayload { message }).await
    }

    /// Shows an action bar message (MiniMessage format).
    pub async fn send_actionbar(&self, message: &str) -> Result {
        self.actions.send("SEND_ACTIONBAR", Some(&self.uuid), MessagePayload { message }).await
    }

    /// Shows a title; timings are in ticks.
    pub async fn send_title(&self, title: &str, subtitle: &str, fade_in: u32, stay: u32, fade_out: u32) -> Result {
        let payload = TitlePayload { title, subtitle, fade_in, stay, fade_out };
        self.actions.send("SEND_TITLE", Some(&self.uuid), payload).await
    }

    /// Gives `amount` of a Bukkit `Material` (e.g. `"EMERALD"`).
    pub async fn give_item(&self, material: &str, amount: u32) -> Result {
        self.actions.send("GIVE_ITEM", Some(&self.uuid), ItemPayload { material, amount }).await
    }

    /// Runs a command as this player (`"PLAYER"`) or as the console (`"CONSOLE"`).
    pub async fn run_command(&self, command: &str, executor: &str) -> Result {
        self.actions.send("RUN_COMMAND", Some(&self.uuid), CommandPayload { command, executor }).await
    }
}

/// A decoded event payload (Wire Protocol v1, section 3.2).
#[derive(Clone)]
pub struct Event {
    pub event: String,
    pub server: String,
    pub ts: i64,
    pub player: Player,
    pub data: HashMap<String, Value>,
}

impl Event {
    /// Milliseconds between the plugin stamping the event and now (clock-skew sensitive).
    pub fn latency_ms(&self) -> f64 {
        let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap_or_default();
        now.as_secs_f64() * 1000.0 - self.ts as f64
    }

    /// Access to the action channel beyond this event's player.
    pub fn actions(&self) -> &ActionSender {
        &self.player.actions
    }
}

#[derive(Deserialize)]
struct WirePlayer {
    uuid: String,
    name: String,
}

#[derive(Deserialize)]
struct WireEvent {
    event: String,
    #[serde(default)]
    server: String,
    ts: i64,
    player: WirePlayer,
    #[serde(default)]
    data: HashMap<String, Value>,
}

struct Registration {
    filters: Vec<String>,
    handler: Handler,
}

impl Registration {
    fn matches(&self, event: &Event) -> bool {
        let fields = filter_fields(&event.event);
        self.filters.iter().enumerate().all(|(i, expected)| {
            expected == "*"
                || fields
                    .get(i)
                    .and_then(|field| event.data.get(*field))
                    .is_some_and(|value| value.to_string() == *expected)
        })
    }
}

/// Registers handlers and runs the receive loop.
pub struct ResrApp {
    server_id: String,
    redis_uri: String,
    max_concurrency: usize,
    registrations: HashMap<String, Vec<Registration>>,
}

impl ResrApp {
    pub fn new(server_id: impl Into<String>, redis_uri: impl Into<String>) -> Self {
        Self {
            server_id: server_id.into(),
            redis_uri: redis_uri.into(),
            max_concurrency: 100,
            registrations: HashMap::new(),
        }
    }

    /// Maximum number of handlers running at once (default 100).
    pub fn max_concurrency(mut self, limit: usize) -> Self {
        self.max_concurrency = limit.max(1);
        self
    }

    fn key(&self, kind: &str) -> String {
        format!("resr:{kind}:{}", self.server_id)
    }

    /// Registers a handler for `<event>:<filter_1>:<filter_2>` (`*` is a wildcard).
    pub fn on<F, Fut>(&mut self, event: &str, filters: &[&str], handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.registrations.entry(event.to_owned()).or_default().push(Registration {
            filters: filters.iter().map(|f| (*f).to_owned()).collect(),
            handler: Arc::new(move |event| Box::pin(handler(event))),
        });
        self
    }

    pub fn on_interact<F, Fut>(&mut self, block: &str, action: &str, handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on("interact", &[block, action], handler)
    }

    pub fn on_block_break<F, Fut>(&mut self, block: &str, handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on("block_break", &[block], handler)
    }

    pub fn on_chat<F, Fut>(&mut self, handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on("chat", &["*"], handler)
    }

    pub fn on_join<F, Fut>(&mut self, handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on("join", &["*"], handler)
    }

    pub fn on_quit<F, Fut>(&mut self, handler: F) -> &mut Self
    where
        F: Fn(Event) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result> + Send + 'static,
    {
        self.on("quit", &["*"], handler)
    }

    /// Sorted, de-duplicated rule strings of all registered handlers.
    pub fn rules(&self) -> Vec<String> {
        let mut rules = BTreeSet::new();
        for (event, regs) in &self.registrations {
            for reg in regs {
                let mut rule = event.clone();
                for filter in &reg.filters {
                    rule.push(':');
                    rule.push_str(filter);
                }
                rules.insert(rule);
            }
        }
        rules.into_iter().collect()
    }

    /// Registers the rules, then receives and dispatches events until the future is
    /// dropped or the subscription ends.
    pub async fn run(&self) -> Result {
        let client = redis::Client::open(self.redis_uri.as_str())?;
        // A connection in subscriber mode cannot issue commands, hence two connections.
        let mut conn = client.get_multiplexed_async_connection().await?;
        let mut pubsub = client.get_async_pubsub().await?;

        // Subscribe first so no event published right after the RELOAD is missed.
        pubsub.subscribe(self.key("events")).await?;

        let rules = self.rules();
        if !rules.is_empty() {
            let _: i64 = conn.sadd(self.key("rules"), &rules).await?;
        }
        let _: i64 = conn.publish(self.key("rules:sync"), "RELOAD").await?;
        eprintln!("[resr] registered {} rule(s) on {}: {:?}", rules.len(), self.key("rules"), rules);

        let actions = ActionSender { conn, channel: self.key("actions").into() };
        let semaphore = Arc::new(Semaphore::new(self.max_concurrency));

        let mut messages = pubsub.on_message();
        while let Some(message) = messages.next().await {
            let raw = message.get_payload_bytes();
            let wire: WireEvent = match rmp_serde::from_slice(raw) {
                Ok(wire) => wire,
                Err(err) => {
                    eprintln!("[resr] dropped malformed event payload ({} bytes): {err}", raw.len());
                    continue;
                }
            };
            let event = Event {
                event: wire.event,
                server: wire.server,
                ts: wire.ts,
                player: Player { uuid: wire.player.uuid, name: wire.player.name, actions: actions.clone() },
                data: wire.data,
            };
            let Some(regs) = self.registrations.get(&event.event) else { continue };
            for reg in regs.iter().filter(|reg| reg.matches(&event)) {
                let handler = Arc::clone(&reg.handler);
                let semaphore = Arc::clone(&semaphore);
                let event = event.clone();
                // One task per event: a slow handler must not stall the receive loop.
                tokio::spawn(async move {
                    let Ok(_permit) = semaphore.acquire().await else { return };
                    let name = event.event.clone();
                    if let Err(err) = handler(event).await {
                        eprintln!("[resr] handler failed for '{name}' event: {err}");
                    }
                });
            }
        }
        Err("resr: subscription closed".into())
    }
}
