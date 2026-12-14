//! The client driver on chanx-rs's client (the chanx-client crate): one connection,
//! driven by the JSON lines twin/client.py documents.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chanx_client::{Client, Error, Frame, Outgoing, Topic};
use serde_json::{Map, Value, json};
use tokio::io::{AsyncBufReadExt, BufReader};
use tokio::sync::Notify;

const TIMEOUT: Duration = Duration::from_secs(5);

/// What the application sees of a frame: action, payload, topic, seq.
fn event(frame: &Frame) -> Value {
    let mut out = Map::new();
    out.insert("action".into(), json!(frame.action()));
    out.insert("payload".into(), frame.payload().clone());
    if let Some(topic) = frame.topic() {
        out.insert("topic".into(), json!(topic));
    }
    if let Some(seq) = frame.seq() {
        out.insert("seq".into(), json!(seq));
    }
    Value::Object(out)
}

fn answer(reply: Result<Frame, Error>) -> Value {
    match reply {
        Ok(frame) => json!({"reply": {"action": frame.action(), "payload": frame.payload()}}),
        Err(Error::Request(e)) => json!({"error": e.payload}),
        Err(e) => json!({"failed": e.to_string()}),
    }
}

fn done(result: Result<(), Error>) -> Value {
    match result {
        Ok(()) => json!({"ok": true}),
        Err(Error::Request(e)) => json!({"error": e.payload}),
        Err(e) => json!({"failed": e.to_string()}),
    }
}

#[derive(Default)]
struct Inbox {
    frames: Mutex<Vec<Value>>,
    arrived: Notify,
}

impl Inbox {
    fn deliver(&self, frame: &Frame) {
        self.frames.lock().unwrap().push(event(frame));
        self.arrived.notify_one();
    }
}

struct Driver {
    client: Option<Client>,
    topics: HashMap<String, Topic>,
    inbox: Arc<Inbox>,
}

impl Driver {
    fn client(&self) -> &Client {
        self.client.as_ref().expect("connect first")
    }

    fn topic(&mut self, name: &str) -> Topic {
        if let Some(topic) = self.topics.get(name) {
            return topic.clone();
        }
        let topic = self.client().topic(name);
        let (pump, inbox) = (topic.clone(), self.inbox.clone());
        tokio::spawn(async move {
            while let Ok(frame) = pump.receive().await {
                inbox.deliver(&frame);
            }
        });
        self.topics.insert(name.into(), topic.clone());
        topic
    }

    async fn run(&mut self, op: &str, c: &Value) -> Value {
        let str_of = |key: &str| c.get(key).and_then(Value::as_str).map(str::to_owned);
        let secs = |key: &str, default: f64| {
            Duration::from_secs_f64(c.get(key).and_then(Value::as_f64).unwrap_or(default))
        };
        let message = || {
            Outgoing::new(
                str_of("action").unwrap_or_default(),
                c.get("payload").cloned().unwrap_or(Value::Null),
            )
        };
        match op {
            "connect" => match Client::builder(str_of("url").unwrap_or_default())
                .request_timeout(TIMEOUT)
                .connect()
                .await
            {
                Ok(client) => {
                    let (pump, inbox) = (client.clone(), self.inbox.clone());
                    tokio::spawn(async move {
                        while let Ok(frame) = pump.receive().await {
                            inbox.deliver(&frame);
                        }
                    });
                    self.client = Some(client);
                    json!({"ok": true})
                }
                Err(e) => json!({"failed": e.to_string()}),
            },
            "send" => done(match str_of("topic") {
                Some(topic) => self.topic(&topic).send(message()).await,
                None => self.client().send(message()).await,
            }),
            "request" => answer(match str_of("topic") {
                Some(topic) => self.topic(&topic).request::<Frame>(message()).await,
                None => self.client().request::<Frame>(message()).await,
            }),
            "subscribe" => done(self.topic(&str_of("topic").unwrap_or_default()).subscribe().await),
            "unsubscribe" => done(
                self.topic(&str_of("topic").unwrap_or_default())
                    .unsubscribe()
                    .await,
            ),
            "receive" => {
                let quiet = secs("quiet", 0.2);
                while tokio::time::timeout(quiet, self.inbox.arrived.notified())
                    .await
                    .is_ok()
                {}
                json!({"frames": std::mem::take(&mut *self.inbox.frames.lock().unwrap())})
            }
            "closed" => match tokio::time::timeout(secs("timeout", 2.0), self.client().closed()).await {
                Ok(closed) => json!({"closed": closed.code}),
                Err(_) => json!({"open": true}),
            },
            "close" => {
                self.client().close().await;
                json!({"ok": true})
            }
            _ => json!({"failed": format!("unknown op {op}")}),
        }
    }
}

#[tokio::main]
async fn main() {
    let mut driver = Driver {
        client: None,
        topics: HashMap::new(),
        inbox: Arc::default(),
    };
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let command: Value = match serde_json::from_str(&line) {
            Ok(command) => command,
            Err(e) => {
                println!("{}", json!({"failed": e.to_string()}));
                continue;
            }
        };
        let op = command
            .get("op")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_owned();
        println!("{}", driver.run(&op, &command).await);
        if op == "close" {
            return;
        }
    }
}
