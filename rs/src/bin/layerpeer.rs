//! Drives the Rust Redis layers from layers.py.
//!
//! ```text
//! layerpeer -layer pubsub|queue ...    the layer to use, pubsub by default
//! layerpeer -mode recv -group g -n 2   prints "READY <channel>", then one typed JSON line per message
//! layerpeer -mode send -group g -msg '{...}'      group_send
//! layerpeer -mode send -channel c -msg '{...}'    send
//! ```

use std::time::Duration;

use chanx_layers::redis::{RedisPubSubLayer, RedisPubSubOptions, RedisQueueLayer, RedisQueueOptions};
use chanx_layers::{Layer, Message};
use serde_json::{Map, Value, json};

fn flag(name: &str) -> Option<String> {
    let args: Vec<String> = std::env::args().collect();
    let at = args
        .iter()
        .position(|a| a.starts_with('-') && a.trim_start_matches('-') == name)?;
    args.get(at + 1).cloned().filter(|v| !v.is_empty())
}

fn list(name: &str) -> Vec<String> {
    flag(name)
        .map(|v| v.split(',').map(str::to_string).collect())
        .unwrap_or_default()
}

/// Restores the value types a JSON flag cannot carry: `{"$f": x}` is a float.
fn from_json(v: Value) -> Value {
    match v {
        Value::Object(map) if map.len() == 1 && map.contains_key("$f") => {
            json!(map["$f"].as_f64().unwrap_or_default())
        }
        Value::Object(map) => Value::Object(map.into_iter().map(|(k, v)| (k, from_json(v))).collect()),
        Value::Array(items) => Value::Array(items.into_iter().map(from_json).collect()),
        other => other,
    }
}

/// Renders a value so ints and floats stay distinguishable in JSON.
fn typed(v: Value) -> Value {
    match v {
        Value::Number(n) if n.is_f64() => json!({"$f": n}),
        Value::Object(map) => Value::Object(map.into_iter().map(|(k, v)| (k, typed(v))).collect()),
        Value::Array(items) => Value::Array(items.into_iter().map(typed).collect()),
        other => other,
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let prefix = flag("prefix").unwrap_or_else(|| "asgi".to_string());
    let serializer_format = flag("format").unwrap_or_else(|| "msgpack".to_string());
    let layer: Box<dyn Layer> = match flag("layer").as_deref().unwrap_or("pubsub") {
        "pubsub" => {
            let mut options = RedisPubSubOptions::default();
            options.hosts = list("hosts");
            options.prefix = prefix;
            options.serializer_format = serializer_format;
            options.symmetric_encryption_keys = list("keys");
            Box::new(RedisPubSubLayer::new(options).await?)
        }
        "queue" => {
            let mut options = RedisQueueOptions::default();
            options.hosts = list("hosts");
            options.prefix = prefix;
            options.serializer_format = serializer_format;
            options.symmetric_encryption_keys = list("keys");
            Box::new(RedisQueueLayer::new(options).await?)
        }
        other => return Err(format!("-layer must be pubsub or queue, not {other}").into()),
    };
    match flag("mode").as_deref().unwrap_or("recv") {
        "send" => {
            let message: Map<String, Value> =
                match from_json(serde_json::from_str(&flag("msg").unwrap_or_default())?) {
                    Value::Object(map) => map,
                    _ => return Err("-msg must be a JSON object".into()),
                };
            let message: Message = message;
            match flag("channel") {
                Some(channel) => layer.send(&channel, message).await?,
                None => {
                    layer
                        .group_send(&flag("group").unwrap_or_default(), message)
                        .await?
                }
            }
            println!("SENT");
        }
        _ => {
            let channel = layer.new_channel("specific.").await?;
            if let Some(group) = flag("group") {
                layer.group_add(&group, &channel).await?;
            }
            println!("READY {channel}");
            let count: usize = flag("n").and_then(|n| n.parse().ok()).unwrap_or(1);
            for _ in 0..count {
                match tokio::time::timeout(Duration::from_secs(5), layer.receive(&channel)).await {
                    Ok(Ok(message)) => println!("{}", typed(Value::Object(message))),
                    _ => {
                        println!("TIMEOUT");
                        std::process::exit(2);
                    }
                }
            }
        }
    }
    layer.close().await?;
    Ok(())
}
