//! The app twin/app.py writes on Python chanx: interop.py plays the cases in
//! cases/ against it and fails on any frame that differs from the Python twin's.

use chanx::{AuthError, Conn, Context, Engine, Message, Params, PingMessage, PongMessage, Request};
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ChatPayload {
    pub message: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "chat")]
pub struct ChatMessage {
    pub payload: ChatPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ChatNotificationPayload {
    pub room: String,
    pub message: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "chat_notification")]
pub struct ChatNotification {
    pub payload: ChatNotificationPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct ReportPayload {
    pub reason: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "report")]
pub struct ReportMessage {
    pub payload: ReportPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "reported")]
pub struct ReportedMessage;

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct AnnouncementPayload {
    pub text: String,
}

#[derive(Debug, Clone, Message)]
#[message(action = "announcement_event")]
pub struct AnnouncementEvent {
    pub payload: AnnouncementPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "announcement")]
pub struct AnnouncementMessage {
    pub payload: AnnouncementPayload,
}

/// A mixin: its handler joins the consumers that include it.
pub struct Moderation;

#[chanx::consumer]
impl Moderation {
    #[ws_handler]
    async fn handle_report(&self, _ctx: &Context, message: ReportMessage) -> chanx::Result<ReportedMessage> {
        if message.payload.reason.trim().is_empty() {
            return Err(chanx::Error::msg("empty reason"));
        }
        Ok(ReportedMessage)
    }
}

pub struct ChatConsumer;

#[chanx::consumer]
impl ChatConsumer {
    #[mixin]
    fn moderation(&self) -> Moderation {
        Moderation
    }

    #[authenticate]
    async fn authenticate(&self, _ctx: &Context, request: &Request) -> Result<String, AuthError> {
        if request.query.get("token") == Some("bad") {
            return Err(AuthError::unauthenticated("Unauthorized"));
        }
        Ok("user".to_string())
    }

    #[groups]
    fn groups(&self, conn: &Conn) -> Vec<String> {
        vec![format!("room.{}", conn.param("room"))]
    }

    #[on_connect]
    async fn on_connect(&self, ctx: &Context) -> chanx::Result<()> {
        let payload = AnnouncementPayload {
            text: "welcome".into(),
        };
        ctx.push(AnnouncementMessage { payload }).await
    }

    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }

    #[ws_handler(replies(ChatNotification))]
    async fn handle_chat(&self, ctx: &Context, message: ChatMessage) -> chanx::Result<()> {
        let payload = ChatNotificationPayload {
            room: ctx.conn().param("room").to_string(),
            message: message.payload.message,
        };
        ctx.broadcast(ChatNotification { payload }).exclude_self().await
    }

    #[event_handler]
    async fn handle_announcement(
        &self,
        _ctx: &Context,
        event: AnnouncementEvent,
    ) -> chanx::Result<AnnouncementMessage> {
        Ok(AnnouncementMessage {
            payload: event.payload,
        })
    }
}

fn anonymous() -> String {
    "anonymous".to_string()
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct PostPayload {
    pub body: String,
    #[serde(default = "anonymous")]
    pub author: String,
    #[serde(default)]
    pub likes: i64,
}

#[derive(Debug, Clone, Message)]
#[message(action = "post")]
pub struct PostMessage {
    pub payload: PostPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "echo")]
pub struct EchoMessage {
    pub payload: PostPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "posted")]
pub struct PostedMessage {
    pub payload: PostPayload,
}

#[derive(Debug, Clone, Message)]
#[message(action = "room_event")]
pub struct RoomEvent {
    pub payload: PostPayload,
}

#[derive(Debug, Clone, Serialize, Deserialize, JsonSchema)]
pub struct RosterPayload {
    pub room: String,
    pub members: i64,
}

#[derive(Debug, Clone, Message)]
#[message(action = "roster")]
pub struct RosterMessage {
    pub payload: RosterPayload,
}

#[derive(Default)]
pub struct RoomTopic;

#[chanx::topic(pattern = "room:{room_name}", passthrough(RoomEvent), emits(RosterMessage))]
impl RoomTopic {
    #[authorize]
    async fn authorize(&self, _ctx: &Context, params: &Params) -> chanx::Result<bool> {
        Ok(params.get("room_name") != "secret")
    }

    #[on_subscribe]
    async fn on_subscribe(&self, ctx: &Context) -> chanx::Result<()> {
        let payload = RosterPayload {
            room: ctx.param("room_name").to_string(),
            members: 1,
        };
        ctx.send(RosterMessage { payload }).await
    }

    #[ws_handler]
    async fn handle_post(&self, ctx: &Context, message: PostMessage) -> chanx::Result<()> {
        ctx.broadcast_topic(RoomEvent {
            payload: message.payload,
        })
        .await
    }

    #[ws_handler]
    async fn handle_echo(&self, _ctx: &Context, message: EchoMessage) -> chanx::Result<PostedMessage> {
        Ok(PostedMessage {
            payload: message.payload,
        })
    }
}

pub struct TopicHubConsumer;

#[chanx::consumer(topics(RoomTopic))]
impl TopicHubConsumer {
    #[ws_handler]
    async fn handle_ping(&self, _ctx: &Context, _message: PingMessage) -> chanx::Result<PongMessage> {
        Ok(PongMessage)
    }
}

/// Mounts the twin's sockets.
pub fn mount(engine: &Engine) -> chanx::Result<()> {
    engine.route("/ws/chat/{room}", ChatConsumer)?;
    engine.route("/ws/topics", TopicHubConsumer)?;
    engine.topic_route("/ws/topics/room/{room_name}", RoomTopic)?;
    Ok(())
}
