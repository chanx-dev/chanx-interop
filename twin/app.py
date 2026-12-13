"""The Go twin (examples/twin) written on Python chanx, to diff behaviour frame by frame."""

from collections.abc import MutableMapping
from typing import Any, ClassVar, Literal

from chanx.core.authenticator import BaseAuthenticator
from chanx.core.decorators import event_handler, ws_handler
from chanx.core.topic import Topic
from chanx.fast_channels.websocket import AsyncJsonWebsocketConsumer
from chanx.messages.base import BaseMessage
from chanx.messages.incoming import PingMessage
from chanx.messages.outgoing import (
    AuthenticationMessage,
    AuthenticationPayload,
    PongMessage,
)
from chanx.utils.scope import query_params
from fast_channels.layers import InMemoryChannelLayer, register_channel_layer
from fastapi import FastAPI, Request, Response
from pydantic import BaseModel

import os

from fast_channels.layers.redis import RedisPubSubChannelLayer

# CHANX_REDIS="redis://a,redis://b" shares a Redis pub/sub layer with the Go server.
if hosts := os.environ.get("CHANX_REDIS"):
    register_channel_layer(
        "default", RedisPubSubChannelLayer(hosts=hosts.split(","), prefix="chanxtwin")
    )
else:
    register_channel_layer("default", InMemoryChannelLayer())


class ChatPayload(BaseModel):
    message: str


class ChatMessage(BaseMessage):
    action: Literal["chat"] = "chat"
    payload: ChatPayload


class ChatNotificationPayload(BaseModel):
    room: str
    message: str


class ChatNotification(BaseMessage):
    action: Literal["chat_notification"] = "chat_notification"
    payload: ChatNotificationPayload


class ReportPayload(BaseModel):
    reason: str


class ReportMessage(BaseMessage):
    action: Literal["report"] = "report"
    payload: ReportPayload


class ReportedMessage(BaseMessage):
    action: Literal["reported"] = "reported"
    payload: None = None


class AnnouncementPayload(BaseModel):
    text: str


class AnnouncementEvent(BaseMessage):
    action: Literal["announcement_event"] = "announcement_event"
    payload: AnnouncementPayload


class AnnouncementMessage(BaseMessage):
    action: Literal["announcement"] = "announcement"
    payload: AnnouncementPayload


class TokenAuthenticator(BaseAuthenticator):
    async def authenticate(self, scope: MutableMapping[str, Any]) -> bool:
        ok = query_params(scope).get("token", ["good"])[0] != "bad"
        await self.send_message(
            AuthenticationMessage(
                payload=AuthenticationPayload(
                    status_code=200 if ok else 401,
                    status_text="OK" if ok else "Unauthorized",
                )
            )
        )
        return ok


class Moderation:
    @ws_handler
    async def handle_report(self, message: ReportMessage) -> ReportedMessage:
        if not message.payload.reason.strip():
            raise ValueError("empty reason")
        return ReportedMessage()


class ChatConsumer(Moderation, AsyncJsonWebsocketConsumer[AnnouncementEvent]):
    channel_layer_alias = "default"
    authenticator_class = TokenAuthenticator

    async def post_authentication(self) -> None:
        room = self.url_params["room"]
        group = f"room.{room}"
        await self.channel_layer.group_add(group, self.channel_name)
        self.groups.append(group)
        await self.send_message(
            AnnouncementMessage(payload=AnnouncementPayload(text="welcome"))
        )

    @ws_handler
    async def handle_ping(self, _message: PingMessage) -> PongMessage:
        return PongMessage()

    @ws_handler
    async def handle_chat(self, message: ChatMessage) -> None:
        await self.broadcast_message(
            ChatNotification(
                payload=ChatNotificationPayload(
                    room=self.url_params["room"], message=message.payload.message
                )
            ),
            exclude_current=True,
        )

    @event_handler
    async def handle_announcement(
        self, event: AnnouncementEvent
    ) -> AnnouncementMessage:
        return AnnouncementMessage(payload=event.payload)


class PostPayload(BaseModel):
    body: str
    author: str = "anonymous"
    likes: int = 0


class PostMessage(BaseMessage):
    action: Literal["post"] = "post"
    payload: PostPayload


class EchoMessage(BaseMessage):
    action: Literal["echo"] = "echo"
    payload: PostPayload


class PostedMessage(BaseMessage):
    action: Literal["posted"] = "posted"
    payload: PostPayload


class RoomEvent(BaseMessage):
    action: Literal["room_event"] = "room_event"
    payload: PostPayload


class RosterPayload(BaseModel):
    room: str
    members: int


class RosterMessage(BaseMessage):
    action: Literal["roster"] = "roster"
    payload: RosterPayload


class RoomTopic(Topic[RoomEvent]):
    pattern = "room:{room_name}"
    channel_layer_alias = "default"
    passthrough_events: ClassVar[list[Any]] = [RoomEvent]

    async def authorize(self, **params: str) -> bool:
        return params["room_name"] != "secret"

    async def on_subscribe(self) -> None:
        await self.send_message(
            RosterMessage(payload=RosterPayload(room=self.params["room_name"], members=1))
        )

    @ws_handler
    async def handle_post(self, message: PostMessage) -> None:
        await RoomTopic.broadcast(self.topic, RoomEvent(payload=message.payload))

    @ws_handler
    async def handle_echo(self, message: EchoMessage) -> PostedMessage:
        return PostedMessage(payload=message.payload)


class TopicHubConsumer(AsyncJsonWebsocketConsumer[RoomEvent]):
    channel_layer_alias = "default"
    topics: ClassVar[list[type[Topic[Any]]]] = [RoomTopic]

    @ws_handler
    async def handle_ping(self, _message: PingMessage) -> PongMessage:
        return PongMessage()


RoomTopicConsumer = RoomTopic.as_consumer()

app = FastAPI()
ws = FastAPI()
ws.router.add_websocket_route("/chat/{room}", ChatConsumer.as_asgi())
ws.router.add_websocket_route("/topics", TopicHubConsumer.as_asgi())
ws.router.add_websocket_route("/topics/room/{room_name}", RoomTopicConsumer.as_asgi())


@app.post("/announce/{room}", status_code=202)
async def announce(room: str, body: AnnouncementPayload) -> Response:
    await ChatConsumer.broadcast_event(AnnouncementEvent(payload=body), f"room.{room}")
    return Response(status_code=202)


@app.post("/topic/{room}", status_code=202)
async def topic_broadcast(room: str, request: Request, seq: int | None = None) -> Response:
    body = PostPayload.model_validate(await request.json())
    await RoomTopic.broadcast(f"room:{room}", RoomEvent(payload=body), seq=seq)
    return Response(status_code=202)


app.mount("/ws", ws)
