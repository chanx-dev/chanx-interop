// twin serves the app twin/app.py writes on Python chanx, on chanx-js, for the
// differential (twin/diff.py) and cross-server (twin/cross.py) tests:
//
//	node js/twin.js -addr :8095 [-redis redis://localhost:6387,redis://localhost:6388] [-prefix chanxtwin]
import { createServer } from 'node:http';

import { InMemoryChannelLayer } from '@chanx-js/layers';
import { RedisPubSubChannelLayer } from '@chanx-js/layers/redis';
import {
  AuthenticationError,
  PingMessage,
  PongMessage,
  consumer,
  createChanx,
  defineMessage,
  handlers,
  topic,
} from '@chanx-js/server';
import { attachChanx } from '@chanx-js/server/node';
import { z } from 'zod';

// Messages, as app.py's pydantic models.

const AnnouncementPayload = z.object({ text: z.string() });
const PostPayload = z.object({
  body: z.string(),
  author: z.string().default('anonymous'),
  likes: z.number().int().default(0),
});

const ChatMessage = defineMessage('chat', z.object({ message: z.string() }));
const ChatNotification = defineMessage(
  'chat_notification',
  z.object({ room: z.string(), message: z.string() }),
);
const ReportMessage = defineMessage('report', z.object({ reason: z.string() }));
const ReportedMessage = defineMessage('reported');
const AnnouncementEvent = defineMessage('announcement_event', AnnouncementPayload);
const AnnouncementMessage = defineMessage('announcement', AnnouncementPayload);

const PostMessage = defineMessage('post', PostPayload);
const EchoMessage = defineMessage('echo', PostPayload);
const PostedMessage = defineMessage('posted', PostPayload);
const RoomEvent = defineMessage('room_event', PostPayload);
const RosterMessage = defineMessage(
  'roster',
  z.object({ room: z.string(), members: z.number().int() }),
);

// Moderation is a mixin: a handler set mounted on the chat consumer.
const moderation = handlers().on(ReportMessage, { output: ReportedMessage }, (m) => {
  if (!m.payload.reason.trim()) throw new Error('empty reason');
  return ReportedMessage.create();
});

const chat = consumer('/ws/chat/{room}', {
  name: 'chat',
  emits: [AnnouncementMessage],
  // As app.py's TokenAuthenticator: no data on a refusal. (chanx-js always sends
  // {"detail": "OK"} on success; Python's twin sends null.)
  authenticate: ({ url }) => {
    if (url.searchParams.get('token') === 'bad') {
      throw new AuthenticationError({ status: 401, statusText: 'Unauthorized', data: null });
    }
    return 'user';
  },
  groups: (conn) => [`room.${conn.params.room}`],
  onConnect: (ctx) => ctx.push(AnnouncementMessage.create({ text: 'welcome' })),
})
  .use(moderation)
  .on(PingMessage, { output: PongMessage }, () => PongMessage.create())
  .on(ChatMessage, { output: ChatNotification }, (m, ctx) =>
    ctx.broadcast(
      ChatNotification.create({ room: ctx.params.room, message: m.payload.message }),
      { excludeCurrent: true },
    ),
  )
  .event(AnnouncementEvent, { output: AnnouncementMessage }, (e) =>
    AnnouncementMessage.create(e.payload),
  );

const roomTopic = topic('room:{room_name}', {
  name: 'RoomTopic',
  authorize: ({ params }) => params.room_name !== 'secret',
  onSubscribe: (ctx) =>
    ctx.send(RosterMessage.create({ room: ctx.params.room_name, members: 1 })),
})
  .on(PostMessage, (m, ctx) => ctx.publish(RoomEvent.create(m.payload)))
  .on(EchoMessage, { output: PostedMessage }, (m) => PostedMessage.create(m.payload))
  .passthrough(RoomEvent);

const hub = consumer('/ws/topics', { name: 'topic_hub', topics: [roomTopic] }).on(
  PingMessage,
  { output: PongMessage },
  () => PongMessage.create(),
);

const roomRoute = roomTopic.asConsumer('/ws/topics/room/{room_name}');

// Go-style flags: -name value or -name=value.
function flags(defaults) {
  const out = { ...defaults };
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i++) {
    const [name, inline] = args[i].replace(/^--?/, '').split(/=(.*)/s);
    if (!(name in defaults)) throw new Error(`unknown flag ${args[i]}`);
    out[name] = inline ?? args[++i] ?? '';
  }
  return out;
}

const opts = flags({ addr: ':8095', redis: '', prefix: 'chanxtwin' });
const layer = opts.redis
  ? new RedisPubSubChannelLayer({ hosts: opts.redis.split(','), prefix: opts.prefix })
  : new InMemoryChannelLayer();
const chanx = createChanx({ consumers: [chat, hub, roomRoute], layers: { default: layer } });

async function readJSON(request) {
  const chunks = [];
  for await (const chunk of request) chunks.push(chunk);
  return JSON.parse(Buffer.concat(chunks).toString('utf8'));
}

// HTTP endpoints: POST /announce/{room} and POST /topic/{room}?seq=N, both 202.
const server = createServer(async (request, response) => {
  const url = new URL(request.url ?? '/', 'http://localhost');
  const [, kind, room, extra] = url.pathname.split('/');
  try {
    if (request.method !== 'POST' || !room || extra !== undefined) {
      response.writeHead(404).end();
    } else if (kind === 'announce') {
      const body = AnnouncementPayload.parse(await readJSON(request));
      await chanx.broadcastEvent(chat, AnnouncementEvent.create(body), [`room.${room}`]);
      response.writeHead(202).end();
    } else if (kind === 'topic') {
      const body = PostPayload.parse(await readJSON(request));
      const seq = url.searchParams.get('seq');
      await chanx.publish(
        roomTopic,
        roomTopic.with({ room_name: room }),
        RoomEvent.create(body),
        seq ? { seq: Number.parseInt(seq, 10) } : {},
      );
      response.writeHead(202).end();
    } else {
      response.writeHead(404).end();
    }
  } catch (error) {
    response.writeHead(error instanceof z.ZodError || error instanceof SyntaxError ? 400 : 500);
    response.end(String(error));
  }
});
const attachment = attachChanx(server, chanx);

// ":8095" binds 127.0.0.1, as the other twins do.
const at = opts.addr.lastIndexOf(':');
const host = opts.addr.slice(0, at) || '127.0.0.1';
const port = Number(opts.addr.slice(at + 1));
server.listen(port, host, () => console.error(`twin listening on ${host}:${port}`));

let stopping = false;
async function shutdown() {
  if (stopping) return;
  stopping = true;
  await attachment.close();
  await new Promise((resolve) => server.close(resolve));
  await layer.flush();
  process.exit(0);
}
process.on('SIGINT', shutdown);
process.on('SIGTERM', shutdown);
