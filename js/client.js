// client is the client driver on chanx-js's client (@chanx-js/client): one connection,
// driven by the JSON lines twin/client.py documents.
//
//	node js/client.js
//
// Reconnecting is off (a case decides when a connection ends), and the socket is
// wrapped only to learn the close code, which the client does not expose.
import { createInterface } from 'node:readline';
import { ChanxRequestError, createClient, defineChannel, defineTopic } from '@chanx-js/client';

const TIMEOUT = 5000;

let connection;
let closeCode;
let closedResolve;
const closed = new Promise((resolve) => (closedResolve = resolve));
const topics = new Map();
let inbox = [];
let arrived = () => {};

/** What the application sees of a frame: action, payload, topic, seq. */
function event(message, envelope = {}) {
  const out = { action: message.action, payload: message.payload ?? null };
  if (envelope.topic != null) out.topic = envelope.topic;
  if (envelope.seq != null) out.seq = envelope.seq;
  return out;
}

function deliver(message, envelope) {
  inbox.push(event(message, envelope));
  arrived();
}

function socketFactory(url, protocols, options) {
  const ws = options?.headers ? new WebSocket(url, { headers: options.headers, protocols }) : new WebSocket(url, protocols);
  ws.addEventListener('close', (e) => {
    closeCode = e.code;
    closedResolve();
  });
  return ws;
}

function topic(name) {
  if (!topics.has(name)) {
    const handle = connection.topic(defineTopic()({ name, pattern: name }).with());
    handle.onAny((message, envelope) => deliver(message, { ...envelope, topic: envelope.topic ?? name }));
    topics.set(name, handle);
  }
  return topics.get(name);
}

function message(c) {
  return { action: c.action, payload: c.payload ?? null };
}

async function answer(promise) {
  try {
    const reply = await promise;
    return { reply: { action: reply.action, payload: reply.payload ?? null } };
  } catch (e) {
    if (e instanceof ChanxRequestError) return { error: e.frame.payload ?? null };
    return { failed: String(e?.message ?? e) };
  }
}

async function done(promise) {
  const result = await answer(promise);
  return 'reply' in result ? { ok: true } : result;
}

function sleepUntilQuiet(quiet) {
  return new Promise((resolve) => {
    let timer = setTimeout(resolve, quiet);
    arrived = () => {
      clearTimeout(timer);
      timer = setTimeout(resolve, quiet);
    };
  });
}

const ops = {
  async connect({ url }) {
    const parsed = new URL(url);
    const channel = defineChannel()({ name: 'twin', address: parsed.pathname });
    const client = createClient({ baseUrl: parsed.origin.replace(/^http/, 'ws'), socketFactory, reconnectAttempts: 0, closeDelay: 0, share: false });
    connection = client.connect(channel, { queryParams: Object.fromEntries(parsed.searchParams) });
    connection.onAny(deliver);
    connection.onError((frame) => deliver(frame));
    try {
      await connection.ready({ timeout: TIMEOUT });
      return { ok: true };
    } catch (e) {
      return { failed: String(e?.message ?? e) };
    }
  },
  async send(c) {
    if (c.topic != null) topic(c.topic).send(message(c));
    else connection.send(message(c));
    return { ok: true };
  },
  request(c) {
    const options = { timeout: TIMEOUT };
    return answer(c.topic != null ? topic(c.topic).request(message(c), options) : connection.request(message(c), options));
  },
  subscribe(c) {
    return done(topic(c.topic).subscribe({ timeout: TIMEOUT }));
  },
  unsubscribe(c) {
    return done(topic(c.topic).unsubscribe({ timeout: TIMEOUT }));
  },
  async receive({ quiet = 0.2 }) {
    await sleepUntilQuiet(quiet * 1000);
    arrived = () => {};
    const frames = inbox;
    inbox = [];
    return { frames };
  },
  async closed({ timeout = 2 }) {
    const ended = await Promise.race([closed.then(() => true), new Promise((r) => setTimeout(() => r(false), timeout * 1000))]);
    return ended ? { closed: closeCode } : { open: true };
  },
  async close() {
    connection.terminate(1000);
    await Promise.race([closed, new Promise((r) => setTimeout(r, 2000))]);
    return { ok: true };
  },
};

const lines = createInterface({ input: process.stdin });
for await (const line of lines) {
  const command = JSON.parse(line);
  const op = ops[command.op];
  let result;
  try {
    result = op ? await op(command) : { failed: `unknown op ${command.op}` };
  } catch (e) {
    result = { failed: String(e?.message ?? e) };
  }
  process.stdout.write(JSON.stringify(result) + '\n');
  if (command.op === 'close') break;
}
process.exit(0);
