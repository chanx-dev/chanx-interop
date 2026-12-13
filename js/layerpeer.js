// layerpeer drives the chanx-js Redis layer (RedisPubSubChannelLayer) from layers.py:
//
//	node js/layerpeer.js -mode recv -group g -n 2   prints "READY <channel>", then one typed JSON line per message
//	node js/layerpeer.js -mode send -group g -msg '{...}'      groupSend
//	node js/layerpeer.js -mode send -channel c -msg '{...}'    send
//
// Common flags: -hosts a,b -prefix p -format msgpack|json -keys k1,k2 -timeout 5s.
// chanx-js has only the pub/sub layer, so -layer queue is an error.
//
// The stock layer is used as is. A JS number does not say whether it was an int or a
// float, so Python's 2.0 arrives as 2 and a whole float is sent as an int (documented in
// @chanx-js/layers); layers.py is told so with --whole-floats js.
import { RedisPubSubChannelLayer } from '@chanx-js/layers/redis';

// Go-style flags: -name value or -name=value.
function flags(defaults) {
  const out = { ...defaults };
  const args = process.argv.slice(2);
  for (let i = 0; i < args.length; i++) {
    const [name, inline] = args[i].replace(/^--?/, '').split(/=(.*)/s);
    if (!(name in defaults)) fail(`unknown flag ${args[i]}`);
    out[name] = inline ?? args[++i] ?? '';
  }
  return out;
}

function fail(message) {
  console.error('error:', message);
  process.exit(1);
}

// "5s", "500ms", "1m" (Go durations) to milliseconds.
function duration(text) {
  const match = /^(\d+(?:\.\d+)?)(ms|s|m)$/.exec(text);
  if (!match) fail(`bad duration ${text}`);
  return Number(match[1]) * { ms: 1, s: 1000, m: 60_000 }[match[2]];
}

// -msg to a message: {"$f": x} is a float (a plain number in JS), {"$b": base64} bytes.
function parseMessage(text) {
  return JSON.parse(text, (_key, value) => {
    if (value && typeof value === 'object' && !Array.isArray(value)) {
      const keys = Object.keys(value);
      if (keys.length === 1 && keys[0] === '$f') return Number(value.$f);
      if (keys.length === 1 && keys[0] === '$b') return new Uint8Array(Buffer.from(value.$b, 'base64'));
    }
    return value;
  });
}

/** A value printed so ints, floats and bytes stay distinguishable in JSON. */
function typed(v) {
  if (typeof v === 'number') return Number.isInteger(v) ? v : { $f: v };
  if (v instanceof Uint8Array) return { $b: Buffer.from(v).toString('base64') };
  if (Array.isArray(v)) return v.map(typed);
  if (v && typeof v === 'object') return Object.fromEntries(Object.entries(v).map(([k, x]) => [k, typed(x)]));
  return v;
}

const opts = flags({
  hosts: 'redis://localhost:6379',
  prefix: 'asgi',
  format: 'msgpack',
  keys: '',
  layer: 'pubsub',
  mode: 'recv',
  group: '',
  channel: '',
  msg: '',
  n: '1',
  timeout: '5s',
});
if (opts.layer !== 'pubsub') fail(`chanx-js has no ${opts.layer} layer, only pubsub`);
if (opts.format !== 'msgpack' && opts.format !== 'json') fail(`unknown format ${opts.format}`);

const layer = new RedisPubSubChannelLayer({
  hosts: opts.hosts.split(','),
  prefix: opts.prefix,
  serializerFormat: opts.format,
  symmetricEncryptionKeys: opts.keys ? opts.keys.split(',') : [],
  onError: (error) => fail(error instanceof Error ? error.message : String(error)),
});

if (opts.mode === 'recv') {
  const inbox = [];
  let wake = () => {};
  const channel = await layer.newChannel((message) => {
    inbox.push(message);
    wake();
  });
  if (opts.group) await layer.groupAdd(opts.group, channel.name);
  console.log('READY', channel.name);
  const timeout = duration(opts.timeout);
  for (let i = 0; i < Number(opts.n); i++) {
    if (!inbox.length) {
      const arrived = await new Promise((resolve) => {
        const timer = setTimeout(() => resolve(false), timeout);
        wake = () => {
          clearTimeout(timer);
          resolve(true);
        };
      });
      if (!arrived) {
        console.log('TIMEOUT');
        process.exit(2);
      }
    }
    console.log(JSON.stringify(typed(inbox.shift())));
  }
} else if (opts.mode === 'send') {
  const message = parseMessage(opts.msg);
  if (opts.channel) await layer.send(opts.channel, message);
  else await layer.groupSend(opts.group, message);
  console.log('SENT');
} else {
  fail(`unknown mode ${opts.mode}`);
}
await layer.flush();
process.exit(0);
