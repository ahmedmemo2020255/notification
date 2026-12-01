// Chat push server (SSE) - no dependencies. Needs Node.js 14+
const http = require('http');

const PORT = process.env.PORT || 3000;
const SECRET = process.env.SECRET;
if (!SECRET || SECRET.length < 16) {
  console.error('Set the SECRET environment variable (16+ random characters).');
  process.exit(1);
}

const MAX_CONN_PER_USER = 3;
const QUEUE_MAX = 100;
const QUEUE_TTL = 7 * 24 * 3600 * 1000;

const clients = new Map(); // uid -> Set(res)
const queue = new Map();   // uid -> [{from,text,ts}]

function write(res, m) {
  res.write('data: ' + JSON.stringify(m) + '\n\n');
}

function push(uid, m) {
  const set = clients.get(uid);
  if (set && set.size) {
    set.forEach(r => write(r, m));
    return;
  }
  const q = queue.get(uid) || [];
  q.push(m);
  if (q.length > QUEUE_MAX) q.shift();
  queue.set(uid, q);
}

function json(res, code, body) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(body));
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  console.log(req.method, url.pathname, url.searchParams.get('uid'),
    req.headers['x-key'] === SECRET ? 'KEY_OK' : 'BAD_KEY');

  // public health check (for uptime monitors)
  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/health')) {
    return json(res, 200, { ok: true });
  }

  if (req.headers['x-key'] !== SECRET) return json(res, 401, { error: 'unauthorized' });

  // Phone connects here and keeps the connection open
  if (req.method === 'GET' && url.pathname === '/events') {
    const uid = url.searchParams.get('uid');
    if (!uid || uid.length > 128) return json(res, 400, { error: 'uid' });

    res.writeHead(200, {
      'Content-Type': 'text/event-stream',
      'Cache-Control': 'no-cache',
      'Connection': 'keep-alive',
      'X-Accel-Buffering': 'no'
    });
    res.write(': connected\n\n');
    console.log('CONNECT', uid);

    let set = clients.get(uid);
    if (!set) { set = new Set(); clients.set(uid, set); }
    set.add(res);
    // drop the oldest connections (usually dead sockets) if too many
    while (set.size > MAX_CONN_PER_USER) {
      const oldest = set.values().next().value;
      set.delete(oldest);
      oldest.end();
    }

    // deliver messages received while the user was offline
    const q = queue.get(uid);
    if (q) {
      const now = Date.now();
      q.filter(m => now - m.ts < QUEUE_TTL).forEach(m => write(res, Object.assign({}, m, { queued: true })));
      queue.delete(uid);
    }

    const hb = setInterval(() => res.write(': ping\n\n'), 20000);
    res.on('close', () => {
      console.log('DISCONNECT', uid);
      clearInterval(hb);
      const s = clients.get(uid);
      if (s) { s.delete(res); if (!s.size) clients.delete(uid); }
    });
    return;
  }

    // The phone asks for messages it missed (called when the app opens)
  if (req.method === 'GET' && url.pathname === '/pending') {
    const uid = url.searchParams.get('uid');
    if (!uid || uid.length > 128) return json(res, 400, { error: 'uid' });
    const now = Date.now();
    const list = (queue.get(uid) || []).filter(m => now - m.ts < QUEUE_TTL);
    queue.delete(uid);
    return json(res, 200, list);
  }

  // The sender's app posts here
  if (req.method === 'POST' && url.pathname === '/send') {
    let body = '';
    req.on('data', c => {
      body += c;
      if (body.length > 10000) req.destroy();
    });
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        const to = data.to, from = data.from, text = data.text;
        if (typeof to !== 'string' || typeof from !== 'string' || typeof text !== 'string' || !to || !from || !text) {
          return json(res, 400, { error: 'bad body' });
        }
        console.log('SEND from', from, 'to', to, 'online:', clients.has(to) ? clients.get(to).size : 0);
        push(to, { from: from, text: text.slice(0, 500), ts: Date.now() });
        json(res, 200, { ok: true });
      } catch (e) {
        json(res, 400, { error: 'bad json' });
      }
    });
    return;
  }

  json(res, 404, { error: 'not found' });
});

server.listen(PORT, () => console.log('listening on ' + PORT));
