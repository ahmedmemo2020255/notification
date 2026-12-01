// Chat push server (SSE + FCM HTTP v1) - no external dependencies. Needs Node.js 18+
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const SECRET = process.env.SECRET;
if (!SECRET || SECRET.length < 16) {
  console.error('Set the SECRET environment variable (16+ random characters).');
  process.exit(1);
}

let serviceAccount = null;
if (process.env.FIREBASE_SERVICE_ACCOUNT) {
  try {
    serviceAccount = JSON.parse(process.env.FIREBASE_SERVICE_ACCOUNT);
  } catch (e) {
    console.error('Invalid FIREBASE_SERVICE_ACCOUNT JSON:', e.message);
  }
}

const MAX_CONN_PER_USER = 3;
const QUEUE_MAX = 100;
const QUEUE_TTL = 7 * 24 * 3600 * 1000;

const clients = new Map();   // uid -> Set(res)
const queue = new Map();     // uid -> [{from,text,ts}]
const tokens = new Map();    // uid -> fcmToken
const userNames = new Map(); // uid -> display name

let cachedAccessToken = null;
let tokenExpiresAt = 0;

function base64url(input) {
  return Buffer.from(input)
    .toString('base64')
    .replace(/=/g, '')
    .replace(/\+/g, '-')
    .replace(/\//g, '_');
}

async function getGoogleAccessToken() {
  if (!serviceAccount) return null;
  const nowSec = Math.floor(Date.now() / 1000);
  if (cachedAccessToken && nowSec < tokenExpiresAt - 60) {
    return cachedAccessToken;
  }

  const header = base64url(JSON.stringify({ alg: 'RS256', typ: 'JWT' }));
  const claim = base64url(JSON.stringify({
    iss: serviceAccount.client_email,
    scope: 'https://www.googleapis.com/auth/firebase.messaging',
    aud: 'https://oauth2.googleapis.com/token',
    iat: nowSec,
    exp: nowSec + 3600
  }));

  const unsignedToken = `${header}.${claim}`;
  const sign = crypto.createSign('RSA-SHA256');
  sign.update(unsignedToken);
  const signature = base64url(sign.sign(serviceAccount.private_key));
  const jwt = `${unsignedToken}.${signature}`;

  const params = new URLSearchParams();
  params.append('grant_type', 'urn:ietf:params:oauth:grant-type:jwt-bearer');
  params.append('assertion', jwt);

  const resp = await fetch('https://oauth2.googleapis.com/token', {
    method: 'POST',
    headers: { 'Content-Type': 'application/x-www-form-urlencoded' },
    body: params.toString()
  });

  const data = await resp.json();
  if (!resp.ok || !data.access_token) {
    throw new Error('Failed to get OAuth token: ' + JSON.stringify(data));
  }

  cachedAccessToken = data.access_token;
  tokenExpiresAt = nowSec + (data.expires_in || 3600);
  return cachedAccessToken;
}

async function resolveSenderName(from, explicitName) {
  if (explicitName && String(explicitName).trim() !== '') {
    return String(explicitName).trim();
  }

  const raw = (from === null || from === undefined) ? '' : String(from).trim();
  if (!raw) return 'مستخدم';

  if (userNames.has(raw)) {
    return userNames.get(raw);
  }

  const supabaseUrl = process.env.SUPABASE_URL;
  const supabaseKey = process.env.SUPABASE_SERVICE_ROLE_KEY || process.env.SUPABASE_ANON_KEY;

  if (supabaseUrl && supabaseKey) {
    try {
      const endpoint = `${supabaseUrl}/rest/v1/profiles?select=name&id=eq.${encodeURIComponent(raw)}&limit=1`;
      const r = await fetch(endpoint, {
        headers: {
          'apikey': supabaseKey,
          'Authorization': `Bearer ${supabaseKey}`
        }
      });
      if (r.ok) {
        const rows = await r.json();
        if (Array.isArray(rows) && rows.length > 0 && rows[0].name) {
          const foundName = String(rows[0].name).trim();
          userNames.set(raw, foundName);
          return foundName;
        }
      }
    } catch (e) {
      console.error('Supabase name lookup error:', e.message);
    }
  }

  return raw;
}

async function sendFcmNotification(uid, from, text, explicitName) {
  const fcmToken = tokens.get(uid);
  if (!fcmToken || !serviceAccount) return;

  const accessToken = await getGoogleAccessToken();
  const projectId = serviceAccount.project_id;
  const url = `https://fcm.googleapis.com/v1/projects/${projectId}/messages:send`;

  const safeFrom = await resolveSenderName(from, explicitName);
  const safeText = (text === null || text === undefined) ? '' : String(text);

  const title = `رسالة من ${safeFrom}`;
  const body = safeText || 'لديك رسالة جديدة';

  const payload = {
    message: {
      token: String(fcmToken),
      data: {
        type: 'chat_message',
        sender: String(safeFrom),
        sender_name: String(safeFrom),
        text: String(safeText),
        title: String(title),
        body: String(body),
        channel_id: 'albarka_fcm_channel'
      },
      android: {
        priority: 'high'
      }
    }
  };

  const resp = await fetch(url, {
    method: 'POST',
    headers: {
      'Authorization': `Bearer ${accessToken}`,
      'Content-Type': 'application/json'
    },
    body: JSON.stringify(payload)
  });

  const result = await resp.json();
  if (!resp.ok) {
    console.error('FCM send error for uid', uid, JSON.stringify(result));
  } else {
    console.log('FCM sent to uid', uid, 'from:', safeFrom, result.name || 'OK');
  }
}

function write(res, m) {
  res.write('data: ' + JSON.stringify(m) + '\n\n');
}

function push(uid, m, explicitName) {
  const set = clients.get(uid);
  const isOnline = !!(set && set.size);

  if (isOnline) {
    set.forEach(r => write(r, m));
  } else {
    const q = queue.get(uid) || [];
    q.push(m);
    if (q.length > QUEUE_MAX) q.shift();
    queue.set(uid, q);

    sendFcmNotification(uid, m.from, m.text, explicitName).catch(err => {
      console.error('FCM error:', err.message);
    });
  }
}

function json(res, code, body) {
  res.writeHead(code, { 'Content-Type': 'application/json' });
  res.end(JSON.stringify(body));
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url, 'http://localhost');
  console.log(req.method, url.pathname, url.searchParams.get('uid'),
    req.headers['x-key'] === SECRET ? 'KEY_OK' : 'BAD_KEY');

  if (req.method === 'GET' && (url.pathname === '/' || url.pathname === '/health')) {
    return json(res, 200, { ok: true });
  }

  if (req.headers['x-key'] !== SECRET) return json(res, 401, { error: 'unauthorized' });

  // Register sender display name for a uid
  if (req.method === 'POST' && url.pathname === '/set-name') {
    let body = '';
    req.on('data', c => {
      body += c;
      if (body.length > 10000) req.destroy();
    });
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        const uid = data.uid;
        const name = data.name;
        if (typeof uid !== 'string' || typeof name !== 'string' || !uid.trim() || !name.trim()) {
          return json(res, 400, { error: 'bad body' });
        }
        userNames.set(uid.trim(), name.trim());
        console.log('NAME REGISTERED for uid', uid.trim(), '->', name.trim());
        json(res, 200, { ok: true });
      } catch (e) {
        json(res, 400, { error: 'bad json' });
      }
    });
    return;
  }

  // Register FCM token for a user
  if (req.method === 'POST' && url.pathname === '/register-token') {
    let body = '';
    req.on('data', c => {
      body += c;
      if (body.length > 10000) req.destroy();
    });
    req.on('end', () => {
      try {
        const data = JSON.parse(body);
        const uid = data.uid;
        const token = data.token;
        if (typeof uid !== 'string' || typeof token !== 'string' || !uid || !token) {
          return json(res, 400, { error: 'bad body' });
        }
        tokens.set(uid, token);
        console.log('TOKEN REGISTERED for uid', uid);
        json(res, 200, { ok: true });
      } catch (e) {
        json(res, 400, { error: 'bad json' });
      }
    });
    return;
  }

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
    while (set.size > MAX_CONN_PER_USER) {
      const oldest = set.values().next().value;
      set.delete(oldest);
      oldest.end();
    }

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
        const explicitName = data.senderName || data.fromName || data.name || '';
        if (typeof to !== 'string' || typeof from !== 'string' || typeof text !== 'string' || !to || !from || !text) {
          return json(res, 400, { error: 'bad body' });
        }
        console.log('SEND from', from, 'to', to, 'online:', clients.has(to) ? clients.get(to).size : 0);
        push(to, { from: from, text: text.slice(0, 500), ts: Date.now() }, explicitName);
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
