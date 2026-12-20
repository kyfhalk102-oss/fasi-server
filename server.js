// فأسي — سيرفر الأونلاين (الخطوة 1: غرف + لاعبين). بدون أي مكتبات خارجية.
const http = require('http');
const crypto = require('crypto');

const PORT = process.env.PORT || 3000;
const TICK_MS = 50;
const MAX_PER_ROOM = 4;
const MAX_MSG = 16 * 1024;

const rooms = new Map();
let nextId = 1;

const server = http.createServer((req, res) => {
  if (req.url === '/health' || req.url === '/') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    let n = 0; for (const r of rooms.values()) n += r.players.size;
    res.end('فأسي server OK — rooms: ' + rooms.size + ' players: ' + n);
    return;
  }
  res.writeHead(404); res.end();
});

const GUID = '258EAFA5-E914-47DA-95CA-C5AB0DC85B11';

server.on('upgrade', (req, socket) => {
  const key = req.headers['sec-websocket-key'];
  if (!key || (req.headers.upgrade || '').toLowerCase() !== 'websocket') { socket.destroy(); return; }
  const accept = crypto.createHash('sha1').update(key + GUID).digest('base64');
  socket.write('HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: ' + accept + '\r\n\r\n');
  socket.setNoDelay(true);
  onConnect(socket);
});

function frame(opcode, payload) {
  const len = payload.length;
  let head;
  if (len < 126) head = Buffer.from([0x80 | opcode, len]);
  else if (len < 65536) { head = Buffer.alloc(4); head[0] = 0x80 | opcode; head[1] = 126; head.writeUInt16BE(len, 2); }
  else { head = Buffer.alloc(10); head[0] = 0x80 | opcode; head[1] = 127; head.writeBigUInt64BE(BigInt(len), 2); }
  return Buffer.concat([head, payload]);
}

function wsSend(c, obj) {
  if (c.closed) return;
  try { c.socket.write(frame(1, Buffer.from(JSON.stringify(obj)))); } catch (e) {}
}

function onConnect(socket) {
  const c = { socket, id: String(nextId++), buf: Buffer.alloc(0), frag: [], closed: false, room: null, alive: true };
  socket.on('data', d => {
    c.buf = Buffer.concat([c.buf, d]);
    if (c.buf.length > MAX_MSG * 4) return close(c);
    try { parse(c); } catch (e) { close(c); }
  });
  socket.on('close', () => close(c));
  socket.on('error', () => close(c));
  wsSend(c, { t: 'hello', id: c.id });
}

function parse(c) {
  for (;;) {
    const b = c.buf;
    if (b.length < 2) return;
    const fin = (b[0] & 0x80) !== 0, op = b[0] & 0x0f, masked = (b[1] & 0x80) !== 0;
    let len = b[1] & 0x7f, off = 2;
    if (len === 126) { if (b.length < 4) return; len = b.readUInt16BE(2); off = 4; }
    else if (len === 127) { if (b.length < 10) return; len = Number(b.readBigUInt64BE(2)); off = 10; }
    if (len > MAX_MSG) return close(c);
    const need = off + (masked ? 4 : 0) + len;
    if (b.length < need) return;
    let p = b.subarray(off + (masked ? 4 : 0), need);
    if (masked) { const m = b.subarray(off, off + 4); p = Buffer.from(p); for (let i = 0; i < p.length; i++) p[i] ^= m[i & 3]; }
    c.buf = b.subarray(need);
    if (op === 8) return close(c);
    if (op === 9) { try { c.socket.write(frame(10, p)); } catch (e) {} continue; }
    if (op === 10) { c.alive = true; continue; }
    if (op === 1 || op === 0) {
      c.frag.push(p);
      if (fin) { const txt = Buffer.concat(c.frag).toString('utf8'); c.frag = []; onMessage(c, txt); }
    }
  }
}

function close(c) {
  if (c.closed) return;
  c.closed = true;
  try { c.socket.destroy(); } catch (e) {}
  leaveRoom(c);
}

function cleanCode(s) { return String(s || '').toUpperCase().replace(/[^A-Z0-9\u0600-\u06FF]/g, '').slice(0, 12); }

function leaveRoom(c) {
  const r = c.room && rooms.get(c.room);
  if (!r) return;
  r.players.delete(c.id);
  for (const p of r.players.values()) wsSend(p.c, { t: 'left', id: c.id });
  if (r.players.size === 0) rooms.delete(c.room);
  c.room = null;
}

function onMessage(c, txt) {
  let m; try { m = JSON.parse(txt); } catch (e) { return; }
  if (m.t === 'join') {
    if (c.room) return;
    const code = cleanCode(m.room);
    if (!code) return wsSend(c, { t: 'err', msg: 'رمز الغرفة غير صالح' });
    // الإصلاح: اللعبة تتوقع أن معرّف اللاعب هو المعرّف الذي أرسله هو (m.id) وليس رقماً من السيرفر،
    // وإلا تفشل كل الأشياء الموجّهة للاعب بعينه (ضرر القدرات بين اللاعبين، المضيف، من قتل الساحر...)
    const wantId = String(m.id || '').replace(/[^A-Za-z0-9_-]/g, '').slice(0, 16);
    let r = rooms.get(code);
    if (r && wantId) { const old = r.players.get(wantId); if (old && old.c !== c) close(old.c); }
    r = rooms.get(code);
    if (!r) { r = { players: new Map(), foes: [] }; rooms.set(code, r); }
    if (r.players.size >= MAX_PER_ROOM) return wsSend(c, { t: 'err', msg: 'الغرفة ممتلئة' });
    if (wantId) c.id = wantId;
    c.room = code;
    r.players.set(c.id, { c, s: {} });
    wsSend(c, { t: 'joined', room: code, id: c.id, others: [...r.players.keys()].filter(k => k !== c.id) });
    for (const p of r.players.values()) if (p.c !== c) wsSend(p.c, { t: 'joinedOther', id: c.id });
    return;
  }
  if (m.t === 'st' && c.room) {
    const r = rooms.get(c.room); const p = r && r.players.get(c.id);
    if (p && m.s && typeof m.s === 'object') p.s = m.s;
    return;
  }
  if (m.t === 'ping') wsSend(c, { t: 'pong', ts: m.ts });
}

setInterval(() => {
  for (const r of rooms.values()) {
    if (r.players.size < 2) continue;
    const all = {};
    // الإصلاح: لا نرسل لاعباً لم يرسل حالته بعد (كانت تصل {} فاضية فتختفي شخصيته عند الطرف الثاني)
    for (const [id, p] of r.players) if (p.s && Object.keys(p.s).length) all[id] = p.s;
    const msg = { t: 'snap', p: all };
    for (const p of r.players.values()) wsSend(p.c, msg);
  }
}, TICK_MS);

setInterval(() => {
  for (const r of rooms.values()) for (const p of r.players.values()) {
    if (!p.c.alive) { close(p.c); continue; }
    p.c.alive = false;
    try { p.c.socket.write(frame(9, Buffer.alloc(0))); } catch (e) {}
  }
}, 25000);

server.listen(PORT, () => console.log('فأسي server on :' + PORT));
