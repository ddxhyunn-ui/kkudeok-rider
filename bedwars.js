// 꾸덕꾸덕 배드워즈 온라인: 같은 방 사람들의 상태를 서로에게 전달한다. 라이더 파티와는 따로 돈다.
const { WebSocketServer } = require('ws');

const WS_PATH = '/bedwars-ws';
const MAX_ROOM = 20;            // 게임 방 하나에 들어갈 수 있는 사람 (선수 10명 + 관전)
const MAX_KEYS = 40, MAX_MSG = 16 * 1024, MAX_RATE = 150;

/* ───────── 방 ─────────
   클라이언트 → 서버: {t:'hi',id,key}  {t:'j',r}  {t:'l',r}  {t:'p',r,d}
   서버 → 클라이언트: {t:'hi'}  {t:'all',r,m:{id:상태}}  {t:'p',r,i,d}  {t:'x',r,i}  {t:'full',r}
   d에는 바뀐 항목만 들어 있다 */
const wss = new WebSocketServer({ noServer: true, maxPayload: MAX_MSG });
const rooms = new Map();        // 방 이름 -> Map(id -> { ws, state })
const users = new Map();        // id -> { ws, key }
const okRoom = (r) => r === '_all' || /^bwx-\d{4}$/.test(r);
const send = (ws, o) => { if (ws.readyState === 1 && ws.bufferedAmount < 1e6) ws.send(typeof o === 'string' ? o : JSON.stringify(o)); };

function leave(ws, r) {
  const m = rooms.get(r);
  ws.rooms.delete(r);
  if (!m || !m.has(ws.id) || m.get(ws.id).ws !== ws) return;
  m.delete(ws.id);
  if (!m.size) { rooms.delete(r); return; }
  const s = JSON.stringify({ t: 'x', r, i: ws.id });
  for (const u of m.values()) send(u.ws, s);
}

function handle(ws, d) {
  if (d.t === 'hi') {
    if (ws.id || typeof d.id !== 'string' || !/^[a-z0-9]{8,24}$/.test(d.id) || typeof d.key !== 'string' || d.key.length > 64) return;
    const old = users.get(d.id);
    if (old && old.key !== d.key) return ws.close();
    if (old) { for (const r of [...old.ws.rooms]) leave(old.ws, r); old.ws.terminate(); }
    ws.id = d.id;
    users.set(d.id, { ws, key: d.key });
    return send(ws, { t: 'hi' });
  }
  if (!ws.id || typeof d.r !== 'string' || !okRoom(d.r)) return;
  if (d.t === 'j') {
    let m = rooms.get(d.r);
    if (!m) rooms.set(d.r, m = new Map());
    if (d.r !== '_all' && m.size >= MAX_ROOM && !m.has(ws.id)) return send(ws, { t: 'full', r: d.r });
    const all = {};
    for (const [i, u] of m) if (i !== ws.id) all[i] = u.state;
    m.set(ws.id, { ws, state: {} });
    ws.rooms.add(d.r);
    send(ws, { t: 'all', r: d.r, m: all });
  } else if (d.t === 'l') leave(ws, d.r);
  else if (d.t === 'p' && d.d && typeof d.d === 'object' && !Array.isArray(d.d)) {
    const m = rooms.get(d.r), me = m && m.get(ws.id);
    if (!me) return;
    const next = Object.create(null);
    Object.assign(next, me.state, d.d);
    if (Object.keys(next).length > MAX_KEYS) return;
    me.state = next;
    const s = JSON.stringify({ t: 'p', r: d.r, i: ws.id, d: d.d });
    for (const [i, u] of m) if (i !== ws.id) send(u.ws, s);
  }
}

wss.on('connection', (ws) => {
  ws.id = null; ws.rooms = new Set(); ws.alive = true; ws.count = 0;
  ws.on('pong', () => { ws.alive = true; });
  ws.on('error', () => {});
  ws.on('message', (buf) => {
    if (++ws.count > MAX_RATE) return;
    let d; try { d = JSON.parse(buf); } catch (_) { return; }
    if (d && typeof d === 'object') handle(ws, d);
  });
  ws.on('close', () => {
    for (const r of [...ws.rooms]) leave(ws, r);
    if (ws.id && users.get(ws.id) && users.get(ws.id).ws === ws) users.delete(ws.id);
  });
});
setInterval(() => { for (const ws of wss.clients) ws.count = 0; }, 1000);
setInterval(() => { for (const ws of wss.clients) { if (!ws.alive) { ws.terminate(); continue; } ws.alive = false; ws.ping(); } }, 20000);

// 배드워즈 연결이면 받아서 true, 아니면 false
exports.upgrade = (req, socket, head) => {
  if ((req.url || '').split('?')[0] !== WS_PATH) return false;
  wss.handleUpgrade(req, socket, head, (ws) => wss.emit('connection', ws, req));
  return true;
};
