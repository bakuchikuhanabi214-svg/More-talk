// しごトーク : 卒年別の匿名就活チャット（全体チャット＋1対1） + history DMs
// Cloudflare Workers + Durable Object (WebSocket Hibernation)

const LABELS = ['A', 'B', 'C', 'D', 'E', 'F'];
const MIN_SIZE = 2;
const MAX_SIZE = 5;
const MAX_TEXT = 300;
const MIN_INTERVAL_MS = 400;
const DM_INTERVAL_MS = 800;
const INBOX_MAX = 50;                    // 相手がオフライン中に溜められる最大件数
const INBOX_TTL_MS = 7 * 24 * 3600 * 1000; // 7日で破棄
const HEX32 = /^[a-f0-9]{32}$/;
const HEX64 = /^[a-f0-9]{64}$/;
const FORCED_NEED = 3;                    // 強制マッチ：全員がこの回数話すまで退出不可
const MEDIA_MAX_CHARS = 700 * 1024;       // 写真・ボイスの最大サイズ（base64文字数）
const MEDIA_INTERVAL_MS = 3000;
const IMAGE_MIME = ['image/jpeg', 'image/webp', 'image/png'];
const AUDIO_MIME = /^audio\/(webm|ogg|mp4|mpeg|aac)(;.*)?$/;
const LOBBY_BACKLOG = 30;                 // 全体チャット：新しく入った人に見せる直近の件数（メモリのみ）
const LOBBY_INTERVAL_MS = 2000;
const LOBBY_MUTE_REPORTS = 3;             // 別々の3人から通報されたら全体チャットで発言停止
const GRADS = ['27', '28', '29', '30', 'ki'];                       // ki = 既卒・第二新卒
const SCHOOLS = ['univ', 'grad', 'junior', 'voc', 'kosen', 'high'];
const BUNRI = ['bun', 'ri', 'other'];
const INDUSTRIES = ['it', 'maker', 'shosha', 'finance', 'consul', 'media', 'retail', 'infra', 'medical', 'public', 'other', 'undecided'];
const TOPICS = ['chat', 'es', 'industry', 'offer', 'worry'];

// プロフィールの検証（不正な値は空にする）
function cleanProfile(p) {
  p = p && typeof p === 'object' ? p : {};
  const name = String(p.name || '')
    .replace(/[\u0000-\u001f\u007f-\u009f\u200b-\u200f\u202a-\u202e\u2066-\u2069]/g, '')
    .replace(/\s+/g, ' ').trim().slice(0, 12);
  const grad = GRADS.includes(p.grad) ? p.grad : '';
  const school = SCHOOLS.includes(p.school) ? p.school : '';
  const bunri = BUNRI.includes(p.bunri) ? p.bunri : '';
  const ind = INDUSTRIES.includes(p.ind) ? p.ind : '';
  return { name, grad, school, bunri, ind };
}
// 全体チャットの部屋：「卒年:話題」
function cleanRoom(grad, topic) {
  if (!GRADS.includes(grad)) return '';
  return TOPICS.includes(topic) ? `${grad}:${topic}` : '';
}

export default {
  async fetch(req, env) {
    const url = new URL(req.url);
    if (url.pathname === '/ws') {
      if (req.headers.get('Upgrade') !== 'websocket') {
        return new Response('Expected WebSocket', { status: 426 });
      }
      const country = (req.cf && req.cf.country) || 'XX';
      const stub = env.MATCHER.get(env.MATCHER.idFromName('main'));
      const fwd = new Request(req);
      fwd.headers.set('x-country', country);
      return stub.fetch(fwd);
    }
    return env.ASSETS.fetch(req);
  },
};

async function sha256hex(s) {
  const buf = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s));
  return [...new Uint8Array(buf)].map(b => b.toString(16).padStart(2, '0')).join('');
}

export class Matcher {
  constructor(state, env) {
    this.state = state;
    this.env = env;
    // 全体チャットの直近ログと通報数はメモリだけに置く（保存しない・再起動で消える）
    this.lobbyLogs = new Map();      // 部屋 -> 直近ログ
    this.lobbyReports = new Map(); // pub -> Set(通報した人のpub)
    this.lobbySeq = 0;
  }

  async fetch(req) {
    const country = req.headers.get('x-country') || 'XX';
    const pair = new WebSocketPair();
    const [client, server] = Object.values(pair);
    this.state.acceptWebSocket(server);

    const allowed = (this.env.ALLOWED_COUNTRIES || '')
      .split(',').map(s => s.trim().toUpperCase()).filter(Boolean);
    if (allowed.length && !allowed.includes(country)) {
      server.send(JSON.stringify({ t: 'error', code: 'region' }));
      server.close(1008, 'region');
      return new Response(null, { status: 101, webSocket: client });
    }

    server.serializeAttachment({ country, st: 'idle', last: 0, authed: false, pub: null });
    server.send(JSON.stringify({ t: 'hello', country }));
    this.broadcastOnline();
    return new Response(null, { status: 101, webSocket: client });
  }

  // ---------- helpers ----------
  att(ws) { return ws.deserializeAttachment() || { country: 'XX', st: 'idle', last: 0, authed: false }; }
  setAtt(ws, patch) { ws.serializeAttachment({ ...this.att(ws), ...patch }); }
  send(ws, obj) { try { ws.send(JSON.stringify(obj)); } catch (_) {} }

  broadcastOnline() {
    const all = this.state.getWebSockets();
    const n = all.length;
    for (const s of all) this.send(s, { t: 'online', n });
    this.broadcastLobbyCount();
  }

  lobbyMembers(room) { return this.state.getWebSockets().filter(s => { const a = this.att(s); return a.lobby && (!room || a.lroom === room); }); }
  // 卒年ごと・部屋ごとの人数を全員に送る
  broadcastLobbyCount() {
    const grads = {}, rooms = {};
    for (const s of this.lobbyMembers()) {
      const r = this.att(s).lroom || ''; const g = r.split(':')[0];
      grads[g] = (grads[g] || 0) + 1; rooms[r] = (rooms[r] || 0) + 1;
    }
    for (const s of this.state.getWebSockets()) this.send(s, { t: 'lobby_count', grads, rooms });
  }
  lobbyMuted(pub) { const r = this.lobbyReports.get(pub); return !!(r && r.size >= LOBBY_MUTE_REPORTS); }

  roomMembers(room, exclude) {
    return this.state.getWebSockets()
      .filter(s => s !== exclude && this.att(s).room === room)
      .sort((x, y) => this.att(x).label - this.att(y).label);
  }

  compatible(a, b) {
    if (a.pub && a.pub === b.pub) return false; // 同一人物同士はマッチさせない
    if ((a.mode || 'normal') !== (b.mode || 'normal')) return false; // 通常／強制マッチは別々に
    if (((a.prof || {}).grad || '') !== ((b.prof || {}).grad || '')) return false; // 同じ卒年どうし
    const okA = a.want === 'ANY' || a.want === b.country;
    const okB = b.want === 'ANY' || b.want === a.country;
    return okA && okB;
  }

  // ---------- auth（匿名ID：pub=公開ID / token=本人だけが知る秘密） ----------
  async auth(ws, m) {
    const pub = String(m.pub || '');
    const token = String(m.token || '');
    if (!HEX32.test(pub) || !HEX64.test(token)) { this.send(ws, { t: 'error', code: 'auth' }); return; }
    const h = await sha256hex(token);
    const key = 'tok:' + pub;
    const stored = await this.state.storage.get(key);
    if (!stored) await this.state.storage.put(key, h);
    else if (stored !== h) { this.send(ws, { t: 'error', code: 'auth' }); return; }

    this.setAtt(ws, { pub, authed: true });
    this.send(ws, { t: 'authed' });

    // オフライン中に届いたメッセージを配達
    const items = await this.state.storage.list({ prefix: `inbox:${pub}:`, limit: 100 });
    if (items.size) {
      const now = Date.now();
      const keys = [], out = [];
      for (const [k, v] of items) {
        keys.push(k);
        if (now - v.ts < INBOX_TTL_MS) out.push(v);
      }
      await this.state.storage.delete(keys);
      if (out.length) this.send(ws, { t: 'inbox', items: out });
    }
  }

  // ---------- matching ----------
  async tryMatch(ws) {
    const me = this.att(ws);
    const waiting = this.state.getWebSockets()
      .map(s => ({ s, a: this.att(s) }))
      .filter(x => x.s !== ws && x.a.st === 'wait' && x.a.size === me.size)
      .sort((x, y) => x.a.since - y.a.since);

    const group = [{ s: ws, a: me }];
    for (const cand of waiting) {
      if (group.every(g => this.compatible(g.a, cand.a))) group.push(cand);
      if (group.length === me.size) break;
    }
    if (group.length < me.size) return false;

    const room = crypto.randomUUID();
    const forced = me.mode === 'forced';
    group.forEach((g, i) => this.setAtt(g.s, { st: 'room', room, label: i, said: 0, forced }));

    // 「同じ部屋で話した」関係を記録（履歴DMの許可条件）
    const met = {};
    const now = Date.now();
    for (const x of group) for (const y of group) {
      if (x !== y && x.a.pub && y.a.pub) met[`met:${x.a.pub}:${y.a.pub}`] = now;
    }
    await this.state.storage.put(met);

    const members = group.map((g, i) => ({ label: LABELS[i], idx: i, country: g.a.country, pub: g.a.pub, ...(g.a.prof || {}) }));
    group.forEach((g, i) => this.send(g.s, { t: 'matched', you: i, members, forced, need: forced ? FORCED_NEED : 0 }));
    return true;
  }

  // 強制マッチで、まだ全員が規定回数話していないか
  locked(ws) {
    const a = this.att(ws);
    if (a.st !== 'room' || !a.forced) return false;
    return this.roomMembers(a.room).some(s => (this.att(s).said || 0) < FORCED_NEED);
  }
  // 会話回数をカウントし、強制マッチなら進み具合を全員に送る
  countSaid(ws) {
    const a = this.att(ws);
    this.setAtt(ws, { said: (a.said || 0) + 1 });
    if (!a.forced) return;
    const ms = this.roomMembers(a.room);
    const counts = ms.map(s => ({ who: LABELS[this.att(s).label], n: Math.min(this.att(s).said || 0, FORCED_NEED) }));
    const unlocked = counts.every(c => c.n >= FORCED_NEED);
    for (const s of ms) this.send(s, { t: 'progress', counts, need: FORCED_NEED, unlocked });
  }

  leaveRoom(ws) {
    const a = this.att(ws);
    if (a.st !== 'room') { this.setAtt(ws, { st: 'idle' }); return; }
    const room = a.room;
    this.setAtt(ws, { st: 'idle', room: null, label: null });
    const rest = this.roomMembers(room, ws);
    if (rest.length < 2) {
      for (const s of rest) {
        this.setAtt(s, { st: 'idle', room: null, label: null });
        this.send(s, { t: 'ended', who: LABELS[a.label] });
      }
    } else {
      for (const s of rest) this.send(s, { t: 'left', who: LABELS[a.label], remaining: rest.length });
    }
  }

  // ---------- DM ----------
  async dm(ws, a, m) {
    const to = String(m.to || '');
    const text = String(m.text || '').trim().slice(0, MAX_TEXT);
    const fail = reason => this.send(ws, { t: 'dm_fail', to, reason });
    if (!HEX32.test(to) || !text) return fail('bad');

    const now = Date.now();
    if (now - (a.lastDm || 0) < DM_INTERVAL_MS) return fail('rate');
    this.setAtt(ws, { lastDm: now });

    const [met, blocked] = await Promise.all([
      this.state.storage.get(`met:${a.pub}:${to}`),
      this.state.storage.get(`blk:${to}:${a.pub}`),
    ]);
    if (!met) return fail('notmet');
    // ブロックされている場合は送信者には成功に見せて黙って破棄
    if (blocked) return this.send(ws, { t: 'dm_ok', to, text, ts: now });

    const msg = { from: a.pub, text, ts: now };
    const targets = this.state.getWebSockets().filter(s => s !== ws && this.att(s).pub === to);
    if (targets.length) {
      for (const s of targets) this.send(s, { t: 'dm', ...msg });
    } else {
      const existing = await this.state.storage.list({ prefix: `inbox:${to}:`, limit: INBOX_MAX });
      if (existing.size >= INBOX_MAX) return fail('full');
      const rand = crypto.randomUUID().slice(0, 8);
      await this.state.storage.put(`inbox:${to}:${String(now).padStart(13, '0')}:${rand}`, msg);
    }
    this.send(ws, { t: 'dm_ok', to, text, ts: now });
  }

  // ---------- hibernation handlers ----------
  async webSocketMessage(ws, raw) {
    if (typeof raw !== 'string' || raw.length > MEDIA_MAX_CHARS + 2000) return;
    if (raw.length > 2000 && !raw.startsWith('{"t":"media"')) return;
    let m;
    try { m = JSON.parse(raw); } catch (_) { return; }

    if (m.t === 'auth') { await this.auth(ws, m); return; }
    const a = this.att(ws);
    if (!a.authed) return;

    if (m.t === 'join') {
      if (a.st === 'room') this.leaveRoom(ws);
      const size = Math.min(MAX_SIZE, Math.max(MIN_SIZE, parseInt(m.size, 10) || 2));
      let want = String(m.want || 'ANY').toUpperCase();
      if (want === 'SAME') want = a.country;
      else if (want !== 'ANY' && !/^[A-Z]{2}$/.test(want)) want = 'ANY';
      const mode = m.mode === 'forced' ? 'forced' : 'normal';
      this.setAtt(ws, { st: 'wait', size, want, mode, since: Date.now(), prof: cleanProfile(m.prof) });
      this.send(ws, { t: 'waiting' });
      await this.tryMatch(ws);
      return;
    }

    if (m.t === 'cancel') {
      if (a.st === 'wait') this.setAtt(ws, { st: 'idle' });
      return;
    }

    if (m.t === 'leave') {
      // 強制マッチ中は退出できない（ただし「通報して退出」は常に可能）
      if (!m.report && this.locked(ws)) { this.send(ws, { t: 'locked' }); return; }
      if (m.report && a.st === 'room') {
        // 通報：同じ部屋の相手をブロックして、履歴からのメッセージも届かないようにする
        const put = {};
        for (const s of this.roomMembers(a.room, ws)) { const o = this.att(s); if (o.pub) put[`blk:${a.pub}:${o.pub}`] = Date.now(); }
        if (Object.keys(put).length) await this.state.storage.put(put);
      }
      this.leaveRoom(ws);
      return;
    }

    // 入力中の通知（保存せず、同じ部屋の他の人に中継するだけ）
    if (m.t === 'typing' && a.st === 'room') {
      const now = Date.now();
      if (now - (a.lastTyping || 0) < 1000) return;
      this.setAtt(ws, { lastTyping: now });
      for (const s of this.roomMembers(a.room, ws)) this.send(s, { t: 'typing', from: a.label });
      return;
    }

    if (m.t === 'msg' && a.st === 'room') {
      const now = Date.now();
      if (now - (a.last || 0) < MIN_INTERVAL_MS) return;
      const text = String(m.text || '').trim().slice(0, MAX_TEXT);
      if (!text) return;
      this.setAtt(ws, { last: now });
      const out = { t: 'msg', from: a.label, text };
      for (const s of this.roomMembers(a.room)) this.send(s, out);
      this.countSaid(ws);
      return;
    }

    // 写真・ボイスメッセージ（中継するだけで保存しない）
    if (m.t === 'media' && a.st === 'room') {
      const now = Date.now();
      if (now - (a.lastMedia || 0) < MEDIA_INTERVAL_MS) return this.send(ws, { t: 'media_fail', reason: 'rate' });
      const kind = m.kind === 'image' ? 'image' : m.kind === 'audio' ? 'audio' : '';
      const mime = String(m.mime || '');
      const data = String(m.data || '');
      const okMime = kind === 'image' ? IMAGE_MIME.includes(mime) : kind === 'audio' ? AUDIO_MIME.test(mime) : false;
      if (!okMime || !data || data.length > MEDIA_MAX_CHARS || !/^[A-Za-z0-9+/=]+$/.test(data)) {
        return this.send(ws, { t: 'media_fail', reason: 'bad' });
      }
      const dur = kind === 'audio' ? Math.min(60, Math.max(0, Number(m.dur) || 0)) : 0;
      this.setAtt(ws, { lastMedia: now });
      const out = JSON.stringify({ t: 'media', from: a.label, kind, mime, data, dur });
      for (const s of this.roomMembers(a.room)) { try { s.send(out); } catch (_) {} }
      if (kind === 'audio') this.countSaid(ws);
      return;
    }

    if (m.t === 'dm') { await this.dm(ws, a, m); return; }

    // ---------- 全体チャット ----------
    if (m.t === 'lobby_join') {
      const lprof = cleanProfile(m.prof);
      const lroom = cleanRoom(lprof.grad, m.topic);
      if (!lroom) return this.send(ws, { t: 'lobby_fail', reason: 'room' });
      this.setAtt(ws, { lobby: true, lprof, lroom });
      const log = this.lobbyLogs.get(lroom) || [];
      this.send(ws, { t: 'lobby_hist', room: lroom, items: log.filter(x => !this.lobbyMuted(x.pub)) });
      this.broadcastLobbyCount();
      return;
    }
    if (m.t === 'lobby_leave') {
      if (a.lobby) { this.setAtt(ws, { lobby: false }); this.broadcastLobbyCount(); }
      return;
    }
    if (m.t === 'lobby_msg' && a.lobby) {
      const now = Date.now();
      if (now - (a.lastLobby || 0) < LOBBY_INTERVAL_MS) return this.send(ws, { t: 'lobby_fail', reason: 'rate' });
      if (this.lobbyMuted(a.pub)) return this.send(ws, { t: 'lobby_fail', reason: 'muted' });
      const text = String(m.text || '').trim().slice(0, 200);
      if (!text) return;
      this.setAtt(ws, { lastLobby: now });
      const p = a.lprof || {};
      const item = { id: ++this.lobbySeq, pub: a.pub, name: p.name || '', grad: p.grad || '', school: p.school || '', bunri: p.bunri || '', ind: p.ind || '', text, ts: now };
      const log = this.lobbyLogs.get(a.lroom) || [];
      log.push(item);
      if (log.length > LOBBY_BACKLOG) log.splice(0, log.length - LOBBY_BACKLOG);
      this.lobbyLogs.set(a.lroom, log);
      const out = JSON.stringify({ t: 'lobby_msg', room: a.lroom, ...item });
      for (const s of this.lobbyMembers(a.lroom)) { try { s.send(out); } catch (_) {} }
      return;
    }
    if (m.t === 'lobby_report' && HEX32.test(String(m.pub || '')) && m.pub !== a.pub) {
      const set = this.lobbyReports.get(m.pub) || new Set();
      set.add(a.pub); this.lobbyReports.set(m.pub, set);
      if (set.size === LOBBY_MUTE_REPORTS) {
        // 発言停止になった人の過去ログも消し、全員の画面からも消す
        for (const [r, log] of this.lobbyLogs) this.lobbyLogs.set(r, log.filter(x => x.pub !== m.pub));
        for (const s of this.lobbyMembers()) this.send(s, { t: 'lobby_purge', pub: m.pub });
      }
      return;
    }

    if (m.t === 'block' && HEX32.test(String(m.pub || ''))) {
      await this.state.storage.put(`blk:${a.pub}:${m.pub}`, Date.now());
      return;
    }
    if (m.t === 'unblock' && HEX32.test(String(m.pub || ''))) {
      await this.state.storage.delete(`blk:${a.pub}:${m.pub}`);
    }
  }

  async webSocketClose(ws) {
    this.leaveRoom(ws);
    this.setAtt(ws, { lobby: false });
    this.broadcastOnline();
  }

  async webSocketError(ws) {
    this.leaveRoom(ws);
    this.setAtt(ws, { lobby: false });
    this.broadcastOnline();
  }
}
