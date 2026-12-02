const express = require('express');
const http = require('http');
const crypto = require('crypto');
const cors = require('cors');
const { Server } = require('socket.io');

const DEFAULT_ORIGINS = [
  'https://lokal-site.onrender.com',
  'http://localhost:3000',
  'http://localhost:5173',
  'http://127.0.0.1:5500',
  'http://127.0.0.1:8080'
];
const EXTRA_ORIGINS = (process.env.ALLOWED_ORIGINS || '').split(',').map(s => s.trim()).filter(Boolean);
const ALLOWED_ORIGINS = new Set([...DEFAULT_ORIGINS, ...EXTRA_ORIGINS]);
function checkOrigin(origin, cb) {
  if (!origin || ALLOWED_ORIGINS.has(origin)) return cb(null, true);
  return cb(new Error('CORS_NOT_ALLOWED'), false);
}

const app = express();
app.set('trust proxy', 1);
app.disable('x-powered-by');
app.use((_req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  next();
});
app.use(cors({ origin: checkOrigin, methods: ['GET', 'POST'] }));
app.get('/', (_req, res) => res.json({ status: 'ok', app: 'Lokal Realtime Server', version: '1.2' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: checkOrigin, methods: ['GET', 'POST'] },
  maxHttpBufferSize: 32 * 1024, // 32 KB packet cap against payload flooding
  pingInterval: 15000,
  pingTimeout: 20000
});

const MAX_SOCKETS_PER_IP = 8;
const connectionsByIp = new Map();
function getClientIp(socket) {
  const xff = socket.handshake.headers['x-forwarded-for'];
  if (xff) {
    const parts = String(xff).split(',').map(s => s.trim()).filter(Boolean);
    if (parts.length) return parts[parts.length - 1];
  }
  return socket.handshake.address || 'unknown';
}
io.use((socket, next) => {
  const ip = getClientIp(socket);
  const count = connectionsByIp.get(ip) || 0;
  if (count >= MAX_SOCKETS_PER_IP) return next(new Error('TOO_MANY_CONNECTIONS'));
  connectionsByIp.set(ip, count + 1);
  socket.data.clientIp = ip;
  next();
});

const GAME_IDS = ['twentyone', 'connect4', 'reflex', 'tower', 'trivia', 'memory', 'rpsls', 'vibe', 'geo', 'penalty'];
const REPORT_WINDOW_MS = 24 * 60 * 60 * 1000;
const MAX_REPORTS_24H = 3;

// Ephemeral in-memory state
const waitingQueue = []; // [{ socketId, clientId, lat, lng, avatarId, recentIds, blockedIds, gameId, joinedAt }]
const privateRooms = new Map();
const activeRooms = new Map();
const pendingDisconnects = new Map(); // key: `${roomId}:${clientId}` -> { timer, oldSocketId }
const RECONNECT_GRACE_MS = 10000; // roomId -> { players: [id1, id2], friendReqs: Set, friendDeclines: Set }
const reports24h = new Map(); // clientId -> [timestamp, ...]
const ADMIN_KEY_ENV = (process.env.ADMIN_KEY || '').trim();
const ADMIN_HASH_SALT = 'lokal_v1_admin_salt_2026';
const ADMIN_KEY_HASH_HEX = '95fb645c1ad428bf01e0642356af9e50bafcc028e3280b72e6d6b6e5dd29d00f';
function verifyAdminKey(input) {
  const clean = String(input || '').trim();
  if (!clean) return false;
  if (ADMIN_KEY_ENV) {
    const a = crypto.createHash('sha256').update(clean).digest();
    const b = crypto.createHash('sha256').update(ADMIN_KEY_ENV).digest();
    return crypto.timingSafeEqual(a, b);
  }
  const cand = crypto.createHash('sha256').update(ADMIN_HASH_SALT + ':' + clean).digest();
  const expected = Buffer.from(ADMIN_KEY_HASH_HEX, 'hex');
  return cand.length === expected.length && crypto.timingSafeEqual(cand, expected);
}
const IP_HASH_SALT = crypto.randomBytes(16).toString('hex');
function hashIp(ip) {
  if (!ip) return '';
  return crypto.createHash('sha256').update(String(ip) + IP_HASH_SALT).digest('hex').slice(0, 24);
}
const feedbackList = []; // [{ id, topic, message, clientId, createdAt }]
let maintenanceMode = false;
let activeAnnouncement = '';
let totalMatchesCreated = 0;
const serverStartedAt = Date.now();
const gamePlayCounts = Object.fromEntries(GAME_IDS.map(id => [id, 0]));
const disabledGames = new Set();
const reportDetails = new Map(); // targetClientId -> [{ reason, at }]
const reportReporters = new Map(); // targetClientId -> Map<reporterKey, timestamp>
const bannedIps24h = new Map(); // ipHash -> untilMs
const clientLastIpHash = new Map(); // clientId -> ipHash

const adminAuthFailures = new Map(); // socketId -> { count, lockedUntil }

// ---------------------------------------------------------------------------
// Real human presence: unique anonymous clientIds currently connected.
// Multiple tabs/devices of the SAME client (same localStorage clientId) share
// one entry, so a person is never counted more than once. No fabricated
// numbers: the count is derived only from live socket connections.
// ---------------------------------------------------------------------------
const presenceByClient = new Map(); // clientId -> Set<socketId>
const reportsBySocket = new Map(); // socketId -> [timestamp, ...] (bounded, see REPORTS_PER_SOCKET_MAX)

function presenceCount() {
  return presenceByClient.size;
}

let _presenceTimer = null;
function broadcastPresence() {
  if (_presenceTimer) return;
  _presenceTimer = setTimeout(() => {
    _presenceTimer = null;
    io.emit('presence_update', { online: presenceByClient.size });
  }, 900);
}

function removePresence(socketId, clientId) {
  if (!clientId) return;
  const set = presenceByClient.get(clientId);
  if (!set) return;
  set.delete(socketId);
  if (set.size === 0) {
    presenceByClient.delete(clientId);
    broadcastPresence();
  }
}

// Geo inputs may arrive as strings/NaN from modified clients: coerce to finite
// numbers or fall back to the "no geo" path so matchmaking never breaks.
function cleanCoord(v, min = -180, max = 180) {
  if (v === null || v === undefined || v === '') return null;
  const n = Number(v);
  return Number.isFinite(n) && n >= min && n <= max ? n : null;
}

const socketRates = new Map(); // socketId -> { [action]: lastMs }
function allowRate(socketId, action, minIntervalMs) {
  let rec = socketRates.get(socketId);
  if (!rec) { rec = {}; socketRates.set(socketId, rec); }
  const now = Date.now();
  if (rec[action] && now - rec[action] < minIntervalMs) return false;
  rec[action] = now;
  return true;
}

function isRoomMember(roomId, socketId) {
  if (!roomId) return false;
  const room = activeRooms.get(roomId);
  return Boolean(room && Array.isArray(room.players) && room.players.includes(socketId));
}

function checkAdminRateLimit(socketId) {
  const rec = adminAuthFailures.get(socketId);
  if (!rec) return true;
  if (Date.now() < rec.lockedUntil) return false;
  if (Date.now() >= rec.lockedUntil && rec.count >= 5) {
    adminAuthFailures.delete(socketId);
  }
  return true;
}

function recordAdminFailure(socketId) {
  const rec = adminAuthFailures.get(socketId) || { count: 0, lockedUntil: 0 };
  rec.count += 1;
  if (rec.count >= 5) rec.lockedUntil = Date.now() + 5 * 60 * 1000;
  adminAuthFailures.set(socketId, rec);
}

function haversineKm(lat1, lon1, lat2, lon2) {
  const R = 6371;
  const toRad = d => (d * Math.PI) / 180;
  const dLat = toRad(lat2 - lat1);
  const dLon = toRad(lon2 - lon1);
  const a = Math.sin(dLat / 2) ** 2 +
            Math.cos(toRad(lat1)) * Math.cos(toRad(lat2)) * Math.sin(dLon / 2) ** 2;
  return +(R * 2 * Math.atan2(Math.sqrt(a), Math.sqrt(1 - a))).toFixed(1);
}

function pruneQueue() {
  for (let i = waitingQueue.length - 1; i >= 0; i--) {
    const s = io.sockets.sockets.get(waitingQueue[i].socketId);
    if (!s || !s.connected) waitingQueue.splice(i, 1);
  }
}

function isClientBanned(clientId, ipHash = '') {
  const now = Date.now();
  if (ipHash) {
    const ipUntil = bannedIps24h.get(ipHash) || 0;
    if (ipUntil > now) return { banned: true, remMs: ipUntil - now };
    if (ipUntil) bannedIps24h.delete(ipHash);
  }
  if (!clientId) return { banned: false, remMs: 0 };
  const recent = (reports24h.get(clientId) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
  if (recent.length) reports24h.set(clientId, recent);
  else reports24h.delete(clientId);
  if (recent.length >= MAX_REPORTS_24H) {
    const oldest = Math.min(...recent);
    const remMs = Math.max(0, REPORT_WINDOW_MS - (now - oldest));
    if (ipHash) bannedIps24h.set(ipHash, now + remMs);
    return { banned: true, remMs };
  }
  return { banned: false, remMs: 0 };
}

// NOTE: the public aggregate online-user count was removed deliberately.
// It cannot be represented truthfully for every client, and a fabricated
// number would mislead users. The admin dashboard still reports the real
// connection count (io.engine.clientsCount) for the operator only.
function pairPlayers(p1, p2, distKm) {
  const s1 = io.sockets.sockets.get(p1.socketId);
  const s2 = io.sockets.sockets.get(p2.socketId);
  if (!s1 || !s1.connected || !s2 || !s2.connected) return false;

  const roomId = `room_${Date.now()}_${Math.floor(Math.random() * 9999)}`;
  const enabledPool = GAME_IDS.filter(id => !disabledGames.has(id));
  const pool = enabledPool.length ? enabledPool : GAME_IDS;
  let chosenGame = (p1.gameId && pool.includes(p1.gameId))
    ? p1.gameId
    : (p2.gameId && pool.includes(p2.gameId) ? p2.gameId : pool[Math.floor(Math.random() * pool.length)]);

  s1.join(roomId);
  s2.join(roomId);
  totalMatchesCreated += 1;
  gamePlayCounts[chosenGame] = (gamePlayCounts[chosenGame] || 0) + 1;
  activeRooms.set(roomId, { players: [s1.id, s2.id], friendReqs: new Set(), friendDeclines: new Set(), gameId: chosenGame, createdAt: Date.now() });

  s1.emit('match_found', {
    roomId, gameId: chosenGame, role: 'p1',
    rival: { id: p2.clientId || p2.socketId, nickname: 'Rakip', avatarId: p2.avatarId, distanceKm: distKm, isHuman: true }
  });
  s2.emit('match_found', {
    roomId, gameId: chosenGame, role: 'p2',
    rival: { id: p1.clientId || p1.socketId, nickname: 'Rakip', avatarId: p1.avatarId, distanceKm: distKm, isHuman: true }
  });
  return true;
}

// Wait-time prioritized, expanding-radius matchmaking sweep
function runPriorityMatchSweep() {
  pruneQueue();
  if (waitingQueue.length < 2) return;
  const now = Date.now();

  // Sort longest-waiting players FIRST so isolated players get top priority!
  waitingQueue.sort((a, b) => a.joinedAt - b.joinedAt);

  let i = 0;
  while (i < waitingQueue.length) {
    const p1 = waitingQueue[i];
    const waitSec = (now - p1.joinedAt) / 1000;
    // Expanding search radius: starts 25km, widens rapidly after 2s, becomes unlimited after 4s
    const allowedRadiusKm = waitSec < 2 ? 25 : (waitSec < 4 ? 150 : Infinity);
    const p1Blocked = new Set(p1.blockedIds || []);
    const p1Recent = new Set(p1.recentIds || []);

    let bestFreshIdx = -1, bestFreshScore = Infinity, bestFreshDist = 0;
    let bestFallbackIdx = -1, bestFallbackScore = Infinity, bestFallbackDist = 0;

    for (let j = i + 1; j < waitingQueue.length; j++) {
      const p2 = waitingQueue[j];
      if (p2.socketId === p1.socketId) continue;
      const p2Blocked = new Set(p2.blockedIds || []);
      if (p1Blocked.has(p2.clientId) || p1Blocked.has(p2.socketId)) continue;
      if (p2Blocked.has(p1.clientId) || p2Blocked.has(p1.socketId)) continue;

      const dist = (typeof p1.lat === 'number' && typeof p2.lat === 'number')
        ? haversineKm(p1.lat, p1.lng, p2.lat, p2.lng)
        : 2.4;

      const p2WaitSec = (now - p2.joinedAt) / 1000;
      const effectiveRadius = Math.max(allowedRadiusKm, p2WaitSec < 2 ? 25 : (p2WaitSec < 4 ? 150 : Infinity));
      if (dist > effectiveRadius) continue;

      // Priority score: closer distance + longer combined wait time wins!
      const score = dist - ((waitSec + p2WaitSec) * 20);
      const isRecent = p1Recent.has(p2.clientId) || p1Recent.has(p2.socketId) ||
                       (p2.recentIds || []).includes(p1.clientId);

      if (!isRecent && score < bestFreshScore) {
        bestFreshScore = score; bestFreshIdx = j; bestFreshDist = dist;
      } else if (score < bestFallbackScore) {
        bestFallbackScore = score; bestFallbackIdx = j; bestFallbackDist = dist;
      }
    }

    const chosenIdx = bestFreshIdx !== -1 ? bestFreshIdx : bestFallbackIdx;
    const chosenDist = bestFreshIdx !== -1 ? bestFreshDist : bestFallbackDist;

    if (chosenIdx !== -1) {
      const p2 = waitingQueue.splice(chosenIdx, 1)[0];
      waitingQueue.splice(i, 1);
      pairPlayers(p1, p2, chosenDist);
    } else {
      i++;
    }
  }
}

setInterval(runPriorityMatchSweep, 1000);

io.on('connection', (socket) => {

  // 0. Real human presence: each connected client registers its anonymous
  // identity; unique clientId count is broadcast on every real change.
  if (activeAnnouncement) {
    socket.emit('system_announcement', { message: activeAnnouncement, persistent: true });
  }

  socket.on('presence_hello', ({ clientId = '' } = {}) => {
    const cid = String(clientId || '').trim().slice(0, 40) || socket.id;
    socket.data.presenceClientId = cid;
    const ipH = hashIp(socket.data.clientIp);
    if (ipH && cid) clientLastIpHash.set(cid, ipH);
    if (!presenceByClient.has(cid)) {
      presenceByClient.set(cid, new Set([socket.id]));
      broadcastPresence();
    } else {
      presenceByClient.get(cid).add(socket.id);
    }
    // Newcomer learns the current count immediately.
    socket.emit('presence_update', { online: presenceByClient.size });
  });

  // 1. Human-first proximity + wait-time priority matchmaking
  socket.on('find_match', ({ lat, lng, avatarId = 'c1', clientId = '', recentIds = [], blockedIds = [], gameId = 'random' } = {}) => {
    if (!allowRate(socket.id, 'find_match', 800)) return;
    if (maintenanceMode) {
      socket.emit('match_error', { message: 'Sistem kısa bir bakım modunda, lütfen biraz sonra tekrar dene.' });
      return;
    }
    pruneQueue();
    const ipH = hashIp(socket.data.clientIp);
    if (ipH && clientId) clientLastIpHash.set(String(clientId).slice(0, 40), ipH);
    const ban = isClientBanned(clientId, ipH);
    if (ban.banned) {
      socket.emit('account_banned', { remMs: ban.remMs });
      return;
    }

    const existingIdx = waitingQueue.findIndex(p => p.socketId === socket.id || (clientId && p.clientId === clientId));
    if (existingIdx !== -1) waitingQueue.splice(existingIdx, 1);

    const boundIdList = (arr) => Array.isArray(arr)
      ? arr.slice(0, 50).map(x => String(x || '').slice(0, 40)).filter(Boolean)
      : [];
    waitingQueue.push({
      socketId: socket.id,
      clientId: String(clientId || '').slice(0, 40),
      lat: cleanCoord(lat, -90, 90),
      lng: cleanCoord(lng, -180, 180),
      avatarId: String(avatarId || 'c1').slice(0, 16),
      recentIds: boundIdList(recentIds),
      blockedIds: boundIdList(blockedIds),
      gameId: String(gameId || 'random').slice(0, 24),
      joinedAt: Date.now()
    });

    // Run immediate sweep right away
    runPriorityMatchSweep();
  });

  socket.on('cancel_match', () => {
    const idx = waitingQueue.findIndex(p => p.socketId === socket.id);
    if (idx !== -1) waitingQueue.splice(idx, 1);
  });

  // 2. Private Room Create / Join
  socket.on('create_private_room', ({ code, avatarId = 'c1', clientId = '', lat = null, lng = null } = {}) => {
    if (!allowRate(socket.id, 'priv_create', 1500)) return;
    const ban = isClientBanned(clientId, hashIp(socket.data.clientIp));
    if (ban.banned) { socket.emit('account_banned', { remMs: ban.remMs }); return; }
    for (const [oldCode, entry] of privateRooms.entries()) {
      if (entry.hostSocketId === socket.id) privateRooms.delete(oldCode);
    }
    if (privateRooms.size >= 5000) {
      socket.emit('room_error', { message: 'Sunucu şu an çok yoğun, lütfen biraz sonra tekrar dene.' });
      return;
    }
    const cleanCode = String(code || '').replace(/\D/g, '').slice(0, 6);
    if (!cleanCode) return;
    // A 4-digit code can collide with another host's live room: reject instead
    // of silently overwriting, which would strand the first host forever.
    if (privateRooms.has(cleanCode)) {
      socket.emit('room_error', { message: 'Bu oda kodu kullanımda. Yeni kod için tekrar dene.' });
      return;
    }
    privateRooms.set(cleanCode, { hostSocketId: socket.id, clientId, avatarId, lat: cleanCoord(lat, -90, 90), lng: cleanCoord(lng, -180, 180), createdAt: Date.now() });
  });

  socket.on('join_private_room', ({ code, avatarId = 'c1', clientId = '', lat = null, lng = null } = {}) => {
    if (!allowRate(socket.id, 'priv_join', 1000)) return;
    const ban = isClientBanned(clientId, hashIp(socket.data.clientIp));
    if (ban.banned) { socket.emit('account_banned', { remMs: ban.remMs }); return; }
    const entry = privateRooms.get(String(code).replace(/\D/g, ''));
    if (!entry || entry.hostSocketId === socket.id) {
      socket.emit('room_error', { message: 'Oda bulunamadı.' });
      return;
    }
    privateRooms.delete(String(code).replace(/\D/g, ''));
    const hostSocket = io.sockets.sockets.get(entry.hostSocketId);
    if (!hostSocket || !hostSocket.connected) {
      socket.emit('room_error', { message: 'Oda sahibi ayrıldı.' });
      return;
    }

    const dist = (entry.lat !== null && cleanCoord(lat) !== null)
      ? haversineKm(cleanCoord(lat, -90, 90), cleanCoord(lng, -180, 180), entry.lat, entry.lng)
      : 0.5;
    pairPlayers(
      { socketId: hostSocket.id, clientId: entry.clientId, avatarId: entry.avatarId, gameId: 'random' },
      { socketId: socket.id, clientId, avatarId, gameId: 'random' },
      dist
    );
  });

  // 3. In-game moves, reactions, forfeit & friend handshake
  socket.on('game_move', ({ roomId, data } = {}) => {
    if (!allowRate(socket.id, 'move', 16)) return;
    if (!data || typeof data !== 'object' || Array.isArray(data) || typeof data.type !== 'string') return;
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_move', data);
  });

  socket.on('send_reaction', ({ roomId, emoji } = {}) => {
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_reaction', { emoji: String(emoji || '').slice(0, 8) });
  });

  socket.on('forfeit_match', ({ roomId } = {}) => {
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_forfeit');
  });

  // In-game friendship handshake: both sides must independently approve.
  // A friend only exists after BOTH sockets have emitted friend_request,
  // and a decline resets the handshake so no one becomes friends unilaterally.
  socket.on('friend_request', ({ roomId } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    const room = activeRooms.get(roomId);
    room.friendDeclines.delete(socket.id);
    room.friendReqs.add(socket.id);
    if (room.friendReqs.size >= 2) io.to(roomId).emit('friend_mutual');
    else socket.to(roomId).emit('friend_request_incoming');
  });

  socket.on('friend_decline', ({ roomId } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    const room = activeRooms.get(roomId);
    room.friendReqs.delete(socket.id);
    room.friendDeclines.add(socket.id);
    socket.to(roomId).emit('friend_declined');
  });

  // 4. Open post-game chat, delivered ack, reactions, typing & in-chat game invites
  const ALLOWED_REACTIONS = new Set(['❤️', '😂', '🔥', '👏', '😮']);
  socket.on('chat_message', ({ roomId, text, msgId = '' } = {}) => {
    if (!isRoomMember(roomId, socket.id) || !text || !allowRate(socket.id, 'chat', 300)) return;
    const cleanText = String(text).slice(0, 400);
    const cleanId = String(msgId || '').slice(0, 40);
    socket.to(roomId).emit('chat_message', { text: cleanText, msgId: cleanId });
    if (cleanId) socket.emit('chat_delivered', { msgId: cleanId });
  });

  socket.on('chat_react', ({ roomId, msgId = '', emoji = '' } = {}) => {
    if (!isRoomMember(roomId, socket.id) || !msgId) return;
    const cleanEmoji = ALLOWED_REACTIONS.has(emoji) ? emoji : '';
    socket.to(roomId).emit('chat_react', { msgId: String(msgId).slice(0, 40), emoji: cleanEmoji });
  });

  // Real-time "Yazıyor…" indicator: stateless relay inside the room only.
  // The receiving client expires the indicator on its own timer, and the
  // sender throttles emits, so the server keeps no typing state at all.
  socket.on('chat_typing', ({ roomId, typing } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    socket.to(roomId).emit('rival_typing', { typing: Boolean(typing) });
  });

  socket.on('game_invite', ({ roomId, gameId, gameTitle } = {}) => {
    if (!isRoomMember(roomId, socket.id) || !GAME_IDS.includes(gameId)) return;
    socket.to(roomId).emit('game_invite', { gameId, gameTitle: String(gameTitle || '').slice(0, 50) });
  });

  socket.on('game_invite_response', ({ roomId, gameId, accepted } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    socket.to(roomId).emit('game_invite_response', { gameId, accepted: Boolean(accepted) });
  });

  // 5. 24-hour 3-strike report tracking (per-reporting-socket cap bounds memory
  //    and stops one socket from flooding the ledger with fake targets).
  const REPORTS_PER_SOCKET_MAX = 25;
  socket.on('report_user', ({ targetClientId, reason = 'Belirtilmedi' } = {}) => {
    const target = String(targetClientId || '').trim().slice(0, 40);
    const reporterKey = String(socket.data.presenceClientId || socket.id).trim().slice(0, 40);
    if (!target || target === reporterKey) return;
    const now = Date.now();
    const own = (reportsBySocket.get(socket.id) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
    if (own.length >= REPORTS_PER_SOCKET_MAX) return;
    const repMap = reportReporters.get(target) || new Map();
    const prevAt = repMap.get(reporterKey) || 0;
    if (now - prevAt < REPORT_WINDOW_MS) return; // Same reporter cannot count twice in 24h
    repMap.set(reporterKey, now);
    reportReporters.set(target, repMap);

    own.push(now);
    reportsBySocket.set(socket.id, own);
    const arr = (reports24h.get(target) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
    arr.push(now);
    reports24h.set(target, arr);
    if (arr.length >= MAX_REPORTS_24H) {
      const targetIpH = clientLastIpHash.get(target);
      if (targetIpH) bannedIps24h.set(targetIpH, now + REPORT_WINDOW_MS);
    }
    const det = (reportDetails.get(target) || []).filter(d => now - d.at < REPORT_WINDOW_MS);
    det.unshift({ reason: String(reason || 'Belirtilmedi').slice(0, 60), at: now });
    if (det.length > 10) det.length = 10;
    reportDetails.set(target, det);
  });

  socket.on('cancel_private_room', ({ code } = {}) => {
    if (code) {
      const entry = privateRooms.get(String(code));
      if (entry && entry.hostSocketId === socket.id) privateRooms.delete(String(code));
    } else {
      for (const [c, entry] of privateRooms.entries()) {
        if (entry.hostSocketId === socket.id) privateRooms.delete(c);
      }
    }
  });

  // 6. User Feedback & Private Admin Panel (PIN-protected on server)
  socket.on('submit_feedback', ({ topic = 'Genel', message = '', clientId = '' } = {}) => {
    if (!allowRate(socket.id, 'feedback', 15000)) return;
    const clean = String(message || '').trim().slice(0, 800);
    if (!clean) return;
    feedbackList.unshift({
      id: 'fb_' + Date.now() + '_' + Math.floor(Math.random() * 999),
      topic: String(topic || 'Genel').slice(0, 60),
      message: clean,
      clientId: String(clientId || socket.id).slice(0, 40),
      createdAt: new Date().toISOString()
    });
    if (feedbackList.length > 200) feedbackList.pop();
    socket.emit('feedback_saved', { ok: true });
  });

  function buildAdminPayload() {
    const now = Date.now();
    const rooms = [];
    for (const [roomId, r] of activeRooms.entries()) {
      rooms.push({
        roomId,
        gameId: r.gameId || 'bilinmiyor',
        playerCount: Array.isArray(r.players) ? r.players.length : 0,
        ageSec: Math.max(0, Math.round((now - (r.createdAt || now)) / 1000))
      });
      if (rooms.length >= 50) break;
    }
    const privateRoomsList = [];
    for (const [code, entry] of privateRooms.entries()) {
      privateRoomsList.push({
        code,
        ageSec: Math.max(0, Math.round((now - (entry.createdAt || now)) / 1000))
      });
      if (privateRoomsList.length >= 50) break;
    }
    const gameStats = GAME_IDS.map(id => ({
      id,
      count: gamePlayCounts[id] || 0,
      enabled: !disabledGames.has(id)
    }));
    const reports = [];
    let bannedCount = 0;
    for (const [cid, arr] of reports24h.entries()) {
      const fresh = arr.filter(ts => now - ts < REPORT_WINDOW_MS);
      if (!fresh.length) continue;
      const isBan = fresh.length >= MAX_REPORTS_24H;
      if (isBan) bannedCount += 1;
      const remMs = isBan ? Math.max(0, REPORT_WINDOW_MS - (now - Math.min(...fresh))) : 0;
      const reasons = (reportDetails.get(cid) || []).filter(d => now - d.at < REPORT_WINDOW_MS).slice(0, 5);
      reports.push({ clientId: cid, count: fresh.length, banned: isBan, remMs, reasons });
    }
    reports.sort((a, b) => b.count - a.count);
    return {
      feedbacks: feedbackList,
      rooms,
      privateRoomsList,
      gameStats,
      reports: reports.slice(0, 60),
      stats: {
        realOnline: io.engine.clientsCount,
        onlinePeople: presenceCount(),
        waitingQueue: waitingQueue.length,
        activeRooms: activeRooms.size,
        privateRooms: privateRooms.size,
        bannedCount,
        reportedTotal: reports.length,
        totalMatches: totalMatchesCreated,
        uptimeSec: Math.max(0, Math.round((now - serverStartedAt) / 1000)),
        maintenance: maintenanceMode,
        announcement: activeAnnouncement
      }
    };
  }

  function requireAdmin(key) {
    if (!checkAdminRateLimit(socket.id)) {
      socket.emit('admin_auth_error', { message: 'Çok fazla hatalı deneme. 5 dakika sonra tekrar dene.' });
      return false;
    }
    if (!verifyAdminKey(key)) {
      recordAdminFailure(socket.id);
      socket.emit('admin_auth_error', { message: 'Hatalı yönetici şifresi.' });
      return false;
    }
    adminAuthFailures.delete(socket.id);
    socketRates.delete(socket.id);
    return true;
  }

  socket.on('admin_get_feedback', ({ key = '' } = {}) => {
    if (!requireAdmin(key)) return;
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_delete_feedback', ({ key = '', id = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const idx = feedbackList.findIndex(f => f.id === id);
    if (idx !== -1) feedbackList.splice(idx, 1);
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_clear_feedbacks', ({ key = '' } = {}) => {
    if (!requireAdmin(key)) return;
    feedbackList.length = 0;
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_broadcast', ({ key = '', message = '', clear = false } = {}) => {
    if (!requireAdmin(key)) return;
    if (clear) {
      activeAnnouncement = '';
      io.emit('system_announcement', { message: '', clear: true });
    } else {
      const cleanMsg = String(message || '').trim().slice(0, 280);
      if (!cleanMsg) return;
      activeAnnouncement = cleanMsg;
      io.emit('system_announcement', { message: cleanMsg, clear: false });
    }
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_toggle_maintenance', ({ key = '' } = {}) => {
    if (!requireAdmin(key)) return;
    maintenanceMode = !maintenanceMode;
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_close_room', ({ key = '', roomId = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const room = activeRooms.get(roomId);
    if (room) {
      if (Array.isArray(room.players)) {
        room.players.forEach(pid => {
          const ps = io.sockets.sockets.get(pid);
          if (ps && ps.connected) {
            ps.emit('partner_left_chat', { reason: 'admin_closed' });
            ps.leave(roomId);
          }
        });
      }
      activeRooms.delete(roomId);
    }
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_unban_client', ({ key = '', clientId = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const cid = String(clientId || '').trim();
    if (cid) {
      reports24h.delete(cid);
      reportDetails.delete(cid);
      reportReporters.delete(cid);
      const ipH = clientLastIpHash.get(cid);
      if (ipH) bannedIps24h.delete(ipH);
    }
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_ban_client', ({ key = '', clientId = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const cid = String(clientId || '').trim();
    if (!cid) return;
    const now = Date.now();
    reports24h.set(cid, [now, now, now]);
    const sockSet = presenceByClient.get(cid);
    if (sockSet) {
      for (const sid of sockSet) {
        const ts = io.sockets.sockets.get(sid);
        if (ts && ts.connected) ts.emit('account_banned', { remMs: REPORT_WINDOW_MS });
      }
    }
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_toggle_game', ({ key = '', gameId = '' } = {}) => {
    if (!requireAdmin(key)) return;
    if (!GAME_IDS.includes(gameId)) return;
    if (disabledGames.has(gameId)) disabledGames.delete(gameId);
    else if (disabledGames.size < GAME_IDS.length - 1) disabledGames.add(gameId);
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_cancel_private_room', ({ key = '', code = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const c = String(code || '').trim();
    const entry = privateRooms.get(c);
    if (entry) {
      const hs = io.sockets.sockets.get(entry.hostSocketId);
      if (hs && hs.connected) hs.emit('room_error', { message: 'Özel oda yönetici tarafından iptal edildi.' });
      privateRooms.delete(c);
    }
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  socket.on('admin_clear_queue', ({ key = '' } = {}) => {
    if (!requireAdmin(key)) return;
    const removed = waitingQueue.splice(0, waitingQueue.length);
    removed.forEach(p => {
      const ps = io.sockets.sockets.get(p.socketId);
      if (ps && ps.connected) ps.emit('match_error', { message: 'Eşleşme kuyruğu yönetici tarafından sıfırlandı.' });
    });
    socket.emit('admin_feedback_data', buildAdminPayload());
  });

  function notifyAndCloseRoom(roomId, reason = 'chat') {
    if (!isRoomMember(roomId, socket.id)) return;
    const room = activeRooms.get(roomId);
    socket.to(roomId).emit('partner_left_chat', { reason });
    if (room && Array.isArray(room.players)) {
      room.players.forEach(pid => {
        if (pid !== socket.id) {
          const ps = io.sockets.sockets.get(pid);
          if (ps && ps.connected) {
            ps.emit('partner_left_chat', { reason });
            ps.leave(roomId);
          }
        }
      });
    }
    activeRooms.delete(roomId);
    socket.leave(roomId);
  }

  socket.on('leave_chat', ({ roomId } = {}) => notifyAndCloseRoom(roomId, 'chat'));
  socket.on('leave_match', ({ roomId } = {}) => notifyAndCloseRoom(roomId, 'match'));

  // 10-second grace reconnect: mobile lock screen / brief network blip rejoins the room cleanly
  socket.on('rejoin_room', ({ roomId = '', clientId = '' } = {}) => {
    if (!allowRate(socket.id, 'rejoin', 500)) return;
    const rId = String(roomId || '').trim().slice(0, 64);
    const cid = String(clientId || '').trim().slice(0, 40);
    if (!rId || !cid) return;
    const room = activeRooms.get(rId);
    const key = `${rId}:${cid}`;
    const pending = pendingDisconnects.get(key);
    const curIpH = hashIp(socket.data.clientIp);
    if (!room || !pending || (pending.ipHash && curIpH && pending.ipHash !== curIpH)) {
      socket.emit('rejoin_failed', { roomId: rId });
      return;
    }
    clearTimeout(pending.timer);
    pendingDisconnects.delete(key);
    const pos = room.players.indexOf(pending.oldSocketId);
    if (pos !== -1) room.players[pos] = socket.id;
    else if (!room.players.includes(socket.id)) room.players.push(socket.id);
    socket.join(rId);
    socket.emit('rejoin_ok', { roomId: rId });
    socket.to(rId).emit('partner_reconnected', { roomId: rId });
  });

  socket.on('disconnect', () => {
    const idx = waitingQueue.findIndex(p => p.socketId === socket.id);
    if (idx !== -1) waitingQueue.splice(idx, 1);
    for (const [code, entry] of privateRooms.entries()) {
      if (entry.hostSocketId === socket.id) privateRooms.delete(code);
    }
    const cid = socket.data.presenceClientId || '';
    for (const [rId, room] of activeRooms.entries()) {
      if (room.players && room.players.includes(socket.id)) {
        if (cid) {
          const key = `${rId}:${cid}`;
          socket.to(rId).emit('partner_reconnecting', { roomId: rId, graceMs: RECONNECT_GRACE_MS });
          const oldSid = socket.id;
          const timer = setTimeout(() => {
            pendingDisconnects.delete(key);
            const liveRoom = activeRooms.get(rId);
            if (liveRoom && liveRoom.players && liveRoom.players.includes(oldSid)) {
              io.to(rId).emit('partner_left_chat', { reason: 'disconnect' });
              activeRooms.delete(rId);
            }
          }, RECONNECT_GRACE_MS);
          pendingDisconnects.set(key, { timer, oldSocketId: oldSid, ipHash: hashIp(socket.data.clientIp) });
        } else {
          socket.to(rId).emit('partner_left_chat');
          activeRooms.delete(rId);
        }
      }
    }
    removePresence(socket.id, socket.data.presenceClientId);
    reportsBySocket.delete(socket.id);
    adminAuthFailures.delete(socket.id);
    socketRates.delete(socket.id);
    const ip = socket.data.clientIp;
    if (ip) {
      const rem = (connectionsByIp.get(ip) || 1) - 1;
      if (rem <= 0) connectionsByIp.delete(ip);
      else connectionsByIp.set(ip, rem);
    }
  });
});


// Periodic memory GC every 10 minutes: prune abandoned privateRooms (>15m), dead activeRooms & expired 24h reports
setInterval(() => {
  const now = Date.now();
  for (const [code, entry] of privateRooms.entries()) {
    const s = io.sockets.sockets.get(entry.hostSocketId);
    if (!s || !s.connected || (entry.createdAt && now - entry.createdAt > 15 * 60 * 1000)) {
      privateRooms.delete(code);
    }
  }
  for (const [rId, room] of activeRooms.entries()) {
    const alive = (room.players || []).some(pid => {
      const s = io.sockets.sockets.get(pid);
      return s && s.connected;
    });
    if (!alive) activeRooms.delete(rId);
  }
  for (const [cid, arr] of reports24h.entries()) {
    const fresh = arr.filter(ts => now - ts < REPORT_WINDOW_MS);
    if (fresh.length) reports24h.set(cid, fresh);
    else reports24h.delete(cid);
  }
  for (const [cid, det] of reportDetails.entries()) {
    const fresh = det.filter(d => now - d.at < REPORT_WINDOW_MS);
    if (fresh.length) reportDetails.set(cid, fresh);
    else reportDetails.delete(cid);
  }
  for (const [cid, repMap] of reportReporters.entries()) {
    for (const [rk, ts] of repMap.entries()) {
      if (now - ts >= REPORT_WINDOW_MS) repMap.delete(rk);
    }
    if (!repMap.size) reportReporters.delete(cid);
  }
  for (const [ipH, until] of bannedIps24h.entries()) {
    if (now >= until) bannedIps24h.delete(ipH);
  }
  for (const sid of socketRates.keys()) {
    if (!io.sockets.sockets.has(sid)) socketRates.delete(sid);
  }
  for (const cid of clientLastIpHash.keys()) {
    if (!presenceByClient.has(cid) && !reports24h.has(cid)) clientLastIpHash.delete(cid);
  }
}, 10 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Lokal sunucusu ${PORT} portunda çalışıyor.`));

// Testlerin sunucuyu ve tüm Socket.IO bağlantılarını düzgün kapatabilmesi için
// http server dışa açılır (shutdown: io.close tüm bağlantıları da kapatır).
module.exports = server;
module.exports.shutdown = (cb) => io.close(() => { if (cb) cb(); });
