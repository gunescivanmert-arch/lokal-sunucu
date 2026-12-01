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
app.disable('x-powered-by');
app.use((_req, res, next) => {
  res.setHeader('X-Content-Type-Options', 'nosniff');
  res.setHeader('X-Frame-Options', 'DENY');
  res.setHeader('Referrer-Policy', 'no-referrer');
  next();
});
app.use(cors({ origin: checkOrigin, methods: ['GET', 'POST'] }));
app.get('/', (_req, res) => res.json({ status: 'ok', app: 'Lokal Realtime Server', version: '2.3' }));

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
  if (xff) return String(xff).split(',')[0].trim();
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

const GAME_IDS = ['pong', 'connect4', 'reflex', 'tower', 'trivia', 'memory', 'rpsls', 'vibe', 'geo', 'penalty'];
const REPORT_WINDOW_MS = 24 * 60 * 60 * 1000;
const MAX_REPORTS_24H = 3;

// Ephemeral in-memory state
const waitingQueue = []; // [{ socketId, clientId, lat, lng, avatarId, recentIds, blockedIds, gameId, joinedAt }]
const privateRooms = new Map();
const activeRooms = new Map();
const pendingDisconnects = new Map(); // key: `${roomId}:${clientId}` -> { timer, oldSocketId }
const RECONNECT_GRACE_MS = 10000; // roomId -> { players: [id1, id2], friendReqs: Set, friendDeclines: Set }
const reports24h = new Map(); // clientId -> [timestamp, ...]
const ADMIN_KEY = process.env.ADMIN_KEY || '5056639850CmG.';
function verifyAdminKey(input) {
  const a = crypto.createHash('sha256').update(String(input || '').trim()).digest();
  const b = crypto.createHash('sha256').update(String(ADMIN_KEY)).digest();
  return crypto.timingSafeEqual(a, b);
}
const feedbackList = []; // [{ id, topic, message, clientId, createdAt }]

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
function cleanCoord(v) {
  const n = Number(v);
  return Number.isFinite(n) ? n : null;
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

function isClientBanned(clientId) {
  if (!clientId) return { banned: false, remMs: 0 };
  const now = Date.now();
  const recent = (reports24h.get(clientId) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
  reports24h.set(clientId, recent);
  if (recent.length >= MAX_REPORTS_24H) {
    const oldest = Math.min(...recent);
    return { banned: true, remMs: Math.max(0, REPORT_WINDOW_MS - (now - oldest)) };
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
  const chosenGame = (p1.gameId && GAME_IDS.includes(p1.gameId))
    ? p1.gameId
    : (p2.gameId && GAME_IDS.includes(p2.gameId) ? p2.gameId : GAME_IDS[Math.floor(Math.random() * GAME_IDS.length)]);

  s1.join(roomId);
  s2.join(roomId);
  activeRooms.set(roomId, { players: [s1.id, s2.id], friendReqs: new Set(), friendDeclines: new Set() });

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
  socket.on('presence_hello', ({ clientId = '' } = {}) => {
    const cid = String(clientId || '').trim().slice(0, 40) || socket.id;
    socket.data.presenceClientId = cid;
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
    pruneQueue();
    const ban = isClientBanned(clientId);
    if (ban.banned) {
      socket.emit('account_banned', { remMs: ban.remMs });
      return;
    }

    const existingIdx = waitingQueue.findIndex(p => p.socketId === socket.id || (clientId && p.clientId === clientId));
    if (existingIdx !== -1) waitingQueue.splice(existingIdx, 1);

    waitingQueue.push({
      socketId: socket.id,
      clientId,
      lat: cleanCoord(lat),
      lng: cleanCoord(lng),
      avatarId,
      recentIds: Array.isArray(recentIds) ? recentIds : [],
      blockedIds: Array.isArray(blockedIds) ? blockedIds : [],
      gameId,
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
    for (const [oldCode, entry] of privateRooms.entries()) {
      if (entry.hostSocketId === socket.id) privateRooms.delete(oldCode);
    }
    const cleanCode = String(code || '').replace(/\D/g, '').slice(0, 6);
    if (!cleanCode) return;
    // A 4-digit code can collide with another host's live room: reject instead
    // of silently overwriting, which would strand the first host forever.
    if (privateRooms.has(cleanCode)) {
      socket.emit('room_error', { message: 'Bu oda kodu kullanımda. Yeni kod için tekrar dene.' });
      return;
    }
    privateRooms.set(cleanCode, { hostSocketId: socket.id, clientId, avatarId, lat: cleanCoord(lat), lng: cleanCoord(lng), createdAt: Date.now() });
  });

  socket.on('join_private_room', ({ code, avatarId = 'c1', clientId = '', lat = null, lng = null } = {}) => {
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
      ? haversineKm(cleanCoord(lat), cleanCoord(lng), entry.lat, entry.lng)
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
  socket.on('report_user', ({ targetClientId }) => {
    if (!targetClientId) return;
    const now = Date.now();
    const own = (reportsBySocket.get(socket.id) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
    if (own.length >= REPORTS_PER_SOCKET_MAX) return;
    own.push(now);
    reportsBySocket.set(socket.id, own);
    const arr = (reports24h.get(targetClientId) || []).filter(ts => now - ts < REPORT_WINDOW_MS);
    arr.push(now);
    reports24h.set(targetClientId, arr);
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

  socket.on('admin_get_feedback', ({ key = '' } = {}) => {
    if (!checkAdminRateLimit(socket.id)) {
      socket.emit('admin_auth_error', { message: 'Çok fazla hatalı deneme. 5 dakika sonra tekrar dene.' });
      return;
    }
    if (!verifyAdminKey(key)) {
      recordAdminFailure(socket.id);
      socket.emit('admin_auth_error', { message: 'Hatalı yönetici şifresi.' });
      return;
    }
    adminAuthFailures.delete(socket.id);
    socketRates.delete(socket.id);
    socket.emit('admin_feedback_data', {
      feedbacks: feedbackList,
      stats: {
        realOnline: io.engine.clientsCount,
        onlinePeople: presenceCount(),
        waitingQueue: waitingQueue.length,
        activeRooms: activeRooms.size,
        privateRooms: privateRooms.size
      }
    });
  });

  socket.on('admin_delete_feedback', ({ key = '', id = '' } = {}) => {
    if (!verifyAdminKey(key)) return;
    const idx = feedbackList.findIndex(f => f.id === id);
    if (idx !== -1) feedbackList.splice(idx, 1);
    socket.emit('admin_feedback_data', {
      feedbacks: feedbackList,
      stats: {
        realOnline: io.engine.clientsCount,
        onlinePeople: presenceCount(),
        waitingQueue: waitingQueue.length,
        activeRooms: activeRooms.size,
        privateRooms: privateRooms.size
      }
    });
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
    const rId = String(roomId || '').trim();
    const cid = String(clientId || '').trim();
    if (!rId || !cid) return;
    const room = activeRooms.get(rId);
    const key = `${rId}:${cid}`;
    const pending = pendingDisconnects.get(key);
    if (!room || !pending) {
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
          pendingDisconnects.set(key, { timer, oldSocketId: oldSid });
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
  for (const sid of socketRates.keys()) {
    if (!io.sockets.sockets.has(sid)) socketRates.delete(sid);
  }
}, 10 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Lokal sunucusu ${PORT} portunda çalışıyor.`));

// Testlerin sunucuyu ve tüm Socket.IO bağlantılarını düzgün kapatabilmesi için
// http server dışa açılır (shutdown: io.close tüm bağlantıları da kapatır).
module.exports = server;
module.exports.shutdown = (cb) => io.close(() => { if (cb) cb(); });
