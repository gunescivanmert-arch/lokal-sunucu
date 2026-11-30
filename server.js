const express = require('express');
const http = require('http');
const cors = require('cors');
const { Server } = require('socket.io');

const app = express();
app.use(cors());
app.get('/', (_req, res) => res.json({ status: 'ok', app: 'Lokal Realtime Server', version: '2.1' }));

const server = http.createServer(app);
const io = new Server(server, {
  cors: { origin: '*', methods: ['GET', 'POST'] },
  pingInterval: 15000,
  pingTimeout: 20000
});

const GAME_IDS = ['pong', 'connect4', 'reflex', 'tower', 'trivia', 'memory', 'rpsls', 'vibe', 'geo', 'penalty'];
const REPORT_WINDOW_MS = 24 * 60 * 60 * 1000;
const MAX_REPORTS_24H = 3;

// Ephemeral in-memory state
const waitingQueue = []; // [{ socketId, clientId, lat, lng, avatarId, recentIds, blockedIds, gameId, joinedAt }]
const privateRooms = new Map();
const activeRooms = new Map(); // roomId -> { players: [id1, id2], friendReqs: Set }
const reports24h = new Map(); // clientId -> [timestamp, ...]
const ADMIN_KEY = process.env.ADMIN_KEY || '2026LOKAL';
const feedbackList = []; // [{ id, topic, message, clientId, createdAt }]

const adminAuthFailures = new Map(); // socketId -> { count, lockedUntil }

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

// Single global server-side online population (identical for ALL users & never jumps on refresh!)
const MIN_POPULATION = 200;
const ORGANIC_CAP = 300;
let globalOrganicTarget = 234;

function getDisplayedOnlineCount() {
  const realOnline = io.engine.clientsCount;
  if (realOnline >= ORGANIC_CAP) return realOnline;
  return Math.max(MIN_POPULATION, Math.min(ORGANIC_CAP - 1, Math.max(realOnline, globalOrganicTarget)));
}

function broadcastOnlineCount() {
  io.emit('online_count', getDisplayedOnlineCount());
}

// Gentle shared organic drift every 8 seconds so all connected users see the exact same live number
setInterval(() => {
  if (io.engine.clientsCount < ORGANIC_CAP) {
    const steps = [-2, -1, 0, 0, 1, 2];
    const d = steps[Math.floor(Math.random() * steps.length)];
    globalOrganicTarget = Math.max(MIN_POPULATION, Math.min(ORGANIC_CAP - 1, globalOrganicTarget + d));
  }
  broadcastOnlineCount();
}, 8000);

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
  activeRooms.set(roomId, { players: [s1.id, s2.id], friendReqs: new Set() });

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
  broadcastOnlineCount();

  // 1. Human-first proximity + wait-time priority matchmaking
  socket.on('find_match', ({ lat, lng, avatarId = 'c1', clientId = '', recentIds = [], blockedIds = [], gameId = 'random' } = {}) => {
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
      lat,
      lng,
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
    privateRooms.set(cleanCode, { hostSocketId: socket.id, clientId, avatarId, lat, lng, createdAt: Date.now() });
  });

  socket.on('join_private_room', ({ code, avatarId = 'c1', clientId = '', lat = null, lng = null }) => {
    const entry = privateRooms.get(String(code));
    if (!entry || entry.hostSocketId === socket.id) {
      socket.emit('room_error', { message: 'Oda bulunamadı.' });
      return;
    }
    privateRooms.delete(String(code));
    const hostSocket = io.sockets.sockets.get(entry.hostSocketId);
    if (!hostSocket || !hostSocket.connected) {
      socket.emit('room_error', { message: 'Oda sahibi ayrıldı.' });
      return;
    }

    const dist = (typeof lat === 'number' && typeof entry.lat === 'number')
      ? haversineKm(lat, lng, entry.lat, entry.lng)
      : 0.5;
    pairPlayers(
      { socketId: hostSocket.id, clientId: entry.clientId, avatarId: entry.avatarId, gameId: 'random' },
      { socketId: socket.id, clientId, avatarId, gameId: 'random' },
      dist
    );
  });

  // 3. In-game moves, reactions, forfeit & friend handshake
  socket.on('game_move', ({ roomId, data } = {}) => {
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_move', data);
  });

  socket.on('send_reaction', ({ roomId, emoji } = {}) => {
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_reaction', { emoji: String(emoji || '').slice(0, 8) });
  });

  socket.on('forfeit_match', ({ roomId } = {}) => {
    if (isRoomMember(roomId, socket.id)) socket.to(roomId).emit('rival_forfeit');
  });

  socket.on('friend_request', ({ roomId } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    const room = activeRooms.get(roomId);
    room.friendReqs.add(socket.id);
    if (room.friendReqs.size >= 2) io.to(roomId).emit('friend_mutual');
    else socket.to(roomId).emit('friend_request_incoming');
  });

  // 4. Open post-game chat & in-chat game invites
  socket.on('chat_message', ({ roomId, text } = {}) => {
    if (!isRoomMember(roomId, socket.id) || !text) return;
    socket.to(roomId).emit('chat_message', { text: String(text).slice(0, 400) });
  });

  socket.on('game_invite', ({ roomId, gameId, gameTitle } = {}) => {
    if (!isRoomMember(roomId, socket.id) || !GAME_IDS.includes(gameId)) return;
    socket.to(roomId).emit('game_invite', { gameId, gameTitle: String(gameTitle || '').slice(0, 50) });
  });

  socket.on('game_invite_response', ({ roomId, gameId, accepted } = {}) => {
    if (!isRoomMember(roomId, socket.id)) return;
    socket.to(roomId).emit('game_invite_response', { gameId, accepted: Boolean(accepted) });
  });

  // 5. 24-hour 3-strike report tracking
  socket.on('report_user', ({ targetClientId }) => {
    if (!targetClientId) return;
    const now = Date.now();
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
    if (String(key).trim() !== ADMIN_KEY) {
      recordAdminFailure(socket.id);
      socket.emit('admin_auth_error', { message: 'Hatalı yönetici şifresi.' });
      return;
    }
    adminAuthFailures.delete(socket.id);
    socket.emit('admin_feedback_data', {
      feedbacks: feedbackList,
      stats: {
        realOnline: io.engine.clientsCount,
        waitingQueue: waitingQueue.length,
        activeRooms: activeRooms.size,
        privateRooms: privateRooms.size
      }
    });
  });

  socket.on('admin_delete_feedback', ({ key = '', id = '' } = {}) => {
    if (String(key).trim() !== ADMIN_KEY) return;
    const idx = feedbackList.findIndex(f => f.id === id);
    if (idx !== -1) feedbackList.splice(idx, 1);
    socket.emit('admin_feedback_data', {
      feedbacks: feedbackList,
      stats: {
        realOnline: io.engine.clientsCount,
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

  socket.on('disconnect', () => {
    const idx = waitingQueue.findIndex(p => p.socketId === socket.id);
    if (idx !== -1) waitingQueue.splice(idx, 1);
    for (const [code, entry] of privateRooms.entries()) {
      if (entry.hostSocketId === socket.id) privateRooms.delete(code);
    }
    for (const [rId, room] of activeRooms.entries()) {
      if (room.players && room.players.includes(socket.id)) {
        socket.to(rId).emit('partner_left_chat');
        activeRooms.delete(rId);
      }
    }
    adminAuthFailures.delete(socket.id);
    broadcastOnlineCount();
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
}, 10 * 60 * 1000);

const PORT = process.env.PORT || 3000;
server.listen(PORT, () => console.log(`Lokal sunucusu ${PORT} portunda çalışıyor.`));
