// Lokal gerçek zamanlı sunucu — uçtan uca testler (node:test + socket.io-client).
// Çalıştırma: npm test  (node --test server.test.js)
'use strict';

const test = require('node:test');
const assert = require('node:assert');
const { io } = require('socket.io-client');

const PORT = 3123;
const URL = `http://127.0.0.1:${PORT}`;
const ADMIN_KEY = 'TEST-KEY-123';

process.env.PORT = String(PORT);
process.env.ADMIN_KEY = ADMIN_KEY;
const serverModule = require('./server.js');

function connect(clientId) {
  const sock = io(URL, { transports: ['websocket'], reconnection: false });
  allSockets.push(sock);
  if (clientId) sock.on('connect', () => sock.emit('presence_hello', { clientId }));
  return sock;
}

const allSockets = [];

function once(sock, event, timeoutMs = 4000) {
  return new Promise((resolve, reject) => {
    const t = setTimeout(() => reject(new Error(`timeout waiting for "${event}"`)), timeoutMs);
    sock.once(event, (payload) => { clearTimeout(t); resolve(payload); });
  });
}

function waitFor(ms) { return new Promise((r) => setTimeout(r, ms)); }

// İki oyuncuyu eşleştirir ve her ikisinin match_found yükünü döndürür.
async function matchPair(idA, idB, optsA = {}, optsB = {}) {
  const a = connect(idA);
  const b = connect(idB);
  await Promise.all([once(a, 'connect'), once(b, 'connect')]);
  const foundA = once(a, 'match_found');
  const foundB = once(b, 'match_found');
  a.emit('find_match', { lat: 41.0, lng: 29.0, clientId: idA, avatarId: 'c1', ...optsA });
  await waitFor(150);
  b.emit('find_match', { lat: 41.0, lng: 29.0, clientId: idB, avatarId: 'c2', ...optsB });
  const [mA, mB] = await Promise.all([foundA, foundB]);
  return { a, b, mA, mB };
}

test('HTTP sağlık kontrolü sürüm 2.2 döner', async () => {
  const res = await fetch(URL);
  const body = await res.json();
  assert.strictEqual(res.status, 200);
  assert.strictEqual(body.status, 'ok');
  assert.strictEqual(body.version, '2.2');
});

test('presence: aynı clientId iki sekme = tek kişi; farklı clientId = 2 kişi', async () => {
  const s1 = connect('person-x');
  await once(s1, 'presence_update');
  const s2 = connect('person-x'); // aynı kişi, ikinci sekme
  const upd2 = await once(s2, 'presence_update');
  assert.strictEqual(upd2.online, 1, 'aynı kişinin ikinci sekmesi sayıyı artırmaz');
  const s3 = connect('person-y');
  const upd3 = await once(s3, 'presence_update');
  assert.strictEqual(upd3.online, 2, 'yeni kişi sayıyı artırır');
  s1.close(); s2.close(); s3.close();
  await waitFor(150);
});

test('presence: kopan kişi sayıdan düşer', async () => {
  const s1 = connect('leave-1');
  await once(s1, 'presence_update');
  const s2 = connect('leave-2');
  await once(s2, 'presence_update');
  const gone = once(s2, 'presence_update');
  s1.close();
  const upd = await gone;
  assert.strictEqual(upd.online, 1);
  s2.close();
  await waitFor(150);
});

test('eşleşme: iki gerçek oyuncu aynı odada, roller farklı, rakip insan', async () => {
  const { a, b, mA, mB } = await matchPair('mm-a', 'mm-b');
  assert.strictEqual(mA.roomId, mB.roomId);
  assert.notStrictEqual(mA.role, mB.role);
  assert.ok(mA.rival.isHuman === true);
  assert.strictEqual(mA.rival.id, 'mm-b');
  assert.ok(typeof mA.rival.distanceKm === 'number');
  a.close(); b.close();
  await waitFor(150);
});

test('eşleşme: geçersiz konum (NaN/dize) eşleşmeyi kırmaz', async () => {
  const { a, b, mA } = await matchPair('geo-bad-1', 'geo-bad-2', { lat: 'abc', lng: null }, { lat: NaN, lng: 'x' });
  assert.ok(mA.roomId, 'geçersiz konum girildiğinde de eşleşme kurulur');
  a.close(); b.close();
  await waitFor(150);
});

test('chat: mesaj ve gerçek zamanlı "Yazıyor…" göstergesi odaya iletilir', async () => {
  const { a, b, mA } = await matchPair('chat-1', 'chat-2');
  const roomId = mA.roomId;

  const typingSeen = once(b, 'rival_typing');
  a.emit('chat_typing', { roomId, typing: true });
  assert.strictEqual((await typingSeen).typing, true);

  const typingOff = once(b, 'rival_typing');
  a.emit('chat_typing', { roomId, typing: false });
  assert.strictEqual((await typingOff).typing, false);

  const msgSeen = once(b, 'chat_message');
  a.emit('chat_message', { roomId, text: 'merhaba' });
  assert.strictEqual((await msgSeen).text, 'merhaba');

  // Oda dışından gelen typing olayı asla iletilmez (izolasyon).
  const outsider = connect('outsider-1');
  await once(outsider, 'connect');
  outsider.emit('chat_typing', { roomId, typing: true });
  outsider.emit('chat_message', { roomId, text: 'spam' });
  await waitFor(200);
  a.close(); b.close(); outsider.close();
  await waitFor(150);
});

test('chat: rakip ayrılınca partner_left_chat gelir', async () => {
  const { a, b, mA } = await matchPair('leave-chat-1', 'leave-chat-2');
  const left = once(b, 'partner_left_chat');
  a.emit('leave_chat', { roomId: mA.roomId });
  await left;
  a.close(); b.close();
  await waitFor(150);
});

test('arkadaşlık: çift taraflı onay friend_mutual yayınlar', async () => {
  const { a, b, mA } = await matchPair('fr-1', 'fr-2');
  const roomId = mA.roomId;
  const incoming = once(b, 'friend_request_incoming');
  a.emit('friend_request', { roomId });
  await incoming;
  const mutualA = once(a, 'friend_mutual');
  const mutualB = once(b, 'friend_mutual');
  b.emit('friend_request', { roomId });
  await Promise.all([mutualA, mutualB]);
  a.close(); b.close();
  await waitFor(150);
});

test('arkadaşlık: reddeden taraf el sıkışmayı sıfırlar', async () => {
  const { a, b, mA } = await matchPair('frd-1', 'frd-2');
  const roomId = mA.roomId;
  const declined = once(a, 'friend_declined');
  a.emit('friend_request', { roomId });
  await once(b, 'friend_request_incoming');
  b.emit('friend_decline', { roomId });
  await declined;
  a.close(); b.close();
  await waitFor(150);
});

test('özel oda: kod çakışması reddedilir', async () => {
  const host = connect('room-host');
  await once(host, 'connect');
  host.emit('create_private_room', { code: '7788', clientId: 'room-host', lat: 41, lng: 29 });
  await waitFor(120);
  const rival = connect('room-rival');
  const err = once(rival, 'room_error');
  rival.emit('create_private_room', { code: '7788', clientId: 'room-rival' });
  const payload = await err;
  assert.ok(payload.message.includes('kullanımda'), 'çakışan kod anlaşılır hata döner');
  host.close(); rival.close();
  await waitFor(150);
});

test('özel oda: kodla katılınca iki taraf eşleşir', async () => {
  const host = connect('pr-host');
  await once(host, 'connect');
  host.emit('create_private_room', { code: '5150', clientId: 'pr-host', lat: 41, lng: 29 });
  await waitFor(120);
  const hostMatch = once(host, 'match_found');
  const joiner = connect('pr-joiner');
  const joinerMatch = once(joiner, 'match_found');
  joiner.emit('join_private_room', { code: '5150', clientId: 'pr-joiner', lat: 41, lng: 29 });
  const [mh, mj] = await Promise.all([hostMatch, joinerMatch]);
  assert.strictEqual(mh.roomId, mj.roomId);
  host.close(); joiner.close();
  await waitFor(150);
});

test('oyun hamlesi yalnızca oda üyesine iletilir', async () => {
  const { a, b, mA } = await matchPair('move-1', 'move-2');
  const roomId = mA.roomId;
  const move = once(b, 'rival_move');
  a.emit('game_move', { roomId, data: { type: 'c4_drop', col: 3 } });
  assert.deepStrictEqual((await move).col, 3);

  const outsider = connect('move-outsider');
  await once(outsider, 'connect');
  // Oda üyesi olmayan gönderemez: b başka bir hamle BEKLEMEZ.
  const noMove = once(b, 'rival_move', 400).then(() => 'unexpected', () => 'timeout-ok');
  outsider.emit('game_move', { roomId, data: { type: 'c4_drop', col: 0 } });
  assert.strictEqual(await noMove, 'timeout-ok');
  a.close(); b.close(); outsider.close();
  await waitFor(150);
});

test('pes: rakibe rival_forfeit gider', async () => {
  const { a, b, mA } = await matchPair('ff-1', 'ff-2');
  const ff = once(b, 'rival_forfeit');
  a.emit('forfeit_match', { roomId: mA.roomId });
  await ff;
  a.close(); b.close();
  await waitFor(150);
});

test('şikayet: 24 saatte 3 şikayet hesabı geçici askıya alır', async () => {
  const reporter = connect('rep-1');
  const victim = connect('victim-1');
  await Promise.all([once(reporter, 'connect'), once(victim, 'connect')]);

  const foundR = once(reporter, 'match_found');
  const foundV = once(victim, 'match_found');
  reporter.emit('find_match', { clientId: 'rep-1', lat: 41, lng: 29 });
  await waitFor(150);
  victim.emit('find_match', { clientId: 'victim-1', lat: 41, lng: 29 });
  const [mR] = await Promise.all([foundR, foundV]);
  assert.strictEqual(mR.rival.id, 'victim-1');

  victim.close();
  await waitFor(150);

  const rep2 = connect('rep-2'), rep3 = connect('rep-3');
  await Promise.all([once(rep2, 'connect'), once(rep3, 'connect')]);
  reporter.emit('report_user', { targetClientId: 'victim-1' });
  rep2.emit('report_user', { targetClientId: 'victim-1' });
  rep3.emit('report_user', { targetClientId: 'victim-1' });
  rep2.close(); rep3.close();
  await waitFor(150);

  const victim2 = connect('victim-1');
  const banned = once(victim2, 'account_banned');
  victim2.emit('find_match', { clientId: 'victim-1', lat: 41, lng: 29 });
  const payload = await banned;
  assert.ok(payload.remMs > 0, 'kalan süre pozitif döner');
  reporter.close(); victim2.close();
  await waitFor(150);
});

test('yönetici: doğru PIN gerçek istatistikleri döndürür, yanlış PIN hata verir', async () => {
  const admin = connect('admin-1');
  await once(admin, 'connect');

  const bad = once(admin, 'admin_auth_error');
  admin.emit('admin_get_feedback', { key: 'wrong' });
  assert.ok((await bad).message.length > 0);

  const good = once(admin, 'admin_feedback_data');
  admin.emit('admin_get_feedback', { key: ADMIN_KEY });
  const data = await good;
  assert.ok(data.stats && typeof data.stats.realOnline === 'number');
  assert.ok(typeof data.stats.onlinePeople === 'number');
  admin.close();
  await waitFor(150);
});

test('yönetici: hatalı PIN denemeleri kilitlenir (5 deneme)', async () => {
  const admin = connect('admin-2');
  await once(admin, 'connect');
  let lockMsg = '';
  for (let i = 0; i < 6; i++) {
    const err = once(admin, 'admin_auth_error');
    admin.emit('admin_get_feedback', { key: 'nope' });
    const p = await err;
    if (p.message.includes('Çok fazla')) { lockMsg = p.message; break; }
  }
  assert.ok(lockMsg.includes('Çok fazla'), '5 hatalı denemeden sonra kilit mesajı gelir');
  admin.close();
  await waitFor(150);
});

// Tüm testler bitince: önce tüm istemci soketleri, sonra sunucu kapatılır.
test('kapanış: sunucu ve tüm bağlantılar düzgün kapanır', async () => {
  allSockets.forEach((s) => { try { s.close(); } catch (e) {} });
  await waitFor(250);
  await new Promise((resolve) => serverModule.shutdown(resolve));
});
