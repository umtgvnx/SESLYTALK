const http = require('http');
const fs = require('fs');
const path = require('path');
const crypto = require('crypto');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const ADMIN_KEY = process.env.ADMIN_KEY || 'sesly-admin';
const SERVER_PASS = process.env.SERVER_PASS || '';
const INDEX_FILE = path.join(__dirname, 'dist', 'index.html');

function hashStr(v) {
  return crypto.createHash('sha256').update(String(v)).digest();
}

function safeEqual(a, b) {
  return crypto.timingSafeEqual(hashStr(a), hashStr(b));
}

function getClientIp(req) {
  const cf = req.headers['cf-connecting-ip'];
  if (cf && typeof cf === 'string') return cf.trim();
  const xff = req.headers['x-forwarded-for'];
  if (xff && typeof xff === 'string') return xff.split(',')[0].trim();
  return (req.socket.remoteAddress || '').replace(/^::ffff:/, '');
}

const rooms = [
  { id: 't-genel', name: 'genel', type: 'text', locked: false },
  { id: 't-oyun', name: 'oyun', type: 'text', locked: false },
  { id: 't-duyuru', name: 'duyuru', type: 'text', locked: false },
  { id: 'v-lobi', name: 'Lobi', type: 'voice', locked: false },
  { id: 'v-oyun', name: 'Oyun', type: 'voice', locked: false },
  { id: 'v-afk', name: 'AFK', type: 'voice', locked: false }
];

const messages = new Map();
const clients = new Map();
const bans = new Map();

function ensureMsgList(roomId) {
  if (!messages.has(roomId)) messages.set(roomId, []);
  return messages.get(roomId);
}

function serializeMessages() {
  const out = {};
  for (const r of rooms) {
    if (r.type === 'text') out[r.id] = ensureMsgList(r.id);
  }
  return out;
}

function publicUser(u) {
  return {
    id: u.id,
    name: u.name,
    color: u.color,
    isAdmin: u.isAdmin,
    voiceRoomId: u.voiceRoomId,
    muted: u.muted,
    deafened: u.deafened,
    serverMuted: u.serverMuted
  };
}

function getPublicUsers() {
  return Array.from(clients.values()).map(publicUser);
}

function send(ws, obj) {
  if (ws && ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(obj));
  }
}

function broadcast(obj, exceptWs = null) {
  const data = JSON.stringify(obj);
  for (const ws of clients.keys()) {
    if (ws !== exceptWs && ws.readyState === WebSocket.OPEN) {
      ws.send(data);
    }
  }
}

function broadcastAdmins(obj) {
  const data = JSON.stringify(obj);
  for (const [ws, u] of clients.entries()) {
    if (u.isAdmin && ws.readyState === WebSocket.OPEN) {
      ws.send(data);
    }
  }
}

function findClientById(id) {
  for (const [ws, u] of clients.entries()) {
    if (u.id === id) return { ws, user: u };
  }
  return null;
}

const server = http.createServer((req, res) => {
  const reqUrl = (req.url || '/').split('?')[0];
  if (reqUrl === '/health') {
    res.writeHead(200, { 'Content-Type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (reqUrl === '/' || reqUrl === '/index.html') {
    fs.readFile(INDEX_FILE, (err, content) => {
      if (err) {
        res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('dist/index.html bulunamadi');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(content);
    });
    return;
  }
  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not found');
});

const wss = new WebSocketServer({ server, maxPayload: 64 * 1024 });

const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', () => clearInterval(heartbeat));

wss.on('connection', (ws, req) => {
  ws.isAlive = true;
  ws.on('pong', () => { ws.isAlive = true; });

  const ip = getClientIp(req);

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString());
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'ping') {
      send(ws, { type: 'pong', ts: msg.ts });
      return;
    }

    if (msg.type === 'join') {
      if (SERVER_PASS && !safeEqual(msg.serverPass || '', SERVER_PASS)) {
        send(ws, { type: 'error', code: 'auth', message: 'Sunucu şifresi yanlış.' });
        return;
      }

      const isAdmin = Boolean(msg.adminKey) && safeEqual(msg.adminKey, ADMIN_KEY);
      if (!isAdmin && bans.has(ip)) {
        send(ws, { type: 'banned', message: 'Bu sunucudan engellendin.' });
        ws.close();
        return;
      }

      const cleanName = String(msg.name || '').trim().slice(0, 24) || 'Misafir';
      const cleanColor = /^#[0-9a-fA-F]{6}$/.test(msg.color || '') ? msg.color : '#22c55e';

      const user = {
        id: crypto.randomUUID(),
        name: cleanName,
        color: cleanColor,
        isAdmin,
        ip,
        voiceRoomId: null,
        muted: false,
        deafened: false,
        serverMuted: false
      };

      clients.set(ws, user);

      send(ws, {
        type: 'welcome',
        self: publicUser(user),
        rooms,
        users: getPublicUsers(),
        messages: serializeMessages(),
        bans: isAdmin ? Array.from(bans.values()) : []
      });
      broadcast({ type: 'user-joined', user: publicUser(user) }, ws);
      return;
    }

    const user = clients.get(ws);
    if (!user) return;

    if (msg.type === 'chat') {
      const room = rooms.find((r) => r.id === msg.roomId && r.type === 'text');
      if (!room) return;
      if (room.locked && !user.isAdmin) {
        send(ws, { type: 'error', message: 'Bu yazı kanalı kilitli.' });
        return;
      }
      const text = String(msg.text || '').trim().slice(0, 1000);
      if (!text) return;
      const entry = {
        id: crypto.randomUUID(),
        roomId: room.id,
        userId: user.id,
        name: user.name,
        color: user.color,
        isAdmin: user.isAdmin,
        text,
        ts: Date.now()
      };
      const list = ensureMsgList(room.id);
      list.push(entry);
      if (list.length > 100) list.shift();
      broadcast({ type: 'chat', message: entry });
      return;
    }

    if (msg.type === 'join-voice') {
      const room = rooms.find((r) => r.id === msg.roomId && r.type === 'voice');
      if (!room) return;
      if (room.locked && !user.isAdmin) {
        send(ws, { type: 'error', message: 'Bu ses odası kilitli.' });
        return;
      }
      if (user.voiceRoomId === room.id) return;
      if (user.voiceRoomId) {
        broadcast({ type: 'voice-peer-left', peerId: user.id, roomId: user.voiceRoomId }, ws);
      }
      const peers = [];
      for (const other of clients.values()) {
        if (other.id !== user.id && other.voiceRoomId === room.id) {
          peers.push(other.id);
        }
      }
      user.voiceRoomId = room.id;
      send(ws, { type: 'voice-joined', roomId: room.id, peers });
      broadcast({ type: 'user-updated', user: publicUser(user) });
      return;
    }

    if (msg.type === 'leave-voice') {
      if (!user.voiceRoomId) return;
      const oldRoom = user.voiceRoomId;
      user.voiceRoomId = null;
      broadcast({ type: 'voice-peer-left', peerId: user.id, roomId: oldRoom }, ws);
      broadcast({ type: 'user-updated', user: publicUser(user) });
      return;
    }

    if (msg.type === 'self-state') {
      user.muted = Boolean(msg.muted);
      user.deafened = Boolean(msg.deafened);
      broadcast({ type: 'user-updated', user: publicUser(user) });
      return;
    }

    if (msg.type === 'rtc-offer' || msg.type === 'rtc-answer' || msg.type === 'rtc-ice') {
      const target = findClientById(msg.to);
      if (!target) return;
      if (!user.voiceRoomId || target.user.voiceRoomId !== user.voiceRoomId) return;
      send(target.ws, {
        type: msg.type,
        from: user.id,
        sdp: msg.sdp,
        candidate: msg.candidate
      });
      return;
    }

    if (!user.isAdmin) {
      if (msg.type.startsWith('admin-') || msg.type === 'delete-msg') {
        send(ws, { type: 'error', message: 'Bu işlem için yönetici yetkisi gerekli.' });
      }
      return;
    }

    if (msg.type === 'delete-msg') {
      const list = messages.get(msg.roomId);
      if (!list) return;
      const idx = list.findIndex((m) => m.id === msg.msgId);
      if (idx === -1) return;
      list.splice(idx, 1);
      broadcast({ type: 'msg-deleted', roomId: msg.roomId, msgId: msg.msgId });
      return;
    }

    if (msg.type === 'admin-mute') {
      const target = findClientById(msg.targetId);
      if (!target) return;
      target.user.serverMuted = Boolean(msg.muted);
      if (target.user.serverMuted) target.user.muted = true;
      broadcast({ type: 'user-updated', user: publicUser(target.user) });
      send(target.ws, {
        type: 'info',
        message: target.user.serverMuted
          ? 'Yönetici mikrofonunu susturdu.'
          : 'Yönetici mikrofon kilidini kaldırdı.'
      });
      return;
    }

    if (msg.type === 'admin-kick-voice') {
      const target = findClientById(msg.targetId);
      if (!target || !target.user.voiceRoomId) return;
      const oldRoom = target.user.voiceRoomId;
      target.user.voiceRoomId = null;
      send(target.ws, { type: 'kicked-voice', message: 'Yönetici tarafından ses odasından çıkarıldın.' });
      broadcast({ type: 'voice-peer-left', peerId: target.user.id, roomId: oldRoom }, target.ws);
      broadcast({ type: 'user-updated', user: publicUser(target.user) });
      return;
    }

    if (msg.type === 'admin-ban') {
      const target = findClientById(msg.targetId);
      if (!target || target.user.id === user.id || target.user.isAdmin) {
        send(ws, { type: 'error', message: 'Bu kullanıcı engellenemez.' });
        return;
      }
      if (target.user.ip && target.user.ip !== user.ip) {
        bans.set(target.user.ip, {
          name: target.user.name,
          ip: target.user.ip,
          ts: Date.now()
        });
        broadcastAdmins({ type: 'bans-updated', bans: Array.from(bans.values()) });
      } else {
        send(ws, { type: 'info', message: 'Aynı IP olduğu için ban listesine eklenmedi, sunucudan atıldı.' });
      }
      send(target.ws, { type: 'banned', message: 'Yönetici tarafından sunucudan atıldın/engellendin.' });
      target.ws.close();
      return;
    }

    if (msg.type === 'admin-unban') {
      bans.delete(String(msg.ip || ''));
      broadcastAdmins({ type: 'bans-updated', bans: Array.from(bans.values()) });
      return;
    }

    if (msg.type === 'admin-create-room') {
      const type = msg.roomType === 'voice' ? 'voice' : 'text';
      const name = String(msg.name || '').trim().slice(0, 28);
      if (!name) return;
      const id = (type === 'voice' ? 'v-' : 't-') + crypto.randomBytes(4).toString('hex');
      rooms.push({ id, name, type, locked: false });
      broadcast({ type: 'rooms-updated', rooms });
      return;
    }

    if (msg.type === 'admin-delete-room') {
      const idx = rooms.findIndex((r) => r.id === msg.roomId);
      if (idx === -1) return;
      const targetRoom = rooms[idx];
      const sameTypeCount = rooms.filter((r) => r.type === targetRoom.type).length;
      if (sameTypeCount <= 1) {
        send(ws, { type: 'error', message: 'Her türde en az 1 oda kalmalı.' });
        return;
      }
      rooms.splice(idx, 1);
      messages.delete(targetRoom.id);
      if (targetRoom.type === 'voice') {
        for (const [cWs, cUser] of clients.entries()) {
          if (cUser.voiceRoomId === targetRoom.id) {
            cUser.voiceRoomId = null;
            send(cWs, { type: 'kicked-voice', message: 'Bulunduğun oda yönetici tarafından silindi.' });
            broadcast({ type: 'voice-peer-left', peerId: cUser.id, roomId: targetRoom.id }, cWs);
            broadcast({ type: 'user-updated', user: publicUser(cUser) });
          }
        }
      }
      broadcast({ type: 'rooms-updated', rooms });
      return;
    }

    if (msg.type === 'admin-toggle-lock') {
      const room = rooms.find((r) => r.id === msg.roomId);
      if (!room) return;
      room.locked = !room.locked;
      broadcast({ type: 'rooms-updated', rooms });
      return;
    }
  });

  ws.on('close', () => {
    const user = clients.get(ws);
    if (!user) return;
    if (user.voiceRoomId) {
      broadcast({ type: 'voice-peer-left', peerId: user.id, roomId: user.voiceRoomId }, ws);
    }
    clients.delete(ws);
    broadcast({ type: 'user-left', userId: user.id });
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`SESLY sunucu hazir -> http://localhost:${PORT}`);
  if (ADMIN_KEY === 'sesly-admin') {
    console.log('UYARI: Varsayilan ADMIN_KEY kullaniliyor ("sesly-admin"). ADMIN_KEY ortam degiskeniyle degistirin.');
  }
});
