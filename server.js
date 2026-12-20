const express = require('express');
const http = require('http');
const path = require('path');
const { Server } = require('socket.io');

const app = express();
const server = http.createServer(app);
const io = new Server(server, { cors: { origin: '*' } });
const PORT = process.env.PORT || 3000;

app.use(express.static(path.join(__dirname, 'public')));
app.use(express.static(__dirname));
app.get('/health', (req, res) => res.json({ ok: true, online: io.engine.clientsCount }));

// In-memory state only: resets on restart, single instance only.
const queue = [];            // socket ids waiting for a match
const partner = new Map();   // socket id -> partner socket id
const profiles = new Map();  // socket id -> profile
const blocked = new Map();   // socket id -> Set of blocked session ids
const reports = [];          // {from, against, reason, at}

function cleanProfile(p) {
  if (!p || typeof p !== 'object') return null;
  const name = String(p.name || '').trim().slice(0, 30);
  const age = parseInt(p.age, 10);
  if (!name || !Number.isFinite(age) || age < 18 || age > 99) return null;
  return {
    name,
    age,
    gender: ['male', 'female', 'other'].includes(p.gender) ? p.gender : 'other',
    district: String(p.district || '').trim().slice(0, 40),
    interests: String(p.interests || '').trim().slice(0, 120),
    avatar: String(p.avatar || '🙂').slice(0, 4),
    color: /^#[0-9a-fA-F]{6}$/.test(p.color || '') ? p.color : '#0e7490',
  };
}

function leaveQueue(id) {
  const i = queue.indexOf(id);
  if (i !== -1) queue.splice(i, 1);
}

function endPair(id, notify = true) {
  const other = partner.get(id);
  if (other) {
    partner.delete(id);
    partner.delete(other);
    if (notify) io.to(other).emit('partner-left');
  }
  leaveQueue(id);
}

function tryMatch(socket) {
  // Remove stale entries
  for (let i = queue.length - 1; i >= 0; i--) {
    if (!io.sockets.sockets.has(queue[i]) || queue[i] === socket.id) queue.splice(i, 1);
  }
  const myBlocked = blocked.get(socket.id) || new Set();
  const idx = queue.findIndex((id) => !myBlocked.has(id) && !(blocked.get(id) || new Set()).has(socket.id));
  if (idx === -1) {
    if (!queue.includes(socket.id)) queue.push(socket.id);
    socket.emit('waiting');
    return;
  }
  const otherId = queue.splice(idx, 1)[0];
  partner.set(socket.id, otherId);
  partner.set(otherId, socket.id);
  // The one who was waiting creates the WebRTC offer.
  io.to(otherId).emit('matched', { profile: profiles.get(socket.id), initiator: true });
  socket.emit('matched', { profile: profiles.get(otherId), initiator: false });
}

io.on('connection', (socket) => {
  socket.emit('online', io.engine.clientsCount);
  socket.broadcast.emit('online', io.engine.clientsCount);

  socket.on('join', (raw) => {
    const profile = cleanProfile(raw);
    if (!profile) return socket.emit('join-error', 'নাম দিন এবং বয়স ১৮ বা তার বেশি হতে হবে।');
    profiles.set(socket.id, profile);
    endPair(socket.id);
    tryMatch(socket);
  });

  socket.on('next', () => {
    if (!profiles.has(socket.id)) return;
    endPair(socket.id);
    tryMatch(socket);
  });

  socket.on('stop', () => endPair(socket.id));

  socket.on('chat', (text) => {
    const other = partner.get(socket.id);
    const msg = String(text || '').trim().slice(0, 500);
    if (other && msg) io.to(other).emit('chat', msg);
  });

  socket.on('typing', () => {
    const other = partner.get(socket.id);
    if (other) io.to(other).emit('typing');
  });

  // WebRTC signaling relay (offer / answer / ICE candidates)
  socket.on('signal', (data) => {
    const other = partner.get(socket.id);
    if (other && data && typeof data === 'object') io.to(other).emit('signal', data);
  });

  socket.on('report', (reason) => {
    const other = partner.get(socket.id);
    if (other) {
      reports.push({ from: socket.id, against: other, reason: String(reason || '').slice(0, 200), at: new Date().toISOString() });
      console.log('Report:', reports[reports.length - 1]);
    }
    socket.emit('reported');
  });

  socket.on('block', () => {
    const other = partner.get(socket.id);
    if (other) {
      if (!blocked.has(socket.id)) blocked.set(socket.id, new Set());
      blocked.get(socket.id).add(other);
    }
    endPair(socket.id);
    if (profiles.has(socket.id)) tryMatch(socket);
  });

  socket.on('disconnect', () => {
    endPair(socket.id);
    profiles.delete(socket.id);
    blocked.delete(socket.id);
    socket.broadcast.emit('online', io.engine.clientsCount);
  });
});

server.listen(PORT, () => console.log(`Adda Setu running on port ${PORT}`));
