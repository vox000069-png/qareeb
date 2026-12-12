const express = require('express');
const app = express();
const http = require('http').createServer(app);
const io = require('socket.io')(http, { maxHttpBufferSize: 4000 });
app.get('/', (req, res) => res.sendFile(__dirname + '/index.html'));

let queue = [];
const reports = new Map(); // ip -> Set(reporter ips)
const banned = new Map();  // ip -> وقت انتهاء الحظر
const DAY = 86400000;
const ipOf = s => s.handshake.headers['cf-connecting-ip'] ||
  (s.handshake.headers['x-forwarded-for'] || s.handshake.address).split(',')[0].trim();
// يمنع الروابط والأرقام والحسابات لحماية الخصوصية
const unsafe = t => /(https?:|www\.|\.com|\.net|@|سناب|snap|insta|انستا|تلقرام|telegram|واتس)/i.test(t) ||
  /(?:[0-9٠-٩][\s.\-_]*){7,}/.test(t);
const count = () => io.emit('online', io.engine.clientsCount);

function leave(s) {
  queue = queue.filter(x => x !== s);
  const p = s.partner;
  if (p) { p.partner = s.partner = null; p.emit('left'); }
}
function match() {
  const now = Date.now();
  for (const a of [...queue]) {
    if (!queue.includes(a)) continue;
    const wait = now - a.since;
    const others = queue.filter(b => b !== a && b.ip !== a.ip && a.last !== b.id && b.last !== a.id);
    const b = others.find(b => b.country === a.country && b.city === a.city)
      || (wait > 5000 && others.find(b => b.country === a.country))
      || (wait > 12000 && others[0]);
    if (!b) continue;
    queue = queue.filter(x => x !== a && x !== b);
    a.partner = b; b.partner = a;
    a.emit('matched', { country: b.country, city: b.city });
    b.emit('matched', { country: a.country, city: a.city });
  }
}
setInterval(match, 1000);

io.on('connection', s => {
  s.ip = ipOf(s);
  if (banned.get(s.ip) > Date.now()) { s.emit('banned'); return s.disconnect(); }
  count();
  let sent = [];
  s.on('find', d => {
    if (!d || d.adult !== true) return;
    leave(s);
    s.country = String(d.country || '').slice(0, 30);
    s.city = String(d.city || '').slice(0, 30);
    s.since = Date.now();
    queue.push(s);
    match();
  });
  s.on('msg', t => {
    if (!s.partner || typeof t !== 'string') return;
    t = t.trim().slice(0, 500);
    const now = Date.now();
    sent = sent.filter(x => now - x < 5000);
    if (!t || sent.length >= 6) return;
    sent.push(now);
    if (unsafe(t)) return s.emit('blocked');
    s.partner.emit('msg', t);
    s.emit('mine', t);
  });
  s.on('typing', () => s.partner && s.partner.emit('typing'));
  s.on('stop', () => leave(s));
  s.on('report', () => {
    const p = s.partner;
    if (!p) return;
    const set = reports.get(p.ip) || new Set();
    reports.set(p.ip, set.add(s.ip));
    s.last = p.id;
    leave(s);
    if (set.size >= 3) { banned.set(p.ip, Date.now() + DAY); reports.delete(p.ip); p.emit('banned'); p.disconnect(); }
  });
  s.on('skip', () => { if (s.partner) s.last = s.partner.id; leave(s); });
  s.on('disconnect', () => { leave(s); count(); });
});
http.listen(process.env.PORT || 3000);
