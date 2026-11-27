const http = require('http');
const fs = require('fs');
const path = require('path');
const { WebSocketServer } = require('ws');

const PORT = process.env.PORT || 3000;
const rooms = new Map();
const LINES = [[0,1,2],[3,4,5],[6,7,8],[0,3,6],[1,4,7],[2,5,8],[0,4,8],[2,4,6]];

const server = http.createServer((req, res) => {
  if (req.url === '/healthz') { res.end('ok'); return; }
  const f = req.url.split('?')[0] === '/' ? 'index.html' : null;
  if (!f) { res.writeHead(404); res.end('not found'); return; }
  res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
  fs.createReadStream(path.join(__dirname, f)).pipe(res);
});
const wss = new WebSocketServer({ server });

function code() {
  const a = 'ABCDEFGHJKLMNPQRSTUVWXYZ';
  let c;
  do { c = Array.from({ length: 4 }, () => a[Math.floor(Math.random() * a.length)]).join(''); } while (rooms.has(c));
  return c;
}
function winner(b) {
  for (const l of LINES) if (b[l[0]] && b[l[0]] === b[l[1]] && b[l[0]] === b[l[2]]) return { w: b[l[0]], line: l };
  return null;
}
function send(ws, o) { if (ws.readyState === 1) ws.send(JSON.stringify(o)); }
function state(room) {
  const r = winner(room.board);
  return { type: 'state', code: room.code, board: room.board, turn: room.turn,
    players: ['X', 'O'].map(s => !!room.players[s]), winner: r ? r.w : null, line: r ? r.line : null,
    draw: !r && room.board.every(Boolean), scores: room.scores };
}
function broadcast(room) {
  const s = state(room);
  for (const sym of ['X', 'O']) if (room.players[sym]) send(room.players[sym], { ...s, you: sym });
}
function reset(room) { room.board = Array(9).fill(null); room.turn = 'X'; }

wss.on('connection', ws => {
  ws.on('message', raw => {
    let m; try { m = JSON.parse(raw); } catch { return; }
    if (m.type === 'create') {
      const room = { code: code(), board: Array(9).fill(null), turn: 'X', players: { X: ws, O: null }, scores: { X: 0, O: 0, draws: 0 } };
      rooms.set(room.code, room); ws.room = room; ws.sym = 'X'; broadcast(room);
    } else if (m.type === 'join') {
      const room = rooms.get(String(m.code || '').toUpperCase().trim());
      if (!room) return send(ws, { type: 'error', msg: 'Room not found' });
      const sym = !room.players.X ? 'X' : !room.players.O ? 'O' : null;
      if (!sym) return send(ws, { type: 'error', msg: 'Room is full' });
      room.players[sym] = ws; ws.room = room; ws.sym = sym; broadcast(room);
    } else if (m.type === 'move' && ws.room) {
      const room = ws.room;
      if (!room.players.X || !room.players.O) return;
      if (winner(room.board) || room.board.every(Boolean)) return;
      if (room.turn !== ws.sym || !Number.isInteger(m.i) || m.i < 0 || m.i > 8 || room.board[m.i]) return;
      room.board[m.i] = ws.sym; room.turn = ws.sym === 'X' ? 'O' : 'X';
      const r = winner(room.board);
      if (r) room.scores[r.w]++; else if (room.board.every(Boolean)) room.scores.draws++;
      broadcast(room);
    } else if (m.type === 'rematch' && ws.room) {
      const room = ws.room;
      if (winner(room.board) || room.board.every(Boolean)) { reset(room); broadcast(room); }
    }
  });
  ws.on('close', () => {
    const room = ws.room; if (!room) return;
    room.players[ws.sym] = null;
    if (!room.players.X && !room.players.O) rooms.delete(room.code);
    else { reset(room); broadcast(room); }
  });
});
setInterval(() => wss.clients.forEach(c => c.readyState === 1 && c.ping()), 25000);
server.listen(PORT, () => console.log('XO on', PORT));
