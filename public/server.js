'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const crypto = require('crypto');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT) || 3000;
const PUBLIC_HTML = path.join(__dirname, 'public', 'index.html');

// Room store: code -> room object
const rooms = new Map();

function generateRoomCode() {
  for (let i = 0; i < 50; i++) {
    const code = String(Math.floor(100000 + Math.random() * 900000));
    if (!rooms.has(code)) return code;
  }
  return String(Date.now()).slice(-6);
}

function generateToken() {
  return crypto.randomBytes(12).toString('hex');
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastRoom(room, payload, excludeWs = null) {
  for (const color of ['w', 'b']) {
    const client = room.players[color]?.ws;
    if (client && client !== excludeWs && client.readyState === 1) {
      sendJson(client, payload);
    }
  }
}

// Cleanup stale rooms every 10 minutes
setInterval(() => {
  const now = Date.now();
  for (const [code, room] of rooms.entries()) {
    const bothClosed =
      (!room.players.w || room.players.w.ws?.readyState !== 1) &&
      (!room.players.b || room.players.b.ws?.readyState !== 1);
    if (bothClosed && now - room.updatedAt > 2 * 60 * 60 * 1000) {
      rooms.delete(code);
    }
  }
}, 10 * 60 * 1000);

const server = http.createServer((req, res) => {
  const urlPath = (req.url || '/').split('?')[0];
  if (urlPath === '/' || urlPath === '/index.html') {
    fs.readFile(PUBLIC_HTML, 'utf8', (err, html) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('Failed to load index.html');
        return;
      }
      res.writeHead(200, { 'Content-Type': 'text/html; charset=utf-8' });
      res.end(html);
    });
    return;
  }

  if (urlPath === '/health') {
    res.writeHead(200, { 'Content-Type': 'application/json' });
    res.end(JSON.stringify({ ok: true, rooms: rooms.size }));
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

const wss = new WebSocketServer({ server });

wss.on('connection', (ws) => {
  ws._roomCode = null;
  ws._color = null;

  ws.on('message', (raw) => {
    let msg;
    try {
      msg = JSON.parse(String(raw));
    } catch (e) {
      return;
    }

    if (msg.type === 'ping') {
      sendJson(ws, { type: 'pong' });
      return;
    }

    if (msg.type === 'create_room') {
      const code = generateRoomCode();
      const token = generateToken();
      const timeConfig = {
        base: Number(msg.base) || 0,
        inc: Number(msg.inc) || 0
      };
      const room = {
        code,
        timeConfig,
        players: {
          w: { token, ws },
          b: null
        },
        moves: [],
        gameOver: false,
        resultText: '',
        updatedAt: Date.now()
      };
      rooms.set(code, room);
      ws._roomCode = code;
      ws._color = 'w';

      sendJson(ws, {
        type: 'room_created',
        roomCode: code,
        color: 'w',
        token,
        timeConfig
      });
      return;
    }

    if (msg.type === 'join_room') {
      const code = String(msg.roomCode || '').trim();
      const room = rooms.get(code);
      if (!room) {
        sendJson(ws, { type: 'error', message: '未找到该房间验证码，请检查后重试' });
        return;
      }

      // Reconnect check
      if (msg.token) {
        for (const c of ['w', 'b']) {
          if (room.players[c] && room.players[c].token === msg.token) {
            room.players[c].ws = ws;
            room.updatedAt = Date.now();
            ws._roomCode = code;
            ws._color = c;
            sendJson(ws, {
              type: 'reconnected',
              roomCode: code,
              color: c,
              token: msg.token,
              timeConfig: room.timeConfig,
              moves: room.moves,
              gameOver: room.gameOver,
              resultText: room.resultText,
              opponentConnected: Boolean(room.players[c === 'w' ? 'b' : 'w']?.ws?.readyState === 1)
            });
            broadcastRoom(room, { type: 'opponent_status', connected: true }, ws);
            return;
          }
        }
      }

      if (room.players.b && room.players.b.ws?.readyState === 1) {
        sendJson(ws, { type: 'error', message: '该房间已满（已有两位玩家）' });
        return;
      }

      const token = generateToken();
      room.players.b = { token, ws };
      room.updatedAt = Date.now();
      ws._roomCode = code;
      ws._color = 'b';

      sendJson(ws, {
        type: 'room_joined',
        roomCode: code,
        color: 'b',
        token,
        timeConfig: room.timeConfig,
        moves: room.moves
      });

      broadcastRoom(room, {
        type: 'room_ready',
        roomCode: code,
        timeConfig: room.timeConfig
      });
      return;
    }

    const room = ws._roomCode ? rooms.get(ws._roomCode) : null;
    if (!room) return;
    room.updatedAt = Date.now();

    if (msg.type === 'move') {
      const moveObj = {
        fromR: msg.fromR,
        fromC: msg.fromC,
        toR: msg.toR,
        toC: msg.toC,
        promo: msg.promo || null,
        color: ws._color
      };
      room.moves.push(moveObj);
      broadcastRoom(room, { type: 'opponent_move', move: moveObj }, ws);
      return;
    }

    if (msg.type === 'game_over') {
      room.gameOver = true;
      room.resultText = String(msg.resultText || '对局结束');
      return;
    }

    if (msg.type === 'offer_draw') {
      broadcastRoom(room, { type: 'draw_offered', from: ws._color }, ws);
      return;
    }

    if (msg.type === 'draw_response') {
      if (msg.accepted) {
        room.gameOver = true;
        room.resultText = '双方协议和棋';
      }
      broadcastRoom(room, { type: 'draw_result', accepted: Boolean(msg.accepted) }, ws);
      return;
    }

    if (msg.type === 'resign') {
      room.gameOver = true;
      const loser = ws._color === 'w' ? '白方' : '黑方';
      const winner = ws._color === 'w' ? '黑方' : '白方';
      room.resultText = `${loser}认输 · ${winner}获胜`;
      broadcastRoom(room, { type: 'opponent_resigned', color: ws._color }, ws);
      return;
    }

    if (msg.type === 'rematch_request') {
      broadcastRoom(room, { type: 'rematch_offered', from: ws._color }, ws);
      return;
    }

    if (msg.type === 'rematch_accept') {
      // Swap colors for rematch
      const oldW = room.players.w;
      const oldB = room.players.b;
      room.players.w = oldB;
      room.players.b = oldW;
      if (room.players.w?.ws) room.players.w.ws._color = 'w';
      if (room.players.b?.ws) room.players.b.ws._color = 'b';
      room.moves = [];
      room.gameOver = false;
      room.resultText = '';

      if (room.players.w?.ws) {
        sendJson(room.players.w.ws, { type: 'rematch_started', color: 'w', timeConfig: room.timeConfig });
      }
      if (room.players.b?.ws) {
        sendJson(room.players.b.ws, { type: 'rematch_started', color: 'b', timeConfig: room.timeConfig });
      }
    }
  });

  ws.on('close', () => {
    const room = ws._roomCode ? rooms.get(ws._roomCode) : null;
    if (room) {
      broadcastRoom(room, { type: 'opponent_status', connected: false }, ws);
    }
  });
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`\n♟️  国际象棋房间服务器已启动:`);
  console.log(`   本机访问: http://localhost:${PORT}`);
  const nets = os.networkInterfaces();
  for (const name of Object.keys(nets)) {
    for (const net of nets[name] || []) {
      if (net.family === 'IPv4' && !net.internal) {
        console.log(`   局域网访问: http://${net.address}:${PORT}`);
      }
    }
  }
  console.log('');
});
