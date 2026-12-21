const http = require('http');
const { WebSocketServer, WebSocket } = require('ws');

const PORT = Number(process.env.PORT) || 10000;
const BUFFER_CAP = 4000;

const server = http.createServer(function (req, res) {
  res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('silentbyte relay alive\n');
});

const wss = new WebSocketServer({ server, maxPayload: 2 * 1024 * 1024 });

const backlog = [];

function pushBacklog(raw) {
  backlog.push(raw);
  if (backlog.length > BUFFER_CAP) backlog.shift();
}

function decode(raw) {
  try {
    return JSON.parse(raw.toString());
  } catch (_) {
    return null;
  }
}

wss.on('connection', function (ws) {
  ws.role = null;
  ws.isAlive = true;

  ws.on('pong', function () {
    ws.isAlive = true;
  });

  ws.on('message', function (raw) {
    const msg = decode(raw);
    if (!msg || typeof msg.type !== 'string') return;

    if (msg.type === 'panel_hello') {
      ws.role = 'panel';
      for (const item of backlog) {
        if (ws.readyState === WebSocket.OPEN) ws.send(item);
      }
      return;
    }

    if (!ws.role) {
      if (msg.type === 'agent_hello') ws.role = 'agent';
      else return;
    }

    if (ws.role === 'agent') pushBacklog(raw);

    const text = raw.toString();
    for (const peer of wss.clients) {
      if (peer === ws) continue;
      if (peer.readyState !== WebSocket.OPEN) continue;
      if (!peer.role || peer.role === ws.role) continue;
      peer.send(text);
    }
  });

  ws.on('close', function () {
    wss.clients.forEach(function (peer) {
      if (peer.role !== 'panel' || peer.readyState !== WebSocket.OPEN) return;
      peer.send(JSON.stringify({
        id: 's-' + Math.random().toString(36).slice(2),
        from: 'relay',
        type: 'agent_offline',
        payload: {}
      }));
    });
  });
});

const heartbeat = setInterval(function () {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }
    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on('close', function () {
  clearInterval(heartbeat);
});

server.listen(PORT, '0.0.0.0', function () {
  console.log('silentbyte relay listening on :' + PORT);
});
