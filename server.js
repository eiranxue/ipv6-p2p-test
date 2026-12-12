'use strict';

const http = require('http');
const fs = require('fs');
const path = require('path');
const os = require('os');
const { URL } = require('url');

const PORT = parseInt(process.env.PORT || '8086', 10);
const HTML_PATH = path.join(__dirname, 'index.html');

// roomName -> Map<clientId, http.ServerResponse>
const rooms = new Map();

function setCors(res) {
  res.setHeader('Access-Control-Allow-Origin', '*');
  res.setHeader('Access-Control-Allow-Methods', 'GET, POST, OPTIONS');
  res.setHeader('Access-Control-Allow-Headers', 'Content-Type');
}

function sendSse(res, event, dataObj) {
  try {
    res.write(`event: ${event}\n`);
    res.write(`data: ${JSON.stringify(dataObj)}\n\n`);
  } catch (_) {}
}

function normalizeRemoteIp(remoteAddress) {
  if (!remoteAddress) return { ip: 'unknown', family: 'unknown' };
  if (remoteAddress.startsWith('::ffff:')) {
    return { ip: remoteAddress.slice(7), family: 'IPv4' };
  }
  if (remoteAddress.includes(':')) {
    return { ip: remoteAddress, family: 'IPv6' };
  }
  return { ip: remoteAddress, family: 'IPv4' };
}

function getOrCreateRoom(name) {
  if (!rooms.has(name)) rooms.set(name, new Map());
  return rooms.get(name);
}

const server = http.createServer((req, res) => {
  setCors(res);

  if (req.method === 'OPTIONS') {
    res.writeHead(204);
    res.end();
    return;
  }

  const reqUrl = new URL(req.url, `http://${req.headers.host || 'localhost'}`);
  const pathname = reqUrl.pathname;

  // 1. 静态单页
  if (req.method === 'GET' && (pathname === '/' || pathname === '/index.html')) {
    fs.readFile(HTML_PATH, (err, content) => {
      if (err) {
        res.writeHead(500, { 'Content-Type': 'text/plain; charset=utf-8' });
        res.end('无法读取 index.html: ' + err.message);
        return;
      }
      res.writeHead(200, {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store'
      });
      res.end(content);
    });
    return;
  }

  // 2. 来源 IP 探测接口
  if (req.method === 'GET' && pathname === '/api/whoami') {
    const info = normalizeRemoteIp(req.socket.remoteAddress);
    res.writeHead(200, {
      'Content-Type': 'application/json; charset=utf-8',
      'Cache-Control': 'no-store'
    });
    res.end(JSON.stringify(info));
    return;
  }

  // 3. SSE 信令流
  if (req.method === 'GET' && pathname === '/api/signal/stream') {
    const roomName = (reqUrl.searchParams.get('room') || '').trim().slice(0, 64);
    const clientId = (reqUrl.searchParams.get('client') || '').trim().slice(0, 64);

    if (!roomName || !clientId) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: '缺少 room 或 client 参数' }));
      return;
    }

    res.writeHead(200, {
      'Content-Type': 'text/event-stream; charset=utf-8',
      'Cache-Control': 'no-cache, no-transform',
      Connection: 'keep-alive',
      'X-Accel-Buffering': 'no'
    });

    const room = getOrCreateRoom(roomName);
    const existingCount = room.size;
    room.set(clientId, res);

    const peerInfo = normalizeRemoteIp(req.socket.remoteAddress);
    console.log(`[Room:${roomName}] 客户端加入 ${clientId} (${peerInfo.family} ${peerInfo.ip})，当前人数: ${room.size}`);

    // 告知刚加入者当前人数；若房间里已有其他人，则由新加入方主动发起 Offer
    sendSse(res, 'joined', {
      room: roomName,
      peers: room.size,
      shouldOffer: existingCount >= 1
    });

    // 通知房间内其他成员
    for (const [otherId, otherRes] of room.entries()) {
      if (otherId !== clientId) {
        sendSse(otherRes, 'peer-joined', { clientId, peers: room.size });
      }
    }

    const heartbeat = setInterval(() => {
      try { res.write(': ping\n\n'); } catch (_) {}
    }, 20000);

    req.on('close', () => {
      clearInterval(heartbeat);
      room.delete(clientId);
      console.log(`[Room:${roomName}] 客户端离开 ${clientId}，剩余人数: ${room.size}`);
      if (room.size === 0) rooms.delete(roomName);
    });
    return;
  }

  // 4. 发送信令到同房间其他客户端
  if (req.method === 'POST' && pathname === '/api/signal/send') {
    const roomName = (reqUrl.searchParams.get('room') || '').trim().slice(0, 64);
    const clientId = (reqUrl.searchParams.get('client') || '').trim().slice(0, 64);
    if (!roomName || !clientId) {
      res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ error: '缺少 room 或 client 参数' }));
      return;
    }

    let body = '';
    req.on('data', (chunk) => {
      body += chunk;
      if (body.length > 256 * 1024) req.destroy();
    });
    req.on('end', () => {
      let payload;
      try {
        payload = JSON.parse(body || '{}');
      } catch (_) {
        res.writeHead(400, { 'Content-Type': 'application/json; charset=utf-8' });
        res.end(JSON.stringify({ error: '无效的 JSON 数据' }));
        return;
      }

      const room = rooms.get(roomName);
      let forwarded = 0;
      if (room) {
        for (const [otherId, otherRes] of room.entries()) {
          if (otherId !== clientId) {
            sendSse(otherRes, 'signal', payload);
            forwarded++;
          }
        }
      }

      res.writeHead(200, { 'Content-Type': 'application/json; charset=utf-8' });
      res.end(JSON.stringify({ ok: true, forwarded }));
    });
    return;
  }

  res.writeHead(404, { 'Content-Type': 'text/plain; charset=utf-8' });
  res.end('Not Found');
});

function printNetworkAddresses(port) {
  const nets = os.networkInterfaces();
  const publicV6 = [];
  const ulaV6 = [];
  const lanV4 = [];

  for (const [name, list] of Object.entries(nets)) {
    for (const addr of list || []) {
      if (addr.internal) continue;
      if (addr.family === 'IPv6' || addr.family === 6) {
        const low = addr.address.toLowerCase();
        if (/^[23][0-9a-f]{0,3}:/.test(low)) {
          publicV6.push({ name, ip: addr.address });
        } else if (low.startsWith('fc') || low.startsWith('fd')) {
          ulaV6.push({ name, ip: addr.address });
        }
      } else if (addr.family === 'IPv4' || addr.family === 4) {
        lanV4.push({ name, ip: addr.address });
      }
    }
  }

  console.log('\n============================================================');
  console.log('  IPv6 P2P 打洞直连测试服务已启动（IPv6 + IPv4 双栈监听）');
  console.log('============================================================');
  console.log(`  本机访问：   http://localhost:${port}`);
  if (lanV4.length > 0) {
    console.log('\n  同局域网 IPv4 访问地址（电脑与手机同 Wi-Fi）：');
    lanV4.forEach((x) => console.log(`    - http://${x.ip}:${port}   (${x.name})`));
  }
  if (publicV6.length > 0) {
    console.log('\n  本机公网 IPv6 访问地址（手机 4G/5G 流量可直接测入站）：');
    publicV6.forEach((x) => console.log(`    - http://[${x.ip}]:${port}   (${x.name})`));
  } else {
    console.log('\n  [提示] 当前电脑网卡未检测到 2xxx/3xxx 公网 IPv6 地址。');
  }
  if (ulaV6.length > 0) {
    console.log('\n  内网 ULA IPv6 地址：');
    ulaV6.forEach((x) => console.log(`    - http://[${x.ip}]:${port}   (${x.name})`));
  }
  console.log('\n  [跨网纯打洞提示] 若手机流量无法访问上述 IPv6 端口（被防火墙拦截），');
  console.log('  直接把 index.html 发给手机用浏览器打开，使用页面内「短码配对」即可测试 UDP 打洞！');
  console.log('============================================================\n');
}

server.listen({ host: '::', port: PORT, ipv6Only: false }, () => {
  printNetworkAddresses(PORT);
});
