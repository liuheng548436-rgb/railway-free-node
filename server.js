'use strict';
const http = require('http');
const net = require('net');
const { WebSocketServer } = require('ws');

const PORT = Number(process.env.PORT || 8080);
const UUID = (process.env.UUID || '').trim().toLowerCase();
const SUB_TOKEN = (process.env.SUB_TOKEN || '').trim();
// After both Railway domains exist, set these two variables on BOTH services
// (or edit the fallbacks below and push). Hostnames only, no scheme/port.
const US_HOST = (process.env.US_HOST || '').trim();
const SG_HOST = (process.env.SG_HOST || '').trim();

function uuidToBytes(uuid) {
  const hex = uuid.replace(/-/g, '');
  if (!/^[0-9a-f]{32}$/i.test(hex)) return null;
  return Buffer.from(hex, 'hex');
}
const UUID_BYTES = uuidToBytes(UUID);

function vlessLink(host, remark) {
  const q = new URLSearchParams({
    encryption: 'none',
    security: 'tls',
    sni: host,
    type: 'ws',
    host: host,
    path: '/ws',
  });
  return `vless://${UUID}@${host}:443?${q.toString()}#${encodeURIComponent(remark)}`;
}

function subscription(req) {
  const links = [];
  if (US_HOST) links.push(vlessLink(US_HOST, '美国加利福尼亚机房'));
  if (SG_HOST) links.push(vlessLink(SG_HOST, '新加坡机房'));
  if (!links.length) {
    // First deploy, before the peer domain is known: return this service only.
    const host = (req.headers.host || '').split(':')[0];
    if (host) links.push(vlessLink(host, 'Railway节点'));
  }
  return Buffer.from(links.join('\n'), 'utf8').toString('base64');
}

const server = http.createServer((req, res) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (url.pathname === '/') {
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end('ok');
    return;
  }
  if (url.pathname === '/sub') {
    if (SUB_TOKEN && url.searchParams.get('token') !== SUB_TOKEN) {
      res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('not found');
      return;
    }
    if (!UUID_BYTES) {
      res.writeHead(500, { 'content-type': 'text/plain; charset=utf-8' });
      res.end('UUID not configured');
      return;
    }
    res.writeHead(200, { 'content-type': 'text/plain; charset=utf-8' });
    res.end(subscription(req));
    return;
  }
  res.writeHead(404, { 'content-type': 'text/plain; charset=utf-8' });
  res.end('not found');
});

const wss = new WebSocketServer({ noServer: true });

server.on('upgrade', (req, socket, head) => {
  const url = new URL(req.url || '/', 'http://localhost');
  if (url.pathname !== '/ws') {
    socket.destroy();
    return;
  }
  wss.handleUpgrade(req, socket, head, (ws) => {
    wss.emit('connection', ws, req);
  });
});

// Parse one VLESS request header from buf.
// Returns null if more bytes are needed, throws on invalid input.
// On success: { host, port, command, headerLen }
function parseVlessHeader(buf) {
  // version(1) + uuid(16) + addonLen(1)
  if (buf.length < 18) return null;
  if (buf[0] !== 0) throw new Error('bad version');
  if (!UUID_BYTES || !buf.subarray(1, 17).equals(UUID_BYTES)) throw new Error('bad uuid');
  const addonLen = buf[17];
  let off = 18 + addonLen;
  if (buf.length < off + 1 + 2 + 1) return null;
  const command = buf[off]; off += 1; // 1=TCP, 2=UDP
  const port = buf.readUInt16BE(off); off += 2;
  const addrType = buf[off]; off += 1;
  let host;
  if (addrType === 1) { // IPv4
    if (buf.length < off + 4) return null;
    host = Array.from(buf.subarray(off, off + 4)).join('.');
    off += 4;
  } else if (addrType === 2) { // domain
    if (buf.length < off + 1) return null;
    const len = buf[off]; off += 1;
    if (buf.length < off + len) return null;
    host = buf.subarray(off, off + len).toString('utf8');
    off += len;
  } else if (addrType === 3) { // IPv6
    if (buf.length < off + 16) return null;
    const parts = [];
    for (let i = 0; i < 16; i += 2) parts.push(buf.readUInt16BE(off + i).toString(16));
    host = parts.join(':');
    off += 16;
  } else {
    throw new Error('bad address type');
  }
  return { host, port, command, headerLen: off };
}

wss.on('connection', (ws, req) => {
  let buffer = Buffer.alloc(0);
  let upstream = null;
  let headerDone = false;
  const pending = [];

  // VLESS early data: client may put the first bytes in Sec-WebSocket-Protocol.
  const early = req.headers['sec-websocket-protocol'];
  if (early) {
    try {
      const first = String(early).split(',')[0].trim();
      if (first) buffer = Buffer.concat([buffer, Buffer.from(first, 'base64url')]);
    } catch { /* ignore */ }
  }

  const cleanup = () => {
    try { if (upstream) upstream.destroy(); } catch { /* ignore */ }
    try { ws.close(); } catch { /* ignore */ }
  };

  const startUpstream = (host, port, firstPayload) => {
    upstream = net.connect({ host, port }, () => {
      // VLESS response header: version 0, addon length 0.
      if (ws.readyState === ws.OPEN) ws.send(Buffer.from([0, 0]));
      if (firstPayload.length) upstream.write(firstPayload);
      for (const chunk of pending) upstream.write(chunk);
      pending.length = 0;
    });
    upstream.on('data', (chunk) => {
      if (ws.readyState === ws.OPEN) ws.send(chunk);
    });
    upstream.on('error', cleanup);
    upstream.on('end', () => { try { ws.close(); } catch { /* ignore */ } });
    upstream.on('close', () => { try { ws.close(); } catch { /* ignore */ } });
  };

  const tryParse = () => {
    if (headerDone) return;
    let parsed;
    try {
      parsed = parseVlessHeader(buffer);
    } catch {
      cleanup();
      return;
    }
    if (!parsed) return; // wait for more bytes
    if (parsed.command !== 1) { // only TCP; UDP is not supported by this app
      cleanup();
      return;
    }
    headerDone = true;
    const firstPayload = buffer.subarray(parsed.headerLen);
    buffer = Buffer.alloc(0);
    startUpstream(parsed.host, parsed.port, Buffer.from(firstPayload));
  };

  ws.on('message', (data) => {
    const chunk = Buffer.isBuffer(data) ? data : Buffer.from(data);
    if (!headerDone) {
      buffer = Buffer.concat([buffer, chunk]);
      tryParse();
    } else if (upstream && upstream.writable) {
      upstream.write(chunk);
    } else {
      pending.push(chunk);
    }
  });
  ws.on('close', () => { try { if (upstream) upstream.destroy(); } catch { /* ignore */ } });
  ws.on('error', cleanup);

  tryParse(); // in case everything arrived as early data
});

server.listen(PORT, '0.0.0.0', () => {
  console.log(`listening on 0.0.0.0:${PORT}`);
});
