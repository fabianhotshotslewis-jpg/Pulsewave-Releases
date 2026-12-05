// Sends the Studio's MP3 stream to a Shoutcast (v1/v2) or Icecast server, the way BUTT/RadioBOSS do.
// Runs in the app's main process, which can open network connections that a web page cannot.
const net = require('net');
const tls = require('tls');
const http = require('http');
const https = require('https');
const { EventEmitter } = require('events');

const MAX_BACKLOG = 512 * 1024; // if the network can't keep up, drop audio rather than fall minutes behind

class Streamer extends EventEmitter {
  constructor() {
    super();
    this.cfg = null;
    this.sock = null;
    this.want = false;
    this.state = 'idle';
    this.text = 'Off air';
    this.bytes = 0;
    this.since = 0;
    this.retryTimer = null;
    this.attempt = 0;
    this.goodPort = null;
  }

  status(state, text) {
    this.state = state;
    this.text = text;
    this.emit('status', { state, text, bytes: this.bytes, since: this.since });
  }

  start(cfg) {
    this.stop(true);
    this.cfg = Object.assign({ type: 'icecast', host: '', port: 8000, password: '', mount: '/live', user: 'source', name: 'PulseWave', genre: '', url: '', bitrate: 128, tls: false }, cfg || {});
    this.cfg.host = String(this.cfg.host || '').trim().replace(/^[a-z]+:\/\//i, '').replace(/\/.*$/, '');
    if (/:\d+$/.test(this.cfg.host)) {
      const m = this.cfg.host.match(/^(.*):(\d+)$/);
      this.cfg.host = m[1];
      if (!cfg.port) this.cfg.port = Number(m[2]);
    }
    this.cfg.port = Number(this.cfg.port) || 8000;
    this.want = true;
    this.attempt = 0;
    this.goodPort = null;
    this.connect();
  }

  stop(silent) {
    this.want = false;
    clearTimeout(this.retryTimer);
    this.kill();
    if (!silent) this.status('idle', 'Off air');
  }

  kill() {
    if (this.sock) {
      try { this.sock.removeAllListeners(); this.sock.destroy(); } catch (e) {}
    }
    this.sock = null;
  }

  write(buf) {
    if (this.state !== 'live' || !this.sock || this.sock.destroyed) return false;
    if (this.sock.writableLength > MAX_BACKLOG) return false;
    this.sock.write(buf);
    this.bytes += buf.length;
    return true;
  }

  retry(why, delay) {
    this.kill();
    if (!this.want) return;
    const wait = delay || Math.min(30000, 3000 + this.attempt * 2000);
    this.status('retrying', `${why} — trying again in ${Math.round(wait / 1000)} s`);
    clearTimeout(this.retryTimer);
    this.retryTimer = setTimeout(() => this.connect(), wait);
  }

  open(port, onConnect) {
    const c = this.cfg;
    const sock = c.tls ? tls.connect({ host: c.host, port, servername: c.host }) : net.connect({ host: c.host, port });
    this.sock = sock;
    sock.setNoDelay(true);
    sock.setTimeout(12000);
    sock.once(c.tls ? 'secureConnect' : 'connect', onConnect);
    sock.on('timeout', () => { if (this.state !== 'live') { this.retry(`No answer from ${c.host}:${port}`); } });
    sock.on('error', (e) => {
      if (this.sock !== sock) return;
      const msg = e.code === 'ECONNREFUSED' ? `${c.host}:${port} refused the connection` : e.code === 'ENOTFOUND' ? `server address "${c.host}" not found` : e.message;
      this.lastError = e.code || '';
      this.retry(msg);
    });
    sock.on('close', () => {
      if (this.sock !== sock) return;
      if (this.state === 'live') this.retry('Connection to the server dropped', 3000);
    });
    return sock;
  }

  readLine(sock, cb) {
    let buf = '';
    const onData = (d) => {
      buf += d.toString('latin1');
      if (/\r?\n\r?\n|\r?\n/.test(buf) && (buf.includes('\n'))) {
        sock.removeListener('data', onData);
        cb(buf);
      }
    };
    sock.on('data', onData);
  }

  connect() {
    if (!this.want) return;
    const c = this.cfg;
    this.attempt += 1;
    if (!c.host) return this.status('error', 'No server address');
    if (c.type === 'shoutcast1' || c.type === 'shoutcast2') return this.connectShoutcast();
    return this.connectIcecast(false);
  }

  // SHOUTcast source protocol: password on the source port (listener port + 1), then icy headers
  connectShoutcast() {
    const c = this.cfg;
    const ports = this.goodPort ? [this.goodPort] : [c.port + 1, c.port];
    const tryPort = (i) => {
      const port = ports[i];
      this.status('connecting', `Connecting to SHOUTcast ${c.host}:${port}…`);
      const sock = this.open(port, () => {
        const pass = c.type === 'shoutcast2' && c.mount && /^\d+$/.test(String(c.mount).replace('/', '')) ? `${c.password}:#${String(c.mount).replace('/', '')}` : c.password;
        sock.write(`${pass}\r\n`);
        this.readLine(sock, (reply) => {
          if (/^OK/i.test(reply.trim())) {
            sock.write([
              `icy-name:${c.name}`, `icy-genre:${c.genre}`, `icy-url:${c.url}`, 'icy-pub:0', `icy-br:${c.bitrate}`, 'content-type:audio/mpeg', '', ''
            ].join('\r\n'));
            this.goodPort = port;
            this.goLive(`ON AIR → SHOUTcast ${c.host}:${c.port}`);
          } else if (/invalid password|denied|bad password/i.test(reply)) {
            this.retry('The server says the password is wrong (use the broadcasting / source password)', 30000);
          } else {
            this.retry(`Unexpected reply from the server: ${reply.trim().slice(0, 60)}`);
          }
        });
      });
      // If the +1 port refuses, the host may expect the source on the main port
      sock.once('error', (e) => {
        if (e.code === 'ECONNREFUSED' && i + 1 < ports.length && !this.goodPort) {
          clearTimeout(this.retryTimer);
          this.kill();
          tryPort(i + 1);
        }
      });
    };
    tryPort(0);
  }

  // Icecast: HTTP PUT (2.4+), falling back to the older SOURCE method
  connectIcecast(useSource) {
    const c = this.cfg;
    const mount = '/' + String(c.mount || '/live').replace(/^\/+/, '');
    this.status('connecting', `Connecting to Icecast ${c.host}:${c.port}${mount}…`);
    const sock = this.open(c.port, () => {
      const auth = Buffer.from(`${c.user || 'source'}:${c.password}`).toString('base64');
      sock.write([
        useSource ? `SOURCE ${mount} HTTP/1.0` : `PUT ${mount} HTTP/1.1`,
        `Host: ${c.host}:${c.port}`,
        `Authorization: Basic ${auth}`,
        'User-Agent: PulseWave Studio',
        'Content-Type: audio/mpeg',
        `Ice-Name: ${c.name}`, `Ice-Genre: ${c.genre}`, `Ice-URL: ${c.url}`, 'Ice-Public: 0', `Ice-Audio-Info: bitrate=${c.bitrate}`,
        // Like libshout/BUTT: ask permission first. Icecast 2.4 answers "100 Continue" (some servers answer nothing at all)
        ...(useSource ? [] : ['Expect: 100-continue']),
        '', ''
      ].join('\r\n'));
      // Some servers accept the stream without saying anything: if there is no answer (and no error)
      // after a few seconds, start sending — a wrong password still comes back as an error and is handled
      const quiet = setTimeout(() => {
        if (this.sock === sock && this.state === 'connecting') {
          this.goLive(`ON AIR → Icecast ${c.host}:${c.port}${mount}`);
          this.readLine(sock, (late) => {
            const lc = Number((late.match(/^HTTP\/\d\.\d\s+(\d{3})/) || [])[1] || 0);
            if (lc === 401) this.retry('The server says the user name or password is wrong', 30000);
            else if (lc === 403) this.retry(`Mountpoint ${mount} is busy or not allowed`, 15000);
            else if (lc >= 400) this.retry(`Server answered: ${late.split('\n')[0].trim().slice(0, 60)}`);
          });
        }
      }, 3500);
      this.readLine(sock, (reply) => {
        clearTimeout(quiet);
        if (this.state === 'live') return;
        const code = Number((reply.match(/^HTTP\/\d\.\d\s+(\d{3})/) || [])[1] || 0);
        if (code === 200 || code === 100) this.goLive(`ON AIR → Icecast ${c.host}:${c.port}${mount}`);
        else if (code === 401) this.retry('The server says the user name or password is wrong', 30000);
        else if (code === 403) this.retry(`Mountpoint ${mount} is busy or not allowed (another encoder may be connected)`, 15000);
        else if ((code === 405 || code === 400 || code === 501) && !useSource) { this.kill(); this.connectIcecast(true); }
        else this.retry(`Server answered: ${reply.split('\n')[0].trim().slice(0, 60)}`);
      });
    });
  }

  goLive(text) {
    this.attempt = 0;
    this.since = Date.now();
    if (this.sock) this.sock.setTimeout(0);
    this.status('live', text);
  }

  // Now playing title on the server (shows in players and directory listings)
  updateMeta(title) {
    const c = this.cfg;
    if (!c || !this.want || !title) return;
    const song = encodeURIComponent(String(title).slice(0, 200));
    const mod = c.tls ? https : http;
    let path, headers = { 'User-Agent': 'Mozilla/5.0 (PulseWave Studio)' };
    // Some SHOUTcast servers only accept title updates with the admin password
    const scPass = encodeURIComponent(c.adminPassword || c.password);
    if (c.type === 'shoutcast1') path = `/admin.cgi?pass=${scPass}&mode=updinfo&song=${song}`;
    else if (c.type === 'shoutcast2') path = `/admin.cgi?sid=${encodeURIComponent(String(c.mount || '1').replace('/', '') || '1')}&pass=${scPass}&mode=updinfo&song=${song}`;
    else {
      const mount = '/' + String(c.mount || '/live').replace(/^\/+/, '');
      path = `/admin/metadata?mount=${encodeURIComponent(mount)}&mode=updinfo&song=${song}`;
      headers.Authorization = 'Basic ' + Buffer.from(`${c.user || 'source'}:${c.password}`).toString('base64');
    }
    try {
      const req = mod.get({ host: c.host, port: c.port, path, headers, timeout: 8000 }, (res) => res.resume());
      req.on('error', () => {});
      req.on('timeout', () => req.destroy());
    } catch (e) {}
  }
}

module.exports = { Streamer };

// ---------------------------------------------------------------------------
// YouTube / Facebook / Twitch live: the page sends a WebM (picture + on-air mix),
// ffmpeg turns it into H.264 + AAC in FLV and pushes it to the RTMP(S) server.
// ---------------------------------------------------------------------------
const { spawn } = require('child_process');

class SocialStreamer extends EventEmitter {
  constructor(ffmpegPath) {
    super();
    this.ffmpeg = ffmpegPath || 'ffmpeg';
    this.proc = null;
    this.want = false;
    this.cfg = null;
    this.state = 'idle';
    this.spawns = 0;
    this.retryTimer = null;
    this.lastErr = '';
    this.lastEmit = 0;
  }

  status(state, text, extra) {
    this.state = state;
    this.emit('status', Object.assign({ state, text }, extra || {}));
  }

  start(cfg) {
    this.stop(true);
    this.cfg = Object.assign({ url: '', key: '', copy: false, vbr: 2000000, platform: 'YouTube Live' }, cfg || {});
    this.want = true;
    this.spawns = 0;
    this.launch();
  }

  target() {
    const url = String(this.cfg.url || '').trim().replace(/\/+$/, '');
    const key = String(this.cfg.key || '').trim();
    return key ? `${url}/${key}` : url;
  }

  launch() {
    if (!this.want) return;
    const c = this.cfg;
    const kbps = Math.round((Number(c.vbr) || 2000000) / 1000);
    const video = c.copy
      ? ['-c:v', 'copy']
      : ['-c:v', 'libx264', '-preset', 'veryfast', '-tune', 'zerolatency', '-pix_fmt', 'yuv420p', '-r', '30', '-g', '60', '-keyint_min', '60',
         '-sc_threshold', '0', '-b:v', `${kbps}k`, '-maxrate', `${kbps}k`, '-bufsize', `${kbps * 2}k`];
    const args = ['-hide_banner', '-loglevel', 'info', '-fflags', '+genpts', '-thread_queue_size', '1024', '-f', 'webm', '-i', 'pipe:0',
      ...video, '-c:a', 'aac', '-b:a', '128k', '-ar', '44100', '-ac', '2', '-f', 'flv', '-flvflags', 'no_duration_filesize', this.target()];
    this.spawns += 1;
    this.lastErr = '';
    let proc;
    try {
      proc = spawn(this.ffmpeg, args, { windowsHide: true });
    } catch (e) {
      return this.status('error', `Video sender could not start: ${e.message}`);
    }
    this.proc = proc;
    // a reconnect needs a fresh WebM header from the page
    this.status('connecting', `Connecting to ${c.platform}…`, { restartEncoder: this.spawns > 1 });
    proc.stdin.on('error', () => {});
    let buf = '';
    proc.stderr.on('data', (d) => {
      buf += d.toString();
      const lines = buf.split(/\r|\n/);
      buf = lines.pop();
      for (const line of lines) this.readLine(line);
    });
    proc.on('error', (e) => {
      this.lastErr = e.code === 'ENOENT' ? 'the video sender (ffmpeg) is missing — reinstall the PulseWave app' : e.message;
    });
    proc.on('exit', () => {
      if (this.proc !== proc) return;
      this.proc = null;
      if (!this.want) return this.status('idle', 'Off');
      const why = this.lastErr || 'the connection ended';
      this.status('retrying', `${why} — trying again in 5 s`);
      clearTimeout(this.retryTimer);
      this.retryTimer = setTimeout(() => this.launch(), 5000);
    });
  }

  readLine(line) {
    const l = String(line || '').trim();
    if (!l) return;
    const key = String((this.cfg && this.cfg.key) || '');
    const safe = key ? l.split(key).join('••••') : l;
    if (/^frame=\s*\d+|^size=\s*\d+/.test(l)) {
      const fps = (l.match(/fps=\s*([\d.]+)/) || [])[1];
      const br = (l.match(/bitrate=\s*([\d.]+)kbits/) || [])[1];
      const now = Date.now();
      if (this.state !== 'live' || now - this.lastEmit > 3000) {
        this.lastEmit = now;
        this.status('live', `LIVE on ${this.cfg.platform}${fps ? ` · ${Math.round(fps)} fps` : ''}${br ? ` · ${Math.round(br)} kbps` : ''}`);
      }
      return;
    }
    if (/403|Forbidden|Unauthorized|401/.test(l)) this.lastErr = `${this.cfg.platform} refused the stream: check the stream key (and that live streaming is enabled on the channel)`;
    else if (/Connection refused|Connection timed out|Operation timed out|Network is unreachable/i.test(l)) this.lastErr = `cannot reach ${this.cfg.platform}: check the internet connection and the Stream URL`;
    else if (/Failed to resolve|Name or service not known|getaddrinfo/i.test(l)) this.lastErr = 'the Stream URL address was not found';
    else if (/Broken pipe|Input\/output error|end of file/i.test(l)) this.lastErr = this.lastErr || `${this.cfg.platform} closed the connection`;
    else if (/Error|error|Invalid/.test(l) && !this.lastErr) this.lastErr = safe.slice(0, 120);
  }

  write(buf) {
    const p = this.proc;
    if (!p || !p.stdin || !p.stdin.writable) return false;
    if (p.stdin.writableLength > 16 * 1024 * 1024) return false; // network far too slow: drop rather than run out of memory
    p.stdin.write(buf);
    return true;
  }

  stop(silent) {
    this.want = false;
    clearTimeout(this.retryTimer);
    const p = this.proc;
    this.proc = null;
    if (p) {
      try { p.stdin.end(); } catch (e) {}
      setTimeout(() => { try { p.kill('SIGKILL'); } catch (e) {} }, 2500);
    }
    if (!silent) this.status('idle', 'Off');
  }
}

module.exports.SocialStreamer = SocialStreamer;

// Restream: radio servers rarely send CORS headers, so a web page can play their audio
// but not mix it into the broadcast. The app adds the header so outside stations can be
// mixed and sent out to listeners. (Lives here so it arrives with automatic updates.)
if (!global.__pwCorsRelay) {
  global.__pwCorsRelay = true;
  try {
    const { app, session } = require('electron');
    app.whenReady().then(() => {
      session.defaultSession.webRequest.onHeadersReceived((details, callback) => {
        const h = details.responseHeaders || {};
        if (!/^https?:/i.test(details.url) || details.resourceType === 'mainFrame') return callback({ responseHeaders: h });
        const has = Object.keys(h).some((k) => k.toLowerCase() === 'access-control-allow-origin');
        if (!has) h['Access-Control-Allow-Origin'] = ['*'];
        callback({ responseHeaders: h });
      });
    });
  } catch (e) {}
}

// Restream relay: old Shoutcast servers answer "ICY 200 OK", which the app's browser engine
// refuses. This tiny local relay (127.0.0.1 only) fetches the station and hands it to the
// Studio as normal HTTP audio. Studio uses http://127.0.0.1:47291/relay?u=<stream url>
const RELAY_PORT = 47291;
function relayFetch(target, res, hops = 0) {
  let u;
  try { u = new URL(target); } catch (e) { res.writeHead(400); return res.end('bad url'); }
  if (!/^https?:$/.test(u.protocol)) { res.writeHead(400); return res.end('bad url'); }
  const secure = u.protocol === 'https:';
  const port = Number(u.port) || (secure ? 443 : 80);
  const opts = { host: u.hostname, port, servername: u.hostname };
  const sock = secure ? tls.connect(opts) : net.connect(opts);
  let head = Buffer.alloc(0), started = false;
  const fail = (code, msg) => { try { if (!res.headersSent) { res.writeHead(code, { 'Access-Control-Allow-Origin': '*' }); res.end(msg); } else res.end(); } catch (e) {} sock.destroy(); };
  sock.setTimeout(10000, () => { if (!started) fail(504, 'station did not answer'); });
  sock.on(secure ? 'secureConnect' : 'connect', () => {
    sock.write(`GET ${u.pathname || '/'}${u.search} HTTP/1.0\r\nHost: ${u.host}\r\nUser-Agent: Mozilla/5.0 PulseWave/1.0\r\nAccept: */*\r\nIcy-MetaData: 0\r\nConnection: close\r\n\r\n`);
  });
  sock.on('data', (chunk) => {
    if (started) { if (!res.write(chunk)) { sock.pause(); res.once('drain', () => sock.resume()); } return; }
    head = Buffer.concat([head, chunk]);
    let end = head.indexOf('\r\n\r\n'), sep = 4;
    if (end < 0) { end = head.indexOf('\n\n'); sep = 2; }
    if (end < 0) { if (head.length > 16384) fail(502, 'bad answer'); return; }
    const lines = head.slice(0, end).toString('latin1').split(/\r?\n/);
    const code = Number((lines[0].match(/^(?:ICY|HTTP\/\d(?:\.\d)?)\s+(\d{3})/i) || [])[1] || 0);
    const hdr = {};
    lines.slice(1).forEach((l) => { const i = l.indexOf(':'); if (i > 0) hdr[l.slice(0, i).trim().toLowerCase()] = l.slice(i + 1).trim(); });
    if (code >= 300 && code < 400 && hdr.location && hops < 4) { sock.destroy(); return relayFetch(new URL(hdr.location, u).href, res, hops + 1); }
    if (code !== 200) return fail(502, 'station answered ' + (lines[0] || '').slice(0, 60));
    // audio only, so the relay can't be used to read web pages or devices on the network
    const ct = (hdr['content-type'] || '').toLowerCase();
    if (!/^icy/i.test(lines[0]) && !/^(audio\/|application\/ogg|application\/(x-)?mpegurl|video\/mp2t)/.test(ct)) return fail(415, 'not an audio stream');
    started = true; sock.setTimeout(0);
    res.writeHead(200, { 'Content-Type': hdr['content-type'] || 'audio/mpeg', 'Access-Control-Allow-Origin': '*', 'Cache-Control': 'no-cache' });
    const body = head.slice(end + sep);
    if (body.length) res.write(body);
  });
  sock.on('error', () => fail(502, 'could not reach station'));
  sock.on('close', () => { try { res.end(); } catch (e) {} });
  res.on('close', () => sock.destroy());
}
if (!global.__pwRelay) {
  global.__pwRelay = true;
  try {
    const srv = http.createServer((req, res) => {
      const m = (req.url || '').match(/^\/relay\?u=(.+)$/);
      if (req.method === 'OPTIONS') { res.writeHead(204, { 'Access-Control-Allow-Origin': '*' }); return res.end(); }
      if (!m) { res.writeHead(404); return res.end(); }
      // only the Studio (a local file page) may use it, not websites open in a browser
      const origin = req.headers.origin;
      if (origin && origin !== 'null' && !/^file:/.test(origin)) { res.writeHead(403); return res.end(); }
      relayFetch(decodeURIComponent(m[1]), res);
    });
    srv.on('error', () => {});
    srv.listen(RELAY_PORT, '127.0.0.1');
  } catch (e) {}
}
