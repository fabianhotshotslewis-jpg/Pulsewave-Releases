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
