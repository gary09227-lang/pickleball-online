/* 免登入連線，介面和 Claude Artifact 的 room 相同，所以 index.html 的遊戲程式兩邊通用。
   同時走兩條路，哪條通就用哪條：
   1. 直連：PeerJS 配對後，兩個瀏覽器用 WebRTC 直接對傳（延遲最低）。
   2. 中繼：直連被網路擋住時，改由公用 MQTT 伺服器轉送。內容用房號衍生的金鑰做 AES-GCM 加密，
      主題名稱是房號的雜湊值，所以中繼伺服器看不到內容，也得不到房號。
   房裡的人地位相同：先到的占住「前綴 + 房號」這個 Peer id，其他人連過去。誰當房主由 index.html 決定。 */
window.P2P = (() => {
  const PREFIX = 'tw-pickleball-online-';
  const BROKERS = ['wss://broker.emqx.io:8084/mqtt', 'wss://broker.hivemq.com:8884/mqtt'];
  const OPTIONS = {config: {iceServers: [{urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478']}]}};
  const DIRECT_MS = 33, RELAY_MS = 50, BEAT_MS = 1000, QUIET_MS = 6000, FRESH_MS = 2000, MAX_GUESTS = 4;
  const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
  const enc = new TextEncoder(), dec = new TextDecoder();
  const rand = n => Array.from(crypto.getRandomValues(new Uint8Array(n)), b => b.toString(16).padStart(2, '0')).join('');
  const sha = async t => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(t)));

  /* 最小的 MQTT 3.1.1 客戶端：只做連線、訂閱一個主題、QoS 0 收發、斷線重連 */
  function mqtt(url, sub, onData, onState) {
    let ws, up = false, dead = false, buf = new Uint8Array(0), again, ping;
    const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
    const pack = (type, body) => {
      const len = []; let n = body.length;
      do { let d = n % 128; n = n >> 7; if (n) d |= 128; len.push(d); } while (n);
      const o = new Uint8Array(1 + len.length + body.length); o[0] = type; o.set(len, 1); o.set(body, 1 + len.length); return o;
    };
    const state = v => { if (up !== v) { up = v; onState(); } };
    function parse() {
      for (;;) {
        let n = 0, m = 1, i = 1, d;
        do { if (i >= buf.length) return; d = buf[i++]; n += (d & 127) * m; m *= 128; } while (d & 128 && i < 5);
        if (n > 65536) return ws.close();
        if (buf.length < i + n) return;
        const type = buf[0] >> 4, qos = buf[0] >> 1 & 3, body = buf.slice(i, i + n); buf = buf.slice(i + n);
        if (type === 2) { if (body[1]) return ws.close(); ws.send(pack(0x82, [0, 1, ...str(sub), 0])); }
        else if (type === 9) state(body[2] < 128);
        else if (type === 3) onData(body.slice(2 + (body[0] << 8 | body[1]) + (qos ? 2 : 0)));
      }
    }
    function open() {
      if (dead) return;
      buf = new Uint8Array(0);
      let me; try { me = ws = new WebSocket(url, 'mqtt'); } catch { return; }
      me.binaryType = 'arraybuffer';
      me.onopen = () => me.send(pack(0x10, [...str('MQTT'), 4, 2, 0, 60, ...str('pb' + rand(9))]));
      me.onmessage = e => {
        if (me !== ws || !(e.data instanceof ArrayBuffer)) return;
        const a = new Uint8Array(e.data), b = new Uint8Array(buf.length + a.length); b.set(buf); b.set(a, buf.length); buf = b; parse();
      };
      me.onclose = () => { if (me !== ws) return; state(false); clearTimeout(again); again = setTimeout(open, 2500); };
    }
    open(); ping = setInterval(() => { if (up) ws.send(pack(0xC0, [])); }, 25000);
    return {
      rtt: 9999,
      get up() { return up; },
      pub(topic, bytes) { if (up && ws.bufferedAmount < 16384) { const t = str(topic), b = new Uint8Array(t.length + bytes.length); b.set(t); b.set(bytes, t.length); ws.send(pack(0x30, b)); } },
      redo() { const old = ws; ws = null; state(false); clearTimeout(again); old?.close(); open(); },
      stop() { dead = true; clearInterval(ping); clearTimeout(again); const old = ws; ws = null; up = false; old?.close(); }
    };
  }

  async function join(name) {
    const [topic, keyRaw] = await Promise.all([sha('topic3:' + PREFIX + name), sha('key:' + PREFIX + name)]);
    const key = await crypto.subtle.importKey('raw', keyRaw, 'AES-GCM', false, ['encrypt', 'decrypt']);
    const base = 'twpb/' + Array.from(topic.slice(0, 16), b => b.toString(16).padStart(2, '0')).join('');
    const id = rand(8), AAD = enc.encode('v3');

    return new Promise((resolve, reject) => {
      const links = new Map();            // 對方 id -> {presence, seq, at, conn, directAt, heard, pid}
      const conns = new Set(), listeners = new Set();
      let mine = {}, seq = 0, dirty = false, lastDirect = 0, lastRelay = 0, lastAll = 0, left = false, opened = false, peer = null, signal = false, dialAt = 0, hidAt = 0, sending = 0, holder = false, claim = true, old = false, urgent = false, tries = 0;

      const alive = l => l.presence && Date.now() - l.at < QUIET_MS;
      const direct = l => l.conn?.open && Date.now() - l.directAt < FRESH_MS;
      const peers = () => [{peer: id, sameTab: true, isMe: true, presence: mine},
        ...[...links].filter(([, l]) => alive(l)).map(([k, l]) => ({peer: k, sameTab: false, isMe: false, presence: l.presence}))];
      const fire = () => { if (!left) for (const f of [...listeners]) f({peers: peers()}); };
      const ready = () => { if (!opened && !left) { opened = true; clearTimeout(limit); resolve(room); } fire(); };

      function receive(m, conn, relay) {
        if (conn && isObj(m) && !('i' in m)) { old = true; return; }          // 對方還在用舊版
        if (left || !isObj(m) || typeof m.i !== 'string' || !/^[0-9a-f]{16}$/.test(m.i) || m.i === id || !Number.isSafeInteger(m.s) || !isObj(m.d)) return;
        let l = links.get(m.i);
        if (!l) {
          for (const [k, o] of links) if (Date.now() - o.at > 60000) links.delete(k);
          if (links.size >= MAX_GUESTS) return;
          links.set(m.i, l = {presence: null, seq: 0, at: 0, conn: null, directAt: 0, heard: new Map(), pid: null});
        }
        if (typeof m.p === 'string' && /^[\w-]{1,64}$/.test(m.p)) l.pid = m.p;
        if (conn) { l.conn = conn; l.directAt = Date.now(); } else l.heard.set(relay, Date.now());
        if (m.s <= l.seq) return;
        l.seq = m.s; l.presence = m.d; l.at = Date.now(); fire();
      }

      // 對方最近有收到訊息的中繼裡，選來回最快的一個（自己送出的訊息會繞回來，可以量時間）
      const best = l => [...l.heard].filter(([r, t]) => r.up && Date.now() - t < 3500).map(([r]) => r).sort((a, b) => a.rtt - b.rtt)[0];
      const echo = new Map();
      async function relaySend(to, msg, n) {
        if (sending > 3) return; sending++;
        echo.set(n, performance.now()); if (echo.size > 200) echo.delete(echo.keys().next().value);
        try {
          const iv = crypto.getRandomValues(new Uint8Array(12));
          const c = new Uint8Array(await crypto.subtle.encrypt({name: 'AES-GCM', iv, additionalData: AAD}, key, enc.encode(msg)));
          const o = new Uint8Array(12 + c.length); o.set(iv); o.set(c, 12);
          for (const r of to) r.pub(base, o);
        } catch {} finally { sending--; }
      }
      const relays = (window.P2P_BROKERS || BROKERS).map(url => {
        const r = mqtt(url, base, async b => {
          if (b.length < 29 || b.length > 16384) return;
          try {
            const m = JSON.parse(dec.decode(await crypto.subtle.decrypt({name: 'AES-GCM', iv: b.slice(0, 12), additionalData: AAD}, key, b.slice(12))));
            if (m.i !== id) receive(m, null, r); else if (echo.has(m.s)) { const v = performance.now() - echo.get(m.s); r.rtt = r.rtt === 9999 ? v : r.rtt * .8 + v * .2; }
          } catch {}
        }, () => { if (r?.up) ready(); });
        return r;
      });

      function flush(final) {
        const t = Date.now(), ls = [...links.values()], beat = d => t - d > BEAT_MS;
        const goDirect = final || urgent || dirty && t - lastDirect >= DIRECT_MS || beat(lastDirect);
        // 還沒有直連的對象才走中繼；房裡還沒看到別人時，兩個中繼都送
        const need = ls.filter(l => alive(l) && !direct(l)), lost = !ls.some(alive);
        const goRelay = (need.length || lost) && (final || urgent && !lost || dirty && !lost && t - lastRelay >= RELAY_MS || beat(lastRelay));
        if (!goDirect && !goRelay) return;
        const msg = {i: id, s: ++seq, d: mine, p: signal ? peer.id : undefined}; urgent = false;
        if (goDirect) { lastDirect = t; for (const c of conns) if (c.open && (c.dataChannel?.bufferedAmount ?? 0) < 16384) c.send(msg); }
        if (goRelay) { lastRelay = t; const all = lost || beat(lastAll); if (all) lastAll = t;      // 每秒全部送一次，才知道哪個比較快
          const to = all ? relays : [...new Set(need.flatMap(l => best(l) || relays))]; relaySend(to, JSON.stringify(msg), msg.s); }
        if (goDirect && (goRelay || !need.length)) dirty = false;
      }

      function attach(conn) {
        conns.add(conn);
        const drop = () => { conns.delete(conn); for (const l of links.values()) if (l.conn === conn) { l.conn = null; l.directAt = 0; } };
        conn.on('open', () => { lastDirect = 0; });
        conn.on('data', m => receive(m, conn, null));
        conn.on('close', drop); conn.on('error', drop);
      }
      function dial() {
        if (left || !signal || Date.now() - dialAt < Math.min(60000, 6000 * 2 ** Math.max(0, tries - 2))) return;
        const call = to => {
          dialAt = Date.now(); tries++; for (const c of [...conns]) if (!c.open) { conns.delete(c); c.close(); }
          const c = peer.connect(to, {serialization: 'json', reliable: false}); if (c) attach(c);
        };
        // 已經靠中繼找到對方：由 id 較小的一方直接撥給對方目前的 Peer id，把連線升級成直連
        const found = [...links].filter(([, l]) => alive(l));
        if (found.length) { const t = found.find(([k, l]) => !direct(l) && l.pid && id < k); if (t) call(t[1].pid); }
        else if (!holder) call(PREFIX + name);
      }
      function makePeer() {
        if (left || typeof Peer === 'undefined' || !window.RTCPeerConnection) return;
        const o = window.P2P_OPTIONS || OPTIONS, want = claim, p = want ? new Peer(PREFIX + name, o) : new Peer(o);
        const before = peer; peer = p; signal = holder = false; if (before && !before.destroyed) before.destroy();
        p.on('open', () => { if (p === peer) { signal = true; holder = want; dialAt = 0; dial(); ready(); } });
        p.on('disconnected', () => { if (p === peer) { signal = false; fire(); } });
        p.on('close', () => { if (p === peer) signal = false; });
        p.on('connection', c => { if (conns.size >= MAX_GUESTS * 2 || !holder && ![...links.values()].some(l => l.pid === c.peer)) c.close(); else attach(c); });
        p.on('error', e => {
          if (p !== peer || left) return;
          if (e.type === 'unavailable-id' && !holder) { claim = false; setTimeout(() => { if (p === peer) makePeer(); }, 50); }
          else if (e.type === 'peer-unavailable' && ![...links.values()].some(alive)) { claim = true; setTimeout(() => { if (p === peer) makePeer(); }, 300 + Math.random() * 1500); }
        });
      }
      makePeer();

      const timer = setInterval(() => { if (!left) flush(); }, 16);
      const slow = setInterval(() => {
        if (left) return;
        if (peer?.destroyed) makePeer(); else if (peer?.disconnected && peer.id) try { peer.reconnect(); } catch {}
        dial(); fire();
      }, 3000);
      // 切到通訊軟體再回來時，舊連線常常已經失效但還沒發現，直接重連
      const wake = () => {
        if (document.hidden) { hidAt = Date.now(); if (!left) flush(true); return; }
        if (left || !hidAt || Date.now() - hidAt < 3000) return;
        for (const r of relays) r.redo();
        if (peer && !peer.destroyed && !peer.disconnected && peer.id) { peer.disconnect(); try { peer.reconnect(); } catch {} }
        dialAt = tries = 0;
      };
      document.addEventListener('visibilitychange', wake);
      const stop = () => { left = true; clearInterval(timer); clearInterval(slow); clearTimeout(limit); document.removeEventListener('visibilitychange', wake); listeners.clear(); for (const r of relays) r.stop(); try { peer?.destroy(); } catch {} };
      const limit = setTimeout(() => { if (!opened) { stop(); reject(new Error('timeout')); } }, 15000);

      const room = {
        name, peers,
        /* 給畫面用的連線狀態：signal 配對服務、relays 可用中繼數、via 目前走哪條路 */
        status() {
          const l = [...links.values()].find(alive);
          return {signal, relays: relays.filter(r => r.up).length, via: l ? direct(l) ? 'direct' : 'relay' : null, old: old && !l};
        },
        async presence(patch) {
          if (patch.g && patch.g !== mine.g) urgent = true;                    // 擊球和計分立刻送，不等下一輪
          mine = {...mine};
          for (const k in patch) if (patch[k] === null) delete mine[k]; else mine[k] = patch[k];
          dirty = true; if (urgent) flush();
        },
        onPeers(f) { listeners.add(f); setTimeout(fire); return () => listeners.delete(f); },
        async leave() { if (!left) { flush(true); left = true; setTimeout(stop, 300); } }
      };
    });
  }
  return {
    p2p: true, join,
    presence: async () => {}, peers: () => [], onPeers: () => () => {},
    onConnection(f) { setTimeout(() => f(true)); return () => {}; }
  };
})();
