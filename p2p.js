/* 免登入連線，介面和 Claude Artifact 的 room 相同，所以 index.html 的遊戲程式兩邊通用。
   兩個玩家之間同時保持好幾條路，每條都量來回時間。平常只走最快的一條，那條一遲疑就同時走第二條：
   - 直連（d1、d2…）：兩個瀏覽器用 WebRTC 直接對傳。交換連線資料靠中繼，不必等配對服務。
   - 中繼（r0、r1…）：公用 MQTT 伺服器轉送。內容用房號衍生的金鑰做 AES-GCM 加密，主題名稱是房號的雜湊值，
     所以伺服器看不到內容，也得不到房號。
   - 配對服務（p）：PeerJS。中繼全部被擋住時，靠它找到對方並直連。先到的人占住「前綴 + 房號」，其他人撥過去。
   漏掉或晚到的訊息都不用補，只留最新的：例行訊息是完整狀態，比賽中的位置訊息只帶「對方確認收到的那則」之後改變的部分。
   房裡的人地位相同，誰當房主由 index.html 決定。 */
window.P2P = (() => {
  const V = 6, PREFIX = 'tw-pickleball-online-';
  // hz 是每秒最多送幾則。EMQX 實測每秒超過約 11 則就會丟掉
  const BROKERS = [
    {url: 'wss://mqttgo.io:8084/mqtt', hz: 36},                            // 台灣
    {url: 'wss://mqttgo.io:8084/mqtt', hz: 36, spare: 60},                 // 第二條線：平常空著專門送擊球，不會排在位置訊息後面；第一條塞住時才接手（spare 是讓位的毫秒數）
    {url: 'wss://broker.emqx.io:8084/mqtt', hz: 10},
    {url: 'wss://broker.hivemq.com:8884/mqtt', hz: 20},
    {url: 'wss://iot.coreflux.cloud:443/mqtt', hz: 25}                     // 走 443 埠，給只開放一般網頁連線的 Wi-Fi 用
  ];
  const ICE = {iceServers: [{urls: ['stun:stun.l.google.com:19302', 'stun:stun.cloudflare.com:3478']}]};
  const FRAME = 30, REPLY = 20, BEAT = 1000, QUIET = 6000, MAX_PEERS = 4, NEVER = -1e9;   // 毫秒
  const now = () => performance.now(), num = v => typeof v === 'number' && Number.isFinite(v);
  const isObj = v => v && typeof v === 'object' && !Array.isArray(v);
  const enc = new TextEncoder(), dec = new TextDecoder();
  const hex = a => Array.from(a, b => b.toString(16).padStart(2, '0')).join('');
  const rand = n => hex(crypto.getRandomValues(new Uint8Array(n)));
  const sha = async t => new Uint8Array(await crypto.subtle.digest('SHA-256', enc.encode(t)));

  /* ---------- 中繼：最小的 MQTT 5 客戶端，只用 QoS 0。連線可以先開好，進房時再訂閱主題 ---------- */
  function relay(cfg) {
    const subs = new Map(), slowest = 250, fastest = 1000 / cfg.hz;   // subs：主題 -> {data, state, pid, ok}
    let ws = null, hello = false, open = false, buf = new Uint8Array(0), pid = 0, fails = 0, retry = 0, timer = 0, bornAt = 0, inAt = 0, pingAt = 0, patience = 3000, wanted = 0, tokens = 5, tokenAt = 0, gap = fastest;
    const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
    const post = (type, ...parts) => {
      const len = []; let n = parts.reduce((a, p) => a + p.length, 0), at;
      const size = n; do { let d = n % 128; n = n >> 7; if (n) d |= 128; len.push(d); } while (n);
      const o = new Uint8Array(1 + len.length + size); o[0] = type; o.set(len, 1); at = 1 + len.length;
      for (const p of parts) { o.set(p, at); at += p.length; }
      ws.send(o);
    };
    const varint = (b, i) => { let n = 0, m = 1, d; do { if (i >= b.length) return null; d = b[i++]; n += (d & 127) * m; m *= 128; } while (d & 128 && m < 2 ** 28); return [n, i]; };
    const id16 = () => { pid = pid % 65535 + 1; return [pid >> 8, pid & 255, 0]; };
    // 最後的 4 是 No Local：自己送出的訊息不要再傳回來。少了這些回音，伺服器才不會為了等確認而拖住對方的訊息
    const sync = () => { if (ws && hello) for (const [t, s] of subs) if (!s.pid) { const h = id16(); s.pid = pid; post(0x82, h, str(t), [4]); } };

    function parse() {
      for (;;) {
        const head = varint(buf, 1); if (!head) return;
        const [n, i] = head; if (n > 65536) return drop(); if (buf.length < i + n) return;
        const type = buf[0] >> 4, qos = buf[0] >> 1 & 3, b = buf.slice(i, i + n); buf = buf.slice(i + n);
        if (type === 2) { if (b[1]) return drop(); open = true; }
        else if (type === 9) { for (const s of subs.values()) if (s.pid === (b[0] << 8 | b[1])) { s.ok = b[b.length - 1] < 128; s.state(); } }
        else if (type === 3) {
          let at = 2 + (b[0] << 8 | b[1]); const s = subs.get(dec.decode(b.subarray(2, at)));
          if (qos) at += 2; const p = varint(b, at); if (p) s?.data(b.slice(p[1] + p[0]));
        } else if (type === 14) return drop();
      }
    }
    function connect() {
      clearTimeout(retry); retry = 0; hello = open = false; buf = new Uint8Array(0); bornAt = inAt = now(); pingAt = 0; timer ||= setInterval(care, 500);
      let me; try { me = ws = new WebSocket(cfg.url, 'mqtt'); } catch { return; }
      me.binaryType = 'arraybuffer';
      me.onopen = () => {
        if (me !== ws) return;
        post(0x10, str('MQTT'), [5, 2, 0, 60, 0], str('pb' + rand(9)));
        hello = true; sync();                                              // 不等伺服器回應就訂閱，省一次來回
      };
      me.onmessage = e => {
        if (me !== ws || !(e.data instanceof ArrayBuffer)) return;
        inAt = now(); const a = new Uint8Array(e.data);
        if (buf.length) { const b = new Uint8Array(buf.length + a.length); b.set(buf); b.set(a, buf.length); buf = b; } else buf = a;
        parse();
      };
      me.onclose = () => { if (me === ws) drop(); };
    }
    // 斷線：原本穩定的連線馬上重連；一直連不上或剛連上就被踢掉，間隔慢慢拉長
    function drop() {
      const old = ws; if (open && now() - bornAt > 10000) fails = 0; ws = null; hello = open = false; old?.close();
      for (const s of subs.values()) { s.pid = 0; s.ok = false; s.state(); }
      clearTimeout(retry); retry = 0;
      if (subs.size || now() < wanted) retry = setTimeout(connect, fails++ ? Math.min(15000, 400 * 2 ** fails) * (.7 + Math.random() * .6) : 80);
      else { clearInterval(timer); timer = 0; }
    }
    // 換網路後，舊連線可能看起來還開著，其實已經不通：太久沒消息就問一聲，沒回應就重連
    const ask = ms => { if (open) { patience = ms; pingAt = now(); post(0xC0); } };
    function care() {
      const t = now(); if (!ws) return;
      if (!open) { if (t - bornAt > 9000) drop(); return; }
      if (!subs.size && t > wanted) return drop();
      if (pingAt > inAt) { if (t - pingAt > patience) drop(); } else if (t - inAt > 4000) ask(3000);
      gap = Math.max(fastest, gap * .85);
    }
    return {
      warm() { wanted = now() + 120000; if (!ws && !retry) connect(); },
      listen(topic, data, state) { subs.set(topic, {data, state, pid: 0, ok: false}); if (!ws && !retry) connect(); else sync(); },
      unlisten(topic, data) { if (subs.get(topic)?.data !== data) return; subs.delete(topic); wanted = now() + 60000; if (open) post(0xA2, id16(), str(topic)); },
      up: topic => open && !!subs.get(topic)?.ok,
      probe() { if (open) { ask(1200); setTimeout(care, 1250); } else if (retry) connect(); },
      redo() { fails = 0; if (subs.size) { drop(); connect(); } },
      gap: () => gap,
      slow() { gap = Math.min(slowest, Math.max(gap, FRAME) * 1.5); },
      /* 送一則；太快或塞住時不送，回傳 false。平常留一點額度給擊球這種急件 */
      pub(topic, bytes, urgent) {
        const t = now(); tokens = Math.min(5, tokens + (t - tokenAt) / gap); tokenAt = t;
        if (!open || tokens < (urgent ? 1 : 2) || ws.bufferedAmount > (urgent ? 16384 : 2048)) return false;
        tokens--; post(0x30, str(topic), [0], bytes); return true;
      }
    };
  }
  const relays = BROKERS.map(relay);

  async function join(name) {
    const [topic, raw] = await Promise.all([sha('topic6:' + PREFIX + name), sha('key:' + PREFIX + name)]);
    const key = await crypto.subtle.importKey('raw', raw, 'AES-GCM', false, ['encrypt', 'decrypt']);
    const base = 'twpb/' + hex(topic.slice(0, 16)) + '/', id = rand(6), additionalData = enc.encode('v6');
    const seal = async text => {
      const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({name: 'AES-GCM', iv, additionalData}, key, enc.encode(text)));
      const o = new Uint8Array(12 + c.length); o.set(iv); o.set(c, 12); return o;
    };
    const unseal = async b => JSON.parse(dec.decode(await crypto.subtle.decrypt({name: 'AES-GCM', iv: b.slice(0, 12), additionalData}, key, b.slice(12))));
    const farewell = {v: V, i: id, q: 1}, sealedFarewell = await seal(JSON.stringify(farewell));   // 關頁面時來不及加密，先準備好

    return new Promise((resolve, reject) => {
      const links = new Map(), listeners = new Set();
      let mine = {}, live = null, seq = 0, epoch = 0, left = false, opened = false, old = false, fault = '';
      let dirty = false, urgent = false, soon = true, repeat = 0, allAt = NEVER, askedAt = NEVER;
      const times = new Float64Array(1024), changed = new Map();             // 每則訊息的送出時間；每個欄位最後在哪一則改變

      /* ---------- 對方和每條路的狀況 ---------- */
      const heard = l => now() - l.at < QUIET;                              // 我收得到對方
      const alive = l => heard(l) && now() - l.knownAt < QUIET;             // 對方也說收得到我
      const peers = () => [{peer: id, sameTab: true, isMe: true, presence: mine},
        ...[...links].filter(([, l]) => alive(l)).map(([k, l]) => ({peer: k, sameTab: false, isMe: false, presence: l.d}))];
      const fire = () => { if (!left) for (const f of [...listeners]) f({peers: peers()}); };
      const ready = () => { if (!opened && !left) { opened = true; clearTimeout(limit); resolve(room); } };
      /* s、at：在這條路收到對方最新一則的編號和時間；out：我送出、對方還沒確認的 [編號, 時間]；rtt、dev：來回時間和抖動 */
      const way = (l, k) => { let p = l.ways.get(k); if (!p) l.ways.set(k, p = {s: 0, at: NEVER, out: [], ack: 0, seen: 0, rtt: 0, dev: 0, sentAt: NEVER}); return p; };
      const usable = (l, k) => k[0] === 'r' ? relays[k[1]].up(base + k[1]) : k === 'p' ? l.conn?.open : l.rtcs.some(c => c.k === k && c.ch.readyState === 'open');
      const every = k => k[0] === 'r' ? Math.max(FRAME + 10, relays[k[1]].gap()) : FRAME;
      // 由好到壞排出現在能用的路：單程時間、抖動、該到卻還沒到的確認、等下一則的時間
      function rank(l) {
        const t = now(), o = [];
        for (const [k, p] of l.ways) {
          if (!p.rtt || !usable(l, k)) continue;
          const wait = p.out.length ? t - p.out[0][1] : 0, late = Math.max(0, wait - p.rtt - 2 * p.dev - 100);
          o.push({k, late, cost: (p.rtt / 2 + p.dev + late + every(k) / 2) * (k === l.main ? .8 : 1) + (k[0] === 'r' ? 5 + (BROKERS[k[1]].spare || 0) : 0)});
        }
        o.sort((a, b) => a.cost - b.cost); l.main = o[0]?.k || ''; return o;
      }

      function receive(m, k, from) {
        if (left || !isObj(m)) return;
        if (m.v !== V) { if (k === 'p') old = true; return; }                // 對方還在用舊版
        if (typeof m.i !== 'string' || !/^[0-9a-f]{12}$/.test(m.i) || m.i === id || from && m.i !== from) return;
        let l = links.get(m.i); const t = now();
        if (m.q) { if (l) { l.gone = true; l.at = Math.min(l.at, t - QUIET); fire(); } return; }   // 對方關掉或重新載入頁面
        if (!Number.isSafeInteger(m.s) || m.s < 1 || !num(m.e) || l?.gone && m.s <= l.s) return;   // 慢的中繼晚到的舊訊息，不能讓離開的人復活
        if (!isObj(m.d) && !(isObj(m.f) && l && m.b <= l.s)) return;         // 只帶改變的部分，但我沒有它的前一版：等下一則完整的
        if (!l) {
          if (links.size >= MAX_PEERS) { const dead = [...links].find(([, q]) => !heard(q)); if (!dead) return; forget(...dead); }
          links.set(m.i, l = {born: t, gone: false, d: m.d, s: 0, got: 0, at: NEVER, knownAt: NEVER, ways: new Map(), main: '', e: m.e, conn: null, rtcs: [], a: 0, tries: 0, dialAt: NEVER, sig: null, sigAt: NEVER, shaky: NEVER});
          soon = true;                                                       // 第一次看到這個人：馬上回應，不等下一次例行訊息
        }
        const p = way(l, k); if (m.s <= p.s) return;
        p.s = m.s; p.at = t;
        const h = isObj(m.h) && m.h[id];
        if (isObj(h)) {
          l.knownAt = t;
          for (const n in h) {
            const v = h[n], q = l.ways.get(n); if (!q || !Array.isArray(v) || !Number.isSafeInteger(v[0]) || !num(v[1]) || v[0] < 1 || v[0] > seq) continue;
            // 去程和回程走同一條路，才拿來量這條路的來回時間
            if (n === k && v[0] > q.seen && seq - v[0] < 1000) { const x = Math.min(Math.max(.1, t - times[v[0] % 1024] - v[1]), q.rtt * 3 + 300 || 5000); q.seen = v[0]; if (q.rtt) { q.dev += (Math.abs(x - q.rtt) - q.dev) * .2; q.rtt += (x - q.rtt) * .2; } else { q.rtt = x; q.dev = x / 5; } }
            if (v[0] > q.ack) { q.ack = v[0]; while (q.out.length && q.out[0][0] <= v[0]) q.out.shift(); }
            l.got = Math.max(l.got, v[0]);
          }
        }
        l.at = t; l.gone = false;
        if (m.e > l.e) { l.e = m.e; redial(l); }                           // 對方換了網路
        if (isObj(m.x) && m.x.to === id) signalIn(l, m.i, m.x);
        if (m.s <= l.s) return;
        l.s = m.s; l.d = m.d || Object.fromEntries(Object.entries({...l.d, ...m.f}).filter(([, v]) => v !== null)); fire();
        if (live && k === l.main) flush(true);                               // 收到就回，讓中繼伺服器馬上得到確認，下一則不會被拖住
      }

      /* ---------- 送出 ---------- */
      const merge = patch => {
        mine = {...mine};
        for (const k in patch) { const v = patch[k] ?? undefined; if (v === mine[k]) continue; changed.set(k, seq + 1); if (v === undefined) delete mine[k]; else mine[k] = v; }
      };
      function flush(reply, final) {
        if (left) return;
        const t = now(), all = final || urgent || soon && t - allAt >= 40 || t - allAt >= BEAT, via = new Set(), to = new Set(); let since = Infinity;
        if (all) { relays.forEach((r, i) => via.add('r' + i)); for (const c of conns) to.add(c); for (const l of links.values()) for (const c of l.rtcs) to.add(c); }
        else if (live || dirty) for (const [who, l] of links) {
          if (!heard(l) || mine.opp && mine.opp !== who) continue;           // 比賽中只顧對手，其他等著的人收例行訊息就好
          const o = rank(l), lag = o[0]?.late; since = Math.min(since, l.got); if (lag && o[0].k[0] !== 'r') l.shaky = t;
          // 最快的那條在遲疑，就同時走第二條；直連剛掉過包時，接下來幾秒直連和中繼都走
          for (const w of lag ? o.slice(0, 2) : t - l.shaky < 3000 ? [o.find(w => w.k[0] !== 'r'), o.find(w => w.k[0] === 'r')] : o.slice(0, 1)) {
            if (!w) continue; const k = w.k;
            const gap = k[0] === 'r' ? reply ? REPLY : every(k) : repeat ? 14 : FRAME;
            if (t - way(l, k).sentAt < gap - 2) continue;
            if (k[0] === 'r') via.add(k); else { to.add(k === 'p' ? l.conn : l.rtcs.find(c => c.k === k)); if (repeat) repeat--; }
          }
        }
        if (!via.size && !to.size) return;
        if (live) { const f = live(); if (f) merge(f); }
        const m = {v: V, i: id, s: ++seq, e: epoch, h: {}}; times[seq % 1024] = t;
        if (all || !since) m.d = mine; else { m.b = since; m.f = {}; for (const [k, s] of changed) if (s > since) m.f[k] = mine[k] ?? null; }
        for (const [k, l] of links) for (const [n, p] of l.ways) if (t - p.at < (all ? 3000 : 250)) (m.h[k] ||= {})[n] = [p.s, Math.round((t - p.at) * 10) / 10];
        for (const l of links.values()) if (l.sig && t - l.sigAt > 400 && (all || heard(l))) { l.sigAt = t; m.x = l.sig; break; }
        const text = JSON.stringify(m), sent = (l, k) => { const p = way(l, k); p.sentAt = t; if (p.out.length < 64) p.out.push([m.s, t]); };
        for (const c of to) {
          if (c.ch) { if (c.ch.readyState === 'open' && (all || c.ch.bufferedAmount < 1500)) { try { c.ch.send(text); sent(c.l, c.k); } catch {} } }
          else if (c.open && (c.dataChannel?.bufferedAmount ?? 0) < 4096) { c.send(m); const l = links.get(c.who); if (l?.conn === c) sent(l, 'p'); }
        }
        if (via.size) {
          for (const k of via) for (const l of links.values()) way(l, k).sentAt = t;
          seal(text).then(b => { for (const k of via) if (relays[k[1]].pub(base + k[1], b, all)) for (const l of links.values()) sent(l, k); }).catch(() => {});
        }
        if (urgent) repeat = 3;                                              // 直連可能掉包：擊球和計分緊接著多送幾次
        dirty = urgent = false; if (all) { allAt = t; soon = false; }
      }

      /* ---------- 直連：id 較小的一方撥，連線資料（SDP）附在訊息裡重複送，直到接通 ---------- */
      const end = c => { const i = c.l.rtcs.indexOf(c); if (i < 0) return; c.l.rtcs.splice(i, 1); c.l.ways.delete(c.k); if (c.l.sig?.a === c.a) c.l.sig = null; c.pc.close(); };
      const forget = (k, l) => { for (const c of [...l.rtcs]) end(c); l.conn?.close(); links.delete(k); };
      const redial = l => { l.tries = 0; l.dialAt = NEVER; };
      const good = l => [...l.ways].some(([k, p]) => k[0] !== 'r' && usable(l, k) && now() - p.at < 3500);
      function rtc(l, to, a) {
        const pc = new RTCPeerConnection(ICE), ch = pc.createDataChannel('g', {negotiated: true, id: 1, ordered: false, maxRetransmits: 0});
        const c = {l, a, k: 'd' + a, pc, ch, got: new Set(), set: null}; let wait = 0;
        c.tell = () => { wait = 0; const s = pc.localDescription; if (s && l.rtcs.includes(c) && ch.readyState !== 'open') { l.sig = {to, a, y: s.type === 'offer' ? 1 : 0, s: s.sdp}; l.sigAt = NEVER; soon = true; } };
        pc.onicecandidate = () => { wait ||= setTimeout(c.tell, 25); };
        pc.onconnectionstatechange = () => { if (pc.connectionState === 'failed') { fault = 'ice'; end(c); } };
        ch.onopen = () => { if (l.sig?.a === a) l.sig = null; soon = true; setTimeout(() => { for (const o of [...l.rtcs]) if (o.a < a) end(o); }, 1500); };   // 新的接通後才關舊的
        ch.onmessage = e => { try { receive(JSON.parse(e.data), c.k, to); } catch {} };
        ch.onclose = () => end(c);
        l.rtcs.push(c); return c;
      }
      function dial(l, to) {
        l.dialAt = now(); l.tries++; for (const c of [...l.rtcs]) if (c.ch.readyState !== 'open') end(c);
        try { const c = rtc(l, to, l.a = Math.max(l.a + 1, Math.round(now() / 100)));   // 編號只會變大，對方才分得出新舊
          c.pc.createOffer().then(o => c.pc.setLocalDescription(o)).then(c.tell).catch(() => end(c)); } catch {}
      }
      async function signalIn(l, from, x) {
        if (!Number.isSafeInteger(x.a) || x.a < 1 || typeof x.s !== 'string' || x.s.length > 9000 || !!x.y !== from < id || !window.RTCPeerConnection) return;
        const list = (x.s.match(/^a=candidate:.*$/gm) || []).map(s => s.trim().slice(2)); let c = l.rtcs.find(q => q.a === x.a);
        try {
          if (x.y && !c) {
            if (x.a <= l.a) return; l.a = x.a; for (const q of [...l.rtcs]) if (q.ch.readyState !== 'open') end(q);
            c = rtc(l, from, x.a); list.forEach(s => c.got.add(s));
            c.set = c.pc.setRemoteDescription({type: 'offer', sdp: x.s}).then(() => c.pc.createAnswer()).then(d => c.pc.setLocalDescription(d)).then(c.tell);
          } else if (!c) return;
          else if (!c.set) { list.forEach(s => c.got.add(s)); c.set = c.pc.setRemoteDescription({type: 'answer', sdp: x.s}); }
          await c.set; const sdpMid = /^a=mid:(\S+)/m.exec(x.s)?.[1] ?? '0';
          for (const candidate of list) if (!c.got.has(candidate)) { c.got.add(candidate); await c.pc.addIceCandidate({candidate, sdpMid, sdpMLineIndex: 0}).catch(() => {}); }
        } catch { if (c) end(c); }
      }

      /* ---------- 配對服務（PeerJS）：中繼找不到對方，或只找到很慢的中繼時，才撥號 ---------- */
      const conns = new Set();
      let peer = null, signal = false, holder = false, claim = true, peerOk = false, peerAt = 0, callAt = NEVER, calls = 0;
      function attach(conn) {
        const drop = () => { conns.delete(conn); const l = links.get(conn.who); if (l?.conn === conn) { l.conn = null; l.ways.delete('p'); } };
        conns.add(conn); conn.on('open', () => { soon = true; }); conn.on('close', drop); conn.on('error', drop);
        conn.on('data', m => { if (isObj(m) && !conn.who && m.v === V && typeof m.i === 'string') conn.who = m.i; receive(m, 'p', conn.who); const l = links.get(conn.who); if (l && !l.conn?.open) l.conn = conn; });
      }
      function call() {
        if (left || !signal || holder || now() - callAt < Math.min(60000, 6000 * 2 ** Math.max(0, calls - 2))) return;
        const found = [...links.values()].filter(heard), fast = l => [...l.ways].some(([k, p]) => p.rtt && usable(l, k) && (k[0] !== 'r' || p.rtt < 500));
        if (found.some(l => fast(l) || now() - l.born < 1200)) return;       // 剛找到的先等一下，才知道中繼快不快
        callAt = now(); calls++; for (const c of [...conns]) if (!c.open) { conns.delete(c); c.close(); }
        const c = peer.connect(PREFIX + name, {serialization: 'json', reliable: false}); if (c) attach(c);
      }
      function makePeer() {
        if (left || typeof Peer === 'undefined' || !window.RTCPeerConnection) return;
        const o = {config: ICE}, want = claim, p = want ? new Peer(PREFIX + name, o) : new Peer(o), before = peer;
        peer = p; signal = holder = peerOk = false; peerAt = now(); if (before && !before.destroyed) before.destroy();
        p.on('open', () => { if (p !== peer) return; signal = peerOk = true; holder = want; callAt = NEVER; call(); ready(); });
        p.on('disconnected', () => { if (p === peer) signal = false; });
        p.on('close', () => { if (p === peer) signal = false; });
        p.on('connection', c => { if (conns.size >= MAX_PEERS * 2) c.close(); else attach(c); });
        p.on('error', e => {
          if (p !== peer || left) return; fault = String(e.type || '').replace(/[^a-z-]/g, '').slice(0, 24);
          if (e.type === 'unavailable-id' && !holder) { claim = false; setTimeout(() => { if (p === peer) makePeer(); }, 50); }
          else if (e.type === 'peer-unavailable' && ![...links.values()].some(heard)) { claim = true; setTimeout(() => { if (p === peer) makePeer(); }, 300 + Math.random() * 1500); }
        });
      }

      /* ---------- 例行工作 ---------- */
      function care() {
        if (left) return; const t = now();
        for (const [k, l] of links) {
          if (!heard(l)) { if (t - l.at > 15000) forget(k, l); continue; }
          const o = rank(l)[0]; if (o?.k[0] === 'r' && o.late > 300) relays[o.k[1]].slow();      // 塞住了就少送一點
          if (good(l)) { if (t - l.dialAt > 10000) l.tries = 0; continue; }
          if (id < k && window.RTCPeerConnection && !l.d.bye && t - l.dialAt > (l.tries ? Math.min(60000, 8000 * 2 ** (l.tries - 1)) : 0)) dial(l, k);
        }
        // 比賽中突然完全沒消息，可能是自己的網路斷了或換了：不等例行檢查，馬上確認中繼還通不通
        if (live && links.size && t - askedAt > 3000 && ![...links.values()].some(l => t - l.at < 900)) { askedAt = t; for (const r of relays) r.probe(); }
        call(); fire();
      }
      function tendPeer() {
        if (left) return;
        if (peer?.destroyed || peer && !peerOk && now() - peerAt > 12000) makePeer(); else if (peer?.disconnected && peer.id) try { peer.reconnect(); } catch {}
      }
      // 換了網路，舊連線都作廢，全部重連；切到別的 App 一陣子才回來，先檢查還通不通
      const recheck = moved => {
        if (left) return; for (const r of relays) moved ? r.redo() : r.probe();
        if (moved) { epoch++; for (const l of links.values()) redial(l); if (signal && peer.id) peer.disconnect(); }
        callAt = NEVER; calls = 0; soon = true; tendPeer();
      };
      let hidAt = 0;
      const seen = () => { if (document.hidden) { hidAt = Date.now(); flush(false, true); } else if (Date.now() - hidAt > 3000) recheck(false); };
      const bye = () => { if (left) return; relays.forEach((r, i) => r.pub(base + i, sealedFarewell, true)); for (const l of links.values()) for (const c of l.rtcs) try { c.ch.send(JSON.stringify(farewell)); } catch {} for (const c of conns) if (c.open) c.send(farewell); };
      const net = navigator.connection, online = () => recheck(true); let kind = net?.type;
      const moved = () => { if (net.type !== kind) { kind = net.type; if (kind !== 'none') recheck(true); } };
      document.addEventListener('visibilitychange', seen); addEventListener('pagehide', bye); addEventListener('online', online); net?.addEventListener?.('change', moved);

      const inbox = relays.map((r, i) => async b => { if (b.length < 29 || b.length > 16384) return; let m; try { m = await unseal(b); } catch { return; } receive(m, 'r' + i); });
      relays.forEach((r, i) => r.listen(base + i, inbox[i], () => { if (r.up(base + i)) { soon = true; ready(); } }));
      makePeer();
      const timers = [setInterval(flush, 10), setInterval(care, 400), setInterval(tendPeer, 3000)];
      const stop = () => {
        left = true; timers.forEach(clearInterval); clearTimeout(limit); listeners.clear();
        document.removeEventListener('visibilitychange', seen); removeEventListener('pagehide', bye); removeEventListener('online', online); net?.removeEventListener?.('change', moved);
        relays.forEach((r, i) => r.unlisten(base + i, inbox[i])); for (const l of links.values()) for (const c of [...l.rtcs]) end(c); try { peer?.destroy(); } catch {}
      };
      const limit = setTimeout(() => { if (!opened) { stop(); reject(new Error('timeout')); } }, 15000);

      const room = {
        name, peers,
        /* 給畫面用的連線狀態：signal 配對服務、relays 可用中繼數、via 目前走哪條路、rtt 來回毫秒、
           half 只有單向通、old 對方是舊版、code 回報問題用的狀態碼 */
        status() {
          const all = [...links.values()], l = all.find(alive), o = l && rank(l)[0], up = relays.map((r, i) => r.up(base + i) ? 1 : 0);
          return {
            signal, relays: up.reduce((a, b) => a + b, 0), via: o ? o.k[0] === 'r' ? 'relay' : 'direct' : null, rtt: o ? l.ways.get(o.k).rtt : null, half: !l && all.some(heard), old: old && !l,
            get code() {      // 版本、P 配對服務、R 各中繼、H 收得到幾人 M 互通幾人、目前的路、I 直連進度和拿到的位址種類（h 內網 s 外網）、最後的錯誤
              const c = all.flatMap(q => q.rtcs).pop(), kinds = c ? ['host', 'srflx'].filter(s => c.pc.localDescription?.sdp.includes('typ ' + s)).map(s => s[0]).join('') : '';
              return `${V}-P${signal ? holder ? 2 : 1 : 0}-R${up.join('')}-H${all.filter(heard).length}M${all.filter(alive).length}${o ? '-' + o.k.slice(0, o.k[0] === 'r' ? 2 : 1) : ''}${c ? `-I${c.l.tries}${c.pc.iceConnectionState.slice(0, 2)}${kinds}` : ''}${fault && '-' + fault}`;
            }
          };
        },
        // 擊球和計分立刻走所有的路；還沒開打時的變動不多，也全部都送
        async presence(patch) {
          if (patch.g && patch.g !== mine.g) urgent = true; if (!live || patch.bye) soon = true;
          merge(patch); dirty = true; if (urgent) flush();
        },
        /* 比賽中由這裡決定何時送，每次送出前才向遊戲要最新的狀態 */
        live(f) { live = f; },
        onPeers(f) { listeners.add(f); setTimeout(fire); return () => listeners.delete(f); },
        async leave() { if (!left) { flush(false, true); setTimeout(stop, 300); } }
      };
    });
  }
  return {
    p2p: true, join, warm() { for (const r of relays) r.warm(); },
    presence: async () => {}, peers: () => [], onPeers: () => () => {},
    onConnection(f) { setTimeout(() => f(true)); return () => {}; }
  };
})();
