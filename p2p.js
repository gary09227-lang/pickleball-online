/* 免登入連線：用 PeerJS 讓兩個瀏覽器直接對傳資料（WebRTC）。
   介面和 Claude Artifact 的 room 相同，所以 index.html 的遊戲程式兩邊通用。
   房主的 Peer id 就是「前綴 + 房號」，其他人用房號連過去。 */
window.P2P = (() => {
  const PREFIX = 'tw-pickleball-online-';
  const SEND_MS = 33, BEAT_MS = 1000, QUIET_MS = 5000, MAX_GUESTS = 4;
  const isObj = v => v && typeof v === 'object' && !Array.isArray(v);

  function join(name, host) {
    return new Promise((resolve, reject) => {
      const peer = host ? new Peer(PREFIX + name, window.P2P_OPTIONS) : new Peer(window.P2P_OPTIONS);
      const links = new Map();            // peer id -> {conn, presence, seq, at}
      const listeners = new Set();
      let mine = {}, seq = 0, dirty = false, lastSend = 0, left = false, opened = false, retry = 0, dialAt = 0;

      const alive = l => l.presence && Date.now() - l.at < QUIET_MS;
      const peers = () => [{peer: peer.id, sameTab: true, isMe: true, presence: mine},
        ...[...links].filter(([, l]) => alive(l)).map(([id, l]) => ({peer: id, sameTab: false, isMe: false, presence: l.presence}))];
      const fire = () => { if (!left) for (const f of [...listeners]) f({peers: peers()}); };

      function send() {
        dirty = false; lastSend = Date.now(); seq++;
        for (const l of links.values()) {
          // 網路塞車時略過這一次，下一次會送出最新的完整狀態
          if (l.conn.open && (l.conn.dataChannel?.bufferedAmount ?? 0) < 16384) l.conn.send({s: seq, d: mine});
        }
      }
      function attach(conn) {
        const id = conn.peer, old = links.get(id);
        const l = {conn, presence: old?.presence ?? null, seq: 0, at: old?.at ?? 0};
        links.set(id, l); if (old && old.conn !== conn) old.conn.close();
        conn.on('open', () => send());
        conn.on('data', m => {
          if (links.get(id) !== l || !isObj(m) || !Number.isInteger(m.s) || m.s <= l.seq || !isObj(m.d)) return;
          l.seq = m.s; l.presence = m.d; l.at = Date.now(); fire();
        });
        const drop = () => { if (links.get(id) === l) { l.at = 0; if (host && !l.presence) links.delete(id); fire(); } };
        conn.on('close', drop); conn.on('error', drop);
      }
      function dial() {                   // 客人：連不到就重試
        if (left || host || peer.destroyed || peer.disconnected) return;
        const l = links.get(PREFIX + name);
        if (l?.conn.open && Date.now() - l.at < QUIET_MS) return;
        if (Date.now() - dialAt < 6000 && !retry) return;
        dialAt = Date.now(); retry = 0;
        attach(peer.connect(PREFIX + name, {serialization: 'json', reliable: false}));
      }
      const timer = setInterval(() => {
        if (left) return;
        if (dirty || Date.now() - lastSend > BEAT_MS) send();
      }, SEND_MS);
      const slow = setInterval(() => {
        if (left) return;
        if (opened && peer.disconnected && !peer.destroyed) peer.reconnect();
        dial(); fire();
      }, 2000);
      const stop = () => { left = true; clearInterval(timer); clearInterval(slow); clearTimeout(limit); listeners.clear(); peer.destroy(); };
      const limit = setTimeout(() => { if (!opened) { stop(); reject(new Error('timeout')); } }, 12000);

      const room = {
        name, peers,
        async presence(patch) {
          mine = {...mine};
          for (const k in patch) if (patch[k] === null) delete mine[k]; else mine[k] = patch[k];
          dirty = true;
        },
        onPeers(f) { listeners.add(f); setTimeout(fire); return () => listeners.delete(f); },
        async leave() { if (!left) { if (dirty) send(); stop(); } }
      };
      peer.on('open', () => { if (!opened) { opened = true; clearTimeout(limit); resolve(room); } retry = 1; dial(); });
      peer.on('connection', conn => {
        if (!host || (links.size >= MAX_GUESTS && !links.has(conn.peer))) return conn.close();
        attach(conn);
      });
      peer.on('error', e => {
        if (e.type === 'peer-unavailable') { retry = 1; return; }   // 房主還沒上線
        if (!opened) { stop(); reject(e); }
      });
    });
  }
  return {
    p2p: true, join,
    presence: async () => {}, peers: () => [], onPeers: () => () => {},
    onConnection(f) { setTimeout(() => f(true)); return () => {}; }
  };
})();
