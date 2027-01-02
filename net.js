// いっしょに遊ぶ：合言葉（6けたの数字）で、最大4人のブラウザをつなぐ。
// 1) まず直接つなぐ（PeerJS）。2) 家や町がちがって直接つながらないときは、中継サーバー（MQTT）を通す。
// 中継を通るものは、合言葉から作った鍵で暗号にする。部屋を作った人がまとめ役になり、みんなの知らせを配る。
// ゲームとのやりとりは TsuNet.open / send / close と TsuNet.emit だけ。
(() => {
  const LIB = "https://unpkg.com/peerjs@1.5.5/dist/peerjs.min.js", HEAD = "tsuiseireki-v1-", MAX = 4, QUIET = 20000, QUIET_RELAY = 40000;
  const ICE = { iceServers: [{ urls: "stun:stun.l.google.com:19302" }, { urls: "stun:stun.cloudflare.com:3478" }] };
  const RELAYS = ["wss://broker.emqx.io:8084/mqtt", "wss://broker.hivemq.com:8884/mqtt"];
  let peer = null, host = false, up = null, me = "", code = "", profile = "", token = 0, beat = 0, beatAt = 0, seen = 0, relay = null;
  const guests = new Map();   // まとめ役だけが持つ：id → { link, p, at }（link は put と close を持つ。link.relay = 中継）
  const say = o => { try { TsuNet.emit && TsuNet.emit(JSON.stringify(o)); } catch (e) { console.warn(e); } };
  const lib = () => window.Peer ? Promise.resolve() : new Promise((ok, ng) => { const s = document.createElement("script"); s.src = LIB; s.onload = ok; s.onerror = () => ng(new Error("lib")); document.head.appendChild(s); });
  const wait = ms => new Promise(r => setTimeout(r, ms));
  const direct = c => ({ put(o) { try { c.open && c.send(o); } catch (e) {} }, close() { try { c.close(); } catch (e) {} } });
  const put = (l, o) => { if (l) l.put(o); };
  const ok = (s, n) => typeof s === "string" && s.length <= n;
  const list = () => [{ id: "host", p: profile }, ...[...guests].filter(([, g]) => g.p).map(([id, g]) => ({ id, p: g.p }))];
  const all = (o, but) => { for (const [id, g] of guests) if (id !== but && g.p) put(g.link, o); };
  const roster = () => { const m = list(); all({ t: "list", m }); say({ k: "list", me: "host", m }); };
  const drop = id => { const g = guests.get(id); if (!g) return; guests.delete(id); g.link.close(); roster(); };

  // ---------------------------------------------------------------- 中継（MQTT 3.1.1 のうち、使うところだけ）
  const enc = new TextEncoder(), dec = new TextDecoder();
  const str = s => { const b = enc.encode(s); return [b.length >> 8, b.length & 255, ...b]; };
  function packet(type, head, body) {
    let n = head.length + (body ? body.length : 0); const len = []; do { let d = n % 128; n = Math.floor(n / 128); if (n) d |= 128; len.push(d); } while (n);
    const out = new Uint8Array(1 + len.length + head.length + (body ? body.length : 0)); out[0] = type; out.set(len, 1); out.set(head, 1 + len.length); if (body) out.set(body, 1 + len.length + head.length); return out;
  }
  /** 中継サーバー1つとのつながり。切れたら自分でつなぎ直す */
  function broker(url, topic, got) {
    let ws = null, up = false, dead = false, buf = new Uint8Array(0), ping = 0;
    const b = {
      get up() { return up; },
      pub(t, bytes) { if (up) try { ws.send(packet(0x30, str(t), bytes)); } catch (e) {} },
      close() { dead = true; clearInterval(ping); try { ws.close(); } catch (e) {} }
    };
    const open = () => {
      if (dead) return; buf = new Uint8Array(0); try { ws = new WebSocket(url, "mqtt"); } catch (e) { setTimeout(open, 5000); return; } const w = ws; ws.binaryType = "arraybuffer";
      const slow = setTimeout(() => { try { w.close(); } catch (e) {} }, 12000);
      w.onopen = () => w.send(packet(0x10, [...str("MQTT"), 4, 2, 0, 60, ...str("tsui" + Math.random().toString(36).slice(2, 14))]));
      w.onclose = () => { clearTimeout(slow); clearInterval(ping); up = false; if (!dead) setTimeout(open, 1500); };
      w.onmessage = e => {
        const add = new Uint8Array(e.data), nb = new Uint8Array(buf.length + add.length); nb.set(buf); nb.set(add, buf.length); buf = nb;
        for (;;) {
          let i = 1, n = 0, m = 1, d; do { if (i >= buf.length) return; d = buf[i++]; n += (d & 127) * m; m *= 128; } while (d & 128);
          if (buf.length < i + n) return; const type = buf[0] >> 4, qos = buf[0] >> 1 & 3, x = buf.slice(i, i + n); buf = buf.slice(i + n);
          if (type === 2) { if (x[1]) { w.close(); return; } w.send(packet(0x82, [0, 1, ...str(topic), 0])); ping = setInterval(() => { try { w.send(new Uint8Array([0xc0, 0])); } catch (e) {} }, 25000); }
          else if (type === 9) { clearTimeout(slow); up = true; }
          else if (type === 3) got(x.slice(2 + (x[0] << 8 | x[1]) + (qos ? 2 : 0)));
        }
      };
    };
    open(); return b;
  }
  /** 合言葉から、中継での部屋の場所と鍵を作る（中継の人には、合言葉も中身も見えない） */
  async function secret(want) {
    const base = await crypto.subtle.importKey("raw", enc.encode(want), "PBKDF2", false, ["deriveBits"]);
    const bits = new Uint8Array(await crypto.subtle.deriveBits({ name: "PBKDF2", hash: "SHA-256", salt: enc.encode("tsuiseireki-room-v2"), iterations: 200000 }, base, 384));
    return { topic: "tsuiseireki/" + [...bits.slice(0, 16)].map(x => x.toString(16).padStart(2, "0")).join(""), key: await crypto.subtle.importKey("raw", bits.slice(16), "AES-GCM", false, ["encrypt", "decrypt"]) };
  }
  /** 順番どおりに、暗号にして送る・ほどいて受けとる */
  const sealer = (key, out) => { let q = Promise.resolve(); return o => { q = q.then(async () => { const iv = crypto.getRandomValues(new Uint8Array(12)), c = new Uint8Array(await crypto.subtle.encrypt({ name: "AES-GCM", iv }, key, enc.encode(JSON.stringify(o)))), r = new Uint8Array(12 + c.length); r.set(iv); r.set(c, 12); out(r); }).catch(() => {}); return q; }; };
  const opener = (key, got) => { let q = Promise.resolve(); return b => { q = q.then(async () => { let o; try { o = JSON.parse(dec.decode(await crypto.subtle.decrypt({ name: "AES-GCM", iv: b.slice(0, 12) }, key, b.slice(12)))); } catch (e) { return; } if (o && typeof o === "object") got(o); }); }; };
  /** 中継の上の1本の道：大事な知らせは届くまで送り直し、位置は最新だけをまとめて送る */
  function channel(send, deliver, bye) {
    let n = 0, got = 0, wait = [], fresh = false, owe = false, places = {}, last = 0;
    const flush = again => { const s = Object.values(places); send({ q: got, u: again || fresh ? wait : [], s }); places = {}; fresh = owe = false; last = Date.now(); };
    const timer = setInterval(() => { const old = wait.length && Date.now() - last > 2500; if (old || fresh || owe || Object.keys(places).length) flush(old); }, 150);
    return {
      relay: true,
      put(o) { if (o.t === "s") places[o.id || ""] = o; else if (o.t === "b") owe = true; else { wait.push([++n, o]); fresh = true; } },
      take(f) { if (Array.isArray(f.u)) for (const x of f.u) { if (!Array.isArray(x)) continue; if (x[0] <= got) owe = true; else if (x[0] === got + 1) { got++; owe = true; deliver(x[1]); } } if (typeof f.q === "number") wait = wait.filter(x => x[0] > f.q); if (Array.isArray(f.s)) f.s.forEach(deliver); },
      close() { flush(true); clearInterval(timer); bye && bye(); }
    };
  }

  function relayHost(want) {
    const r = { bs: [], chans: new Map(), closed: false, close() { r.closed = true; setTimeout(() => r.bs.forEach(b => b.close()), 700); } };
    secret(want).then(({ topic, key }) => {
      if (r.closed) return;
      r.bs = RELAYS.map(url => {
        const read = opener(key, f => {
          if (r.closed || !ok(f.f, 32) || !/^[0-9a-f]+$/.test(f.f)) return; const id = "r" + f.f;
          const back = r.chans.has(id) ? null : sealer(key, x => b.pub(topic + "/" + f.f, x));
          if (f.t === "?") { if (back) back({ t: "!" }); return; }
          if (f.t === "bye") { if (r.chans.has(id)) drop(id); return; }
          let c = r.chans.get(id);
          if (!c) {
            if (!Array.isArray(f.u) || !f.u.length || f.u[0][0] !== 1) return;
            if (guests.size >= MAX - 1) { back({ t: "full" }); return; }
            c = channel(back, o => fromGuest(id, o), () => { back({ t: "bye" }); r.chans.delete(id); });
            r.chans.set(id, c); guests.set(id, { link: c, p: "", at: Date.now() });
          }
          const g = guests.get(id); if (g) g.at = Date.now(); c.take(f);
        });
        const b = broker(url, topic + "/h", read); return b;
      });
    }).catch(e => console.warn(e));
    return r;
  }

  function relayGuest(want, onLink, onData, onEnd) {
    const mine = [...crypto.getRandomValues(new Uint8Array(10))].map(x => x.toString(16).padStart(2, "0")).join("");
    const r = { id: "r" + mine, bs: [], chan: null, closed: false, any: () => r.bs.some(b => b.up), close() { if (r.closed) return; r.closed = true; clearInterval(r.ask); if (r.chan) r.chan.close(); setTimeout(() => r.bs.forEach(b => b.close()), 700); } };
    secret(want).then(({ topic, key }) => {
      if (r.closed) return; const outs = [];
      r.bs = RELAYS.map((url, i) => {
        const read = opener(key, f => {
          if (r.closed) return; seen = Date.now();
          if (f.t === "!") { if (r.chan) return; clearInterval(r.ask); r.bs.forEach((x, k) => { if (k !== i) x.close(); }); r.chan = channel(o => outs[i](o), onData, () => outs[i]({ t: "bye" })); onLink(r.chan); }
          else if (f.t === "full") onData({ t: "full" }); else if (f.t === "bye") onEnd(); else if (r.chan) r.chan.take(f);
        });
        const b = broker(url, topic + "/" + mine, read), seal = sealer(key, x => b.pub(topic + "/h", x)); outs[i] = o => seal({ ...o, f: mine }); return b;
      });
      r.ask = setInterval(() => outs.forEach((o, i) => { if (r.bs[i].up) o({ t: "?" }); }), 1200);
    }).catch(e => console.warn(e));
    return r;
  }

  // ---------------------------------------------------------------- 部屋
  function stop(why) {
    token++; clearInterval(beat); const p = peer, r = relay, l = up; for (const g of guests.values()) if (g.link.relay) g.link.close();
    peer = up = relay = null; guests.clear(); code = ""; if (l && !l.relay) l.close(); if (r) r.close(); if (p) try { p.destroy(); } catch (e) {}
    if (why !== undefined) say({ k: "closed", d: why });
  }

  function fromGuest(id, o) {
    const g = guests.get(id); if (!g || !o || typeof o !== "object") return; g.at = Date.now();
    if (o.t === "hi" && ok(o.p, 12000)) { g.p = o.p; roster(); }
    else if (o.t === "s" && ok(o.d, 300) && g.p) { all({ t: "s", id, d: o.d }, id); say({ k: "s", id, d: o.d }); }
    else if (o.t === "m" && ok(o.d, 60000) && g.p) { all({ t: "m", id, d: o.d }, id); say({ k: "m", id, d: o.d }); }
  }

  const number = () => String(100000 + crypto.getRandomValues(new Uint32Array(1))[0] % 900000);
  function opened(want) { code = want; me = "host"; relay = relayHost(want); say({ k: "open", d: code, host: true }); roster(); }

  function becomeHost(t, tries) {
    const want = number(); let done = false;
    /** 直接つなぐための受付が使えないとき：中継だけで部屋を作る */
    const alone = async () => { if (t !== token || done) return; done = true; opened(want); for (let i = 0; i < 40; i++) { await wait(500); if (t !== token || (relay && relay.bs.some(b => b.up))) return; } stop("net"); };
    if (!window.Peer) { alone(); return; }
    const p = new Peer(HEAD + want, { config: ICE }); peer = p; setTimeout(alone, 9000);
    p.on("open", () => { if (t !== token || done) return; done = true; opened(want); });
    p.on("disconnected", () => { if (t === token && done) setTimeout(() => { try { if (t === token && !p.destroyed) p.reconnect(); } catch (e) {} }, 1500); });
    p.on("error", e => { if (t !== token || done) return; if (e.type === "unavailable-id" && tries > 0) { done = true; p.destroy(); becomeHost(t, tries - 1); } else alone(); });
    p.on("connection", c => {
      const l = direct(c);
      c.on("open", () => { if (t !== token) return; if (guests.size >= MAX - 1) { l.put({ t: "full" }); setTimeout(() => l.close(), 800); return; } guests.set(c.peer, { link: l, p: "", at: Date.now() }); });
      c.on("data", o => fromGuest(c.peer, o));
      c.on("close", () => drop(c.peer)); c.on("error", () => drop(c.peer));
    });
  }

  function becomeGuest(t, want) {
    let open = false, p = null; const late = setTimeout(() => { if (t === token && !open) stop(relay && relay.any() ? "none" : "net"); }, 30000);
    const take = o => {
      if (t !== token || !o || typeof o !== "object") return; seen = Date.now();
      if (o.t === "full") { clearTimeout(late); stop("full"); return; }
      if (o.t === "list" && Array.isArray(o.m)) { if (!open) { open = true; clearTimeout(late); code = want; say({ k: "open", d: want, host: false }); } say({ k: "list", me, m: o.m.slice(0, MAX).filter(x => x && ok(x.id, 80) && ok(x.p, 12000)) }); }
      else if ((o.t === "s" && ok(o.d, 300)) || (o.t === "m" && ok(o.d, 60000))) say({ k: o.t, id: String(o.id), d: o.d });
    };
    const link = (l, id) => { if (t !== token || up) return false; up = l; me = id; put(l, { t: "hi", p: profile }); return true; };
    const viaRelay = () => {
      if (t !== token || up || relay) return;
      const r = relay = relayGuest(want, c => { if (link(c, r.id)) { const q = peer; peer = null; if (q) q.destroy(); } else r.close(); }, take, () => { if (t === token && up && up.relay) stop("gone"); });
    };
    setTimeout(viaRelay, 5000);   // 直接つながるのを少し待ってから、中継もためす
    if (!window.Peer) { viaRelay(); return; }
    p = new Peer({ config: ICE }); peer = p;
    p.on("error", () => viaRelay());
    p.on("open", id => {
      if (t !== token || up) return; const c = p.connect(HEAD + want, { reliable: true }), l = direct(c);
      c.on("open", () => { if (link(l, id)) { if (relay) { relay.close(); relay = null; } } else l.close(); });
      c.on("data", o => { if (up === l) take(o); });
      c.on("close", () => { if (t === token && up === l) stop(open ? "gone" : "net"); });
    });
  }

  const TsuNet = window.TsuNet = {
    emit: null,
    async open(asHost, want, p) {
      stop(); const t = token; host = asHost; profile = p; seen = beatAt = Date.now();
      await Promise.race([lib().catch(() => {}), wait(8000)]);
      if (t !== token) return;
      if (host) becomeHost(t, 5); else becomeGuest(t, want);
      beat = setInterval(() => {
        const now = Date.now(), slept = now - beatAt > 9000; beatAt = now;   // ほかのアプリを見ていて止まっていた：戻ってきたら、数え直す
        if (slept) { seen = now; for (const g of guests.values()) g.at = now; }
        if (host) { all({ t: "b" }); for (const [id, g] of [...guests]) if (now - g.at > (g.link.relay ? QUIET_RELAY : QUIET)) drop(id); }
        else if (code) { put(up, { t: "b" }); if (now - seen > (up && up.relay ? QUIET_RELAY : QUIET)) stop("gone"); }
      }, 3000);
    },
    /** 自分の姿が変わった */
    hello(p) { profile = p; if (!code) return; if (host) roster(); else put(up, { t: "hi", p }); },
    /** kind：s 位置など（すぐ古くなる） / m 大事な知らせ */
    send(kind, d) { if (!code) return; if (host) all({ t: kind, id: "host", d }); else put(up, { t: kind, d }); },
    close() { stop(); },
    /** どうつながっているか（確かめる用） */
    how() { return host ? [...guests.values()].map(g => g.link.relay ? "relay" : "direct") : up ? (up.relay ? "relay" : "direct") : ""; },
    room() { const r = new URLSearchParams(location.search).get("room"); return /^\d{6}$/.test(r || "") ? r : ""; },
    async copy() { const u = location.origin + location.pathname + "?room=" + code; try { await navigator.clipboard.writeText(u); return true; } catch (e) { return false; } }
  };
  addEventListener("pagehide", () => stop());
})();
