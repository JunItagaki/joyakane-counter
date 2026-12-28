// サーバーとの通信。WebSocketを使い、つながらない間は定期取得で補う。
// window.DEMO のときは、サーバーの代わりに親ページとやりとりする。
window.Net = {
  connect(role, onState, onLink) {
    if (window.DEMO) {
      addEventListener("message", (e) => {
        if (e.source === parent && e.data?.kane === "state") { onLink(true); onState(e.data.state); }
      });
      parent.postMessage({ kane: "hello" }, "*");
      return;
    }
    let ws, wait = 1000, up = false, heard = 0, seen = "";
    const take = (s) => {
      // 遅れて届いた古い状態で上書きしない
      const [run, rev] = seen ? seen.split(".").map(Number) : [0, -1];
      if (s.run < run || (s.run === run && s.rev < rev)) return;
      seen = s.run + "." + s.rev;
      onState(s);
    };
    this.take = take;
    const open = () => {
      const proto = location.protocol === "https:" ? "wss:" : "ws:";
      ws = new WebSocket(`${proto}//${location.host}/api/ws?role=${role}`);
      ws.onopen = () => { up = true; wait = 1000; heard = Date.now(); onLink(true); };
      ws.onmessage = (e) => { heard = Date.now(); if (e.data !== "pong") take(JSON.parse(e.data)); };
      ws.onclose = () => {
        up = false; onLink(false);
        setTimeout(open, wait + Math.random() * 1000);
        wait = Math.min(wait * 2, 20000);
      };
    };
    open();
    setInterval(() => {
      if (!up) return;
      if (Date.now() - heard > 100000) ws.close(); else ws.send("ping");
    }, 40000);
    const poll = async () => {
      if (up || document.hidden) return;
      try { const r = await fetch("/api/state"); if (r.ok) take(await r.json()); } catch { /* 次回に任せる */ }
    };
    setInterval(poll, 10000);
    document.addEventListener("visibilitychange", poll);
  },
  async send(op, pin) {
    if (window.DEMO) { parent.postMessage({ kane: "op", op }, "*"); return { status: 200 }; }
    const r = await fetch("/api/op", {
      method: "POST",
      headers: { "Content-Type": "application/json", "X-Count-Pin": encodeURIComponent(pin) },
      body: JSON.stringify(op),
      signal: AbortSignal.timeout(8000),
    });
    const body = await r.json().catch(() => ({}));
    if (r.ok) this.take?.(body);
    return { status: r.status, body };
  },
};
