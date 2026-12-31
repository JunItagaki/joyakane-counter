import { DurableObject } from "cloudflare:workers";

const TOTAL = 108;
const MAX_FAILS = 10; // 合言葉を続けて間違えられる回数
const LOCK_MS = 5 * 60 * 1000;

const json = (body, status = 200) =>
  Response.json(body, { status, headers: { "Cache-Control": "no-store" } });

export default {
  async fetch(request, env) {
    const { pathname } = new URL(request.url);
    const known = ["/api/state", "/api/ws", "/api/op"].includes(pathname);
    if (!known) return json({ error: "not_found" }, 404);
    // 会場は1つなので、数える場所（Durable Object）も1つだけ使う
    return env.COUNTER.getByName("main").fetch(request);
  },
};

export class Counter extends DurableObject {
  constructor(ctx, env) {
    super(ctx, env);
    this.fails = new Map();
    ctx.setWebSocketAutoResponse(new WebSocketRequestResponsePair("ping", "pong"));
    ctx.blockConcurrencyWhile(async () => {
      // rings: 1打ごとの時刻。長さがそのまま回数になる
      this.state = (await ctx.storage.get("state")) ?? { run: 1, rev: 0, rings: [], ids: [] };
      // turn: 計測の担当番号。claimId: 今の担当を決めた claim の id。claims: 使われた claim の id（公開しない）
      // 以前の保存データにはないので補う
      this.state.turn ??= 0;
      this.state.claimId ??= null;
      this.state.claims ??= [];
    });
  }

  view() {
    const { run, rev, rings, ids, turn } = this.state;
    return {
      run,
      rev,
      turn,
      count: rings.length,
      total: TOTAL,
      last: rings.at(-1) ?? null,
      ids: ids.slice(-20),
      viewers: this.ctx.getWebSockets("view").length,
      counters: this.ctx.getWebSockets("count").length,
    };
  }

  broadcast() {
    const msg = JSON.stringify(this.view());
    for (const ws of this.ctx.getWebSockets()) {
      try { ws.send(msg); } catch { /* 切れた接続は無視 */ }
    }
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (url.pathname === "/api/state") return json(this.view());

    if (url.pathname === "/api/ws") {
      if (request.headers.get("Upgrade") !== "websocket") return json({ error: "expected_websocket" }, 426);
      const role = url.searchParams.get("role") === "count" ? "count" : "view";
      const [client, server] = Object.values(new WebSocketPair());
      this.ctx.acceptWebSocket(server, [role]);
      server.send(JSON.stringify(this.view()));
      if (role === "count") this.broadcast(); // 計測端末の台数を知らせる
      return new Response(null, { status: 101, webSocket: client });
    }

    if (request.method !== "POST") return json({ error: "method_not_allowed" }, 405);
    return this.operate(request);
  }

  authorize(request) {
    if (!this.env.COUNT_PIN) return json({ error: "pin_not_configured" }, 503);
    const ip = request.headers.get("CF-Connecting-IP") ?? "local";
    const now = Date.now();
    const f = this.fails.get(ip);
    if (f && f.n >= MAX_FAILS && now - f.at < LOCK_MS) return json({ error: "locked" }, 429);
    // 日本語の合言葉も使えるよう、ヘッダーではURLエンコードして送る
    let pin = "";
    try { pin = decodeURIComponent(request.headers.get("X-Count-Pin") ?? ""); } catch { /* 不正な値 */ }
    if (pin === this.env.COUNT_PIN) {
      this.fails.delete(ip);
      return null;
    }
    const n = f && now - f.at < LOCK_MS ? f.n + 1 : 1;
    this.fails.set(ip, { n, at: now });
    return json({ error: "wrong_pin" }, 401);
  }

  async operate(request) {
    const denied = this.authorize(request);
    if (denied) return denied;

    let op;
    try { op = await request.json(); } catch { return json({ error: "bad_json" }, 400); }
    if (op?.type === "check") return json(this.view());
    if (typeof op?.id !== "string" || op.id.length > 64) return json({ error: "bad_id" }, 400);

    if (op.type === "claim") return this.claim(op);

    const s = this.state;
    // 再送（同じid）は反映しない。担当でない端末の操作は、捨てずに返せるよう 409 にする
    if (s.ids.includes(op.id)) return json(this.view());
    if (s.claimId === null || op.turn !== s.turn) return json({ error: "not_active", turn: s.turn }, 409);
    // リセット前に溜まっていた操作は反映しない
    if (op.run !== s.run) return json(this.view());

    let rings = s.rings;
    let run = s.run;
    if (op.type === "ring") {
      const t = Number.isFinite(op.t) ? Math.min(op.t, Date.now()) : Date.now();
      if (rings.length < TOTAL) rings = [...rings, t];
    } else if (op.type === "undo") {
      rings = rings.slice(0, -1);
    } else if (op.type === "set") {
      if (!Number.isInteger(op.n) || op.n < 0 || op.n > TOTAL) return json({ error: "bad_count" }, 400);
      rings = rings.slice(0, op.n);
      while (rings.length < op.n) rings.push(Date.now());
    } else if (op.type === "reset") {
      rings = [];
      run += 1;
    } else {
      return json({ error: "bad_type" }, 400);
    }

    await this.save({ ...s, run, rev: s.rev + 1, rings, ids: [...s.ids, op.id].slice(-300) });
    return json(this.view());
  }

  // 計測の担当になる。force なら今の担当から切り替える
  async claim(op) {
    const s = this.state;
    if (s.claimId === op.id) return json(this.view()); // 同じ claim の再送
    if (s.claims.includes(op.id) || (s.claimId !== null && op.force !== true)) {
      return json({ error: "in_use", turn: s.turn }, 409);
    }
    await this.save({ ...s, rev: s.rev + 1, turn: s.turn + 1, claimId: op.id, claims: [...s.claims, op.id].slice(-50) });
    return json(this.view());
  }

  async save(next) {
    await this.ctx.storage.put("state", next);
    this.state = next;
    this.broadcast();
  }

  async webSocketMessage() { /* 閲覧側からの書き込みは受け付けない */ }

  async webSocketClose(ws) {
    if (this.ctx.getTags(ws).includes("count")) this.broadcast();
  }
}
