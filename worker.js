import { DurableObject } from "cloudflare:workers";
const CFG = {"name":"jam-server","motd":"Welcome to my server!","max":500,"key":"","save":true};

export default {
  fetch(req, env) {
    if (req.headers.get("Upgrade") !== "websocket") return new Response(CFG.name + " is online");
    if (CFG.key && new URL(req.url).searchParams.get("key") !== CFG.key)
      return new Response("Wrong password", { status: 403 });
    return env.ROOM.get(env.ROOM.idFromName("main")).fetch(req);
  }
};

export class Room extends DurableObject {
  async fetch(req) {
    if (this.ctx.getWebSockets().length >= CFG.max) return new Response("Full", { status: 503 });
    const [client, ws] = Object.values(new WebSocketPair());
    this.ctx.acceptWebSocket(ws);
    ws.serializeAttachment({ id: crypto.randomUUID(), name: null, rooms: ["default"],
      ip: req.headers.get("CF-Connecting-IP") || "" });
    return new Response(null, { status: 101, webSocket: client });
  }
  info(ws) { return ws.deserializeAttachment(); }
  user(u) { return { id: u.id, uuid: u.id, username: u.name }; }
  send(ws, m) { try { ws.send(JSON.stringify(m)); } catch {} }
  status(ws, id, text, listener, val) {
    this.send(ws, { cmd: "statuscode", code: (id === 100 ? "I:" : "E:") + id + " | " + text,
      code_id: id, listener, val });
  }
  peers(room) {
    return this.ctx.getWebSockets().filter(s => s.readyState === 1 && this.info(s).rooms.includes(room));
  }
  list(room, skip) {
    return this.peers(room).filter(s => s !== skip).map(s => this.info(s))
      .filter(u => u.name !== null).map(u => this.user(u));
  }
  tell(room, m, skip) {
    for (const s of this.peers(room)) if (s !== skip) this.send(s, { ...m, rooms: room });
  }
  async enter(ws, room) {
    this.send(ws, { cmd: "ulist", mode: "set", val: this.list(room), rooms: room });
    if (!CFG.save) return;
    const vars = await this.ctx.storage.list({ prefix: JSON.stringify(room) + ":" });
    for (const v of vars.values()) this.send(ws, { cmd: "gvar", name: v.name, val: v.val, rooms: room });
  }

  async webSocketMessage(ws, raw) {
    let m;
    try { m = JSON.parse(raw); } catch { return this.status(ws, 101, "Syntax"); }
    if (!m || typeof m.cmd !== "string") return this.status(ws, 101, "Syntax");
    const me = this.info(ws), L = m.listener;
    const rooms = [].concat(m.rooms ?? me.rooms).map(String).filter(r => me.rooms.includes(r));
    const ok = val => this.status(ws, 100, "OK", L, val);
    switch (m.cmd) {
      case "handshake":
        this.send(ws, { cmd: "client_ip", val: me.ip });
        this.send(ws, { cmd: "server_version", val: "0.2.0" });
        this.send(ws, { cmd: "motd", val: CFG.motd });
        this.send(ws, { cmd: "client_obj", val: this.user(me) });
        await this.enter(ws, "default");
        return ok();
      case "setid":
        if (me.name !== null) return this.status(ws, 107, "ID already set", L, this.user(me));
        me.name = String(m.val).slice(0, 40);
        ws.serializeAttachment(me);
        for (const r of me.rooms) this.tell(r, { cmd: "ulist", mode: "add", val: this.user(me) });
        return ok(this.user(me));
      case "gmsg":
        for (const r of rooms) this.tell(r, { cmd: "gmsg", val: m.val });
        return ok();
      case "gvar":
        for (const r of rooms) {
          if (CFG.save) await this.ctx.storage.put(JSON.stringify(r) + ":" + String(m.name).slice(0, 100), { name: m.name, val: m.val });
          this.tell(r, { cmd: "gvar", name: m.name, val: m.val });
        }
        return ok();
      case "pmsg":
      case "pvar": {
        if (me.name === null) return this.status(ws, 111, "ID required", L);
        const want = [].concat(m.id);
        let found = false;
        for (const r of rooms) for (const s of this.peers(r)) {
          const u = this.info(s);
          if (!want.some(w => [u.id, u.name].includes(w?.id ?? w?.username ?? w))) continue;
          found = true;
          this.send(s, { cmd: m.cmd, name: m.name, val: m.val, origin: this.user(me), rooms: r });
        }
        return found ? ok() : this.status(ws, 103, "ID not found", L);
      }
      case "link": {
        if (me.name === null) return this.status(ws, 111, "ID required", L);
        const next = [...new Set([].concat(m.val).map(x => String(x).slice(0, 40)))].slice(0, 10);
        for (const r of me.rooms) this.tell(r, { cmd: "ulist", mode: "remove", val: this.user(me) }, ws);
        me.rooms = next;
        ws.serializeAttachment(me);
        for (const r of next) {
          this.tell(r, { cmd: "ulist", mode: "add", val: this.user(me) }, ws);
          await this.enter(ws, r);
        }
        return ok();
      }
      case "unlink":
        for (const r of me.rooms) this.tell(r, { cmd: "ulist", mode: "remove", val: this.user(me) }, ws);
        me.rooms = ["default"];
        ws.serializeAttachment(me);
        this.tell("default", { cmd: "ulist", mode: "add", val: this.user(me) }, ws);
        await this.enter(ws, "default");
        return ok();
      default:
        return this.status(ws, 109, "Invalid command", L);
    }
  }
  webSocketClose(ws) { this.leave(ws); try { ws.close(1000); } catch {} }
  webSocketError(ws) { this.leave(ws); }
  leave(ws) {
    const me = this.info(ws);
    if (me.name !== null)
      for (const r of me.rooms) this.tell(r, { cmd: "ulist", mode: "remove", val: this.user(me) }, ws);
  }
}
