export default {
  async fetch(request, env) {
    const url = new URL(request.url);

    if (url.pathname === "/health") {
      return Response.json({ ok: true });
    }

    const clientId = url.searchParams.get("clientId");
    if (!clientId) {
      return Response.json({ ok: false, error: "missing clientId" }, { status: 400 });
    }

    const id = env.ROOM.idFromName(clientId);
    const stub = env.ROOM.get(id);
    return stub.fetch(request);
  }
};

export class RelayRoom {
  constructor(ctx, env) {
    this.ctx = ctx;
    this.env = env;
    this.sessions = new Map();

    for (const ws of this.ctx.getWebSockets()) {
      const meta = ws.deserializeAttachment();
      if (meta) {
        this.sessions.set(ws, meta);
      }
    }
  }

  async fetch(request) {
    const url = new URL(request.url);

    if (request.headers.get("Upgrade") === "websocket" && url.pathname === "/ws") {
      const role = url.searchParams.get("role");
      const clientId = url.searchParams.get("clientId");

      if (!role || !clientId) {
        return Response.json({ ok: false, error: "missing role or clientId" }, { status: 400 });
      }

      const pair = new WebSocketPair();
      const client = pair[0];
      const server = pair[1];
      const meta = {
        role,
        clientId,
        connectedAt: Date.now()
      };

      server.serializeAttachment(meta);
      this.ctx.acceptWebSocket(server);
      this.sessions.set(server, meta);

      await this.broadcastStatus();
      server.send(JSON.stringify({
        type: "hello",
        clientId,
        role
      }));

      if (role === "runtime") {
        await this.flushQueue(true);
      }

      return new Response(null, {
        status: 101,
        webSocket: client
      });
    }

    if (url.pathname === "/status") {
      return Response.json(await this.getStatus());
    }

    return Response.json({ ok: false, error: "not found" }, { status: 404 });
  }

  async webSocketMessage(ws, message) {
    let packet;
    try {
      packet = JSON.parse(typeof message === "string" ? message : new TextDecoder().decode(message));
    } catch {
      ws.send(JSON.stringify({ type: "error", error: "invalid json" }));
      return;
    }

    const meta = this.sessions.get(ws) || ws.deserializeAttachment();
    if (!meta) {
      ws.send(JSON.stringify({ type: "error", error: "missing session" }));
      return;
    }

    if (packet.type === "hello") {
      ws.send(JSON.stringify({
        type: "hello",
        clientId: meta.clientId,
        role: meta.role
      }));
      await this.broadcastStatus();
      return;
    }

    if (packet.type === "status_request") {
      ws.send(JSON.stringify(await this.getStatusPacket()));
      return;
    }

    if (meta.role === "controller" && packet.type === "command") {
      if (typeof packet.source !== "string" || packet.source === "") {
        ws.send(JSON.stringify({ type: "error", error: "missing source" }));
        return;
      }

      const command = {
        type: "command",
        id: crypto.randomUUID(),
        label: typeof packet.label === "string" ? packet.label : "",
        source: packet.source,
        createdAt: Date.now(),
        deliveredAt: 0
      };

      const queue = await this.getQueue();
      queue.push(command);
      await this.setQueue(queue);
      ws.send(JSON.stringify({
        type: "queued",
        id: command.id,
        label: command.label
      }));
      await this.flushQueue(false);
      await this.broadcastStatus();
      return;
    }

    if (meta.role === "runtime" && packet.type === "result") {
      const result = {
        type: "result",
        id: typeof packet.id === "string" ? packet.id : "",
        success: packet.success === true,
        message: typeof packet.message === "string" ? packet.message : "",
        createdAt: Date.now()
      };

      const queue = await this.getQueue();
      const nextQueue = [];
      for (const item of queue) {
        if (item.id !== result.id) {
          nextQueue.push(item);
        }
      }
      await this.setQueue(nextQueue);
      await this.ctx.storage.put("lastResult", result);
      this.sendToRole("controller", JSON.stringify(result));
      await this.broadcastStatus();
    }
  }

  async webSocketClose(ws) {
    const meta = this.sessions.get(ws) || ws.deserializeAttachment();
    this.sessions.delete(ws);
    if (meta && meta.role === "runtime") {
      const queue = await this.getQueue();
      for (const item of queue) {
        item.deliveredAt = 0;
      }
      await this.setQueue(queue);
    }
    await this.broadcastStatus();
  }

  async webSocketError(ws) {
    const meta = this.sessions.get(ws) || ws.deserializeAttachment();
    this.sessions.delete(ws);
    if (meta && meta.role === "runtime") {
      const queue = await this.getQueue();
      for (const item of queue) {
        item.deliveredAt = 0;
      }
      await this.setQueue(queue);
    }
    await this.broadcastStatus();
  }

  sendToRole(role, payload) {
    for (const [socket, meta] of this.sessions.entries()) {
      if (meta.role === role) {
        try {
          socket.send(payload);
        } catch {}
      }
    }
  }

  async getQueue() {
    return (await this.ctx.storage.get("queue")) || [];
  }

  async setQueue(queue) {
    await this.ctx.storage.put("queue", queue);
  }

  async flushQueue(forceAll) {
    const queue = await this.getQueue();
    if (!queue.length) {
      return;
    }

    const runtimeSockets = [];
    for (const [socket, meta] of this.sessions.entries()) {
      if (meta.role === "runtime") {
        runtimeSockets.push(socket);
      }
    }

    if (!runtimeSockets.length) {
      return;
    }

    let changed = false;
    for (const socket of runtimeSockets) {
      for (const command of queue) {
        if (!forceAll && command.deliveredAt && command.deliveredAt > 0) {
          continue;
        }
        try {
          socket.send(JSON.stringify(command));
          command.deliveredAt = Date.now();
          changed = true;
        } catch {}
      }
    }

    if (changed) {
      await this.setQueue(queue);
    }
  }

  async getStatus() {
    const queue = await this.getQueue();
    const lastResult = await this.ctx.storage.get("lastResult");
    let controllerConnected = false;
    let runtimeConnected = false;
    let clientId = "";

    for (const meta of this.sessions.values()) {
      if (meta.role === "controller") {
        controllerConnected = true;
      }
      if (meta.role === "runtime") {
        runtimeConnected = true;
      }
      if (!clientId && meta.clientId) {
        clientId = meta.clientId;
      }
    }

    return {
      ok: true,
      clientId,
      queueLength: queue.length,
      controllerConnected,
      runtimeConnected,
      lastResult: lastResult || null
    };
  }

  async getStatusPacket() {
    const status = await this.getStatus();
    status.type = "status";
    return status;
  }

  async broadcastStatus() {
    const status = JSON.stringify(await this.getStatusPacket());
    for (const socket of this.sessions.keys()) {
      try {
        socket.send(status);
      } catch {}
    }
  }
}
