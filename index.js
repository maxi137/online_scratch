// ═══════════════════════════════════════════════════════════════════
//  LiveScratch Server v4
//  Fix: alive-closure, rate-limit por cliente, validación de msgs,
//       cleanup limpio, stats de sala, health endpoint
// ═══════════════════════════════════════════════════════════════════
"use strict";

const WebSocket = require("ws");
const http = require("http");

const PORT = process.env.PORT || 8080;
const MAX_BYTES = 3 * 1024 * 1024; // 3 MB por mensaje
const XML_MAX = 2 * 1024 * 1024; // 2 MB XML de bloques
const META_MAX = 512 * 1024; // 512 KB metadata sprites
const RATE_LIMIT = 80; // mín ms entre mensajes de datos por cliente

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    const info = {
      ok: true,
      rooms: rooms.size,
      clients: allClients.size,
      up: Math.round(process.uptime()),
    };
    res.writeHead(200, { "Content-Type": "application/json" });
    res.end(JSON.stringify(info));
    return;
  }
  res.writeHead(200);
  res.end("LiveScratch Server v4 ✅");
});

const wss = new WebSocket.Server({ server, maxPayload: MAX_BYTES });
const rooms = new Map();
const allClients = new Map(); // id → { ws, name, color, roomId }
const uid = () => Math.random().toString(36).slice(2, 10);
const ts = () => new Date().toTimeString().slice(0, 8);
const log = (...a) => console.log(ts(), ...a);

// ── Room factory ──────────────────────────────────────────────────
function getRoom(id) {
  if (!rooms.has(id))
    rooms.set(id, {
      clients: new Map(),
      meta: new Map(), // id → { name, color }
      host: null,
      xml: null,
      spriteMeta: null,
      created: Date.now(),
    });
  return rooms.get(id);
}

// ── Send helpers ──────────────────────────────────────────────────
function safeSend(ws, data) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return false;
  try {
    ws.send(typeof data === "string" ? data : JSON.stringify(data));
    return true;
  } catch {
    return false;
  }
}

// Envío con rate-limit por cliente: mensajes "pesados" van a cola
function rlSend(ws, data) {
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  const now = Date.now();
  if (!ws._lastSend) ws._lastSend = 0;
  const wait = RATE_LIMIT - (now - ws._lastSend);
  if (wait <= 0) {
    ws._lastSend = now;
    safeSend(ws, data);
  } else {
    clearTimeout(ws._rlTimer);
    ws._rlTimer = setTimeout(() => {
      ws._lastSend = Date.now();
      safeSend(ws, data);
    }, wait);
  }
}

function bcastRoom(room, data, except = null) {
  const msg = JSON.stringify(data);
  for (const [id, ws] of room.clients) if (id !== except) rlSend(ws, msg);
}
function bcastAll(data, except = null) {
  const msg = JSON.stringify(data);
  for (const [id, { ws }] of allClients) if (id !== except) rlSend(ws, msg);
}

// ── Conexión ──────────────────────────────────────────────────────
wss.on("connection", (ws) => {
  let myId = null;
  let myRoom = null;
  let roomId = null;
  ws._alive = true; // ← FIX: propiedad en el ws, no closure compartida

  ws.on("pong", () => {
    ws._alive = true;
  });

  ws.on("message", (raw, isBinary) => {
    if (isBinary || raw.length > MAX_BYTES) return;
    let msg;
    try {
      msg = JSON.parse(raw);
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== "string") return;

    if (msg.type === "ping") {
      safeSend(ws, { type: "pong", ts: Date.now() });
      return;
    }

    // ── JOIN ─────────────────────────────────────────────────────
    if (msg.type === "join") {
      if (myId) return; // ya unido
      roomId = String(msg.room || "DEFAULT")
        .trim()
        .toUpperCase()
        .replace(/[^A-Z0-9]/g, "")
        .slice(0, 16);
      if (!roomId) roomId = "DEFAULT";
      myId = uid();
      myRoom = getRoom(roomId);

      const name = String(msg.name || "jugador")
        .replace(/[<>]/g, "")
        .slice(0, 24);
      const color = /^#[0-9a-fA-F]{3,6}$/.test(msg.color)
        ? msg.color
        : "#6366f1";

      myRoom.clients.set(myId, ws);
      myRoom.meta.set(myId, { name, color });
      if (!myRoom.host) myRoom.host = myId;
      allClients.set(myId, { ws, name, color, roomId });

      // Respuesta directa (sin rate-limit para join)
      safeSend(ws, {
        type: "joined",
        id: myId,
        isHost: myRoom.host === myId,
        clients: myRoom.clients.size,
        totalOnline: allClients.size,
        xml: myRoom.xml ?? null,
        spriteMeta: myRoom.spriteMeta ?? null,
      });

      bcastRoom(
        myRoom,
        {
          type: "peer_joined",
          id: myId,
          name,
          color,
          clients: myRoom.clients.size,
        },
        myId
      );
      log(
        `+ ${name}(${myId}) → "${roomId}" sala:${myRoom.clients.size} total:${allClients.size}`
      );
      return;
    }

    if (!myRoom || !myId) return;
    const m = myRoom.meta.get(myId) || {};

    switch (msg.type) {
      case "xml":
        if (typeof msg.xml === "string" && msg.xml.length <= XML_MAX) {
          myRoom.xml = msg.xml;
          bcastRoom(myRoom, { type: "xml", from: myId, xml: msg.xml }, myId);
        }
        break;

      case "sprite_meta":
        if (typeof msg.data === "string" && msg.data.length <= META_MAX) {
          myRoom.spriteMeta = msg.data;
          bcastRoom(
            myRoom,
            { type: "sprite_meta", from: myId, data: msg.data },
            myId
          );
        }
        break;

      // Batch de eventos de bloque (array)
      case "block_batch":
        if (Array.isArray(msg.evs) && msg.evs.length <= 32)
          bcastRoom(
            myRoom,
            { type: "block_batch", from: myId, evs: msg.evs },
            myId
          );
        break;

      case "req_state":
        // Mandar estado guardado en servidor
        if (myRoom.xml)
          safeSend(ws, { type: "xml", from: "srv", xml: myRoom.xml });
        if (myRoom.spriteMeta)
          safeSend(ws, {
            type: "sprite_meta",
            from: "srv",
            data: myRoom.spriteMeta,
          });
        // Si no hay nada, pedir al host
        if (!myRoom.xml && !myRoom.spriteMeta) {
          const hw = myRoom.clients.get(myRoom.host);
          if (hw?.readyState === WebSocket.OPEN)
            safeSend(hw, { type: "push_state_to", target: myId });
        }
        break;

      case "push_state":
        if (typeof msg.xml === "string") myRoom.xml = msg.xml;
        if (typeof msg.meta === "string") myRoom.spriteMeta = msg.meta;
        {
          const tw = myRoom.clients.get(msg.target);
          if (msg.xml) safeSend(tw, { type: "xml", from: myId, xml: msg.xml });
          if (msg.meta)
            safeSend(tw, { type: "sprite_meta", from: myId, data: msg.meta });
        }
        break;

      case "cursor":
        // Cursores van a todos sin rate-limit extra (ya son pequeños y frecuentes)
        {
          const cmsg = JSON.stringify({
            type: "cursor",
            id: myId,
            name: m.name,
            color: m.color,
            x: msg.x | 0,
            y: msg.y | 0,
          });
          for (const [id, cws] of myRoom.clients)
            if (id !== myId && cws.readyState === WebSocket.OPEN)
              cws.send(cmsg);
        }
        break;

      case "chat":
        {
          const text = String(msg.text || "").slice(0, 500);
          if (msg.target) {
            const pw = myRoom.clients.get(msg.target);
            safeSend(pw, {
              type: "chat",
              id: myId,
              name: m.name,
              color: m.color,
              text,
              priv: true,
            });
          } else {
            bcastRoom(
              myRoom,
              { type: "chat", id: myId, name: m.name, color: m.color, text },
              myId
            );
          }
        }
        break;

      case "global_chat":
        bcastAll(
          {
            type: "global_chat",
            id: myId,
            name: m.name,
            color: m.color,
            room: roomId,
            text: String(msg.text || "").slice(0, 500),
            ts: Date.now(),
          },
          myId
        );
        break;
    }
  });

  ws.on("close", cleanup);
  ws.on("error", () => {
    /* silencioso, close se llama */
  });

  function cleanup() {
    allClients.delete(myId);
    clearTimeout(ws._rlTimer);
    if (!myRoom || !myId) return;
    myRoom.clients.delete(myId);
    myRoom.meta.delete(myId);
    let newHost = null;
    if (myRoom.host === myId && myRoom.clients.size > 0) {
      newHost = myRoom.clients.keys().next().value;
      myRoom.host = newHost;
    }
    bcastRoom(myRoom, {
      type: "peer_left",
      id: myId,
      clients: myRoom.clients.size,
      newHost,
    });
    if (myRoom.clients.size === 0) {
      rooms.delete(roomId);
      log(`🗑  Sala "${roomId}" eliminada`);
    }
    log(
      `- ${myId} | "${roomId}" sala:${myRoom?.clients?.size ?? 0} total:${
        allClients.size
      }`
    );
  }
});

// ── Keepalive: cada ws tiene su propia propiedad _alive ───────────
const pingTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws._alive === false) {
      ws.terminate();
      return;
    }
    ws._alive = false;
    if (ws.readyState === WebSocket.OPEN) ws.ping();
  });
}, 25000);

wss.on("close", () => clearInterval(pingTimer));

// ── Stats (solo si hay actividad) ─────────────────────────────────
setInterval(() => {
  if (allClients.size > 0)
    log(`📊 salas:${rooms.size} clientes:${allClients.size}`);
}, 60000);

server.listen(PORT, () => log(`🔥 LiveScratch Server v4 en :${PORT}`));
