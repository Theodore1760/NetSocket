
"use strict";

const http = require("http");
const WebSocket = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 3000;

const users = new Map();
const rooms = new Map();
const startedAt = Date.now();

let wss;

function send(ws, data) {
  if (ws.readyState !== WebSocket.OPEN) return false;
  ws.send(JSON.stringify(data));
  return true;
}

function broadcast(data, exclude = null) {
  for (const client of wss.clients) {
    if (client !== exclude) send(client, data);
  }
}

function findUser(id) {
  for (const [ws, user] of users) {
    if (user.id === id) return { ws, user };
  }
  return null;
}

function getUserList() {
  return [...users.values()].map(user => ({
    id: user.id,
    username: user.username,
    connectedAt: user.connectedAt,
    rooms: [...user.rooms]
  }));
}

function serverStats() {
  return {
    server: "NetSocket",
    status: "online",
    uptime: Math.floor((Date.now() - startedAt) / 1000),
    connections: wss.clients.size,
    users: users.size,
    rooms: rooms.size,
    memory: process.memoryUsage(),
    timestamp: Date.now()
  };
}

function roomBroadcast(room, data) {
  const members = rooms.get(room);
  if (!members) return;

  for (const client of members) {
    send(client, data);
  }
}

function cleanup(ws) {
  const user = users.get(ws);
  if (!user) return;

  users.delete(ws);

  for (const [room, members] of rooms) {
    members.delete(ws);

    if (members.size === 0) {
      rooms.delete(room);
    } else {
      roomBroadcast(room, {
        type: "room_notification",
        message: `${user.username} left ${room}`,
        timestamp: Date.now()
      });
    }
  }

  broadcast({
    type: "user_disconnected",
    id: user.id,
    username: user.username,
    online: users.size,
    timestamp: Date.now()
  });
}

function runDiagnostics(ws) {
  const start = process.hrtime.bigint();

  send(ws, {
    type: "diagnostic_result",
    server: "NetSocket",
    status: "online",
    websocket: "operational",
    publicMessaging: "available",
    privateMessaging: "available",
    echo: "available",
    json: "available",
    binary: "available",
    rooms: "available",
    users: users.size,
    connections: wss.clients.size,
    uptime: Math.floor((Date.now() - startedAt) / 1000),
    processingTimeNs: (
      process.hrtime.bigint() - start
    ).toString(),
    timestamp: Date.now()
  });
}

function handleMessage(ws, data, isBinary) {
  const user = users.get(ws);
  if (!user) return;

  const timestamp = Date.now();

  if (isBinary) {
    for (const client of wss.clients) {
      if (client !== ws && client.readyState === WebSocket.OPEN) {
        client.send(data, { binary: true });
      }
    }

    send(ws, {
      type: "binary_received",
      bytes: data.length,
      timestamp
    });
    return;
  }

  let msg;

  try {
    msg = JSON.parse(data.toString());
  } catch {
    msg = {
      type: "text",
      message: data.toString()
    };
  }

  if (!msg || typeof msg !== "object" || Array.isArray(msg)) {
    return send(ws, {
      type: "error",
      message: "Invalid message format",
      timestamp
    });
  }

  const message = msg.message;

  switch (msg.type) {
    case "echo":
      send(ws, {
        type: "echo",
        message,
        timestamp
      });
      break;

    case "diagnostics":
    case "scan":
      runDiagnostics(ws);
      break;

    case "health":
    case "status":
      send(ws, {
        type: "health",
        ...serverStats()
      });
      break;

    case "public":
    case "text":
      broadcast({
        type: "public",
        from: user.id,
        username: user.username,
        message,
        timestamp
      });
      break;

    case "private": {
      const target = findUser(msg.to);

      if (!target) {
        return send(ws, {
          type: "error",
          message: "User not found",
          timestamp
        });
      }

      send(target.ws, {
        type: "private",
        from: user.id,
        username: user.username,
        message,
        timestamp
      });

      send(ws, {
        type: "private_sent",
        to: msg.to,
        timestamp
      });
      break;
    }

    case "set_username":
      if (typeof msg.username !== "string" || !msg.username.trim()) {
        return send(ws, {
          type: "error",
          message: "Invalid username",
          timestamp
        });
      }

      user.username = msg.username.trim();

      broadcast({
        type: "username_changed",
        id: user.id,
        username: user.username,
        timestamp
      });
      break;

    case "users":
      send(ws, {
        type: "users",
        users: getUserList(),
        online: users.size,
        timestamp
      });
      break;

    case "join_room": {
      if (typeof msg.room !== "string" || !msg.room.trim()) {
        return send(ws, {
          type: "error",
          message: "Room name required",
          timestamp
        });
      }

      const room = msg.room.trim();

      if (!rooms.has(room)) rooms.set(room, new Set());

      rooms.get(room).add(ws);
      user.rooms.add(room);

      send(ws, {
        type: "room_joined",
        room,
        timestamp
      });

      roomBroadcast(room, {
        type: "room_notification",
        message: `${user.username} joined ${room}`,
        timestamp
      });
      break;
    }

    case "leave_room": {
      const room = String(msg.room || "");
      const members = rooms.get(room);

      if (members) {
        members.delete(ws);
        user.rooms.delete(room);

        if (members.size === 0) rooms.delete(room);
      }

      send(ws, {
        type: "room_left",
        room,
        timestamp
      });
      break;
    }

    case "room_message": {
      const members = rooms.get(msg.room);

      if (!members || !members.has(ws)) {
        return send(ws, {
          type: "error",
          message: "Join the room first",
          timestamp
        });
      }

      roomBroadcast(msg.room, {
        type: "room_message",
        room: msg.room,
        from: user.id,
        username: user.username,
        message,
        timestamp
      });
      break;
    }

    case "json":
      broadcast({
        type: "json",
        from: user.id,
        data: msg.data,
        timestamp
      });
      break;

    case "ping":
      send(ws, {
        type: "pong",
        timestamp
      });
      break;

    case "latency":
      send(ws, {
        type: "latency",
        clientTimestamp: msg.timestamp,
        serverTimestamp: timestamp
      });
      break;

    case "test_all":
      runDiagnostics(ws);

      send(ws, {
        type: "test_result",
        tests: {
          echo: "available",
          public: "available",
          private: "available",
          rooms: "available",
          json: "available",
          binary: "available",
          heartbeat: "available"
        },
        timestamp
      });
      break;

    default:
      send(ws, {
        type: "received",
        message: msg,
        timestamp
      });
  }
}

// HTTP endpoints
const server = http.createServer((req, res) => {
  const url = new URL(req.url, "http://localhost");

  res.setHeader("Content-Type", "application/json");
  res.setHeader("Cache-Control", "no-store");

  if (url.pathname === "/health" || url.pathname === "/status") {
    return res.end(JSON.stringify(serverStats()));
  }

  if (url.pathname === "/") {
    return res.end(JSON.stringify({
      server: "NetSocket",
      status: "online",
      websocket: "ready",
      message: "Welcome to NetSocket WebSocket!",
      timestamp: Date.now()
    }));
  }

  res.writeHead(404);
  res.end(JSON.stringify({ error: "Not found" }));
});

// WebSocket server
wss = new WebSocket.Server({
  server,
  perMessageDeflate: false
});

wss.on("connection", (ws) => {
  const user = {
    id: randomUUID(),
    username: "User",
    connectedAt: Date.now(),
    rooms: new Set()
  };

  users.set(ws, user);
  ws.isAlive = true;

  send(ws, {
    type: "welcome",
    server: "NetSocket",
    message: "Welcome to NetSocket WebSocket!",
    id: user.id,
    username: user.username,
    timestamp: Date.now()
  });

  broadcast({
    type: "user_connected",
    id: user.id,
    username: user.username,
    online: users.size,
    timestamp: Date.now()
  }, ws);

  ws.on("message", (data, isBinary) => {
    try {
      handleMessage(ws, data, isBinary);
    } catch (error) {
      console.error("Message error:", error.message);
      send(ws, {
        type: "error",
        message: "Message processing failed",
        timestamp: Date.now()
      });
    }
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("error", error => {
    console.error("WebSocket error:", error.message);
  });

  ws.on("close", () => cleanup(ws));
});

// Heartbeat
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (!ws.isAlive) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

wss.on("close", () => clearInterval(heartbeat));

server.on("error", error => {
  console.error("HTTP server error:", error);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("================================");
  console.log("       NetSocket ONLINE");
  console.log("================================");
  console.log(`Port: ${PORT}`);
  console.log("WebSocket server ready");
});
