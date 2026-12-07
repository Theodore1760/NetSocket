"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");
const { TextDecoder } = require("util");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;
const ADMIN_TOKEN = process.env.BROADCAST_ADMIN_TOKEN;

const startTime = Date.now();

let totalConnections = 0;
let totalMessages = 0;
let broadcastEnabled = false;

const clients = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, {
      "Content-Type": "application/json"
    });

    return res.end(JSON.stringify({
      server: "NetSocket",
      status: "online",
      uptime: Math.floor((Date.now() - startTime) / 1000),
      connectedClients: clients.size,
      totalConnections,
      totalMessages,
      broadcastEnabled
    }));
  }

  res.writeHead(200, {
    "Content-Type": "text/plain; charset=utf-8"
  });

  res.end("NetSocket WebSocket Server Online");
});

const wss = new WebSocket.Server({
  server,
  maxPayload: MAX_PAYLOAD,
  perMessageDeflate: false
});

function sendJSON(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function sendToAll(data) {
  const message = JSON.stringify(data);

  for (const client of clients.values()) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}

function validAdminToken(token) {
  if (!ADMIN_TOKEN || typeof token !== "string") {
    return false;
  }

  const a = Buffer.from(token);
  const b = Buffer.from(ADMIN_TOKEN);

  return a.length === b.length &&
    crypto.timingSafeEqual(a, b);
}

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();

  clients.set(clientId, ws);
  totalConnections++;

  ws.isAlive = true;

  console.log("Client connected");

  // Plain-text welcome message
  ws.send("Welcome to NetSocket");

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    // Text-like binary payloads (for example, browser Blobs) should be
    // echoed as text so browser clients receive a string instead of a Blob.
    if (isBinary) {
      try {
        const text = new TextDecoder("utf-8", { fatal: true }).decode(data);
        ws.send(text);
      } catch {
        // Preserve arbitrary binary data when it is not valid UTF-8.
        ws.send(data, { binary: true });
      }
      return;
    }

    const message = data.toString();

    // Broadcast enable
    if (message.startsWith("broadcast enable")) {
      const token = message.slice("broadcast enable".length).trim();

      if (!validAdminToken(token)) {
        sendJSON(ws, {
          type: "error",
          message: "Unauthorized broadcast command."
        });
        return;
      }

      broadcastEnabled = true;

      sendToAll({
        type: "broadcast_status",
        enabled: true,
        message: "Public broadcasting enabled."
      });

      console.log("Public broadcasting ENABLED");
      return;
    }

    // Broadcast disable
    if (message.startsWith("broadcast disable")) {
      const token = message.slice("broadcast disable".length).trim();

      if (!validAdminToken(token)) {
        sendJSON(ws, {
          type: "error",
          message: "Unauthorized broadcast command."
        });
        return;
      }

      broadcastEnabled = false;

      sendToAll({
        type: "broadcast_status",
        enabled: false,
        message: "Public broadcasting disabled."
      });

      console.log("Public broadcasting DISABLED");
      return;
    }

    let request;

    try {
      request = JSON.parse(message);
    } catch {
      request = null;
    }

    // Public messaging
    if (request && request.type === "broadcast") {
      if (!broadcastEnabled) {
        sendJSON(ws, {
          type: "error",
          message: "Public broadcasting is disabled."
        });
        return;
      }

      if (typeof request.message !== "string") {
        sendJSON(ws, {
          type: "error",
          message: "Invalid broadcast message."
        });
        return;
      }

      sendToAll({
        type: "public_message",
        from: "NetSocket user",
        message: request.message
      });

      return;
    }

    // Private messaging
    if (request && request.type === "private") {
      const recipient = clients.get(request.to);

      if (!recipient ||
          recipient.readyState !== WebSocket.OPEN) {
        sendJSON(ws, {
          type: "error",
          message: "Recipient not found or disconnected."
        });
        return;
      }

      if (typeof request.message !== "string") {
        sendJSON(ws, {
          type: "error",
          message: "Invalid private message."
        });
        return;
      }

      sendJSON(recipient, {
        type: "private_message",
        from: "NetSocket user",
        message: request.message
      });

      sendJSON(ws, {
        type: "private_sent",
        message: "Private message delivered."
      });

      return;
    }

    // Server status
    if (request && request.type === "status") {
      sendJSON(ws, {
        type: "status",
        server: "NetSocket",
        uptime: Math.floor(
          (Date.now() - startTime) / 1000
        ),
        connectedClients: clients.size,
        totalConnections,
        totalMessages,
        broadcastEnabled
      });

      return;
    }

    // Echo to sender only
    ws.send(data);
  });

  // Ping/Pong
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // Disconnect detection
  ws.on("close", () => {
    clients.delete(clientId);
    console.log("Client disconnected");
  });

  // Error handling
  ws.on("error", (error) => {
    console.error("Client error:", error.message);
  });
});

// Connection heartbeat
const heartbeat = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }

    ws.isAlive = false;

    if (ws.readyState === WebSocket.OPEN) {
      ws.ping();
    }
  });
}, 30000);

wss.on("close", () => {
  clearInterval(heartbeat);
});

// Start server
server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("NetSocket WebSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Port:", PORT);
  console.log("Maximum message size: 10 MB");
  console.log("Echo: Enabled");
  console.log("Private messaging: Enabled");
  console.log("Broadcasting: Disabled by default");
  console.log("Ping/Pong: Enabled");
  console.log("Admin configured:", !!ADMIN_TOKEN);
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
