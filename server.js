"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");
const { TextDecoder } = require("util");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;
const startTime = Date.now();

let totalConnections = 0;
let totalMessages = 0;

const clients = new Map();
const clientModes = new Map();

const server = http.createServer((req, res) => {
  if (req.url === "/health") {
    res.writeHead(200, { "Content-Type": "application/json" });
    return res.end(JSON.stringify({
      server: "NetSocket",
      status: "online",
      uptime: Math.floor((Date.now() - startTime) / 1000),
      connectedClients: clients.size,
      totalConnections,
      totalMessages
    }));
  }

  res.writeHead(200, { "Content-Type": "text/plain; charset=utf-8" });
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

function sendPublicMessage(from, message) {
  const payload = JSON.stringify({
    type: "public_message",
    from,
    message
  });

  for (const client of clients.values()) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function decodeText(data) {
  try {
    return new TextDecoder("utf-8", { fatal: true }).decode(data);
  } catch {
    return null;
  }
}

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();

  clients.set(clientId, ws);
  clientModes.set(clientId, "private");
  totalConnections++;
  ws.isAlive = true;

  console.log("Client connected");
  sendJSON(ws, {
    type: "welcome",
    message: "Welcome to NetSocket. You are in private mode. Type public to broadcast or private to switch back."
  });

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    // Preserve real binary payloads. Decode valid UTF-8 binary payloads as text
    // so text-like payloads are echoed as text rather than appearing as [object Blob].
    let message;
    if (isBinary) {
      message = decodeText(data);
      if (message === null) {
        if (ws.readyState === WebSocket.OPEN) {
          ws.send(data, { binary: true });
        }
        return;
      }
    } else {
      message = data.toString("utf8");
    }

    const command = message.trim().toLowerCase();

    if (command === "public") {
      clientModes.set(clientId, "public");
      sendJSON(ws, {
        type: "mode",
        mode: "public",
        message: "Public mode enabled. Your messages will be broadcast to everyone. Type private to stop broadcasting."
      });
      return;
    }

    if (command === "private") {
      clientModes.set(clientId, "private");
      sendJSON(ws, {
        type: "mode",
        mode: "private",
        message: "Private mode enabled. Your messages will only be echoed back to you."
      });
      return;
    }

    let request;
    try {
      request = JSON.parse(message);
    } catch {
      request = null;
    }

    if (request && request.type === "status") {
      sendJSON(ws, {
        type: "status",
        server: "NetSocket",
        mode: clientModes.get(clientId) || "private",
        uptime: Math.floor((Date.now() - startTime) / 1000),
        connectedClients: clients.size,
        totalConnections,
        totalMessages
      });
      return;
    }

    if (clientModes.get(clientId) === "public") {
      sendPublicMessage(clientId, message);
      return;
    }

    // Private mode is the default: echo the text only to its sender.
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(message);
    }
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("close", () => {
    clients.delete(clientId);
    clientModes.delete(clientId);
    console.log("Client disconnected");
  });

  ws.on("error", (error) => {
    console.error("Client error:", error.message);
  });
});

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

server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("NetSocket WebSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Port:", PORT);
  console.log("Maximum message size: 10 MB");
  console.log("Echo: Enabled");
  console.log("Modes: Private by default; type public to broadcast");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
