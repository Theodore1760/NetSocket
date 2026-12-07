"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;

// Binary messages carry exactly 16 bits (2 bytes) per frame.
// The value uses 15 meaningful bits; the most significant bit is padding.
const BINARY_PAYLOAD_BYTES = 2;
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

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();

  clients.set(clientId, ws);
  clientModes.set(clientId, "private");
  totalConnections++;
  ws.isAlive = true;

  console.log("Client connected");
  ws.send("Welcome to NetSocket");

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    if (isBinary) {
      // Binary messaging is separate from text chat.
      // Require exactly two bytes (16 bits) and echo privately to the sender.
      if (data.length !== BINARY_PAYLOAD_BYTES) {
        return;
      }

      if (ws.readyState === WebSocket.OPEN) {
        ws.send(data, { binary: true });
      }
      return;
    }

    const message = data.toString("utf8");
    const command = message.trim().toLowerCase();

    if (command === "public") {
      clientModes.set(clientId, "public");
      ws.send("Public mode enabled. Your text messages will be broadcast to everyone. Type private to stop broadcasting.");
      return;
    }

    if (command === "private") {
      clientModes.set(clientId, "private");
      ws.send("Private mode enabled. Your text messages will only be echoed back to you.");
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
        binaryMessagingEnabled: true,
        binaryMessageBytes: BINARY_PAYLOAD_BYTES,
        binaryMessageBits: BINARY_PAYLOAD_BYTES * 8,
        binaryMeaningfulBits: 15,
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
  console.log("Text echo: Enabled");
  console.log("Binary messaging: exactly 2 bytes (16 bits) per frame; private echo; 15 meaningful bits");
  console.log("Modes: Private by default; type public to broadcast text");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
