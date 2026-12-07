"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;
const USERNAME_PATTERN = /^[a-zA-Z0-9_-]{1,24}$/;
const USERNAME_IDLE_TIMEOUT = 60 * 60 * 1000;

const startTime = Date.now();
let totalConnections = 0;
let totalMessages = 0;

const clients = new Map();
const clientModes = new Map();
const clientNames = new Map();
const usernameReservations = new Map();
const awaitingUsername = new Set();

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

function broadcastPublicText(text) {
  for (const [clientId, client] of clients) {
    if (client.readyState === WebSocket.OPEN && clientModes.get(clientId) === "public") {
      client.send(text);
    }
  }
}

function usernameInUse(username) {
  return usernameReservations.has(username.toLowerCase());
}

function resetUsernameIdleTimer(username, clientId, ws) {
  const usernameKey = username.toLowerCase();
  const reservation = usernameReservations.get(usernameKey);
  if (!reservation || reservation.clientId !== clientId) return;

  if (reservation.timer) clearTimeout(reservation.timer);
  reservation.timer = setTimeout(() => {
    if (usernameReservations.get(usernameKey) !== reservation) return;

    usernameReservations.delete(usernameKey);
    clientNames.delete(clientId);

    if (clients.get(clientId) === ws && ws.readyState === WebSocket.OPEN) {
      clientModes.set(clientId, "private");
      awaitingUsername.add(clientId);
      ws.send(`Username ${reservation.username} is available again after one hour of inactivity. Type a new username to rejoin public chat.`);
      broadcastPublicText(`[NetSocket] ${reservation.username} is now available.`);
    }
  }, USERNAME_IDLE_TIMEOUT);
}

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();
  clients.set(clientId, ws);
  clientModes.set(clientId, "private");
  totalConnections++;
  ws.isAlive = true;

  console.log("Client connected");
  ws.send("Welcome to NetSocket. Type public to join public chat.");

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    if (isBinary) {
      // Binary frames are private echoes and never enter text chat.
      if (ws.readyState === WebSocket.OPEN) ws.send(data, { binary: true });
      return;
    }

    const message = data.toString("utf8");
    const trimmed = message.trim();
    const command = trimmed.toLowerCase();

    const currentUsername = clientNames.get(clientId);
    if (currentUsername) resetUsernameIdleTimer(currentUsername, clientId, ws);

    if (awaitingUsername.has(clientId)) {
      const username = trimmed;
      if (!USERNAME_PATTERN.test(username)) {
        ws.send("Choose a username of 1–24 characters using only letters, numbers, underscores, or hyphens:");
        return;
      }
      if (usernameInUse(username)) {
        ws.send("That username is in use. Choose another:");
        return;
      }

      const usernameKey = username.toLowerCase();
      const reservation = { username, clientId, timer: null };
      usernameReservations.set(usernameKey, reservation);
      clientNames.set(clientId, username);
      clientModes.set(clientId, "public");
      awaitingUsername.delete(clientId);
      resetUsernameIdleTimer(username, clientId, ws);
      ws.send(`You are now ${username}. Public messages are sent as "${username}: message". Your username is reusable after one hour without typing.`);
      broadcastPublicText(`[NetSocket] ${username} joined public chat.`);
      return;
    }

    if (command === "public") {
      const username = clientNames.get(clientId);
      if (username && usernameReservations.has(username.toLowerCase())) {
        clientModes.set(clientId, "public");
        ws.send(`Public mode enabled as ${username}.`);
      } else {
        awaitingUsername.add(clientId);
        ws.send("Choose a username for public chat (1–24 letters, numbers, underscores, or hyphens):");
      }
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
        username: clientNames.get(clientId) || null,
        binaryMessagingEnabled: true,
        binaryPrivateEcho: true,
        uptime: Math.floor((Date.now() - startTime) / 1000),
        connectedClients: clients.size,
        totalConnections,
        totalMessages
      });
      return;
    }

    const username = clientNames.get(clientId);
    if (clientModes.get(clientId) === "public" && username) {
      broadcastPublicText(`${username}: ${message}`);
      return;
    }

    if (ws.readyState === WebSocket.OPEN) ws.send(message);
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("close", () => {
    clients.delete(clientId);
    clientModes.delete(clientId);
    awaitingUsername.delete(clientId);
    // Keep an assigned username reserved until its one-hour inactivity timer expires.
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
    if (ws.readyState === WebSocket.OPEN) ws.ping();
  });
}, 30000);

wss.on("close", () => clearInterval(heartbeat));

server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("NetSocket WebSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Port:", PORT);
  console.log("Maximum message size: 10 MB");
  console.log("Text echo: Enabled");
  console.log("Binary messaging: private echo to the sender only");
  console.log("Modes: Private by default; type public to choose a username and broadcast plain text");
  console.log("Usernames become reusable after one hour without typing");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
