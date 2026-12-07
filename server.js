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

function usernameInUse(username, currentClientId) {
  const reservation = usernameReservations.get(username.toLowerCase());
  return Boolean(reservation && reservation.clientId !== currentClientId);
}

function reserveUsername(username, clientId, ws) {
  const usernameKey = username.toLowerCase();
  const previous = usernameReservations.get(usernameKey);
  if (previous && previous.timer) clearTimeout(previous.timer);

  const reservation = { username, clientId, ws, timer: null };
  usernameReservations.set(usernameKey, reservation);
  refreshUsernameActivity(usernameKey, reservation);
}

function refreshUsernameActivity(usernameKey, reservation) {
  if (reservation.timer) clearTimeout(reservation.timer);

  reservation.timer = setTimeout(() => {
    if (usernameReservations.get(usernameKey) !== reservation) return;

    usernameReservations.delete(usernameKey);
    clientNames.delete(reservation.clientId);
    awaitingUsername.delete(reservation.clientId);

    if (clients.get(reservation.clientId) === reservation.ws && reservation.ws.readyState === WebSocket.OPEN) {
      clientModes.set(reservation.clientId, "private");
      awaitingUsername.add(reservation.clientId);
      reservation.ws.send("Your username became available after one hour without activity. Choose a username to rejoin public chat:");
    }

    broadcastPublicText(`[NetSocket] ${reservation.username} is now available.`);
  }, USERNAME_IDLE_TIMEOUT);
}

wss.on("connection", (ws) => {
  let clientId = crypto.randomUUID();

  clients.set(clientId, ws);
  clientModes.set(clientId, "private");
  totalConnections++;
  ws.isAlive = true;

  console.log("Client connected");
  ws.send("Welcome to NetSocket");

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    if (isBinary) {
      // Binary is separate from text chat and is echoed only to its sender.
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(data, { binary: true });
      }
      return;
    }

    const message = data.toString("utf8");
    const command = message.trim().toLowerCase();

    if (awaitingUsername.has(clientId)) {
      const username = message.trim();
      if (!USERNAME_PATTERN.test(username)) {
        ws.send("Username must be 1–24 characters and contain only letters, numbers, underscores, or hyphens. Try again:");
        return;
      }

      if (usernameInUse(username, clientId)) {
        ws.send("That username is already in use. Please choose another:");
        return;
      }

      const previousClientId = clientId;
      clients.delete(previousClientId);
      clientModes.delete(previousClientId);
      clientNames.delete(previousClientId);
      awaitingUsername.delete(previousClientId);

      clientId = username;
      clients.set(clientId, ws);
      clientModes.set(clientId, "public");
      clientNames.set(clientId, username);
      reserveUsername(username, clientId, ws);
      ws.send(`Public mode enabled as ${username}. Messages appear as ${username}: your message. Your username becomes available after one hour without activity.`);
      broadcastPublicText(`[NetSocket] ${username} joined public chat.`);
      return;
    }

    if (command === "public") {
      if (clientNames.has(clientId) && usernameReservations.has(clientNames.get(clientId).toLowerCase())) {
        clientModes.set(clientId, "public");
        ws.send(`Public mode enabled as ${clientNames.get(clientId)}.`);
        return;
      }
      awaitingUsername.add(clientId);
      ws.send("Choose a username for public chat (1–24 letters, numbers, underscores, or hyphens):");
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
        binaryPrivateEcho: true,
        uptime: Math.floor((Date.now() - startTime) / 1000),
        connectedClients: clients.size,
        totalConnections,
        totalMessages
      });
      return;
    }

    const username = clientNames.get(clientId);
    const reservation = username && usernameReservations.get(username.toLowerCase());
    if (reservation && reservation.clientId === clientId) {
      refreshUsernameActivity(username.toLowerCase(), reservation);
    }

    if (clientModes.get(clientId) === "public" && username) {
      broadcastPublicText(`${username}: ${message}`);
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
  console.log("Binary messaging: private echo to the sender only");
  console.log("Modes: Private by default; type public to choose a username and broadcast text");
  console.log("Public usernames become available after one hour without activity");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
