"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;
const USERNAME_PATTERN = /^[a-zA-Z0-9_-]{1,24}$/;
const USERNAME_RELEASE_DELAY = 60 * 60 * 1000;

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

function sendPublicMessage(message) {
  for (const client of clients.values()) {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  }
}

function usernameInUse(username, currentClientId) {
  const reservation = usernameReservations.get(username.toLowerCase());
  return Boolean(reservation && reservation.clientId !== currentClientId);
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
      // Binary is completely separate from text chat.
      // Echo every binary frame privately to only the sender.
      // Do not broadcast or permit text/public-mode handling here.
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
      const usernameKey = username.toLowerCase();
      const existingReservation = usernameReservations.get(usernameKey);
      if (existingReservation && existingReservation.timer) {
        clearTimeout(existingReservation.timer);
      }

      clientId = username;
      clients.set(clientId, ws);
      clientModes.set(clientId, "public");
      clientNames.set(clientId, username);
      usernameReservations.set(usernameKey, { username, clientId, timer: null });
      awaitingUsername.delete(previousClientId);
      ws.send(`Public mode enabled as ${username}. Your text messages will be broadcast to everyone. Type private to stop broadcasting.`);
      return;
    }

    if (command === "public") {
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

    if (clientModes.get(clientId) === "public") {
      sendPublicMessage(message);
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

    const username = clientNames.get(clientId);
    if (username) {
      const usernameKey = username.toLowerCase();
      const reservation = usernameReservations.get(usernameKey);
      if (reservation && reservation.clientId === clientId) {
        reservation.timer = setTimeout(() => {
          if (usernameReservations.get(usernameKey) === reservation) {
            usernameReservations.delete(usernameKey);
            clientNames.delete(clientId);
            console.log(`Username ${username} is available again`);
          }
        }, USERNAME_RELEASE_DELAY);
      }
    } else {
      clientNames.delete(clientId);
    }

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
  console.log("Public usernames become available one hour after disconnect");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
