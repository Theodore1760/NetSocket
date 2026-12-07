"use strict";

const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 10 * 1024 * 1024;
const USERNAME_PATTERN = /^[a-zA-Z0-9_-]{1,24}$/;
const ROOM_CODE_PATTERN = /^\d{5}$/;
const ROOM_IDLE_TIMEOUT = 60 * 60 * 1000;
const USERNAME_IDLE_TIMEOUT = 60 * 60 * 1000;

const startTime = Date.now();
let totalConnections = 0;
let totalMessages = 0;

const clients = new Map();
const clientModes = new Map();
const clientNames = new Map();
const clientRooms = new Map();
const rooms = new Map();
const usernameReservations = new Map();
const awaitingUsername = new Set();
const awaitingPrivateUsername = new Set();
const awaitingPrivateAction = new Map();
const awaitingPrivateRoomCode = new Map();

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

function makeRoomCode() {
  let code;
  do {
    code = String(10000 + crypto.randomInt(90000));
  } while (rooms.has(code));
  return code;
}

function resetRoomIdleTimer(roomCode) {
  const room = rooms.get(roomCode);
  if (!room) return;

  if (room.timer) clearTimeout(room.timer);
  room.timer = setTimeout(() => {
    if (rooms.get(roomCode) !== room) return;
    rooms.delete(roomCode);

    for (const clientId of room.members) {
      const ws = clients.get(clientId);
      clientRooms.delete(clientId);
      clientModes.set(clientId, "private");
      if (ws && ws.readyState === WebSocket.OPEN) {
        ws.send(`Private room ${roomCode} expired after one hour without room activity. Type private to create or join a room again.`);
      }
    }
  }, ROOM_IDLE_TIMEOUT);
}

function leaveCurrentRoom(clientId) {
  const roomCode = clientRooms.get(clientId);
  if (roomCode && rooms.has(roomCode)) {
    rooms.get(roomCode).members.delete(clientId);
  }
  clientRooms.delete(clientId);
}

function createPrivateRoom(clientId, username) {
  const ws = clients.get(clientId);
  if (!ws || ws.readyState !== WebSocket.OPEN) return;

  const roomCode = makeRoomCode();
  rooms.set(roomCode, { members: new Set([clientId]), timer: null });
  clientNames.set(clientId, username);
  clientRooms.set(clientId, roomCode);
  clientModes.set(clientId, "private-room");
  awaitingPrivateAction.delete(clientId);
  awaitingPrivateRoomCode.delete(clientId);
  resetRoomIdleTimer(roomCode);
  ws.send(`\n\n${username}: Private room created.\nRoom code: ${roomCode}\nShare this code with your friends.\n\n`);
}

function joinPrivateRoom(clientId, username, roomCode) {
  const ws = clients.get(clientId);
  const room = rooms.get(roomCode);
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  if (!room) {
    awaitingPrivateRoomCode.set(clientId, username);
    ws.send("That room code has expired or does not exist. Enter a different five-digit room code:");
    return;
  }

  leaveCurrentRoom(clientId);
  room.members.add(clientId);
  clientNames.set(clientId, username);
  clientRooms.set(clientId, roomCode);
  clientModes.set(clientId, "private-room");
  awaitingPrivateAction.delete(clientId);
  awaitingPrivateRoomCode.delete(clientId);
  resetRoomIdleTimer(roomCode);
  ws.send(`\n\n${username}: Joined private room ${roomCode}.\n\n`);
}

function usernameInUse(username) {
  return usernameReservations.has(username.toLowerCase());
}

function resetUsernameIdleTimer(username, clientId) {
  const usernameKey = username.toLowerCase();
  const reservation = usernameReservations.get(usernameKey);
  if (!reservation || reservation.clientId !== clientId) return;

  if (reservation.timer) clearTimeout(reservation.timer);
  reservation.timer = setTimeout(() => {
    if (usernameReservations.get(usernameKey) !== reservation) return;

    usernameReservations.delete(usernameKey);
    clientNames.delete(clientId);

    const ws = clients.get(clientId);
    if (ws && ws.readyState === WebSocket.OPEN) {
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
  ws.send('Welcome to NetSocket. It\'s the official WebSocket. Type "public" to go to chat online or type "private" to chat with your friends.');

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    if (isBinary) {
      if (ws.readyState === WebSocket.OPEN) ws.send(data, { binary: true });
      return;
    }

    const message = data.toString("utf8");
    const trimmed = message.trim();
    const command = trimmed.toLowerCase();

    if (awaitingPrivateUsername.has(clientId)) {
      if (!USERNAME_PATTERN.test(trimmed)) {
        ws.send("Choose a private username of 1–24 characters using only letters, numbers, underscores, or hyphens:");
        return;
      }

      awaitingPrivateUsername.delete(clientId);
      awaitingPrivateAction.set(clientId, trimmed);
      ws.send(`Username set to ${trimmed}. Type "create" to make a new private room or "join" to enter a friend's five-digit room code.`);
      return;
    }

    if (awaitingPrivateAction.has(clientId)) {
      const username = awaitingPrivateAction.get(clientId);
      if (command === "create") {
        createPrivateRoom(clientId, username);
      } else if (command === "join") {
        awaitingPrivateAction.delete(clientId);
        awaitingPrivateRoomCode.set(clientId, username);
        ws.send("Enter your friend's five-digit room code:");
      } else {
        ws.send('Type "create" to make a room or "join" to enter a friend\'s room:');
      }
      return;
    }

    if (awaitingPrivateRoomCode.has(clientId)) {
      const username = awaitingPrivateRoomCode.get(clientId);
      if (!ROOM_CODE_PATTERN.test(trimmed)) {
        ws.send("Enter a five-digit room code:");
        return;
      }
      joinPrivateRoom(clientId, username, trimmed);
      return;
    }

    const currentUsername = clientNames.get(clientId);
    if (currentUsername) resetUsernameIdleTimer(currentUsername, clientId);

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
      resetUsernameIdleTimer(username, clientId);
      ws.send(`You are now ${username}. Public messages are sent as "${username}: message". Your username is reusable after one hour without typing.`);
      broadcastPublicText(`[NetSocket] ${username} joined public chat.`);
      return;
    }

    if (command === "public") {
      leaveCurrentRoom(clientId);
      awaitingPrivateUsername.delete(clientId);
      awaitingPrivateAction.delete(clientId);
      awaitingPrivateRoomCode.delete(clientId);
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
      leaveCurrentRoom(clientId);
      awaitingUsername.delete(clientId);
      awaitingPrivateAction.delete(clientId);
      awaitingPrivateRoomCode.delete(clientId);
      clientModes.set(clientId, "private");
      awaitingPrivateUsername.add(clientId);
      ws.send("Choose a private username (1–24 letters, numbers, underscores, or hyphens):");
      return;
    }

    if (command === "echo") {
      leaveCurrentRoom(clientId);
      clientModes.set(clientId, "private");
      awaitingPrivateUsername.delete(clientId);
      awaitingPrivateAction.delete(clientId);
      awaitingPrivateRoomCode.delete(clientId);
      ws.send("Private echo mode enabled. Your text messages will only be echoed back to you.");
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
        roomCode: clientRooms.get(clientId) || null,
        binaryMessagingEnabled: true,
        binaryPrivateEcho: true,
        uptime: Math.floor((Date.now() - startTime) / 1000),
        connectedClients: clients.size,
        totalConnections,
        totalMessages
      });
      return;
    }

    const roomCode = clientRooms.get(clientId);
    if (clientModes.get(clientId) === "private-room" && roomCode && rooms.has(roomCode)) {
      resetRoomIdleTimer(roomCode);
      const username = clientNames.get(clientId) || "Anonymous";
      const room = rooms.get(roomCode);
      for (const memberId of room.members) {
        const member = clients.get(memberId);
        if (member && member.readyState === WebSocket.OPEN) {
          member.send(`\n\n${username}: ${message}\n\n`);
        }
      }
      return;
    }

    const username = clientNames.get(clientId);
    if (clientModes.get(clientId) === "public" && username) {
      broadcastPublicText(`\n\n${username}: ${message}\n\n`);
      return;
    }

    if (ws.readyState === WebSocket.OPEN) ws.send(message);
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("close", () => {
    const roomCode = clientRooms.get(clientId);
    if (roomCode && rooms.has(roomCode)) {
      rooms.get(roomCode).members.delete(clientId);
      resetRoomIdleTimer(roomCode);
    }
    const username = clientNames.get(clientId);
    if (username) {
      const reservation = usernameReservations.get(username.toLowerCase());
      if (reservation && reservation.clientId === clientId) {
        if (reservation.timer) clearTimeout(reservation.timer);
        usernameReservations.delete(username.toLowerCase());
      }
    }
    clients.delete(clientId);
    clientModes.delete(clientId);
    clientNames.delete(clientId);
    clientRooms.delete(clientId);
    awaitingUsername.delete(clientId);
    awaitingPrivateUsername.delete(clientId);
    awaitingPrivateAction.delete(clientId);
    awaitingPrivateRoomCode.delete(clientId);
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
  console.log("Welcome: public/private room selection enabled");
  console.log("Private rooms: randomly generated five-digit codes; create or join with a username");
  console.log("Private room codes expire after one hour without activity");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
