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
const echoEnabled = new Set();
const latencyPings = new Map();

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

function broadcastPublicText(text, excludedClientId = null) {
  for (const [clientId, client] of clients) {
    if (clientId !== excludedClientId && client.readyState === WebSocket.OPEN && clientModes.get(clientId) === "public") {
      client.send(text);
    }
  }
}

function sendWelcome(ws) {
  ws.send('WELCOME TO NETSOCKET — THE OFFICIAL WEBSOCKET.\n\nType "public" to chat online.\n\nType "private" to chat with your friends.\n\nType "echo" if you want to echo messages to the server.\n\nType "ping" to check connection latency.\n\nType "info" it’s for making it easier and for warnings.');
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
        ws.send(`\n\nPrivate room ${roomCode} expired after one hour without room activity.\n\nType private to create or join a room again.\n\n`);
      }
    }
  }, ROOM_IDLE_TIMEOUT);
}

function leaveCurrentRoom(clientId) {
  const roomCode = clientRooms.get(clientId);
  if (roomCode && rooms.has(roomCode)) {
    rooms.get(roomCode).members.delete(clientId);
    resetRoomIdleTimer(roomCode);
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
  ws.send(`\n\n${username}: Private room created.\n\nRoom code: ${roomCode}\n\nShare this code with your friends.\n\nType leave to leave the room.\n\n`);
}

function joinPrivateRoom(clientId, username, roomCode) {
  const ws = clients.get(clientId);
  const room = rooms.get(roomCode);
  if (!ws || ws.readyState !== WebSocket.OPEN) return;
  if (!room) {
    awaitingPrivateRoomCode.set(clientId, username);
    ws.send("\n\nInvalid Room code, please double check your friends Room Code.\n\nEnter a different five-digit room code:\n\n");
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
  ws.send(`\n\n${username}: Joined private room ${roomCode}.\n\nType leave to leave the room.\n\n`);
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
      ws.send(`\n\nUsername ${reservation.username} is available again after one hour of inactivity.\n\nType a new username to rejoin public chat.\n\n`);
      broadcastPublicText(`\n\n[NetSocket] ${reservation.username} is now available.\n\n`);
    }
  }, USERNAME_IDLE_TIMEOUT);
}

function releaseUsername(clientId) {
  const username = clientNames.get(clientId);
  if (!username) return;

  const reservation = usernameReservations.get(username.toLowerCase());
  if (reservation && reservation.clientId === clientId) {
    if (reservation.timer) clearTimeout(reservation.timer);
    usernameReservations.delete(username.toLowerCase());
  }
  clientNames.delete(clientId);
}

function leaveChat(clientId) {
  const ws = clients.get(clientId);

  leaveCurrentRoom(clientId);
  awaitingUsername.delete(clientId);
  awaitingPrivateUsername.delete(clientId);
  awaitingPrivateAction.delete(clientId);
  awaitingPrivateRoomCode.delete(clientId);
  echoEnabled.delete(clientId);
  releaseUsername(clientId);
  clientModes.set(clientId, "private");

  if (ws && ws.readyState === WebSocket.OPEN) {
    sendWelcome(ws);
  }
}

wss.on("connection", (ws) => {
  const clientId = crypto.randomUUID();
  clients.set(clientId, ws);
  clientModes.set(clientId, "private");
  totalConnections++;
  ws.isAlive = true;

  console.log("Client connected");
  sendWelcome(ws);

  ws.on("message", (data, isBinary) => {
    totalMessages++;

    if (isBinary) {
      if (ws.readyState === WebSocket.OPEN) ws.send(data, { binary: true });
      return;
    }

    const message = data.toString("utf8");
    const trimmed = message.trim();
    const command = trimmed.toLowerCase();

    if (command === "leave") {
      leaveChat(clientId);
      return;
    }

    if (command === "ping") {
      const payload = Buffer.from(crypto.randomUUID());
      latencyPings.set(clientId, { payload, startedAt: process.hrtime.bigint() });
      ws.ping(payload);
      return;
    }

    if (command === "info") {
      ws.send("\n\nWarning: When you leave public or private chat, your username is released and may be reused by another person.\n\nAttention: You will not receive a copy of messages you send. In public chat or a private room, only other users receive your message. If a message appears in your chat, it was sent by someone else.\n\nType \"leave\" to leave the section.\n\n");
      return;
    }

    if (awaitingPrivateUsername.has(clientId)) {
      if (!USERNAME_PATTERN.test(trimmed)) {
        ws.send("\n\nChoose a private username of 1–24 characters using only letters, numbers, underscores, or hyphens:\n\n");
        return;
      }

      awaitingPrivateUsername.delete(clientId);
      awaitingPrivateAction.set(clientId, trimmed);
      ws.send(`\n\nUsername set to ${trimmed}.\n\nType "create" to make a new private room.\n\nType "join" to enter a friend's five-digit room code.\n\nType "echo" to echo messages back to yourself.\n\nType "leave" to return to the welcome screen.\n\n`);
      return;
    }

    if (awaitingPrivateAction.has(clientId)) {
      const username = awaitingPrivateAction.get(clientId);
      if (command === "create") {
        createPrivateRoom(clientId, username);
      } else if (command === "join") {
        awaitingPrivateAction.delete(clientId);
        awaitingPrivateRoomCode.set(clientId, username);
        ws.send("\n\nEnter your friend's five-digit room code:\n\n");
      } else if (command === "echo") {
        awaitingPrivateAction.delete(clientId);
        echoEnabled.add(clientId);
        ws.send("\n\nEcho mode enabled. Messages will be sent back to you.\n\nType \"leave\" to turn off echo and return to the welcome screen.\n\n");
      } else {
        ws.send("\n\nType \"create\" to make a room.\n\nType \"join\" to enter a friend's room.\n\nType \"echo\" to echo messages back to yourself.\n\nType \"leave\" to return to the welcome screen:\n\n");
      }
      return;
    }

    if (awaitingPrivateRoomCode.has(clientId)) {
      const username = awaitingPrivateRoomCode.get(clientId);
      if (!ROOM_CODE_PATTERN.test(trimmed)) {
        ws.send("\n\nEnter a five-digit room code:\n\n");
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
        ws.send("\n\nChoose a username of 1–24 characters using only letters, numbers, underscores, or hyphens:\n\n");
        return;
      }
      if (usernameInUse(username)) {
        ws.send("\n\nThat username is in use.\n\nChoose another:\n\n");
        return;
      }

      const usernameKey = username.toLowerCase();
      const reservation = { username, clientId, timer: null };
      usernameReservations.set(usernameKey, reservation);
      clientNames.set(clientId, username);
      clientModes.set(clientId, "public");
      awaitingUsername.delete(clientId);
      resetUsernameIdleTimer(username, clientId);
      ws.send(`\n\nYou are now ${username}.\n\nPublic messages are sent as "${username}: message".\n\n`);
      broadcastPublicText(`\n\n[NetSocket] ${username} joined public chat.\n\n`);
      return;
    }

    if (command === "public") {
      echoEnabled.delete(clientId);
      leaveCurrentRoom(clientId);
      awaitingPrivateUsername.delete(clientId);
      awaitingPrivateAction.delete(clientId);
      awaitingPrivateRoomCode.delete(clientId);
      const username = clientNames.get(clientId);
      if (username && usernameReservations.has(username.toLowerCase())) {
        clientModes.set(clientId, "public");
        ws.send(`\n\nPublic mode enabled as ${username}.\n\n`);
      } else {
        awaitingUsername.add(clientId);
        ws.send("\n\nChoose a username for public chat.\n\nUse 1–24 letters, numbers, underscores, or hyphens:\n\n");
      }
      return;
    }

    if (command === "private") {
      echoEnabled.delete(clientId);
      leaveCurrentRoom(clientId);
      awaitingUsername.delete(clientId);
      awaitingPrivateAction.delete(clientId);
      awaitingPrivateRoomCode.delete(clientId);
      clientModes.set(clientId, "private");
      awaitingPrivateUsername.add(clientId);
      ws.send("\n\nChoose a private username.\n\nUse 1–24 letters, numbers, underscores, or hyphens:\n\n");
      return;
    }

    if (command === "echo") {
      echoEnabled.add(clientId);
      ws.send("\n\nEcho mode enabled. Messages will be sent back to you.\n\nType \"leave\" to turn off echo and return to the welcome screen.\n\n");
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

    if (echoEnabled.has(clientId)) {
      if (ws.readyState === WebSocket.OPEN) ws.send(`\n\n${message}\n\n`);
      return;
    }

    const roomCode = clientRooms.get(clientId);
    if (clientModes.get(clientId) === "private-room" && roomCode && rooms.has(roomCode)) {
      resetRoomIdleTimer(roomCode);
      const username = clientNames.get(clientId) || "Anonymous";
      const room = rooms.get(roomCode);
      for (const memberId of room.members) {
        if (memberId === clientId) continue;
        const member = clients.get(memberId);
        if (member && member.readyState === WebSocket.OPEN) {
          member.send(`\n\n${username}: ${message}\n\n`);
        }
      }
      return;
    }

    const username = clientNames.get(clientId);
    if (clientModes.get(clientId) === "public" && username) {
      broadcastPublicText(`\n\n${username}: ${message}\n\n`, clientId);
      return;
    }

    sendWelcome(ws);
  });

  ws.on("pong", (data) => {
    ws.isAlive = true;
    const pendingPing = latencyPings.get(clientId);
    if (pendingPing && data.equals(pendingPing.payload)) {
      const elapsedMs = Number(process.hrtime.bigint() - pendingPing.startedAt) / 1e6;
      latencyPings.delete(clientId);
      if (ws.readyState === WebSocket.OPEN) {
        ws.send(`\n\nPong! Latency: ${elapsedMs.toFixed(1)} ms.\n\n`);
      }
    }
  });

  ws.on("close", () => {
    leaveCurrentRoom(clientId);
    releaseUsername(clientId);
    clients.delete(clientId);
    clientModes.delete(clientId);
    clientNames.delete(clientId);
    clientRooms.delete(clientId);
    awaitingUsername.delete(clientId);
    awaitingPrivateUsername.delete(clientId);
    awaitingPrivateAction.delete(clientId);
    awaitingPrivateRoomCode.delete(clientId);
    echoEnabled.delete(clientId);
    latencyPings.delete(clientId);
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
  console.log("Spacing: chat prompts use extra line breaks");
  console.log("Leave command: public and private room users can return to private echo");
  console.log("Private rooms: randomly generated five-digit codes; create or join with a username");
  console.log("Private room codes expire after one hour without activity");
  console.log("Ping/Pong: Enabled");
  console.log("--------------------------------");
});

server.on("error", (error) => {
  console.error("Server error:", error);
});
