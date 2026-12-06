
const http = require("http");
const WebSocket = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/json"
  });

  res.end(JSON.stringify({
    server: "NetSocket",
    status: "online",
    connections: wss.clients.size,
    timestamp: Date.now()
  }));
});

const wss = new WebSocket.Server({
  server,
  perMessageDeflate: false
});

const users = new Map();
const rooms = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(data, exclude = null) {
  const payload = JSON.stringify(data);

  for (const client of wss.clients) {
    if (client !== exclude && client.readyState === WebSocket.OPEN) {
      client.send(payload);
    }
  }
}

function sendRoom(room, data, exclude = null) {
  const members = rooms.get(String(room));
  if (!members) return;

  for (const client of members) {
    if (client !== exclude && client.readyState === WebSocket.OPEN) {
      send(client, data);
    }
  }
}

function getUserById(id) {
  for (const [ws, user] of users) {
    if (user.id === id) return { ws, user };
  }
  return null;
}

function sendUsers(ws) {
  send(ws, {
    type: "users",
    online: users.size,
    users: Array.from(users.values())
  });
}

function joinRoom(ws, room) {
  room = String(room);

  if (!rooms.has(room)) rooms.set(room, new Set());

  rooms.get(room).add(ws);
  users.get(ws).rooms.add(room);

  send(ws, {
    type: "room_joined",
    room,
    timestamp: Date.now()
  });

  sendRoom(room, {
    type: "room_notification",
    message: `${users.get(ws).username} joined ${room}`,
    timestamp: Date.now()
  }, ws);
}

function leaveRoom(ws, room) {
  room = String(room);
  const members = rooms.get(room);

  if (!members) return;

  members.delete(ws);
  users.get(ws)?.rooms.delete(room);

  if (members.size === 0) rooms.delete(room);

  send(ws, {
    type: "room_left",
    room,
    timestamp: Date.now()
  });
}

wss.on("connection", (ws) => {
  const user = {
    id: randomUUID(),
    username: "User",
    connectedAt: Date.now(),
    rooms: new Set()
  };

  users.set(ws, user);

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
    user: {
      id: user.id,
      username: user.username
    },
    online: users.size,
    timestamp: Date.now()
  }, ws);

  ws.isAlive = true;

  ws.on("message", (data, isBinary) => {
    const timestamp = Date.now();

    if (isBinary) {
      for (const client of wss.clients) {
        if (client !== ws && client.readyState === WebSocket.OPEN) {
          client.send(data, { binary: true });
        }
      }

      send(ws, { type: "binary_sent", timestamp });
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

    const message = msg.message;

    switch (msg.type) {
      case "echo":
        send(ws, { type: "echo", message, timestamp });
        break;

      case "text":
      case "public":
        broadcast({
          type: "public",
          from: user.id,
          username: user.username,
          message,
          timestamp
        });
        break;

      case "private": {
        const target = getUserById(msg.to);

        if (target) {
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
        } else {
          send(ws, {
            type: "error",
            message: "User not found",
            timestamp
          });
        }
        break;
      }

      case "set_username":
        user.username = String(msg.username || "User");

        broadcast({
          type: "username_changed",
          id: user.id,
          username: user.username,
          timestamp
        });
        break;

      case "users":
        sendUsers(ws);
        break;

      case "join_room":
        joinRoom(ws, msg.room);
        break;

      case "leave_room":
        leaveRoom(ws, msg.room);
        break;

      case "room_message":
        sendRoom(msg.room, {
          type: "room_message",
          room: msg.room,
          from: user.id,
          username: user.username,
          message,
          timestamp
        });
        break;

      case "ping":
        send(ws, { type: "pong", timestamp });
        break;

      case "status":
        send(ws, {
          type: "status",
          server: "NetSocket",
          online: users.size,
          rooms: rooms.size,
          timestamp
        });
        break;

      case "json":
        broadcast({
          type: "json",
          from: user.id,
          data: msg.data,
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
  });

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  ws.on("error", (error) => {
    console.error("NetSocket error:", error.message);
  });

  ws.on("close", () => {
    users.delete(ws);

    for (const [room, members] of rooms) {
      members.delete(ws);
      if (members.size === 0) rooms.delete(room);
    }

    broadcast({
      type: "user_disconnected",
      id: user.id,
      username: user.username,
      online: users.size,
      timestamp: Date.now()
    });
  });
});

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

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket is online!");
  console.log(`Port: ${PORT}`);
});
