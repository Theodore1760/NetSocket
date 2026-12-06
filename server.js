
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("NetSocket Messaging Server Online!");
});

const wss = new WebSocket.Server({ server });
const users = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(data) {
  for (const client of wss.clients) {
    send(client, data);
  }
}

function getOnlineUsers() {
  return [...users.keys()];
}

wss.on("connection", (ws) => {
  let username = null;

  send(ws, {
    type: "WELCOME",
    message: "Welcome to NetSocket!"
  });

  ws.on("message", (raw) => {
    let data;

    try {
      data = JSON.parse(raw.toString());
    } catch {
      return send(ws, {
        type: "ERROR",
        message: "Invalid JSON"
      });
    }

    if (!data || typeof data !== "object" || Array.isArray(data)) {
      return send(ws, { type: "ERROR", message: "Invalid data" });
    }

    if (data.type === "JOIN") {
      if (username) {
        return send(ws, { type: "ERROR", message: "Already joined" });
      }

      const name = String(data.username || "").trim();

      if (!/^[a-zA-Z0-9_]{3,20}$/.test(name)) {
        return send(ws, { type: "ERROR", message: "Invalid username" });
      }

      if (users.has(name)) {
        return send(ws, { type: "ERROR", message: "Username taken" });
      }

      username = name;
      users.set(username, ws);

      send(ws, { type: "JOINED", username });
      broadcast({ type: "ONLINE", users: getOnlineUsers() });
      return;
    }

    if (!username) {
      return send(ws, { type: "ERROR", message: "Join first" });
    }

    if (data.type === "ECHO") {
      return send(ws, {
        type: "ECHO",
        message: data.message ?? ""
      });
    }

    if (data.type === "ONLINE") {
      return send(ws, {
        type: "ONLINE",
        users: getOnlineUsers()
      });
    }

    if (data.type === "BROADCAST") {
      const message = String(data.message || "").trim();

      if (!message || message.length > 2000) {
        return send(ws, { type: "ERROR", message: "Invalid message" });
      }

      broadcast({
        type: "MESSAGE",
        from: username,
        message
      });
      return;
    }

    if (data.type === "PRIVATE") {
      const recipient = String(data.to || "").trim();
      const message = String(data.message || "").trim();
      const target = users.get(recipient);

      if (!message || message.length > 2000) {
        return send(ws, { type: "ERROR", message: "Invalid message" });
      }

      if (!target || target.readyState !== WebSocket.OPEN) {
        return send(ws, { type: "ERROR", message: "User is offline" });
      }

      send(target, {
        type: "PRIVATE",
        from: username,
        message
      });

      send(ws, {
        type: "SENT",
        to: recipient,
        message
      });
      return;
    }

    send(ws, { type: "ERROR", message: "Unknown command" });
  });

  ws.on("close", () => {
    if (username && users.get(username) === ws) {
      users.delete(username);
      broadcast({ type: "ONLINE", users: getOnlineUsers() });
    }
  });

  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`NetSocket running on port ${PORT}`);
});
