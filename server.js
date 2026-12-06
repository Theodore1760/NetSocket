
const http = require("http");
const WebSocket = require("ws");
const crypto = require("crypto");

const PORT = process.env.PORT || 3000;
const clients = new Map();

const server = http.createServer((req, res) => {
  res.writeHead(200, { "Content-Type": "text/plain" });
  res.end("NetSocket WSS Server is online!");
});

const wss = new WebSocket.Server({
  server,
  maxPayload: 16 * 1024
});

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(data) {
  for (const client of clients.values()) {
    send(client.ws, data);
  }
}

function sendUserList() {
  broadcast({
    type: "users",
    users: [...clients.values()].map(c => ({
      id: c.id,
      name: c.name
    }))
  });
}

function cleanText(value, max = 2000) {
  if (typeof value !== "string") return null;
  const text = value.trim();
  return text.length > 0 && text.length <= max ? text : null;
}

wss.on("connection", ws => {
  const id = crypto.randomUUID();

  const client = {
    id,
    name: "Guest",
    ws
  };

  clients.set(id, client);

  send(ws, {
    type: "connected",
    id,
    message: "Connected to NetSocket!"
  });

  sendUserList();

  ws.on("message", raw => {
    let data;

    try {
      data = JSON.parse(raw.toString());
    } catch {
      return send(ws, { type: "error", message: "Invalid JSON" });
    }

    if (!data || typeof data.type !== "string") {
      return send(ws, { type: "error", message: "Missing message type" });
    }

    if (data.type === "join") {
      const name = cleanText(data.name, 24);
      if (!name) return send(ws, { type: "error", message: "Invalid name" });

      client.name = name;
      send(ws, { type: "joined", id, name });
      sendUserList();
      return;
    }

    if (data.type === "public") {
      const text = cleanText(data.text);
      if (!text) return send(ws, { type: "error", message: "Invalid message" });

      broadcast({
        type: "public",
        from: id,
        name: client.name,
        text,
        timestamp: Date.now()
      });
      return;
    }

    if (data.type === "private") {
      const text = cleanText(data.text);
      const recipient = clients.get(data.to);

      if (!text || !recipient) {
        return send(ws, { type: "error", message: "Invalid recipient or message" });
      }

      const message = {
        type: "private",
        from: id,
        fromName: client.name,
        to: recipient.id,
        text,
        timestamp: Date.now()
      };

      send(recipient.ws, message);
      send(ws, {
        type: "private_sent",
        to: recipient.id,
        text,
        timestamp: message.timestamp
      });
      return;
    }

    if (data.type === "test") {
      const text = cleanText(data.text);
      if (!text) return send(ws, { type: "error", message: "Invalid test message" });

      send(ws, {
        type: "test_result",
        success: true,
        original: text,
        echoed: text,
        timestamp: Date.now()
      });
      return;
    }

    send(ws, { type: "error", message: "Unknown message type" });
  });

  ws.on("close", () => {
    clients.delete(id);
    sendUserList();
  });

  ws.on("error", error => {
    console.error("WebSocket error:", error.message);
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`NetSocket running on port ${PORT}`);
});
