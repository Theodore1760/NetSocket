
const http = require("http");
const WebSocket = require("ws");
const { randomUUID } = require("crypto");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain"
  });

  res.end("Welcome to NetSocket WebSocket Server!");
});

const wss = new WebSocket.Server({
  server,
  perMessageDeflate: false
});

const clients = new Map();

function send(ws, data) {
  if (ws.readyState === WebSocket.OPEN) {
    ws.send(JSON.stringify(data));
  }
}

function broadcast(data, exclude = null) {
  const message = JSON.stringify(data);

  for (const client of wss.clients) {
    if (
      client !== exclude &&
      client.readyState === WebSocket.OPEN
    ) {
      client.send(message);
    }
  }
}

wss.on("connection", (ws) => {
  const id = randomUUID();

  clients.set(ws, {
    id,
    username: "User-" + id.slice(0, 6)
  });

  const user = clients.get(ws);

  send(ws, {
    type: "welcome",
    message: "Welcome to NetSocket!",
    id: user.id,
    username: user.username
  });

  broadcast({
    type: "user_connected",
    id: user.id,
    username: user.username,
    online: wss.clients.size
  }, ws);

  ws.on("message", (data, isBinary) => {
    // Binary messages are relayed without converting them to text.
    if (isBinary) {
      for (const client of wss.clients) {
        if (
          client !== ws &&
          client.readyState === WebSocket.OPEN
        ) {
          client.send(data, { binary: true });
        }
      }
      return;
    }

    const message = data.toString();

    let parsed;

    try {
      parsed = JSON.parse(message);
    } catch {
      parsed = {
        type: "text",
        message
      };
    }

    switch (parsed.type) {
      case "echo":
        send(ws, {
          type: "echo",
          message: parsed.message
        });
        break;

      case "subscribe":
        send(ws, {
          type: "subscribed",
          message: "You subscribed!"
        });
        break;

      case "unsubscribe":
        send(ws, {
          type: "unsubscribed",
          message: "You're unsubscribed!"
        });
        break;

      case "set_username":
        user.username = String(parsed.username || user.username);

        broadcast({
          type: "username_changed",
          id: user.id,
          username: user.username
        });
        break;

      case "private":
        for (const client of wss.clients) {
          const target = clients.get(client);

          if (
            target &&
            target.id === parsed.to &&
            client.readyState === WebSocket.OPEN
          ) {
            send(client, {
              type: "private",
              from: user.id,
              username: user.username,
              message: parsed.message
            });

            send(ws, {
              type: "private_sent",
              to: parsed.to
            });
          }
        }
        break;

      case "public":
      case "text":
        broadcast({
          type: "public",
          from: user.id,
          username: user.username,
          message: parsed.message
        });
        break;

      case "ping":
        send(ws, {
          type: "pong",
          timestamp: Date.now()
        });
        break;

      case "users":
        send(ws, {
          type: "users",
          users: Array.from(clients.values()),
          online: wss.clients.size
        });
        break;

      default:
        send(ws, {
          type: "message",
          from: user.id,
          username: user.username,
          message: parsed.message ?? parsed
        });
    }
  });

  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });

  ws.on("close", () => {
    clients.delete(ws);

    broadcast({
      type: "user_disconnected",
      id: user.id,
      username: user.username,
      online: wss.clients.size
    });
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log(`NetSocket running on port ${PORT}`);
});
