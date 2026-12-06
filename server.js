const express = require("express");
const http = require("http");
const WebSocket = require("ws");

const app = express();
const server = http.createServer(app);

const wss = new WebSocket.WebSocketServer({
  noServer: true
});

const PORT = process.env.PORT || 10000;

app.get("/", (req, res) => {
  res.json({
    name: "NetSocket",
    status: "online",
    modes: ["echo", "custom"],
    paths: ["/ws", "/echo", "/custom"]
  });
});

app.get("/status", (req, res) => {
  res.json({
    status: "online",
    connectedClients: wss.clients.size
  });
});

server.on("upgrade", (request, socket, head) => {
  const path = new URL(
    request.url,
    "http://localhost"
  ).pathname;

  if (!["/ws", "/echo", "/custom"].includes(path)) {
    socket.destroy();
    return;
  }

  wss.handleUpgrade(request, socket, head, (ws) => {
    ws.mode = path;
    wss.emit("connection", ws, request);
  });
});

wss.on("connection", (ws) => {
  ws.send(JSON.stringify({
    type: "connected",
    server: "NetSocket",
    mode: ws.mode
  }));

  ws.on("message", (data) => {
    const message = data.toString();

    // Echo mode
    if (ws.mode === "/echo") {
      ws.send(message);
      return;
    }

    // Custom mode
    if (ws.mode === "/custom") {
      ws.send("NetSocket Custom Response: " + message);
      return;
    }

    // Main /ws mode supports both
    try {
      const request = JSON.parse(message);

      if (request.type === "echo") {
        ws.send(JSON.stringify({
          type: "echo",
          message: request.message
        }));
      } else if (request.type === "custom") {
        ws.send(JSON.stringify({
          type: "custom",
          message: "Welcome to NetSocket!",
          received: request.message
        }));
      } else {
        ws.send(JSON.stringify({
          error: "Unknown message type"
        }));
      }
    } catch {
      ws.send(JSON.stringify({
        error: "Send a valid JSON message"
      }));
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket server running on port " + PORT);
});
