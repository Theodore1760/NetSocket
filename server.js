
"use strict";

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain; charset=utf-8",
    "Cache-Control": "no-store"
  });

  res.end(
    "Welcome to NetSocket WebSocket Server!"
  );
});

const wss = new WebSocket.Server({
  server,
  perMessageDeflate: false,
  maxPayload: 100 * 1024 * 1024,
  clientTracking: true
});

let totalConnections = 0;
let totalMessages = 0;
let totalBytesReceived = 0;
let totalBytesSent = 0;

// New WebSocket connection
wss.on("connection", (ws, request) => {
  totalConnections++;

  ws.isAlive = true;

  console.log("NetSocket: Client connected");
  console.log("Remote address:", request.socket.remoteAddress);

  // Welcome message
  ws.send(
    "Welcome to NetSocket! You are now connected to the official NetSocket WebSocket server."
  );

  // Pong response
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // Receive messages
  ws.on("message", (data, isBinary) => {
    totalMessages++;
    totalBytesReceived += data.length;

    console.log(
      "NetSocket received:",
      data.length,
      "bytes",
      isBinary ? "(binary)" : "(text)"
    );

    // Echo received message back
    if (ws.readyState === WebSocket.OPEN) {
      ws.send(data, {
        binary: isBinary
      }, (error) => {
        if (error) {
          console.error("Send error:", error.message);
          return;
        }

        totalBytesSent += data.length;
      });
    }
  });

  // Connection errors
  ws.on("error", (error) => {
    console.error("Client error:", error.message);
  });

  // Disconnection
  ws.on("close", (code, reason) => {
    console.log(
      "NetSocket: Client disconnected",
      code,
      reason.toString()
    );
  });
});

// Heartbeat monitoring
const heartbeat = setInterval(() => {
  for (const ws of wss.clients) {
    if (ws.isAlive === false) {
      ws.terminate();
      continue;
    }

    ws.isAlive = false;
    ws.ping();
  }
}, 30000);

// Server errors
server.on("error", (error) => {
  console.error("HTTP server error:", error.message);
});

wss.on("error", (error) => {
  console.error("WebSocket server error:", error.message);
});

// Graceful shutdown
function shutdown() {
  console.log("NetSocket shutting down...");

  clearInterval(heartbeat);

  for (const ws of wss.clients) {
    ws.close(1001, "Server shutting down");
  }

  wss.close(() => {
    server.close(() => {
      process.exit(0);
    });
  });

  setTimeout(() => {
    for (const ws of wss.clients) {
      ws.terminate();
    }

    process.exit(1);
  }, 5000).unref();
}

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

// Start server
server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("       NetSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Port:", PORT);
  console.log("Protocol: WebSocket");
  console.log("Text: Supported");
  console.log("Binary: Supported");
  console.log("Echo: Enabled");
  console.log("Welcome message: Enabled");
  console.log("Heartbeat: Enabled");
  console.log("Multiple connections: Enabled");
  console.log("--------------------------------");
});
