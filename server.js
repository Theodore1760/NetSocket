
"use strict";

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain; charset=utf-8",
    "Cache-Control": "no-store"
  });

  res.end("Welcome to NetSocket WebSocket Server!");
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

// CONNECTION
wss.on("connection", (ws, request) => {
  totalConnections++;
  ws.isAlive = true;

  console.log("NetSocket: Client connected");

  // WELCOME MESSAGE
  ws.send(
    "Welcome to NetSocket! You are now connected to the official NetSocket WebSocket server."
  );

  // PONG
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // MESSAGE RECEIVING AND ECHO
  ws.on("message", (data, isBinary) => {
    totalMessages++;
    totalBytesReceived += data.length;

    console.log(
      "Received:",
      data.length,
      "bytes",
      isBinary ? "BINARY" : "TEXT"
    );

    if (ws.readyState !== WebSocket.OPEN) {
      return;
    }

    // Preserve the exact received bytes and frame type.
    const response = Buffer.from(data);

    ws.send(response, {
      binary: isBinary,
      compress: false
    }, (error) => {
      if (error) {
        console.error("Echo error:", error.message);
        return;
      }

      totalBytesSent += response.length;

      console.log(
        "Echo sent:",
        response.length,
        "bytes",
        isBinary ? "BINARY" : "TEXT"
      );
    });
  });

  // ERRORS
  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });

  // DISCONNECTION
  ws.on("close", (code, reason) => {
    console.log(
      "Client disconnected:",
      code,
      reason.toString()
    );
  });
});

// HEARTBEAT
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

// SERVER ERRORS
server.on("error", (error) => {
  console.error("HTTP error:", error.message);
});

wss.on("error", (error) => {
  console.error("WebSocket server error:", error.message);
});

// SHUTDOWN
function shutdown() {
  console.log("NetSocket shutting down");

  clearInterval(heartbeat);

  for (const ws of wss.clients) {
    ws.close(1001, "Server shutting down");
  }

  wss.close(() => {
    server.close(() => process.exit(0));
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

// START
server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("       NetSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Protocol: WebSocket");
  console.log("Text: Enabled");
  console.log("Binary: Enabled");
  console.log("Exact echo: Enabled");
  console.log("Welcome message: Enabled");
  console.log("Heartbeat: Enabled");
  console.log("Multiple connections: Enabled");
  console.log("Maximum payload: 100 MB");
  console.log("--------------------------------");
});
