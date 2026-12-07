
"use strict";

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const MAX_PAYLOAD = 100 * 1024 * 1024;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "text/plain; charset=utf-8",
    "Cache-Control": "no-store"
  });

  res.end("Welcome to NetSocket!");
});

const wss = new WebSocket.Server({
  server,
  perMessageDeflate: false,
  maxPayload: MAX_PAYLOAD,
  clientTracking: true
});

let totalConnections = 0;
let totalMessages = 0;
let totalBytesReceived = 0;
let totalBytesSent = 0;

// SEND MESSAGE
function sendMessage(ws, message, binary = false) {
  if (ws.readyState !== WebSocket.OPEN) return;

  const bytes = message.length;

  ws.send(message, {
    binary,
    compress: false
  }, (error) => {
    if (error) {
      console.error("Send error:", error.message);
    } else {
      totalBytesSent += bytes;
    }
  });
}

// PUBLIC BROADCAST
function broadcast(sender, message) {
  let recipients = 0;

  for (const client of wss.clients) {
    if (
      client !== sender &&
      client.readyState === WebSocket.OPEN
    ) {
      sendMessage(client, message);
      recipients++;
    }
  }

  console.log("Broadcast delivered to:", recipients);
}

// CONNECTION
wss.on("connection", (ws) => {
  totalConnections++;
  ws.isAlive = true;
  ws.username = "Anonymous";

  console.log("NetSocket: Client connected");

  sendMessage(ws, Buffer.from("Welcome to NetSocket!"));

  // HEARTBEAT RESPONSE
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // RECEIVE MESSAGES
  ws.on("message", (data, isBinary) => {
    totalMessages++;
    totalBytesReceived += data.length;

    console.log(
      "Received:",
      data.length,
      "bytes",
      isBinary ? "BINARY" : "TEXT"
    );

    if (ws.readyState !== WebSocket.OPEN) return;

    // BINARY ECHO TEST
    if (isBinary) {
      sendMessage(ws, Buffer.from(data), true);
      return;
    }

    const message = data.toString().trim();

    if (!message) return;

    // SET USERNAME
    if (message.toLowerCase().startsWith("/name ")) {
      const username = message.slice(6).trim();

      if (!username || username.length > 30) {
        sendMessage(ws, "Username must be 1-30 characters.");
        return;
      }

      ws.username = username;
      sendMessage(ws, "Your username is now " + username);
      return;
    }

    // PUBLIC MESSAGE
    const timestamp = new Date().toISOString();

    const publicMessage = JSON.stringify({
      type: "public",
      username: ws.username,
      message: message,
      timestamp: timestamp
    });

    broadcast(ws, publicMessage);

    // SENDER CONFIRMATION
    sendMessage(ws, JSON.stringify({
      type: "sent",
      username: ws.username,
      message: message,
      timestamp: timestamp
    }));
  });

  // CONNECTION ERRORS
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

// HEARTBEAT MONITORING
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
  console.error("HTTP server error:", error.message);
});

wss.on("error", (error) => {
  console.error("WebSocket server error:", error.message);
});

// GRACEFUL SHUTDOWN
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

// START SERVER
server.listen(PORT, "0.0.0.0", () => {
  console.log("--------------------------------");
  console.log("       NetSocket Server");
  console.log("--------------------------------");
  console.log("Status: Online");
  console.log("Protocol: WebSocket");
  console.log("Public broadcast: Enabled");
  console.log("Multiple connections: Enabled");
  console.log("Binary echo: Enabled");
  console.log("Usernames: Enabled");
  console.log("Welcome message: Enabled");
  console.log("Heartbeat: Enabled");
  console.log("Maximum payload: 100 MB");
  console.log("--------------------------------");
});
