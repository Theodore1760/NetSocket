"use strict";

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

Can you add broadcast?
const INACTIVITY_TIME = 5 * 60 * 1000;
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

// Inactivity phrases
const inactivityPhrases = [
  "Are you okay? We're still here!",
  "Still there? NetSocket is ready!",
  "Just checking in. Your connection is still open!",
  "Take your time. We're here when you're ready!",
  "Everything okay on your end?",
  "Need anything? Type help for tips!",
  "Hello again! Your NetSocket connection is active.",
  "No rush. Send a message whenever you're ready!",
  "We're still connected. Everything working okay?",
  "Checking in! NetSocket is standing by."
];

// Send message helper
function sendMessage(ws, message) {
  if (ws.readyState !== WebSocket.OPEN) return;

  const bytes = Buffer.byteLength(message);

  ws.send(message, (error) => {
    if (error) {
      console.error("Send error:", error.message);
    } else {
      totalBytesSent += bytes;
    }
  });
}

// CONNECTION
wss.on("connection", (ws, request) => {
  totalConnections++;
  ws.isAlive = true;

  console.log("NetSocket: Client connected");

  // Welcome message
  sendMessage(ws, "Welcome to NetSocket.");

  // INACTIVITY MONITOR
  let inactivityTimer;
  let lastPhrase = -1;

  function resetInactivityTimer() {
    clearTimeout(inactivityTimer);

    inactivityTimer = setTimeout(() => {
      let phraseIndex;

      do {
        phraseIndex = Math.floor(
          Math.random() * inactivityPhrases.length
        );
      } while (
        inactivityPhrases.length > 1 &&
        phraseIndex === lastPhrase
      );

      lastPhrase = phraseIndex;

      sendMessage(ws, inactivityPhrases[phraseIndex]);

      // Start another five-minute period
      resetInactivityTimer();
    }, INACTIVITY_TIME);
  }

  resetInactivityTimer();

  // HEARTBEAT RESPONSE
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // RECEIVE MESSAGES
  ws.on("message", (data, isBinary) => {
    totalMessages++;
    totalBytesReceived += data.length;

    // Reset inactivity timer on user activity
    resetInactivityTimer();

    console.log(
      "Received:",
      data.length,
      "bytes",
      isBinary ? "BINARY" : "TEXT"
    );

    if (ws.readyState !== WebSocket.OPEN) return;

    // HELP COMMAND
    if (
      !isBinary &&
      data.toString().trim().toLowerCase() === "help"
    ) {
      const helpMessage = [
        "Welcome to NetSocket Help!",
        "",
        "Here are some tips:",
        "",
        "1. Connect using your WebSocket URL.",
        "2. Send text messages to test communication.",
        "3. Send small, medium, or large messages.",
        "4. Binary messages are supported.",
        "5. NetSocket automatically echoes messages.",
        "6. Keep your connection open while testing.",
        "7. Ping/pong monitors connection health.",
        "",
        "NetSocket WebSocket Server",
        "Thank you for using NetSocket!"
      ].join("\n");

      sendMessage(ws, helpMessage);
      return;
    }

    // EXACT TEXT AND BINARY ECHO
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

  // CONNECTION ERRORS
  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });

  // DISCONNECTION
  ws.on("close", (code, reason) => {
    clearTimeout(inactivityTimer);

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
  console.log("Text: Enabled");
  console.log("Binary: Enabled");
  console.log("Exact echo: Enabled");
  console.log("Welcome message: Enabled");
  console.log("Help command: disabed");
  console.log("Random inactivity messages: disabed");
  console.log("Inactivity interval: 5 minutes");
  console.log("Heartbeat: Enabled");
  console.log("Multiple connections: Enabled");
  console.log("Maximum payload: 100 MB");
  console.log("--------------------------------");
});
