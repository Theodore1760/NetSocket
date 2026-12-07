
"use strict";

const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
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

function sendMessage(ws, message) {
  if (ws.readyState !== WebSocket.OPEN) return;

  const bytes = Buffer.byteLength(message);

  ws.send(message, { compress: false }, (error) => {
    if (error) {
      console.error("Send error:", error.message);
    } else {
      totalBytesSent += bytes;
    }
  });
}

// PUBLIC GROUP MESSAGING
function publicMessage(sender, message) {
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

  console.log("Public message delivered to:", recipients);
}

// CONNECTION
wss.on("connection", (ws) => {
  totalConnections++;
  ws.isAlive = true;
  ws.username = "Anonymous";

  console.log("NetSocket: Client connected");

  sendMessage(ws, "Welcome to NetSocket.");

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
      resetInactivityTimer();

    }, INACTIVITY_TIME);
  }

  resetInactivityTimer();

  ws.on("pong", () => {
    ws.isAlive = true;
  });

  // RECEIVE MESSAGES
  ws.on("message", (data, isBinary) => {
    totalMessages++;
    totalBytesReceived += data.length;

    resetInactivityTimer();

    if (ws.readyState !== WebSocket.OPEN) return;

    // BINARY ECHO TEST
    if (isBinary) {
      const response = Buffer.from(data);

      ws.send(response, {
        binary: true,
        compress: false
      }, (error) => {
        if (!error) {
          totalBytesSent += response.length;
        }
      });

      return;
    }

    const message = data.toString().trim();

    if (!message) return;

    // HELP
    if (message.toLowerCase() === "help") {
      sendMessage(ws, [
        "Welcome to NetSocket Help!",
        "",
        "PUBLIC MESSAGING:",
        "Send any normal text message.",
        "Everyone connected receives it.",
        "",
        "OTHER FEATURES:",
        "1. Binary messages are supported.",
        "2. Binary messages are echoed privately.",
        "3. Type help for these instructions.",
        "4. Heartbeat monitors connections.",
        "5. Inactivity messages every five minutes.",
        "",
        "NetSocket Public Messaging Server"
      ].join("\n"));

      return;
    }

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

    // PUBLIC MESSAGE TO EVERYONE ELSE
    const publicMessageText =
      "[PUBLIC] " + ws.username + ": " + message;

    publicMessage(ws, publicMessageText);

    sendMessage(ws, "You: " + message);
  });

  ws.on("error", (error) => {
    console.error("WebSocket error:", error.message);
  });

  ws.on("close", (code, reason) => {
    clearTimeout(inactivityTimer);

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

// ERRORS
server.on("error", (error) => {
  console.error("HTTP server error:", error.message);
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
  console.log("Public messaging: Enabled");
  console.log("Multiple clients: Enabled");
  console.log("Binary echo: Enabled");
  console.log("Help command: Enabled");
  console.log("Usernames: Enabled");
  console.log("Inactivity messages: Enabled");
  console.log("Heartbeat: Enabled");
  console.log("Maximum payload: 100 MB");
  console.log("--------------------------------");
});
