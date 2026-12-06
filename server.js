
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 10000;

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/json"
  });

  res.end(JSON.stringify({
    name: "NetSocket",
    status: "online",
    mode: "echo"
  }));
});

const wss = new WebSocket.Server({
  server,
  path: "/"
});

wss.on("connection", (socket) => {
  console.log("Client connected");

  let subscribed = false;

  socket.send("Welcome to NetSocket!");

  socket.on("message", (message, isBinary) => {

    if (isBinary) {
      socket.send(message, { binary: true });
      return;
    }

    const text = message.toString("utf8").trim();
    const command = text.toLowerCase();

    if (command === "subscribe") {
      subscribed = true;
      socket.send("(You're subscribed!)");
      return;
    }

    if (command === "unsubscribe") {
      subscribed = false;
      socket.send("(You're unsubscribed!)");
      return;
    }

    socket.send(message);
  });

  socket.on("close", () => {
    console.log("Client disconnected");
  });

  socket.on("error", console.error);
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket is running on port " + PORT);
});
