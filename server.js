
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;
const WELCOME = "Welcome to NetSocket!";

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

  socket.send(WELCOME);

  socket.on("message", (message) => {
    socket.send(message);
  });

  socket.on("close", () => {
    console.log("Client disconnected");
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket is running!");
});
