
const http = require("http");
const WebSocket = require("ws");

const PORT = process.env.PORT || 3000;

const CONFIG = {
  name: "NetSocket",
  welcome: "Welcome to NetSocket!",
  mode: "echo"
};

const server = http.createServer((req, res) => {
  res.writeHead(200, {
    "Content-Type": "application/json"
  });

  res.end(JSON.stringify({
    server: CONFIG.name,
    status: "online",
    mode: CONFIG.mode
  }));
});

const wss = new WebSocket.Server({
  server,
  path: "/"
});

wss.on("connection", (socket) => {
  socket.send(CONFIG.welcome);

  socket.on("message", (message) => {
    if (CONFIG.mode === "echo") {
      socket.send(message);
    }
  });
});

server.listen(PORT, "0.0.0.0", () => {
  console.log("NetSocket started!");
});
