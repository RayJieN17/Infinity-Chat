require("dotenv").config();

const express = require("express");
const http = require("http");
const WebSocket = require("ws");
const path = require("path");
const fs = require("fs");
const bcrypt = require("bcryptjs");
const jwt = require("jsonwebtoken");
const cookieParser = require("cookie-parser");

/* ================= NEW: DATABASE IMPORTS ================= */
const mongoose = require("mongoose");

const app = express();
const server = http.createServer(app);
const wss = new WebSocket.Server({ server });

const PORT = process.env.PORT || 3000;
const JWT_SECRET = process.env.JWT_SECRET;
const DATA_FILE = path.join(__dirname, "local-data.json");

/* ================= NEW: UPSTASH REDIS CONFIG ================= */
const REDIS_URL = process.env.UPSTASH_REDIS_REST_URL;
const REDIS_TOKEN = process.env.UPSTASH_REDIS_REST_TOKEN;

/* ================= MONGODB CONNECTION ================= */
async function connectMongo() {
  try {
    if (!process.env.MONGODB_URI) {
      console.log("[MONGODB] No URI provided, skipping...");
      return;
    }

    await mongoose.connect(process.env.MONGODB_URI);

    console.log("[MONGODB] Connected successfully");
  } catch (err) {
    console.log("[MONGODB] Connection failed:", err.message);
  }
}

/* ================= UPSTASH REDIS TEST ================= */
async function testRedis() {
  try {
    if (!REDIS_URL || !REDIS_TOKEN) {
      console.log("[REDIS] Missing credentials, skipping...");
      return;
    }

    const res = await fetch(`${REDIS_URL}/set/test_key/connected`, {
      headers: {
        Authorization: `Bearer ${REDIS_TOKEN}`
      }
    });

    if (res.ok) {
      console.log("[REDIS] Connected successfully");
    } else {
      console.log("[REDIS] Connection failed");
    }
  } catch (err) {
    console.log("[REDIS] Error:", err.message);
  }
}

/* ================= EXISTING MIDDLEWARE ================= */

app.use(express.json({ limit: "10mb" }));
app.use(cookieParser());
app.use(express.static(path.join(__dirname, "public")));

/* ================= FILE DB (UNCHANGED) ================= */

function loadData() {
  try {
    if (!fs.existsSync(DATA_FILE)) {
      fs.writeFileSync(DATA_FILE, JSON.stringify({ users: [], messages: [], groups: [] }, null, 2));
    }
    return JSON.parse(fs.readFileSync(DATA_FILE, "utf8"));
  } catch {
    return { users: [], messages: [], groups: [] };
  }
}

function saveData(data) {
  fs.writeFileSync(DATA_FILE, JSON.stringify(data, null, 2));
}

let db = loadData();
const onlineUsers = new Map();

/* ================= NORMALIZATION (UNCHANGED) ================= */

function normalizeData() {
  const seenUsers = new Set();
  const uniqueUsers = [];

  db.users.forEach(user => {
    user.username = String(user.username || "").trim().toLowerCase();
    if (!user.username || seenUsers.has(user.username)) return;
    seenUsers.add(user.username);
    uniqueUsers.push(user);
  });

  db.users = uniqueUsers;

  db.groups = db.groups.map(group => ({
    ...group,
    admin: group.admin || group.creator,
    members: Array.from(new Set((group.members || [])
      .map(m => String(m).trim().toLowerCase())
      .filter(m => seenUsers.has(m))))
  })).filter(g => g.members.length > 0);

  db.messages = db.messages.filter(m => seenUsers.has(m.username));

  saveData(db);
}

normalizeData();

/* ================= JWT ================= */

function createToken(user) {
  return jwt.sign(
    { id: user._id, username: user.username, avatar: user.avatar, bio: user.bio || "" },
    JWT_SECRET,
    { expiresIn: "7d" }
  );
}

/* ================= AUTH ================= */

function auth(req, res, next) {
  let token = req.cookies.token;

  if (!token && req.headers.authorization?.startsWith("Bearer ")) {
    token = req.headers.authorization.split(" ")[1];
  }

  if (!token) return res.status(401).json({ error: "No token provided." });

  try {
    req.user = jwt.verify(token, JWT_SECRET);
    next();
  } catch {
    res.status(403).json({ error: "Invalid token." });
  }
}

/* ================= WEBSOCKET HELPERS ================= */

function broadcast(data) {
  const message = JSON.stringify(data);

  wss.clients.forEach(client => {
    if (client.readyState === WebSocket.OPEN) {
      client.send(message);
    }
  });
}

function sendToUsers(usernames, data) {
  const message = JSON.stringify(data);

  usernames.forEach(username => {
    const sockets = onlineUsers.get(username);
    if (!sockets) return;

    sockets.forEach(client => {
      if (client.readyState === WebSocket.OPEN) {
        client.send(message);
      }
    });
  });
}

/* ================= ROUTES (UNCHANGED) ================= */

app.post("/api/auth/signup", async (req, res) => {
  try {
    const { username, password, avatar } = req.body;

    const cleanUsername = username.trim().toLowerCase();

    if (db.users.find(u => u.username === cleanUsername)) {
      return res.status(400).json({ error: "Username already exists." });
    }

    const hashedPassword = await bcrypt.hash(password, 10);

    const user = {
      _id: "u_" + Date.now(),
      username: cleanUsername,
      password: hashedPassword,
      avatar: avatar || `https://api.dicebear.com/9.x/bottts/svg?seed=${cleanUsername}`,
      bio: "Infinity Chat user",
      createdAt: new Date().toISOString()
    };

    db.users.push(user);
    saveData(db);

    const token = createToken(user);

    res.cookie("token", token, { httpOnly: true, maxAge: 7 * 24 * 60 * 60 * 1000 });

    res.json({ success: true, token, user });
  } catch {
    res.status(500).json({ error: "Signup failed." });
  }
});

app.post("/api/auth/login", async (req, res) => {
  try {
    const { username, password } = req.body;

    const cleanUsername = username.trim().toLowerCase();
    const user = db.users.find(u => u.username === cleanUsername);

    if (!user) return res.status(400).json({ error: "Invalid credentials." });

    const match = await bcrypt.compare(password, user.password);
    if (!match) return res.status(400).json({ error: "Invalid credentials." });

    const token = createToken(user);

    res.cookie("token", token, { httpOnly: true, maxAge: 7 * 24 * 60 * 60 * 1000 });

    res.json({ success: true, token, user });
  } catch {
    res.status(500).json({ error: "Login failed." });
  }
});

/* ================= WEBSOCKET ================= */

wss.on("connection", (ws, req) => {
  const params = new URLSearchParams(req.url.split("?")[1]);
  const token = params.get("token");

  let user;

  try {
    user = jwt.verify(token, JWT_SECRET);
  } catch {
    ws.close();
    return;
  }

  ws.username = user.username;

  if (!onlineUsers.has(user.username)) {
    onlineUsers.set(user.username, new Set());
  }

  onlineUsers.get(user.username).add(ws);

  broadcast({
    type: "online_list",
    users: Array.from(onlineUsers.keys())
  });

  ws.on("message", raw => {
    try {
      const data = JSON.parse(raw.toString());

      if (!data.message) return;

      const msg = {
        _id: "m_" + Date.now(),
        roomId: data.roomId || "lounge",
        username: user.username,
        message: data.message,
        timestamp: new Date().toISOString()
      };

      db.messages.push(msg);
      saveData(db);

      broadcast(msg);
    } catch {}
  });

  ws.on("close", () => {
    const set = onlineUsers.get(user.username);

    if (set) {
      set.delete(ws);
      if (set.size === 0) onlineUsers.delete(user.username);
    }
  });
});

/* ================= STARTUP ================= */

async function startServer() {
  await connectMongo();
  await testRedis();

  server.listen(PORT, () => {
    console.log(`[SYSTEM] Server running on port ${PORT}`);
  });
}

startServer();