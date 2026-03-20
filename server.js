/**
 * Gas Detector – Relay Server (MongoDB edition)
 * ─────────────────────────────────────────────────────────────────────────────
 * ESP32 → HTTP POST → This server → MongoDB Atlas + WebSocket → Dashboard
 *
 * Usage:
 *   npm install
 *   cp .env.example .env   # fill in values
 *   node server.js
 */

"use strict";

const express    = require("express");
const http       = require("http");
const { Server } = require("socket.io");
const mongoose   = require("mongoose");
const cors       = require("cors");
const helmet     = require("helmet");
const morgan     = require("morgan");
require("dotenv").config();

// ── Validate environment ─────────────────────────────────────────────────────
if (process.env.NODE_ENV !== "test" && !process.env.MONGO_URI) {
  console.error("[FATAL] Missing env var: MONGO_URI");
  process.exit(1);
}

const PORT       = Number(process.env.PORT ?? 3000);
const CORS_ORIGIN = process.env.CORS_ORIGIN ?? "*";

// ── MongoDB schema ────────────────────────────────────────────────────────────
const readingSchema = new mongoose.Schema({
  gasValue:  { type: Number, required: true, min: 0, max: 4095 },
  location:  { type: String, default: "Kitchen" },
  isAlert:   { type: Boolean, default: false },
  createdAt: { type: Date, default: Date.now },
});
readingSchema.index({ createdAt: -1 });

const settingSchema = new mongoose.Schema({
  key:   { type: String, unique: true },
  value: mongoose.Schema.Types.Mixed,
});

const Reading = mongoose.model("Reading", readingSchema);
const Setting = mongoose.model("Setting", settingSchema);

// ── Express + Socket.IO ──────────────────────────────────────────────────────
const app    = express();
const server = http.createServer(app);
const io     = new Server(server, {
  cors: { origin: CORS_ORIGIN, methods: ["GET", "POST"] },
});

app.use(cors({ origin: CORS_ORIGIN }));
app.use(helmet({ contentSecurityPolicy: false }));
app.use(morgan("tiny"));
app.use(express.json());

// ── Helper: get setting with fallback ────────────────────────────────────────
async function getSetting(key, fallback) {
  const doc = await Setting.findOne({ key });
  return doc ? doc.value : fallback;
}

async function setSetting(key, value) {
  await Setting.findOneAndUpdate({ key }, { value }, { upsert: true, new: true });
}

// ── Routes ───────────────────────────────────────────────────────────────────

/**
 * POST /api/gas
 * Body: { gasValue: number, location?: string }
 * Called by the ESP32 every N seconds.
 */
app.post("/api/gas", async (req, res) => {
  const { gasValue, location = "Kitchen" } = req.body;

  if (typeof gasValue !== "number" || gasValue < 0 || gasValue > 4095) {
    return res.status(400).json({ error: "gasValue must be 0–4095" });
  }

  const threshold = await getSetting("alertThreshold", 400);
  const isAlert   = gasValue >= threshold;

  const reading = await Reading.create({ gasValue, location, isAlert });

  const entry = {
    _id:       reading._id,
    gasValue,
    location,
    isAlert,
    timestamp: reading.createdAt.getTime(),
  };

  // Broadcast to all connected dashboards
  io.emit("newReading", entry);

  if (isAlert) {
    io.emit("alert", { gasValue, location, timestamp: entry.timestamp });
  }

  return res.json({ success: true, isAlert, id: reading._id });
});

/**
 * GET /api/readings?limit=60
 * Returns the most recent N readings.
 */
app.get("/api/readings", async (req, res) => {
  const limit = Math.min(Number(req.query.limit ?? 60), 500);
  const readings = await Reading.find()
    .sort({ createdAt: -1 })
    .limit(limit)
    .lean();

  res.json({
    readings: readings.reverse().map(r => ({
      ...r,
      timestamp: r.createdAt.getTime(),
    })),
  });
});

/**
 * GET /api/alerts?limit=50
 * Returns the most recent alert readings.
 */
app.get("/api/alerts", async (req, res) => {
  const limit = Math.min(Number(req.query.limit ?? 50), 200);
  const alerts = await Reading.find({ isAlert: true })
    .sort({ createdAt: -1 })
    .limit(limit)
    .lean();

  res.json({
    alerts: alerts.map(r => ({
      ...r,
      timestamp: r.createdAt.getTime(),
    })),
  });
});

/**
 * GET /api/stats
 * Returns summary stats.
 */
app.get("/api/stats", async (_req, res) => {
  const [total, totalAlerts, latest] = await Promise.all([
    Reading.countDocuments(),
    Reading.countDocuments({ isAlert: true }),
    Reading.findOne().sort({ createdAt: -1 }).lean(),
  ]);

  res.json({
    total,
    totalAlerts,
    latest: latest
      ? { gasValue: latest.gasValue, timestamp: latest.createdAt.getTime(), location: latest.location }
      : null,
  });
});

/**
 * GET /health
 * Basic uptime check for health probes.
 */
app.get("/health", (_req, res) => {
  res.json({ status: "ok" });
});

/**
 * GET /api/buzzer
 */
app.get("/api/buzzer", async (_req, res) => {
  const active = await getSetting("buzzerActive", false);
  res.json({ active });
});

/**
 * POST /api/buzzer
 * Body: { active: boolean }
 */
app.post("/api/buzzer", async (req, res) => {
  const { active } = req.body;
  if (typeof active !== "boolean") {
    return res.status(400).json({ error: "active must be boolean" });
  }
  await setSetting("buzzerActive", active);
  io.emit("buzzerControl", { active });
  res.json({ success: true, active });
});

/**
 * GET /api/threshold
 */
app.get("/api/threshold", async (_req, res) => {
  const threshold = await getSetting("alertThreshold", 400);
  res.json({ threshold });
});

/**
 * POST /api/threshold
 * Body: { threshold: number }
 */
app.post("/api/threshold", async (req, res) => {
  const { threshold } = req.body;
  if (typeof threshold !== "number" || threshold < 0 || threshold > 4095) {
    return res.status(400).json({ error: "threshold must be 0–4095" });
  }
  await setSetting("alertThreshold", threshold);
  io.emit("thresholdUpdated", { threshold });
  res.json({ success: true, threshold });
});

// ── Socket.IO ────────────────────────────────────────────────────────────────
io.on("connection", async (socket) => {
  console.log(`[ws] connected: ${socket.id}`);

  // Send last 60 readings + current settings to new client
  try {
    const [readings, threshold, buzzerActive] = await Promise.all([
      Reading.find().sort({ createdAt: -1 }).limit(60).lean(),
      getSetting("alertThreshold", 400),
      getSetting("buzzerActive", false),
    ]);

    socket.emit("init", {
      readings: readings.reverse().map(r => ({
        ...r,
        timestamp: r.createdAt.getTime(),
      })),
      threshold,
      buzzerActive,
    });
  } catch (err) {
    console.error("[ws] init error:", err.message);
  }

  socket.on("disconnect", () => {
    console.log(`[ws] disconnected: ${socket.id}`);
  });
});

// ── Server startup helper ─────────────────────────────────────────────────–
async function startServer() {
  await mongoose.connect(process.env.MONGO_URI);
  console.log("[mongo] connected");

  return new Promise((resolve, reject) => {
    server.listen(PORT, () => {
      console.log(`\n Gas Detector Relay Server (MongoDB)`);
      console.log(` ─────────────────────────────────────────`);
      console.log(` Listening on : http://localhost:${PORT}`);
      console.log(` ─────────────────────────────────────────\n`);
      resolve();
    }).on("error", reject);
  });
}

if (process.env.NODE_ENV !== "test") {
  startServer().catch(err => {
    console.error("[mongo] connection failed:", err.message);
    process.exit(1);
  });
}

module.exports = { app, server, io, startServer };
