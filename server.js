/**
 * ESP32 Pulse Monitor — Backend Server
 * Single channel: receives every pulse via POST /api/pulse
 * Broadcasts to dashboard via WebSocket in real-time
 * 10-min aggregated counts via REST
 */

const express  = require('express');
const http     = require('http');
const { WebSocketServer } = require('ws');
const sqlite3  = require('sqlite3').verbose();
const cors     = require('cors');
const path     = require('path');

const app    = express();
const server = http.createServer(app);
const wss    = new WebSocketServer({ server, path: '/ws' });
const PORT   = process.env.PORT || 3000;
const DB_PATH = './pulse.db';

// ─── DATABASE ─────────────────────────────────────────────────────────────────
const db = new sqlite3.Database(DB_PATH, (err) => {
  if (err) { console.error('[DB] Failed:', err.message); return; }
  console.log('[DB] Connected');
  initDB();
});

function initDB() {
  db.serialize(() => {
    db.run(`PRAGMA journal_mode = WAL`);
    db.run(`PRAGMA synchronous  = NORMAL`);
    db.run(`
      CREATE TABLE IF NOT EXISTS pulses (
        id           INTEGER PRIMARY KEY AUTOINCREMENT,
        pulse_number INTEGER,
        uptime_ms    INTEGER,
        server_time  INTEGER NOT NULL DEFAULT (CAST(strftime('%s','now') * 1000 AS INTEGER))
      )
    `);
    db.run(`CREATE INDEX IF NOT EXISTS idx_time ON pulses(server_time)`);
    console.log('[DB] Schema ready');
  });

  // Purge records older than 5 days every hour
  setInterval(() => {
    const cutoff = Date.now() - 5 * 24 * 60 * 60 * 1000;
    db.run(`DELETE FROM pulses WHERE server_time < ?`, [cutoff], function(err) {
      if (!err && this.changes > 0) console.log(`[DB] Purged ${this.changes} old records`);
    });
  }, 60 * 60 * 1000);
}

// ─── WEBSOCKET ────────────────────────────────────────────────────────────────
const clients = new Set();

wss.on('connection', (ws) => {
  clients.add(ws);
  console.log(`[WS] Client connected. Total: ${clients.size}`);

  // Send last 60 min of pulses on connect for waveform history
  const since = Date.now() - 60 * 60 * 1000;
  db.all(
    `SELECT id, pulse_number, uptime_ms, server_time FROM pulses WHERE server_time >= ? ORDER BY server_time ASC`,
    [since],
    (err, rows) => {
      if (!err && ws.readyState === 1) {
        ws.send(JSON.stringify({ type: 'HISTORY', pulses: rows || [] }));
      }
    }
  );

  ws.on('close', () => {
    clients.delete(ws);
    console.log(`[WS] Client disconnected. Total: ${clients.size}`);
  });
});

function broadcast(data) {
  const msg = JSON.stringify(data);
  for (const client of clients) {
    if (client.readyState === 1) client.send(msg);
  }
}

// ─── MIDDLEWARE ──────────────────────────────────────────────────────────────
app.use(cors());
app.use(express.json());
app.use(express.static(path.join(__dirname, 'public')));

// ─── ROUTES ──────────────────────────────────────────────────────────────────

// POST /api/pulse — ESP32 calls this on every pulse
app.post('/api/pulse', (req, res) => {
  const { pulse_number = null, uptime_ms = null } = req.body;
  const server_time = Date.now();

  db.run(
    `INSERT INTO pulses (pulse_number, uptime_ms, server_time) VALUES (?, ?, ?)`,
    [pulse_number, uptime_ms, server_time],
    function(err) {
      if (err) { console.error('[ERROR]', err.message); return res.status(500).json({ error: 'DB error' }); }
      const record = { id: this.lastID, pulse_number, uptime_ms, server_time };
      broadcast({ type: 'PULSE', pulse: record });
      console.log(`[PULSE] #${pulse_number} | DB id ${this.lastID}`);
      res.status(201).json({ success: true, id: this.lastID });
    }
  );
});

// GET /api/buckets?days=5 — 10-min aggregated counts
app.get('/api/buckets', (req, res) => {
  const days  = Math.min(parseFloat(req.query.days) || 5, 5);
  const since = Date.now() - days * 24 * 60 * 60 * 1000;

  db.all(
    `SELECT (server_time/600000)*600000 AS bucket_ms,
            COUNT(*) AS count,
            MIN(server_time) AS first_pulse_ms,
            MAX(server_time) AS last_pulse_ms
     FROM pulses WHERE server_time >= ?
     GROUP BY bucket_ms ORDER BY bucket_ms ASC`,
    [since],
    (err, rows) => {
      if (err) return res.status(500).json({ error: err.message });
      res.json({ buckets: rows || [] });
    }
  );
});

// GET /api/stats — summary
app.get('/api/stats', (req, res) => {
  const since = Date.now() - 5 * 24 * 60 * 60 * 1000;
  db.get(
    `SELECT COUNT(*) AS total_pulses, MIN(server_time) AS first_ms, MAX(server_time) AS last_ms
     FROM pulses WHERE server_time >= ?`,
    [since],
    (err, row) => {
      if (err) return res.status(500).json({ error: err.message });
      res.json(row || { total_pulses: 0, first_ms: null, last_ms: null });
    }
  );
});

// GET /health
app.get('/health', (_req, res) => res.json({ status: 'ok', uptime: process.uptime() }));

app.get('*', (_req, res) => res.sendFile(path.join(__dirname, 'public', 'index.html')));

// ─── START ────────────────────────────────────────────────────────────────────
server.listen(PORT, () => {
  console.log(`\n[SERVER] Running on http://localhost:${PORT}\n`);
});

process.on('SIGTERM', () => { db.close(); server.close(); });
