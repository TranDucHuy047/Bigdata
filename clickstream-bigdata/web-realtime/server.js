const express = require('express');
const http = require('http');
const path = require('path');
const fs = require('fs');
const fsPromises = fs.promises;
const crypto = require('crypto');
const { execFile } = require('child_process');
const { Server } = require('socket.io');
const { createClient } = require('redis');
const { Kafka } = require('kafkajs');
const sql = require('mssql');

const ROOT_DIR = path.join(__dirname, '..');

// ==========================================
// 0. ENVIRONMENT LOADER (.env -> process.env)
// ==========================================
function loadEnvFile(envPath) {
  try {
    if (!fs.existsSync(envPath)) return;
    const raw = fs.readFileSync(envPath, 'utf8');
    for (const lineRaw of raw.split(/\r?\n/)) {
      const line = lineRaw.trim();
      if (!line || line.startsWith('#')) continue;
      const eqIdx = line.indexOf('=');
      if (eqIdx <= 0) continue;
      const key = line.slice(0, eqIdx).trim();
      let val = line.slice(eqIdx + 1).trim();
      if ((val.startsWith('"') && val.endsWith('"')) || (val.startsWith("'") && val.endsWith("'"))) {
        val = val.slice(1, -1);
      }
      if (key && process.env[key] === undefined) {
        process.env[key] = val;
      }
    }
  } catch (err) {
    console.warn('[ENV WARN] Không thể đọc file .env:', err.message);
  }
}

loadEnvFile(path.join(ROOT_DIR, '.env'));

const VALID_ACTIONS = new Set([
  'view', 'search', 'add_to_cart', 'remove_cart', 'checkout',
  '3d_rotate', '3d_zoom_in', '3d_hotspot_click',
  'rgb_customizer_toggle', 'switch_sound_test', 'keycap_color_change'
]);
const VALID_DEVICES = new Set(['desktop', 'mobile', 'tablet']);
const VALID_REFERRERS = new Set(['direct', 'ads', 'search', 'email', 'social', 'organic']);

function buildRedisUrlFromEnv() {
  if (process.env.REDIS_URL && process.env.REDIS_URL.trim()) {
    return process.env.REDIS_URL.trim();
  }
  const host = process.env.REDIS_HOST || 'localhost';
  const port = Number(process.env.REDIS_PORT || 6379);
  const password = process.env.REDIS_PASSWORD || '';
  if (password) {
    return `redis://:${encodeURIComponent(password)}@${host}:${port}`;
  }
  return `redis://${host}:${port}`;
}

function getSqlConfigFromEnv() {
  return {
    user: process.env.MSSQL_USER || 'sa',
    password: process.env.MSSQL_SA_PASSWORD || '',
    database: process.env.MSSQL_DB || 'ClickstreamDB',
    server: process.env.MSSQL_HOST || 'localhost',
    port: Number(process.env.MSSQL_PORT || 14333),
    options: { encrypt: false, trustServerCertificate: true },
    connectionTimeout: 2000,
    requestTimeout: 2000
  };
}

// ==========================================
// 1. VALIDATION & RATE LIMITING HELPERS
// ==========================================
function parseStrictFiniteNumber(raw, fieldName, { min = 0, max = Number.MAX_SAFE_INTEGER, integer = false, defaultValue = null } = {}) {
  if (raw === undefined || raw === null || raw === '') {
    if (defaultValue !== null) return { ok: true, value: defaultValue };
    return { ok: false, error: `Trường "${fieldName}" là bắt buộc.` };
  }
  if (typeof raw === 'boolean' || typeof raw === 'object') {
    return { ok: false, error: `Trường "${fieldName}" phải là số hợp lệ.` };
  }
  const num = typeof raw === 'number' ? raw : Number(String(raw).trim());
  if (!Number.isFinite(num)) {
    return { ok: false, error: `Trường "${fieldName}" không được là NaN hoặc Infinity.` };
  }
  if (integer && !Number.isInteger(num)) {
    return { ok: false, error: `Trường "${fieldName}" phải là số nguyên.` };
  }
  if (num < min || num > max) {
    return { ok: false, error: `Trường "${fieldName}" phải nằm trong khoảng [${min}, ${max}].` };
  }
  return { ok: true, value: num };
}

function validateAndNormalizeClickstreamPayload(body, nowMs = Date.now()) {
  if (!body || typeof body !== 'object' || Array.isArray(body)) {
    return { valid: false, errors: ['Payload JSON phải là một object hợp lệ.'] };
  }

  const errors = [];

  if (typeof body.action !== 'string' || !VALID_ACTIONS.has(body.action.trim())) {
    errors.push(`Trường "action" không hợp lệ. Chỉ chấp nhận: ${Array.from(VALID_ACTIONS).join(', ')}.`);
  }

  let userId = 'usr_9921_hesitant';
  if (body.user_id !== undefined) {
    if (typeof body.user_id !== 'string' || !body.user_id.trim() || body.user_id.trim().length > 128 || body.user_id.includes('|')) {
      errors.push('Trường "user_id" phải là chuỗi khác rỗng (<= 128 ký tự, không chứa "|").');
    } else {
      userId = body.user_id.trim();
    }
  }

  let sessionId = 'sess_demo_01';
  if (body.session_id !== undefined) {
    if (typeof body.session_id !== 'string' || !body.session_id.trim() || body.session_id.trim().length > 128 || body.session_id.includes('|')) {
      errors.push('Trường "session_id" phải là chuỗi khác rỗng (<= 128 ký tự, không chứa "|").');
    } else {
      sessionId = body.session_id.trim();
    }
  }

  const priceCheck = parseStrictFiniteNumber(body.price_vnd, 'price_vnd', {
    min: 0,
    max: 5_000_000_000,
    defaultValue: 0
  });
  if (!priceCheck.ok) errors.push(priceCheck.error);

  const dwellCheck = parseStrictFiniteNumber(body.dwell_ms, 'dwell_ms', {
    min: 0,
    max: 86_400_000,
    defaultValue: 3500
  });
  if (!dwellCheck.ok) errors.push(dwellCheck.error);

  const qtyCheck = parseStrictFiniteNumber(body.quantity, 'quantity', {
    min: 1,
    max: 1000,
    integer: true,
    defaultValue: 1
  });
  if (!qtyCheck.ok) errors.push(qtyCheck.error);

  let isReturning = 1;
  if (body.is_returning !== undefined) {
    const retCheck = parseStrictFiniteNumber(body.is_returning, 'is_returning', {
      min: 0,
      max: 1,
      integer: true
    });
    if (!retCheck.ok) errors.push(retCheck.error);
    else isReturning = retCheck.value;
  }

  let productId = '';
  if (body.product_id !== undefined && body.product_id !== null) {
    if (typeof body.product_id !== 'string' || body.product_id.length > 128) {
      errors.push('Trường "product_id" phải là chuỗi <= 128 ký tự.');
    } else {
      productId = body.product_id.trim();
    }
  }

  let device = 'desktop';
  if (body.device !== undefined) {
    if (typeof body.device !== 'string' || !VALID_DEVICES.has(body.device.trim().toLowerCase())) {
      errors.push(`Trường "device" không hợp lệ (${Array.from(VALID_DEVICES).join(', ')}).`);
    } else {
      device = body.device.trim().toLowerCase();
    }
  }

  let referrer = 'direct';
  if (body.referrer !== undefined) {
    if (typeof body.referrer !== 'string' || !VALID_REFERRERS.has(body.referrer.trim().toLowerCase())) {
      errors.push(`Trường "referrer" không hợp lệ (${Array.from(VALID_REFERRERS).join(', ')}).`);
    } else {
      referrer = body.referrer.trim().toLowerCase();
    }
  }

  let searchQuery = '';
  if (body.search_query !== undefined && body.search_query !== null) {
    if (typeof body.search_query !== 'string' || body.search_query.length > 256) {
      errors.push('Trường "search_query" phải là chuỗi <= 256 ký tự.');
    } else {
      searchQuery = body.search_query.trim();
    }
  }

  if (errors.length > 0) {
    return { valid: false, errors };
  }

  return {
    valid: true,
    event: {
      event_id: `evt_${Math.random().toString(16).substring(2, 10)}`,
      user_id: userId,
      session_id: sessionId,
      action: body.action.trim(),
      product_id: productId,
      price_vnd: Math.round(priceCheck.value),
      quantity: qtyCheck.value,
      timestamp: Math.floor(nowMs / 1000),
      device,
      referrer,
      dwell_ms: Math.round(dwellCheck.value),
      is_returning: isReturning,
      search_query: searchQuery
    }
  };
}

function createRateLimiter({ windowMs = 10000, maxRequests = 120 } = {}) {
  const hits = new Map();
  const safeWindow = Math.max(1000, Number(windowMs) || 10000);
  const safeMax = Math.max(1, Number(maxRequests) || 120);

  const cleanupTimer = setInterval(() => {
    const now = Date.now();
    for (const [key, timestamps] of hits.entries()) {
      const fresh = timestamps.filter((t) => now - t < safeWindow);
      if (fresh.length === 0) hits.delete(key);
      else hits.set(key, fresh);
    }
  }, safeWindow);
  if (cleanupTimer.unref) cleanupTimer.unref();

  return function rateLimitMiddleware(req, res, next) {
    const now = Date.now();
    const clientKey = String(req.ip || req.headers['x-forwarded-for'] || req.socket?.remoteAddress || 'unknown');
    const prev = hits.get(clientKey) || [];
    const active = prev.filter((t) => now - t < safeWindow);

    if (active.length >= safeMax) {
      const retryAfterSec = Math.max(1, Math.ceil((safeWindow - (now - active[0])) / 1000));
      res.set('Retry-After', String(retryAfterSec));
      return res.status(429).json({
        success: false,
        error: `Quá giới hạn tần suất gửi sự kiện (${safeMax} req/${Math.round(safeWindow / 1000)}s). Vui lòng thử lại sau ${retryAfterSec}s.`
      });
    }

    active.push(now);
    hits.set(clientKey, active);
    return next();
  };
}

// ==========================================
// 2. AUTH HASHING & DATA LAKEHOUSE ASYNC WRITER
// ==========================================
function hashPassword(plainPassword) {
  const salt = crypto.randomBytes(16).toString('hex');
  const derived = crypto.scryptSync(String(plainPassword), salt, 64).toString('hex');
  return `scrypt$${salt}$${derived}`;
}

function verifyPassword(plainPassword, storedHash) {
  if (typeof plainPassword !== 'string' || !plainPassword || typeof storedHash !== 'string' || !storedHash.startsWith('scrypt$')) {
    return false;
  }
  const parts = storedHash.split('$');
  if (parts.length !== 3) return false;
  const [, salt, expectedHex] = parts;
  try {
    const derived = crypto.scryptSync(plainPassword, salt, 64);
    const expected = Buffer.from(expectedHex, 'hex');
    if (derived.length !== expected.length) return false;
    return crypto.timingSafeEqual(derived, expected);
  } catch (e) {
    return false;
  }
}

function sanitizeUser(user) {
  if (!user) return null;
  const { password: _pw, password_hash: _pwh, ...safeUser } = user;
  return safeUser;
}

const DEFAULT_DEMO_PASSWORDS = ['123456', '123456', '123456', '123456'];
const DEFAULT_USERS = [
  {
    user_id: 'usr_9921_hesitant',
    username: 'minhkhoa',
    email: 'minhkhoa@huit.edu.vn',
    phone: '0908123456',
    password_hash: 'scrypt$a1b2c3d4e5f60718293a4b5c6d7e8f90$' + crypto.scryptSync(DEFAULT_DEMO_PASSWORDS[0], 'a1b2c3d4e5f60718293a4b5c6d7e8f90', 64).toString('hex'),
    full_name: 'Nguyễn Minh Khoa',
    tier: 'Gold Member',
    persona_label: 'Khách Phân Vân (Hesitant)',
    avatar: '👨‍💻',
    hist_orders: 3,
    hist_sessions: 14,
    hist_conv_rate: 0.214,
    is_returning: 1,
    created_at: '2026-01-15T08:30:00Z'
  },
  {
    user_id: 'usr_1042_vip',
    username: 'hoangnam_vip',
    email: 'hoangnam@aetheris.vn',
    phone: '0919888999',
    password_hash: 'scrypt$b2c3d4e5f60718293a4b5c6d7e8f90a1$' + crypto.scryptSync(DEFAULT_DEMO_PASSWORDS[1], 'b2c3d4e5f60718293a4b5c6d7e8f90a1', 64).toString('hex'),
    full_name: 'Trần Hoàng Nam',
    tier: 'Diamond VIP',
    persona_label: 'Khách VIP Mua Nhanh',
    avatar: '👑',
    hist_orders: 18,
    hist_sessions: 22,
    hist_conv_rate: 0.818,
    is_returning: 1,
    created_at: '2025-11-20T10:15:00Z'
  },
  {
    user_id: 'usr_5580_explorer',
    username: 'baotram_3d',
    email: 'baotram@gmail.com',
    phone: '0933555777',
    password_hash: 'scrypt$c3d4e5f60718293a4b5c6d7e8f90a1b2$' + crypto.scryptSync(DEFAULT_DEMO_PASSWORDS[2], 'c3d4e5f60718293a4b5c6d7e8f90a1b2', 64).toString('hex'),
    full_name: 'Lê Bảo Trâm',
    tier: 'Platinum 3D',
    persona_label: '3D Explorer (Mê Custom)',
    avatar: '🎧',
    hist_orders: 4,
    hist_sessions: 19,
    hist_conv_rate: 0.210,
    is_returning: 1,
    created_at: '2026-02-02T14:00:00Z'
  },
  {
    user_id: 'usr_7731_new',
    username: 'khachmoi',
    email: 'khachmoi@gmail.com',
    phone: '0977111222',
    password_hash: 'scrypt$d4e5f60718293a4b5c6d7e8f90a1b2c3$' + crypto.scryptSync(DEFAULT_DEMO_PASSWORDS[3], 'd4e5f60718293a4b5c6d7e8f90a1b2c3', 64).toString('hex'),
    full_name: 'Phạm Gia Huy',
    tier: 'Member Mới',
    persona_label: 'Khách Hàng Mới',
    avatar: '🆕',
    hist_orders: 0,
    hist_sessions: 2,
    hist_conv_rate: 0.120,
    is_returning: 0,
    created_at: '2026-03-10T09:00:00Z'
  }
];

const FALLBACK_HOURLY = [
  { event_hour: 8, total_events: 1850, total_views: 1150, total_add_to_cart: 410, total_checkout: 180, total_remove_cart: 50, abandoned_count: 230, abandonment_rate_pct: 56.10 },
  { event_hour: 10, total_events: 2450, total_views: 1470, total_add_to_cart: 610, total_checkout: 240, total_remove_cart: 60, abandoned_count: 370, abandonment_rate_pct: 60.66 },
  { event_hour: 12, total_events: 3600, total_views: 2180, total_add_to_cart: 890, total_checkout: 350, total_remove_cart: 80, abandoned_count: 540, abandonment_rate_pct: 60.67 },
  { event_hour: 14, total_events: 3100, total_views: 1860, total_add_to_cart: 780, total_checkout: 310, total_remove_cart: 70, abandoned_count: 470, abandonment_rate_pct: 60.26 },
  { event_hour: 16, total_events: 4200, total_views: 2520, total_add_to_cart: 1050, total_checkout: 410, total_remove_cart: 90, abandoned_count: 640, abandonment_rate_pct: 60.95 },
  { event_hour: 18, total_events: 5600, total_views: 3360, total_add_to_cart: 1400, total_checkout: 530, total_remove_cart: 120, abandoned_count: 870, abandonment_rate_pct: 62.14 },
  { event_hour: 20, total_events: 6800, total_views: 4080, total_add_to_cart: 1700, total_checkout: 620, total_remove_cart: 140, abandoned_count: 1080, abandonment_rate_pct: 63.53 },
  { event_hour: 22, total_events: 4800, total_views: 2900, total_add_to_cart: 1210, total_checkout: 420, total_remove_cart: 110, abandoned_count: 790, abandonment_rate_pct: 65.29 }
];

const FALLBACK_PRODUCTS = [
  { product_id: 'prod_5505', product_name: 'Màn hình 34" 165Hz OLED', price_vnd: 2490000, total_views: 4200, total_add_to_cart: 880, total_checkout: 190, abandoned_count: 690, abandonment_rate_pct: 78.41, conversion_rate_pct: 21.59 },
  { product_id: 'prod_5507', product_name: 'Ghế công thái học Mesh Pro', price_vnd: 3200000, total_views: 3500, total_add_to_cart: 650, total_checkout: 160, abandoned_count: 490, abandonment_rate_pct: 75.38, conversion_rate_pct: 24.62 },
  { product_id: 'prod_5503', product_name: 'Bàn phím cơ Phantom 75', price_vnd: 1200000, total_views: 5100, total_add_to_cart: 1250, total_checkout: 390, abandoned_count: 860, abandonment_rate_pct: 68.80, conversion_rate_pct: 31.20 },
  { product_id: 'prod_5504', product_name: 'Loa Soundbar SoundPulse', price_vnd: 950000, total_views: 3100, total_add_to_cart: 780, total_checkout: 280, abandoned_count: 500, abandonment_rate_pct: 64.10, conversion_rate_pct: 35.90 },
  { product_id: 'prod_5501', product_name: 'Tai nghe Gaming Pro 7.1', price_vnd: 500000, total_views: 6200, total_add_to_cart: 1550, total_checkout: 620, abandoned_count: 930, abandonment_rate_pct: 60.00, conversion_rate_pct: 40.00 },
  { product_id: 'prod_5502', product_name: 'Chuột Carbon Ultralight 49g', price_vnd: 890000, total_views: 7400, total_add_to_cart: 1890, total_checkout: 920, abandoned_count: 970, abandonment_rate_pct: 51.32, conversion_rate_pct: 48.68 }
];

// ==========================================
// 3. APPLICATION FACTORY (TESTABLE & MODULAR)
// ==========================================
function createClickstreamApp(options = {}) {
  const bronzeDir = options.bronzeDir || path.join(ROOT_DIR, 'runtime', 'lakehouse', 'bronze_events');
  const goldDir = options.goldDir || path.join(ROOT_DIR, 'runtime', 'lakehouse', 'gold_user_features');
  const mlflowRegistryPath = options.mlflowRegistryPath || path.join(ROOT_DIR, 'runtime', 'mlflow_registry', 'registry.json');
  const usersDbPath = options.usersDbPath || path.join(ROOT_DIR, 'runtime', 'users_db.json');
  const kafkaSpoolPath = options.kafkaSpoolPath || path.join(ROOT_DIR, 'runtime', 'lakehouse', 'kafka_fallback_spool.jsonl');

  fs.mkdirSync(bronzeDir, { recursive: true });
  fs.mkdirSync(goldDir, { recursive: true });
  fs.mkdirSync(path.dirname(kafkaSpoolPath), { recursive: true });

  const app = express();
  app.use(express.json());
  app.use(express.static(path.join(__dirname, 'public')));
  app.use('/metrics', express.static(path.join(ROOT_DIR, 'tools', 'metrics')));

  const server = http.createServer(app);
  const io = new Server(server, { cors: { origin: true } });

  const kafkaBrokers = (process.env.KAFKA_BROKERS || 'localhost:9092')
    .split(',')
    .map((b) => b.trim())
    .filter(Boolean);
  const kafkaTopic = process.env.KAFKA_TOPIC || 'clickstream_events';
  const kafkaMaxRetries = Number(options.kafkaMaxRetries ?? process.env.KAFKA_SEND_MAX_RETRIES ?? 3);
  const kafkaRetryBaseDelayMs = Number(options.kafkaRetryBaseDelayMs ?? 150);

  const kafka = new Kafka({
    clientId: 'huit-web-shop-v3',
    brokers: kafkaBrokers,
    retry: { initialRetryTime: 1000, retries: 5 }
  });
  const producer = options.producer || kafka.producer();
  let isKafkaConnected = Boolean(options.initialKafkaConnected || false);

  const redisUrl = buildRedisUrlFromEnv();
  const redisSub = options.redisSub || createClient({
    url: redisUrl,
    socket: { reconnectStrategy: (retries) => Math.min(retries * 1000, 5000) }
  });
  const redisData = options.redisData || createClient({
    url: redisUrl,
    socket: { reconnectStrategy: (retries) => Math.min(retries * 1000, 5000) }
  });

  if (redisSub.on) redisSub.on('error', (e) => console.warn('[REDIS SUB WARN]', e.message));
  if (redisData.on) redisData.on('error', (e) => console.warn('[REDIS DATA WARN]', e.message));

  const sqlConfig = getSqlConfigFromEnv();

  // Hàng đợi ghi file bất đồng bộ không chặn Event Loop
  let appendQueue = Promise.resolve();
  function enqueueAsyncAppend(filePath, line) {
    const task = appendQueue
      .catch(() => {})
      .then(() => fsPromises.appendFile(filePath, line, 'utf8'))
      .catch((err) => {
        console.error('[ASYNC WRITE ERROR]', filePath, err.message);
      });
    appendQueue = task;
    return task;
  }

  let usersSaveQueue = Promise.resolve();
  function saveUsersDbAsync(users) {
    const payload = JSON.stringify(users, null, 2);
    const task = usersSaveQueue
      .catch(() => {})
      .then(() => fsPromises.writeFile(usersDbPath, payload, 'utf8'))
      .catch((err) => {
        console.error('[USERS DB WRITE ERROR]', err.message);
      });
    usersSaveQueue = task;
    return task;
  }

  function loadUsersDb() {
    try {
      if (fs.existsSync(usersDbPath)) {
        const parsed = JSON.parse(fs.readFileSync(usersDbPath, 'utf8'));
        if (Array.isArray(parsed) && parsed.length > 0) {
          let migrated = false;
          const normalized = parsed.map((u) => {
            if (!u.password_hash && typeof u.password === 'string' && u.password.length > 0) {
              migrated = true;
              const { password: plainPw, ...rest } = u;
              return { ...rest, password_hash: hashPassword(plainPw) };
            }
            if ('password' in u) {
              migrated = true;
              const { password: _unused, ...rest } = u;
              return rest;
            }
            return u;
          });
          if (migrated) {
            fs.writeFileSync(usersDbPath, JSON.stringify(normalized, null, 2), 'utf8');
          }
          return normalized;
        }
      }
    } catch (e) {
      console.warn('[USERS DB WARN] Không thể đọc users_db.json, dùng danh sách mặc định:', e.message);
    }
    fs.mkdirSync(path.dirname(usersDbPath), { recursive: true });
    fs.writeFileSync(usersDbPath, JSON.stringify(DEFAULT_USERS, null, 2), 'utf8');
    return DEFAULT_USERS.map((u) => ({ ...u }));
  }

  let usersDb = loadUsersDb();

  async function syncUserToRedis(user) {
    if (!redisData.isOpen || !user) return;
    try {
      const sessionsLog = Math.log1p(Number(user.hist_sessions || 1)).toFixed(4);
      await redisData.hSet(`user_profile:${user.user_id}`, {
        full_name: String(user.full_name || user.username),
        tier: String(user.tier || 'Member'),
        hist_orders: String(user.hist_orders || 0),
        hist_sessions: String(user.hist_sessions || 1),
        hist_conv_rate: String(user.hist_conv_rate || 0.22),
        hist_sessions_log: String(sessionsLog)
      });
    } catch (e) {
      console.warn('[REDIS SYNC USER WARN]', e.message);
    }
  }

  let lakehouseBronzeCount = 0;
  let recentEventsTimestamps = [];

  function appendToLakehouseBronze(eventObj) {
    const dayStr = new Date().toISOString().slice(0, 10).replace(/-/g, '');
    const filePath = path.join(bronzeDir, `events_${dayStr}.jsonl`);
    lakehouseBronzeCount++;
    return enqueueAsyncAppend(filePath, JSON.stringify(eventObj) + '\n');
  }

  function appendToKafkaFallbackSpool(eventObj, reason) {
    const record = {
      spooled_at: new Date().toISOString(),
      reason: String(reason || 'kafka_send_failed'),
      event: eventObj
    };
    return enqueueAsyncAppend(kafkaSpoolPath, JSON.stringify(record) + '\n');
  }

  async function publishClickstreamToKafka(event) {
    if (typeof options.kafkaSendFn === 'function') {
      let lastErr = null;
      for (let attempt = 1; attempt <= kafkaMaxRetries; attempt++) {
        try {
          await options.kafkaSendFn({ topic: kafkaTopic, key: event.user_id, value: JSON.stringify(event), event });
          return { delivered: true, attempts: attempt };
        } catch (err) {
          lastErr = err;
          if (attempt < kafkaMaxRetries && kafkaRetryBaseDelayMs > 0) {
            await new Promise((r) => setTimeout(r, kafkaRetryBaseDelayMs * attempt));
          }
        }
      }
      return { delivered: false, error: lastErr ? lastErr.message : 'Kafka send failed' };
    }

    let lastErr = null;
    for (let attempt = 1; attempt <= kafkaMaxRetries; attempt++) {
      try {
        if (!isKafkaConnected) {
          await producer.connect();
          isKafkaConnected = true;
        }
        await producer.send({
          topic: kafkaTopic,
          messages: [{ key: event.user_id, value: JSON.stringify(event) }]
        });
        return { delivered: true, attempts: attempt };
      } catch (err) {
        lastErr = err;
        isKafkaConnected = false;
        console.warn(`[KAFKA SEND RETRY ${attempt}/${kafkaMaxRetries}]`, err.message);
        if (attempt < kafkaMaxRetries && kafkaRetryBaseDelayMs > 0) {
          await new Promise((r) => setTimeout(r, kafkaRetryBaseDelayMs * attempt));
        }
      }
    }
    return { delivered: false, error: lastErr ? lastErr.message : 'Kafka producer unavailable' };
  }

  let isReplayingSpool = false;
  async function replayKafkaFallbackSpool() {
    if (isReplayingSpool) return { replayed: 0, remaining: 0, skipped: true };
    isReplayingSpool = true;
    const processingPath = kafkaSpoolPath + '.processing';
    let replayed = 0;
    let remaining = 0;

    try {
      await appendQueue.catch(() => {});

      // Nếu chưa có file .processing dở dang từ lần trước, chuyển file spool hiện tại sang .processing một cách nguyên tử
      if (!fs.existsSync(processingPath)) {
        if (!fs.existsSync(kafkaSpoolPath)) {
          return { replayed: 0, remaining: 0 };
        }
        const stat = await fsPromises.stat(kafkaSpoolPath);
        if (stat.size === 0) {
          return { replayed: 0, remaining: 0 };
        }
        await fsPromises.rename(kafkaSpoolPath, processingPath);
      }

      const raw = await fsPromises.readFile(processingPath, 'utf8');
      const lines = raw.split(/\r?\n/).map((l) => l.trim()).filter(Boolean);
      const failedLines = [];

      for (let i = 0; i < lines.length; i++) {
        let parsed;
        try {
          parsed = JSON.parse(lines[i]);
        } catch (parseErr) {
          console.warn('[SPOOL REPLAY SKIP INVALID LINE]', parseErr.message);
          continue;
        }
        const ev = parsed?.event || parsed;
        const res = await publishClickstreamToKafka(ev);
        if (res.delivered) {
          replayed++;
        } else {
          // Kafka lại ngắt: giữ nguyên bản ghi hiện tại và các bản ghi còn lại về spool chính
          for (let j = i; j < lines.length; j++) {
            failedLines.push(lines[j]);
          }
          break;
        }
      }

      remaining = failedLines.length;
      if (failedLines.length > 0) {
        await enqueueAsyncAppend(kafkaSpoolPath, failedLines.join('\n') + '\n');
      }
      await fsPromises.unlink(processingPath).catch(() => {});

      if (replayed > 0) {
        console.log(`[SPOOL REPLAY] Đã đẩy bù ${replayed} sự kiện từ kafka_fallback_spool lên Kafka (còn lại: ${remaining}).`);
      }
      return { replayed, remaining };
    } catch (err) {
      console.error('[SPOOL REPLAY ERROR]', err.message);
      return { replayed, remaining, error: err.message };
    } finally {
      isReplayingSpool = false;
    }
  }

  let systemConfig = {
    decisionMode: process.env.DECISION_MODE || 'active',
    holdoutRatio: Number(process.env.DECISION_HOLDOUT || 0.20),
    minCartValueForVoucher: 200000
  };

  async function connectServicesWithRetry() {
    while (!isKafkaConnected) {
      try {
        await producer.connect();
        isKafkaConnected = true;
        console.log('[KAFKA READY] Đã kết nối Kafka Producer.');
        replayKafkaFallbackSpool();
      } catch (err) {
        console.warn('[KAFKA WAIT] Đang kết nối Kafka Broker...');
        await new Promise((r) => setTimeout(r, 3000));
      }
    }

    const spoolIntervalMs = Math.max(5000, Number(process.env.SPOOL_REPLAY_INTERVAL_MS || 15000));
    const spoolTimer = setInterval(() => {
      if (isKafkaConnected) {
        replayKafkaFallbackSpool();
      }
    }, spoolIntervalMs);
    if (spoolTimer.unref) spoolTimer.unref();

    try {
      if (!redisData.isOpen) await redisData.connect();
      if (!redisSub.isOpen) await redisSub.connect();

      for (const u of usersDb) {
        await syncUserToRedis(u);
      }

      await redisSub.subscribe('voucher_alerts', (message) => {
        try {
          const alertData = JSON.parse(message);
          console.log('[REDIS ALERT] Nhận voucher 3D Golden Ticket:', alertData.voucher_code, 'cho', alertData.user_id);
          io.emit('cart_abandonment_alert', alertData);
        } catch (e) {
          console.warn('[REDIS SUB PARSE WARN] voucher_alerts:', e.message);
        }
      });

      await redisSub.subscribe('decision_stream', (message) => {
        try {
          const decisionData = JSON.parse(message);
          io.emit('decision_event', decisionData);
        } catch (e) {
          console.warn('[REDIS SUB PARSE WARN] decision_stream:', e.message);
        }
      });

      await redisSub.subscribe('model_reload_stream', (message) => {
        try {
          const reloadData = JSON.parse(message);
          console.log('🔥 [MODEL HOT-RELOAD] Storm ScoringBolt đã nạp model mới:', reloadData.new_version);
          io.emit('model_hot_reloaded', reloadData);
        } catch (e) {
          console.warn('[REDIS SUB PARSE WARN] model_reload_stream:', e.message);
        }
      });

      console.log('[REDIS READY] Đã đăng ký channels: voucher_alerts, decision_stream, model_reload_stream.');
    } catch (err) {
      console.warn('[REDIS WAIT]', err.message);
      setTimeout(connectServicesWithRetry, 4000);
    }
  }

  const clickstreamRateLimiter = createRateLimiter({
    windowMs: Number(options.rateLimitWindowMs ?? process.env.RATE_LIMIT_WINDOW_MS ?? 10000),
    maxRequests: Number(options.rateLimitMaxRequests ?? process.env.RATE_LIMIT_MAX_REQUESTS ?? 120)
  });

  // ==========================================
  // 4. REST APIS
  // ==========================================
  app.get('/api/auth/users', (req, res) => {
    const safeUsers = usersDb.map(sanitizeUser);
    res.json({ success: true, users: safeUsers });
  });

  app.post('/api/auth/register', async (req, res) => {
    const fullName = String(req.body.full_name || '').trim();
    const username = String(req.body.username || '').trim().toLowerCase().replace(/[^a-z0-9_]/g, '');
    const email = String(req.body.email || '').trim().toLowerCase();
    const phone = String(req.body.phone || '').trim();
    const password = typeof req.body.password === 'string' ? req.body.password.trim() : '';

    if (!fullName || !username || !password) {
      return res.status(400).json({
        success: false,
        error: 'Vui lòng nhập đầy đủ Họ tên, Tên đăng nhập và Mật khẩu!'
      });
    }

    const exists = usersDb.find(
      (u) => u.username.toLowerCase() === username || (email && u.email && u.email.toLowerCase() === email)
    );
    if (exists) {
      return res.status(409).json({
        success: false,
        error: 'Tên đăng nhập hoặc Email này đã được đăng ký!'
      });
    }

    const newUser = {
      user_id: `usr_${username}_${Math.floor(100 + Math.random() * 899)}`,
      username,
      email: email || `${username}@aetheris.vn`,
      phone: phone || '0900000000',
      password_hash: hashPassword(password),
      full_name: fullName,
      tier: 'Member Mới',
      persona_label: 'Thành Viên Mới Đăng Ký',
      avatar: '🧑‍🚀',
      hist_orders: 0,
      hist_sessions: 1,
      hist_conv_rate: 0.180,
      is_returning: 0,
      created_at: new Date().toISOString()
    };

    usersDb.push(newUser);
    await saveUsersDbAsync(usersDb);
    await syncUserToRedis(newUser);

    res.json({
      success: true,
      message: `Chào mừng ${fullName} gia nhập Aetheris Tech 3D!`,
      user: sanitizeUser(newUser)
    });
  });

  app.post('/api/auth/login', async (req, res) => {
    const identifier = String(req.body.identifier || req.body.username || req.body.user_id || '').trim().toLowerCase();
    const password = typeof req.body.password === 'string' ? req.body.password.trim() : '';

    if (!identifier || !password) {
      return res.status(400).json({
        success: false,
        error: 'Vui lòng nhập đầy đủ Tên đăng nhập / Email và Mật khẩu!'
      });
    }

    const found = usersDb.find(
      (u) =>
        u.user_id.toLowerCase() === identifier ||
        u.username.toLowerCase() === identifier ||
        (u.email && u.email.toLowerCase() === identifier) ||
        (u.phone && u.phone === identifier)
    );

    if (!found) {
      return res.status(404).json({
        success: false,
        error: 'Không tìm thấy tài khoản! Vui lòng kiểm tra lại Tên đăng nhập / Email hoặc Đăng ký mới.'
      });
    }

    if (!verifyPassword(password, found.password_hash)) {
      return res.status(401).json({
        success: false,
        error: 'Mật khẩu không chính xác! (Tài khoản demo mặc định: 123456)'
      });
    }

    found.hist_sessions = Number(found.hist_sessions || 1) + 1;
    await saveUsersDbAsync(usersDb);
    await syncUserToRedis(found);

    res.json({
      success: true,
      message: `Đăng nhập thành công: ${found.full_name} (${found.tier})`,
      user: sanitizeUser(found)
    });
  });

  // Nhận sự kiện tương tác người dùng (Validation + Rate-limit + Async Bronze + Reliable Kafka)
  app.post('/api/clickstream', clickstreamRateLimiter, async (req, res) => {
    const nowMs = Date.now();
    const validation = validateAndNormalizeClickstreamPayload(req.body, nowMs);
    if (!validation.valid) {
      return res.status(400).json({
        success: false,
        error: validation.errors[0],
        errors: validation.errors
      });
    }

    const event = validation.event;
    recentEventsTimestamps.push(nowMs);
    recentEventsTimestamps = recentEventsTimestamps.filter((t) => nowMs - t <= 10000);

    // Nếu khách hàng hoàn tất đặt hàng (checkout), tăng số đơn lịch sử của tài khoản
    if (event.action === 'checkout') {
      const u = usersDb.find((x) => x.user_id === event.user_id);
      if (u) {
        u.hist_orders = Number(u.hist_orders || 0) + 1;
        u.hist_conv_rate = Number(Math.min(0.95, u.hist_orders / Math.max(1, u.hist_sessions)).toFixed(3));
        saveUsersDbAsync(usersDb);
        syncUserToRedis(u);
      }
    }

    // 1. Ghi bất đồng bộ xuống Data Lakehouse Bronze (không chặn Event Loop)
    await appendToLakehouseBronze(event);

    // 2. Xóa khóa cooldown nếu có yêu cầu demo liên tục
    if (req.body.reset_cooldown && redisData.isOpen) {
      try {
        await redisData.del(`intervention_done:${event.user_id}|${event.session_id}`);
      } catch (e) {
        console.warn('[REDIS COOLDOWN DEL WARN]', e.message);
      }
    }

    // 3. Đẩy vào Kafka Speed Layer với retry + fallback spool, KHÔNG trả success: true nếu Kafka thất bại
    const kafkaResult = await publishClickstreamToKafka(event);
    if (!kafkaResult.delivered) {
      await appendToKafkaFallbackSpool(event, kafkaResult.error);
      console.error('[KAFKA DELIVERY FAILED]', kafkaResult.error);
      return res.status(503).json({
        success: false,
        kafka_delivered: false,
        fallback_spooled: true,
        error: `Không thể gửi sự kiện tới Kafka Speed Layer: ${kafkaResult.error}`,
        event
      });
    }

    // 4. Phát tín hiệu hạt ánh sáng 3D cho 3D Pipeline Topology Visualizer
    io.emit('pipeline_particle_event', {
      event_id: event.event_id,
      user_id: event.user_id,
      action: event.action,
      product_id: event.product_id,
      price_vnd: event.price_vnd,
      is_3d: event.action.startsWith('3d_') || ['rgb_customizer_toggle', 'switch_sound_test', 'keycap_color_change'].includes(event.action),
      ts_ms: nowMs
    });

    return res.json({
      success: true,
      kafka_delivered: true,
      attempts: kafkaResult.attempts,
      event
    });
  });

  app.post('/api/ml/reset_session_cooldown', async (req, res) => {
    try {
      if (redisData.isOpen && req.body.user_id && req.body.session_id) {
        await redisData.del(`intervention_done:${req.body.user_id}|${req.body.session_id}`);
      }
    } catch (e) {
      console.warn('[REDIS RESET COOLDOWN WARN]', e.message);
    }
    res.json({ success: true });
  });

  app.post('/api/lakehouse/sync', (req, res) => {
    const scriptPath = path.join(ROOT_DIR, 'batch-spark', 'lakehouse_sync.py');
    execFile('python', [scriptPath], { cwd: ROOT_DIR }, async (err, stdout, stderr) => {
      if (err) {
        return res.status(500).json({ success: false, error: stderr || err.message });
      }
      try {
        const result = JSON.parse(stdout.trim());
        if (redisData.isOpen && result.gold_records) {
          for (const rec of result.gold_records) {
            await redisData.hSet(`user_profile:${rec.user_id}`, {
              hist_orders: String(rec.hist_orders),
              hist_sessions: String(rec.hist_sessions),
              hist_conv_rate: String(rec.hist_conv_rate),
              hist_sessions_log: String(rec.hist_sessions_log),
              spatial_3d_events: String(rec.spatial_3d_events)
            });
          }
          await redisData.set('lakehouse_last_sync_ts', String(Math.floor(Date.now() / 1000)));
        }
        io.emit('lakehouse_synced', result);
        return res.json(result);
      } catch (parseErr) {
        return res.json({ success: true, raw: stdout });
      }
    });
  });

  app.get('/api/ml/bandit_arms', async (req, res) => {
    const defaultArms = [
      { code: 'GIAM20K', cost_vnd: 20000, min_cart: 150000, pulls: 34, conversions: 14, rate: 0.412 },
      { code: 'GIAM50K', cost_vnd: 50000, min_cart: 400000, pulls: 38, conversions: 22, rate: 0.579 },
      { code: 'GIAM100K', cost_vnd: 100000, min_cart: 900000, pulls: 40, conversions: 28, rate: 0.700 },
      { code: 'GIAM200K', cost_vnd: 200000, min_cart: 1800000, pulls: 45, conversions: 35, rate: 0.778 }
    ];
    try {
      if (redisData.isOpen) {
        const pulls = await redisData.hGetAll('bandit_arms_pulls');
        const alphas = await redisData.hGetAll('bandit_arms_alpha');
        const arms = defaultArms.map((a) => {
          const p = Number(pulls[a.code] || a.pulls);
          const c = Number(alphas[a.code] || a.conversions);
          return {
            ...a,
            pulls: p,
            conversions: c,
            rate: Number((c / Math.max(1, p)).toFixed(3))
          };
        });
        return res.json({ success: true, arms });
      }
    } catch (e) {
      console.warn('[BANDIT ARMS WARN]', e.message);
    }
    res.json({ success: true, arms: defaultArms });
  });

  app.post('/api/ml/trigger_drift_retrain', (req, res) => {
    const trainScript = path.join(ROOT_DIR, 'ml', 'train_model.py');
    const reason = req.body.reason || 'psi_drift_exceeded_0.142';
    execFile('python', [trainScript, '--quick-retrain', '--reason', reason], { cwd: ROOT_DIR }, async (err, stdout, stderr) => {
      if (err) {
        return res.status(500).json({ success: false, error: stderr || err.message });
      }
      let modelMeta = {};
      try {
        const modelPath = path.join(ROOT_DIR, 'models', 'scoring_model.json');
        modelMeta = JSON.parse(await fsPromises.readFile(modelPath, 'utf8'));
      } catch (e) {
        console.warn('[MODEL META READ WARN]', e.message);
      }

      const payload = {
        success: true,
        message: 'Đã huấn luyện lại mô hình Hybrid GBDT + LogReg và phát tín hiệu Hot-Reload tới Storm ScoringBolt!',
        new_version: modelMeta.version || 'hybrid-gbdt-v3-retrained',
        algorithm: modelMeta.algorithm || 'Hybrid-GBDT-LogReg',
        trees_count: modelMeta.trees ? modelMeta.trees.length : 12,
        trained_at: modelMeta.trained_at || new Date().toISOString()
      };
      io.emit('drift_retrain_completed', payload);
      res.json(payload);
    });
  });

  app.get('/api/ml/mlflow_registry', async (req, res) => {
    let registry = [];
    if (fs.existsSync(mlflowRegistryPath)) {
      try {
        registry = JSON.parse(await fsPromises.readFile(mlflowRegistryPath, 'utf8'));
      } catch (e) {
        console.warn('[MLFLOW REGISTRY WARN]', e.message);
      }
    }
    let reloadHistory = [];
    try {
      if (redisData.isOpen) {
        const items = await redisData.lRange('model_reload_history', 0, 14);
        reloadHistory = items.map((x) => { try { return JSON.parse(x); } catch (e) { return null; } }).filter(Boolean);
      }
    } catch (e) {
      console.warn('[MODEL RELOAD HISTORY WARN]', e.message);
    }
    res.json({ success: true, registry, reloadHistory });
  });

  app.get('/api/ml/metrics', async (req, res) => {
    const metricsPath = path.join(ROOT_DIR, 'tools', 'metrics', 'model_metrics.json');
    const modelPath = path.join(ROOT_DIR, 'models', 'scoring_model.json');
    let modelInfo = { version: 'hybrid-gbdt-v3', algorithm: 'Hybrid-GBDT-LogReg + ContextualBandit', trees_count: 24 };
    let embeddedMetrics = null;
    if (fs.existsSync(modelPath)) {
      try {
        const m = JSON.parse(await fsPromises.readFile(modelPath, 'utf8'));
        modelInfo = {
          version: m.version,
          algorithm: m.algorithm,
          trees_count: m.trees ? m.trees.length : 0,
          trained_at: m.trained_at
        };
        if (m.metrics && typeof m.metrics === 'object') {
          embeddedMetrics = m.metrics;
        }
      } catch (e) {
        console.warn('[MODEL INFO WARN]', e.message);
      }
    }
    if (fs.existsSync(metricsPath)) {
      try {
        const data = JSON.parse(await fsPromises.readFile(metricsPath, 'utf8'));
        return res.json({ success: true, metrics: data, model: modelInfo });
      } catch (e) {
        console.warn('[METRICS READ WARN]', e.message);
      }
    }
    if (embeddedMetrics) {
      return res.json({ success: true, metrics: embeddedMetrics, model: modelInfo });
    }
    return res.status(404).json({
      success: false,
      model: modelInfo,
      metrics: null,
      error: 'Chưa có file đánh giá model_metrics.json. Hãy chạy ml/prepare_real_data.py và ml/train_model.py.'
    });
  });

  app.get('/api/ml/decision_log', async (req, res) => {
    try {
      if (redisData.isOpen) {
        const items = await redisData.lRange('decision_log', 0, 29);
        const parsed = items.map((x) => {
          try { return JSON.parse(x); } catch (e) { return null; }
        }).filter(Boolean);
        return res.json({ success: true, log: parsed });
      }
    } catch (e) {
      console.warn('[DECISION LOG WARN]', e.message);
    }
    res.json({ success: true, log: [] });
  });

  app.get('/api/ml/counters', async (req, res) => {
    try {
      if (redisData.isOpen) {
        const counters = await redisData.hGetAll('decision_counters');
        const stages = await redisData.hGetAll('pipeline_stage_counters');
        const inferUs = await redisData.get('scoring_latency_last_us');
        const activeVer = await redisData.get('active_model_version');
        return res.json({
          success: true,
          counters,
          stages,
          scoring_latency_us: Number(inferUs || 42),
          active_model_version: activeVer || 'hybrid-gbdt-v3',
          throughput_eps: Number((recentEventsTimestamps.length / 10.0).toFixed(1)),
          lakehouse_bronze_count: lakehouseBronzeCount
        });
      }
    } catch (e) {
      console.warn('[COUNTERS WARN]', e.message);
    }
    res.json({
      success: true,
      counters: { intervened: 0, holdout: 0, shadow_would_fire: 0 },
      stages: {},
      scoring_latency_us: 42,
      throughput_eps: 0
    });
  });

  app.get('/metrics/prometheus', async (req, res) => {
    let stages = {};
    let counters = {};
    let inferUs = 45;
    try {
      if (redisData.isOpen) {
        stages = await redisData.hGetAll('pipeline_stage_counters');
        counters = await redisData.hGetAll('decision_counters');
        inferUs = Number(await redisData.get('scoring_latency_last_us') || 45);
      }
    } catch (e) {
      console.warn('[PROMETHEUS METRICS WARN]', e.message);
    }

    const lines = [
      '# HELP clickstream_parsed_events_total Total valid clickstream events parsed by Storm',
      '# TYPE clickstream_parsed_events_total counter',
      `clickstream_parsed_events_total ${Number(stages.parsed_events || 0)}`,
      '# HELP clickstream_spatial_3d_events_total Total 3D spatial interaction events',
      '# TYPE clickstream_spatial_3d_events_total counter',
      `clickstream_spatial_3d_events_total ${Number(stages.spatial_3d_events || 0)}`,
      '# HELP storm_scoring_latency_microseconds In-process hybrid GBDT+LogReg scoring latency in us',
      '# TYPE storm_scoring_latency_microseconds gauge',
      `storm_scoring_latency_microseconds ${inferUs}`,
      '# HELP storm_interventions_total Total vouchers triggered by Contextual Bandit + EV',
      '# TYPE storm_interventions_total counter',
      `storm_interventions_total ${Number(counters.intervened || 0)}`,
      '# HELP lakehouse_bronze_events_total Total raw events archived to Lakehouse Bronze',
      '# TYPE lakehouse_bronze_events_total counter',
      `lakehouse_bronze_events_total ${lakehouseBronzeCount}`
    ];
    res.set('Content-Type', 'text/plain; version=0.0.4; charset=utf-8');
    res.send(lines.join('\n') + '\n');
  });

  app.post('/api/ml/config', (req, res) => {
    if (req.body.decisionMode) {
      systemConfig.decisionMode = req.body.decisionMode;
      io.emit('config_updated', systemConfig);
    }
    res.json({ success: true, config: systemConfig });
  });

  app.get('/api/ml/config', (req, res) => {
    res.json({ success: true, config: systemConfig });
  });

  app.get('/api/dashboard', async (req, res) => {
    try {
      const pool = await sql.connect(sqlConfig);
      const hourly = await pool.request().query(
        'SELECT event_hour, total_events, total_views, total_add_to_cart, total_checkout, total_remove_cart, abandoned_count, abandonment_rate_pct FROM HourlyAbandonmentStats ORDER BY event_hour'
      );
      const products = await pool.request().query(
        'SELECT product_id, price_vnd, total_views, total_add_to_cart, total_checkout, total_remove_cart, abandoned_count, abandonment_rate_pct, conversion_rate_pct FROM ProductAbandonmentStats ORDER BY abandonment_rate_pct DESC'
      );
      if (hourly.recordset && hourly.recordset.length > 0) {
        return res.json({ hourly: hourly.recordset, products: products.recordset, source: 'SQL_SERVER' });
      }
    } catch (err) {
      console.warn('[SQL DASHBOARD FALLBACK]', err.message);
    }
    res.json({ hourly: FALLBACK_HOURLY, products: FALLBACK_PRODUCTS, source: 'BATCH_LAKEHOUSE_VIEW' });
  });

  return {
    app,
    server,
    io,
    connectServicesWithRetry,
    validateAndNormalizeClickstreamPayload,
    publishClickstreamToKafka,
    replayKafkaFallbackSpool
  };
}

if (require.main === module) {
  const port = Number(process.env.WEB_PORT || 3000);
  const instance = createClickstreamApp();
  instance.connectServicesWithRetry();
  instance.server.listen(port, () => {
    console.log('================================================================');
    console.log(`🛒 Aetheris Tech 3D Spatial Store & ML Monitor: http://localhost:${port}`);
    console.log(`📊 Benchmark, MLOps & 3D Topology: http://localhost:${port}/benchmark_charts.html`);
    console.log(`📈 Prometheus Metrics Endpoint:    http://localhost:${port}/metrics/prometheus`);
    console.log('================================================================');
  });
}

module.exports = {
  createClickstreamApp,
  loadEnvFile,
  buildRedisUrlFromEnv,
  getSqlConfigFromEnv,
  validateAndNormalizeClickstreamPayload,
  createRateLimiter,
  hashPassword,
  verifyPassword,
  VALID_ACTIONS
};
