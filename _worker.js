// CFTeleTrans (CTT) - 加固版
//
// 环境变量 (Workers: 设置 > 变量和机密):
//   BOT_TOKEN_ENV                必填  Telegram Bot Token
//   GROUP_ID_ENV                 必填  后台话题群组 ID (形如 -100xxxxxxxxxx)
//   MAX_MESSAGES_PER_MINUTE_ENV  可选  每分钟消息上限，默认 40
//   TURNSTILE_SITE_KEY_ENV       可选  Cloudflare Turnstile Site Key  ┐ 两个都配置才启用 Turnstile 网页验证
//   TURNSTILE_SECRET_KEY_ENV     可选  Cloudflare Turnstile Secret Key ┘ (强烈推荐，用于挡广告机器人)
//   ADMIN_KEY_ENV                可选  配置后才能使用 /registerWebhook /unRegisterWebhook /checkTables (?key=...)
//   TOPIC_TTL_DAYS_ENV           可选  话题多少天无消息后自动删除，不配置或 0 = 不删除
//   BASE_URL_ENV                 可选  自定义访问域名 (如 https://bot.example.com)，配置后固定用于 Webhook 与验证链接
//   DISABLE_UPDATE_CHECK_ENV     可选  填 true 则首页不再检查 GitHub 上是否有新版本
// 绑定: D1 (D1 数据库，变量名必须是 D1)
//
// 首次部署后访问一次 Worker 首页即可自动建表并注册 Webhook。
// 更新方法：直接用新版 _worker.js 覆盖旧代码并部署即可，数据库会自动升级，无需任何手动迁移。

const VERSION = '2.0.0';
const GITHUB_REPO = 'iawooo/ctt';

const VERIFIED_TTL = 24 * 3600;      // 验证通过有效期(秒)
const CHALLENGE_TTL = 300;           // 验证题有效期(秒)
const MAX_FAILS = 3;                 // 连续答错次数上限
const FAIL_LOCK_SECONDS = 600;       // 答错过多后的冷却时间(秒)
const START_RATE_WINDOW = 5 * 60 * 1000;
const UNVERIFIED_MAX_PER_MIN = 10;   // 未验证用户每分钟最多触发 10 次响应，之后静默丢弃
const PROBE_INTERVAL = 120;          // 非文本消息转发前，话题路由校验的最小间隔(秒)
const REPO_URL = 'https://github.com/iawooo/ctt';

// 欢迎语/置顶说明改为内置，不再运行时从第三方仓库拉取（避免远程内容被篡改、植入广告）
const START_TEXT = `本机器人项目地址：${REPO_URL}`;
const NOTIFICATION_TEXT =
  '🛡️管理员面板：在本话题回复 /admin 打开面板\n' +
  '➡️拉黑/解除拉黑  ➡️开关验证码  ➡️查询黑名单  ➡️删除用户';

const SERVICE_KEYS = ['forum_topic_created', 'forum_topic_edited', 'forum_topic_closed', 'forum_topic_reopened',
  'general_forum_topic_hidden', 'general_forum_topic_unhidden', 'pinned_message', 'new_chat_members',
  'left_chat_member', 'new_chat_title', 'new_chat_photo', 'delete_chat_photo', 'message_auto_delete_timer_changed',
  'write_access_allowed', 'video_chat_scheduled', 'video_chat_started', 'video_chat_ended',
  'video_chat_participants_invited', 'chat_background_set', 'boost_added', 'giveaway_created',
  'giveaway', 'giveaway_winners', 'giveaway_completed'];
const CONTENT_KEYS = ['text', 'caption', 'photo', 'video', 'audio', 'voice', 'document', 'sticker',
  'animation', 'video_note', 'contact', 'location', 'venue', 'poll', 'dice', 'game', 'story', 'paid_media', 'invoice'];

const SCHEMA = {
  user_states: {
    chat_id: 'TEXT PRIMARY KEY',
    is_blocked: 'INTEGER DEFAULT 0',
    is_verified: 'INTEGER DEFAULT 0',
    verified_expiry: 'INTEGER',
    verification_code: 'TEXT',
    code_expiry: 'INTEGER',
    last_verification_message_id: 'TEXT',
    is_first_verification: 'INTEGER DEFAULT 1',
    is_rate_limited: 'INTEGER DEFAULT 0',
    is_verifying: 'INTEGER DEFAULT 0',
    verify_token: 'TEXT',
    verify_attempts: 'INTEGER DEFAULT 0',
    verify_locked_until: 'INTEGER'
  },
  message_rates: {
    chat_id: 'TEXT PRIMARY KEY',
    message_count: 'INTEGER DEFAULT 0',
    window_start: 'INTEGER',
    start_count: 'INTEGER DEFAULT 0',
    start_window_start: 'INTEGER'
  },
  chat_topic_mappings: {
    chat_id: 'TEXT PRIMARY KEY',
    topic_id: 'TEXT NOT NULL',
    last_active: 'INTEGER',
    verified_at: 'INTEGER'
  },
  settings: { key: 'TEXT PRIMARY KEY', value: 'TEXT' },
  processed_updates: { update_id: 'INTEGER PRIMARY KEY', created_at: 'INTEGER' },
  locks: { name: 'TEXT PRIMARY KEY', owner: 'TEXT', expires_at: 'INTEGER' }
};
// 表结构指纹：结构变化时自动变化，无需手动维护版本号。数据库里记录的指纹与之相同时跳过建表/补列，减少冷启动开销。
const SCHEMA_VERSION = (() => {
  let h = 5381;
  for (const ch of JSON.stringify(SCHEMA)) h = ((h << 5) + h + ch.charCodeAt(0)) >>> 0;
  return 'v' + h.toString(16);
})();

class LRUCache {
  constructor(maxSize) { this.maxSize = maxSize; this.cache = new Map(); }
  get(key) {
    const v = this.cache.get(key);
    if (v !== undefined) { this.cache.delete(key); this.cache.set(key, v); }
    return v;
  }
  set(key, value) {
    this.cache.delete(key);
    if (this.cache.size >= this.maxSize) this.cache.delete(this.cache.keys().next().value);
    this.cache.set(key, value);
  }
}

// 模块级缓存只放"不会引起不一致"的数据：用户资料、管理员身份(短 TTL)、一次性初始化标记。
// 所有业务状态（验证/拉黑/话题映射/计数）一律以 D1 为准，避免多个 isolate 之间缓存不一致。
const userInfoCache = new LRUCache(1000);
const adminCache = new LRUCache(200);
let schemaPromise = null;
let forceSchema = false;   // 运行中发现缺表/缺列时，下次强制完整修复，忽略指纹跳过
let updateCache = { exp: 0, text: '' };
let webhookInit = { key: null, promise: null };
let lastWebhookFix = 0;
let lastMaintenance = 0;
let homeCache = { key: null, exp: 0, body: null, status: 200 };   // 首页自检结果缓存，避免被公开访问放大为对 Telegram/D1 的调用
let routingCheck = true;   // 校验消息是否真的落在目标话题；若发现 Telegram 不回传 message_thread_id 则自动关闭(见 createForumTopic)

const nowMs = () => Date.now();
const nowSec = () => Math.floor(Date.now() / 1000);
const sleep = ms => new Promise(r => setTimeout(r, ms));

function randInt(min, max) { // 含两端，使用密码学安全随机数 + 拒绝采样，无模偏差
  const range = max - min + 1;
  const limit = Math.floor(0x100000000 / range) * range;
  const buf = new Uint32Array(1);
  do { crypto.getRandomValues(buf); } while (buf[0] >= limit);
  return min + (buf[0] % range);
}
function randHex(bytes) {
  const buf = new Uint8Array(bytes);
  crypto.getRandomValues(buf);
  return [...buf].map(b => b.toString(16).padStart(2, '0')).join('');
}
function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = randInt(0, i);
    [arr[i], arr[j]] = [arr[j], arr[i]];
  }
  return arr;
}
async function sha256Hex(s) {
  const d = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(s));
  return [...new Uint8Array(d)].map(b => b.toString(16).padStart(2, '0')).join('');
}
function timingSafeEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string' || a.length !== b.length) return false;
  let r = 0;
  for (let i = 0; i < a.length; i++) r |= a.charCodeAt(i) ^ b.charCodeAt(i);
  return r === 0;
}
function compareVersions(a, b) {
  const pa = String(a).split('.').map(n => parseInt(n, 10) || 0);
  const pb = String(b).split('.').map(n => parseInt(n, 10) || 0);
  for (let i = 0; i < Math.max(pa.length, pb.length); i++) {
    const d = (pa[i] || 0) - (pb[i] || 0);
    if (d) return d > 0 ? 1 : -1;
  }
  return 0;
}
function sanitizeTopicTitle(raw, fallback) {
  const cleaned = String(raw || '')
    .replace(/[\u0000-\u001F\u007F-\u009F\u200B-\u200F\u202A-\u202E\u2060-\u206F\uFEFF\u3164\u2800]+/g, ' ')
    .trim();
  const sliced = Array.from(cleaned).slice(0, 120).join('').trim();
  return sliced || fallback;
}
function domainRank(o) {
  if (!o || !o.startsWith('https://')) return 0;
  try {
    const h = new URL(o).hostname.toLowerCase();
    if (h.endsWith('.pages.dev') && h.split('.').length > 3) return 1; // Pages 预览域名
    if (h.endsWith('.workers.dev') || h.endsWith('.pages.dev')) return 2;
    return 3; // 自定义域名优先，防止被默认 workers.dev/pages.dev 覆盖
  } catch (_) { return 0; }
}
function extractWebhookOrigin(u) {
  if (!u || typeof u !== 'string' || !u.startsWith('https://')) return null;
  try { return new URL(u).origin; } catch (_) { return null; }
}
function escapeHtml(s) {
  return String(s).replace(/[&<>"']/g, c => ({ '&': '&amp;', '<': '&lt;', '>': '&gt;', '"': '&quot;', "'": '&#39;' }[c]));
}

export default {
  async fetch(request, env, ctx) {
    let origin;
    try { origin = new URL(request.url).origin; } catch (_) { return new Response('Bad Request', { status: 400 }); }
    try {
      const bot = makeBot(env, ctx, origin);
      return await bot.handleRequest(request);
    } catch (error) {
      console.error('Unhandled error:', (error && error.stack) || error);
      return new Response('Internal Server Error', { status: 500 });
    }
  },
  // 可选：在 wrangler.toml 配置 cron 触发器后，定时执行清理（话题过期删除等）
  async scheduled(event, env, ctx) {
    const bot = makeBot(env, ctx, null);
    ctx.waitUntil(bot.maintenance(true).catch(e => console.error('scheduled error', e)));
  }
};

function makeBot(env, ctx, origin) {
  const clean = v => (v == null ? null : String(v).trim() || null);
  const BOT_TOKEN = clean(env.BOT_TOKEN_ENV);
  const BOT_ID = BOT_TOKEN && /^\d+:\S+$/.test(BOT_TOKEN) ? BOT_TOKEN.split(':')[0] : null;
  const GROUP_ID = clean(env.GROUP_ID_ENV);
  const parsedMax = parseInt(env.MAX_MESSAGES_PER_MINUTE_ENV, 10);
  const MAX_MESSAGES_PER_MINUTE = parsedMax > 0 ? parsedMax : 40;
  const TURNSTILE_SITE_KEY = clean(env.TURNSTILE_SITE_KEY_ENV);
  const TURNSTILE_SECRET = clean(env.TURNSTILE_SECRET_KEY_ENV);
  const USE_TURNSTILE = !!(TURNSTILE_SITE_KEY && TURNSTILE_SECRET);
  const ADMIN_KEY = clean(env.ADMIN_KEY_ENV);
  const BASE_URL = (clean(env.BASE_URL_ENV) || '').replace(/\/+$/, '') || null;
  const TOPIC_TTL_DAYS = parseFloat(env.TOPIC_TTL_DAYS_ENV) > 0 ? parseFloat(env.TOPIC_TTL_DAYS_ENV) : 0;
  const D1 = env.D1;
  const redact = s => {
    let out = String(s || '');
    for (const secret of [BOT_TOKEN, TURNSTILE_SECRET, ADMIN_KEY]) {
      if (secret) out = out.split(secret).join('[REDACTED]');
    }
    return out;
  };

  function bg(promise) {
    const p = Promise.resolve(promise).catch(e => console.error('background error:', redact((e && e.stack) || e)));
    try { if (ctx && ctx.waitUntil) ctx.waitUntil(p); } catch (_) { /* ignore */ }
    return p;
  }

  // ───────────────────────── Telegram API ─────────────────────────
  // 返回解析后的 JSON，永不抛异常：{ok:false, description} 表示失败。
  // 发送类请求（可能产生副作用）只在 429 时重试，超时/网络错误不重试，避免重复发消息/重复建话题。
  const NON_IDEMPOTENT = new Set(['sendMessage', 'copyMessage', 'createForumTopic', 'forwardMessage']);
  async function tg(method, body, retries = 3) {
    const idempotent = !NON_IDEMPOTENT.has(method);
    let lastErr = 'unknown';
    for (let i = 0; i < retries; i++) {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 10000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/${method}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body || {}),
          signal: controller.signal
        });
        let data = null;
        try { data = await res.json(); } catch (_) { /* 非 JSON */ }
        if (res.status === 429) {
          const wait = Math.min(Number(data?.parameters?.retry_after) || 2, 10);
          lastErr = 'rate limited';
          if (i < retries - 1) { await sleep(wait * 1000); continue; }
          return data || { ok: false, description: 'rate limited' };
        }
        if (res.status >= 500 && idempotent && i < retries - 1) {
          lastErr = `HTTP ${res.status}`;
          await sleep(500 * 2 ** i);
          continue;
        }
        if (data && !data.ok && data.description) data.description = redact(data.description);
        return data || { ok: false, description: `HTTP ${res.status}` };
      } catch (e) {
        lastErr = redact((e && e.message) || String(e));
        if (!idempotent || i === retries - 1) break;
        await sleep(500 * 2 ** i);
      } finally {
        clearTimeout(timer);
      }
    }
    return { ok: false, description: redact(`request failed: ${lastErr}`) };
  }

  const sendMessageToUser = (chatId, text, extra = {}) => tg('sendMessage', { chat_id: chatId, text, ...extra });
  const sendMessageToTopic = (topicId, text, extra = {}) =>
    tg('sendMessage', { chat_id: GROUP_ID, message_thread_id: Number(topicId), text, ...extra });
  async function deleteMessage(chatId, messageId) {
    if (!messageId) return;
    await tg('deleteMessage', { chat_id: chatId, message_id: Number(messageId) }, 1);
  }
  async function answerCb(id, text, alert = false) {
    await tg('answerCallbackQuery', { callback_query_id: id, ...(text ? { text, show_alert: alert } : {}) }, 1);
  }

  // ───────────────────────── 数据库 ─────────────────────────
  async function ensureSchema(force = false) {
    if (!force) {
      try {
        const rows = await D1.prepare(`SELECT key, value FROM settings WHERE key IN ('schema_version', 'last_maintenance')`).all();
        const map = Object.fromEntries((rows.results || []).map(r => [r.key, r.value]));
        if (map.last_maintenance) lastMaintenance = Math.max(lastMaintenance, Number(map.last_maintenance) || 0);
        if (map.schema_version === SCHEMA_VERSION) return;           // 已是最新结构，跳过
      } catch (_) { /* settings 表还不存在 → 走完整流程 */ }
    }
    for (const [table, cols] of Object.entries(SCHEMA)) {
      const def = Object.entries(cols).map(([n, d]) => `${n} ${d}`).join(', ');
      await D1.prepare(`CREATE TABLE IF NOT EXISTS ${table} (${def})`).run();
      const info = await D1.prepare(`PRAGMA table_info(${table})`).all();
      const have = new Set((info.results || []).map(c => c.name));
      for (const [n, d] of Object.entries(cols)) {
        if (have.has(n)) continue;
        try {
          await D1.prepare(`ALTER TABLE ${table} ADD COLUMN ${n} ${d.replace(/PRIMARY KEY/i, '')}`).run();
        } catch (e) {
          if (!/duplicate column/i.test((e && e.message) || '')) throw e; // 并发初始化时另一个实例已补列
        }
      }
    }
    const initTs = nowMs();
    await D1.batch([
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('verification_enabled', 'true')`),
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('user_raw_enabled', 'true')`),
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('last_maintenance', ?)`).bind(String(initTs)),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_topic_mappings_topic ON chat_topic_mappings (topic_id)`),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_processed_updates_created ON processed_updates (created_at)`),
      D1.prepare(`INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?)`).bind(SCHEMA_VERSION)
    ]);
    lastMaintenance = Math.max(lastMaintenance, initTs);
  }
  function ensureSchemaOnce() {
    if (!schemaPromise) {
      const force = forceSchema;
      schemaPromise = ensureSchema(force).then(() => { if (force) forceSchema = false; }).catch(e => { schemaPromise = null; throw e; });
    }
    return schemaPromise;
  }

  async function getSetting(key) {
    const r = await D1.prepare('SELECT value FROM settings WHERE key = ?').bind(key).first();
    return r ? r.value : null;
  }
  async function setSetting(key, value) {
    await D1.prepare('INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)').bind(key, value).run();
    if (key === 'verification_enabled' && value === 'false') {
      // 关闭验证码时仅清理进行中的验证题，不把未验证/未解锁用户提权为已验证
      await D1.prepare(
        `UPDATE user_states SET is_verifying = 0, verification_code = NULL, code_expiry = NULL, verify_token = NULL
         WHERE is_verifying = 1`
      ).run();
    }
  }

  async function getState(chatId) {
    const res = await D1.batch([
      D1.prepare(`INSERT OR IGNORE INTO user_states (chat_id, is_blocked, is_verified, is_first_verification, is_verifying) VALUES (?, 0, 0, 1, 0)`).bind(chatId),
      D1.prepare('SELECT * FROM user_states WHERE chat_id = ?').bind(chatId)
    ]);
    return res[1].results[0];
  }

  // 单条 SQL 原子计数，无"读-改-写"竞态
  async function bumpMessageRate(chatId) {
    const r = await D1.prepare(
      `INSERT INTO message_rates (chat_id, message_count, window_start) VALUES (?1, 1, ?2)
       ON CONFLICT(chat_id) DO UPDATE SET
         message_count = CASE WHEN window_start IS NULL OR ?2 - window_start > 60000 THEN 1 ELSE COALESCE(message_count, 0) + 1 END,
         window_start  = CASE WHEN window_start IS NULL OR ?2 - window_start > 60000 THEN ?2 ELSE window_start END
       RETURNING message_count`
    ).bind(chatId, nowMs()).first();
    return r.message_count;
  }
  async function bumpStartRate(chatId) {
    const r = await D1.prepare(
      `INSERT INTO message_rates (chat_id, start_count, start_window_start) VALUES (?1, 1, ?2)
       ON CONFLICT(chat_id) DO UPDATE SET
         start_count = CASE WHEN start_window_start IS NULL OR ?2 - start_window_start > ?3 THEN 1 ELSE COALESCE(start_count, 0) + 1 END,
         start_window_start = CASE WHEN start_window_start IS NULL OR ?2 - start_window_start > ?3 THEN ?2 ELSE start_window_start END
       RETURNING start_count`
    ).bind(chatId, nowMs(), START_RATE_WINDOW).first();
    return r.start_count;
  }

  // 基于 D1 的互斥锁：单条 upsert 语句原子抢锁，带过期时间防死锁，带 owner 防误释放
  async function acquireLock(name, owner, ttlMs) {
    const t = nowMs();
    const r = await D1.prepare(
      `INSERT INTO locks (name, owner, expires_at) VALUES (?1, ?2, ?3)
       ON CONFLICT(name) DO UPDATE SET owner = excluded.owner, expires_at = excluded.expires_at WHERE locks.expires_at < ?4`
    ).bind(name, owner, t + ttlMs, t).run();
    return r.meta.changes === 1;
  }
  async function releaseLock(name, owner) {
    await D1.prepare('DELETE FROM locks WHERE name = ? AND owner = ?').bind(name, owner).run();
  }

  // ───────────────────────── 维护任务 ─────────────────────────
  async function maintenance(force = false) {
    const t = nowMs();
    if (!force && t - lastMaintenance < 3600 * 1000) return;
    lastMaintenance = t;
    await ensureSchemaOnce();
    await D1.batch([
      D1.prepare("INSERT OR REPLACE INTO settings (key, value) VALUES ('last_maintenance', ?)").bind(String(t)),
      D1.prepare('DELETE FROM processed_updates WHERE created_at < ?').bind(nowSec() - 2 * 86400),
      D1.prepare('DELETE FROM locks WHERE expires_at < ?').bind(t),
      D1.prepare(`UPDATE user_states SET verification_code = NULL, code_expiry = NULL, verify_token = NULL, is_verifying = 0
                  WHERE code_expiry IS NOT NULL AND code_expiry < ?`).bind(nowSec())
    ]);
    await cleanupInactiveTopics(10);
  }

  // 话题长期无消息则删除（需配置 TOPIC_TTL_DAYS_ENV）。用户再次发消息时会自动重建。
  async function cleanupInactiveTopics(limit) {
    if (!TOPIC_TTL_DAYS) return;
    await D1.prepare('UPDATE chat_topic_mappings SET last_active = ? WHERE last_active IS NULL').bind(nowSec()).run();
    const cutoff = nowSec() - Math.floor(TOPIC_TTL_DAYS * 86400);
    const rows = await D1.prepare('SELECT chat_id, topic_id FROM chat_topic_mappings WHERE last_active < ? LIMIT ?').bind(cutoff, limit).all();
    for (const row of rows.results || []) {
      // 先删映射(带 last_active 条件，防止与用户新消息竞争)，成功后再删话题
      const del = await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ? AND last_active < ?')
        .bind(row.chat_id, row.topic_id, cutoff).run();
      if (del.meta.changes !== 1) continue;
      const r = await tg('deleteForumTopic', { chat_id: GROUP_ID, message_thread_id: Number(row.topic_id) });
      if (!r.ok) console.error('deleteForumTopic failed:', row.topic_id, r.description);
    }
  }

  // ───────────────────────── Webhook ─────────────────────────
  let webhookSecret = null;
  async function registerWebhook(targetOrigin = BASE_URL || origin) {
    return tg('setWebhook', {
      url: `${targetOrigin}/webhook`,
      secret_token: webhookSecret,
      allowed_updates: ['message', 'callback_query'],
      max_connections: 40
    });
  }
  function ensureWebhookOnce(targetOrigin = BASE_URL || origin) {
    const key = `${targetOrigin}|${webhookSecret}`;
    if (webhookInit.key !== key) {
      webhookInit = {
        key,
        promise: registerWebhook(targetOrigin).then(r => {
          if (!r.ok) { webhookInit = { key: null, promise: null }; console.error('setWebhook failed:', r.description); }
          return r;
        })
      };
    }
    return webhookInit.promise;
  }

  // 部署自检：群组是否开启话题、是否为私密群、机器人是否在群里且有管理话题的权限（常见部署问题）
  async function diagnoseGroup() {
    const chat = await tg('getChat', { chat_id: GROUP_ID }, 1);
    if (!chat.ok) {
      const hint = !GROUP_ID.startsWith('-100') ? '（超级群组 ID 通常以 -100 开头）' : '';
      return `无法访问群组 (${redact(chat.description)})。请检查 GROUP_ID_ENV 是否正确${hint}、机器人是否已加入该群`;
    }
    const problems = [];
    if (!chat.result.is_forum) problems.push('群组未开启「话题」功能');
    if (chat.result.username) problems.push('群组当前为公开群，任何人都能查看私聊记录，请改为私密群组');
    const me = await tg('getChatMember', { chat_id: GROUP_ID, user_id: Number(BOT_ID) }, 1);
    if (!me.ok) problems.push(`无法获取机器人身份 (${redact(me.description)})`);
    else if (me.result.status !== 'administrator' && me.result.status !== 'creator') problems.push('机器人不是群管理员');
    else if (me.result.status === 'administrator' && me.result.can_manage_topics === false) problems.push('机器人缺少「管理话题」权限');
    return problems.length ? '有问题 - ' + problems.join('；') : '正常';
  }

  // 检查 GitHub 上的最新 Release，仅在首页显示提示（只读、缓存 6 小时、失败静默）。可用 DISABLE_UPDATE_CHECK_ENV=true 关闭。
  async function checkUpdate() {
    if (String(clean(env.DISABLE_UPDATE_CHECK_ENV) || '').toLowerCase() === 'true') return '';
    if (updateCache.exp > nowMs()) return updateCache.text;
    let out = '';
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 3000);
    try {
      const res = await fetch(`https://api.github.com/repos/${GITHUB_REPO}/releases/latest`, {
        headers: { 'User-Agent': 'CFTeleTrans', Accept: 'application/vnd.github+json' },
        signal: controller.signal
      });
      if (res.ok) {
        const tag = String((await res.json()).tag_name || '').replace(/^v/i, '');
        if (/^\d+(\.\d+){0,3}$/.test(tag)) {
          out = compareVersions(tag, VERSION) > 0
            ? `⚠️ 发现新版本 v${tag}（当前 v${VERSION}），请前往 https://github.com/${GITHUB_REPO}/releases 更新\n`
            : '版本：已是最新\n';
        }
      }
    } catch (_) { /* 网络错误忽略 */ } finally {
      clearTimeout(timer);
    }
    updateCache = { exp: nowMs() + (out ? 6 : 1) * 3600 * 1000, text: out };
    return out;
  }

  function adminKeyOk(url) {
    return !!ADMIN_KEY && timingSafeEqual(url.searchParams.get('key') || '', ADMIN_KEY);
  }

  const text = (body, status = 200) => new Response(body, { status, headers: { 'Content-Type': 'text/plain; charset=utf-8' } });

  async function handleRequest(request) {
    const url = new URL(request.url);

    if (url.pathname === '/') {
      const missing = [];
      if (!D1) missing.push('D1 (数据库绑定，变量名必须是 D1)');
      if (!BOT_TOKEN) missing.push('BOT_TOKEN_ENV');
      else if (!BOT_ID) missing.push('BOT_TOKEN_ENV (格式不正确)');
      if (!GROUP_ID) missing.push('GROUP_ID_ENV');
      if (missing.length) return text(`CTT 配置不完整，缺少或无效：\n- ${missing.join('\n- ')}\n`, 500);
      try {
        const cfgKey = `${BOT_TOKEN}|${GROUP_ID}|${USE_TURNSTILE}|${TOPIC_TTL_DAYS}|${BASE_URL || origin}`;
        if (homeCache.key === cfgKey && homeCache.exp > nowMs() && homeCache.body) return text(homeCache.body, homeCache.status);
        await ensureSchemaOnce();
        webhookSecret = (await sha256Hex(`${BOT_TOKEN}:ctt-webhook`)).slice(0, 48);
        let targetOrigin = BASE_URL;
        if (!targetOrigin) {
          const info = await tg('getWebhookInfo', {}, 1);
          const ex = info.ok ? extractWebhookOrigin(info.result?.url) : null;
          targetOrigin = domainRank(ex) > domainRank(origin) ? ex : origin;
        }
        let r, webhookLine;
        if (!targetOrigin || !targetOrigin.startsWith('https://')) {
          r = { ok: false };
          webhookLine = '未自动设置（当前为 HTTP，部署到 HTTPS 域名后访问即可）';
        } else {
          r = await ensureWebhookOnce(targetOrigin);
          webhookLine = r.ok ? '已设置' : `设置失败 - ${redact(r.description)}`;
        }
        const group = await diagnoseGroup();
        const update = await checkUpdate();
        const body = `CTT v${VERSION} 运行中。\n数据库：正常\nWebhook：${webhookLine}\n群组：${group}\n验证方式：${USE_TURNSTILE ? 'Turnstile' : '数学题（建议配置 Turnstile）'}\n话题自动清理：${TOPIC_TTL_DAYS ? TOPIC_TTL_DAYS + ' 天' : '未开启'}\n${update}`;
        homeCache = { key: cfgKey, exp: nowMs() + (r.ok && group === '正常' ? 30000 : 2000), body, status: 200 };
        return text(body);
      } catch (e) {
        console.error('init error:', redact((e && e.stack) || e));
        return text(`初始化失败：${redact((e && e.message) || e)}\n`, 500);
      }
    }

    if (!D1) return text('Server configuration error: D1 database is not bound', 500);
    if (!BOT_TOKEN || !BOT_ID || !GROUP_ID) return text('Server configuration error: Missing required environment variables', 500);

    webhookSecret = (await sha256Hex(`${BOT_TOKEN}:ctt-webhook`)).slice(0, 48);

    if (url.pathname === '/webhook') {
      if (request.method !== 'POST') return text('Method Not Allowed', 405);
      if (!timingSafeEqual(request.headers.get('X-Telegram-Bot-Api-Secret-Token') || '', webhookSecret)) {
        // 仅当 Telegram 上已存在旧版遗留 webhook 时才限频补注册密钥；若未设置或已通过 /unRegisterWebhook 移除则不自动注册
        if (nowMs() - lastWebhookFix > 5 * 60 * 1000) {
          lastWebhookFix = nowMs();
          bg((async () => {
            const info = await tg('getWebhookInfo', {}, 1);
            const currentUrl = info.ok ? String(info.result?.url || '').trim() : '';
            if (!currentUrl) return;
            const ex = extractWebhookOrigin(currentUrl);
            const target = BASE_URL || ex || origin;
            if (target && target.startsWith('https://')) await registerWebhook(target);
          })());
        }
        return text('Forbidden', 403);
      }
      await ensureSchemaOnce();
      let update;
      try { update = await request.json(); } catch (_) { return text('Bad Request', 400); }
      if (!update || typeof update !== 'object' || Array.isArray(update)) return text('Bad Request', 400);
      // 业务出错也返回 200，避免 Telegram 无限重试造成重复消息
      try {
        await handleUpdate(update);
      } catch (e) {
        console.error('handleUpdate error:', redact((e && e.stack) || e));
        if (/no such (table|column)/i.test((e && e.message) || '')) {
          schemaPromise = null;
          forceSchema = true;
          bg(ensureSchemaOnce());
        }
        const chat = update?.message?.chat;
        if (chat && chat.type === 'private') {
          bg(sendMessageToUser(String(chat.id), '处理消息时出现内部错误，请稍后重试。'));
        }
        if (update?.callback_query?.id) {
          bg(answerCb(update.callback_query.id, '处理失败，请稍后重试', true));
        }
      }
      bg(maintenance());
      return text('OK');
    }

    if (url.pathname === '/verify') {
      if (!USE_TURNSTILE) return text('Not Found', 404);
      if (!['GET', 'HEAD', 'POST'].includes(request.method)) return text('Method Not Allowed', 405);
      await ensureSchemaOnce();
      return request.method === 'POST' ? await handleTurnstilePost(request) : await handleTurnstilePage(url);
    }

    if (['/registerWebhook', '/unRegisterWebhook', '/checkTables'].includes(url.pathname)) {
      if (!adminKeyOk(url)) return text('Not Found', 404);
      if (url.pathname === '/registerWebhook') {
        const r = await registerWebhook(BASE_URL || origin);
        return text(r.ok ? 'Webhook set successfully' : JSON.stringify(r, null, 2));
      }
      if (url.pathname === '/unRegisterWebhook') {
        const r = await tg('deleteWebhook', {});
        webhookInit = { key: null, promise: null };
        return text(r.ok ? 'Webhook removed' : JSON.stringify(r, null, 2));
      }
      await ensureSchema(true);
      return text('Database tables checked and repaired');
    }
    return text('Not Found', 404);
  }

  // ───────────────────────── Update 分发 ─────────────────────────
  async function handleUpdate(update) {
    // 幂等：Telegram 重投/并发投递同一个 update 只处理一次（跨 isolate 有效）
    if (typeof update.update_id === 'number') {
      const r = await D1.prepare('INSERT OR IGNORE INTO processed_updates (update_id, created_at) VALUES (?, ?)')
        .bind(update.update_id, nowSec()).run();
      if (r.meta.changes === 0) return;
    }
    if (update.message) await onMessage(update.message);
    else if (update.callback_query) await onCallbackQuery(update.callback_query);
  }

  async function onMessage(message) {
    if (!message?.chat?.id) return;
    const chatId = String(message.chat.id);
    if (chatId === GROUP_ID) return onGroupMessage(message);
    if (message.chat.type !== 'private') return;       // 忽略其它群组/频道
    return onPrivateMessage(message, chatId);
  }

  // ───────────────────────── 群组(话题) → 用户 ─────────────────────────
  async function isAdminMessage(message) {
    // 匿名管理员（以群身份发言）
    if (message.sender_chat && String(message.sender_chat.id) === GROUP_ID) return true;
    return checkIfAdmin(message.from?.id);
  }

  async function onGroupMessage(message) {
    const isAnonAdmin = !!(message.sender_chat && String(message.sender_chat.id) === GROUP_ID);
    if (message.from && (String(message.from.id) === BOT_ID || (message.from.is_bot && !isAnonAdmin))) return;
    if (SERVICE_KEYS.some(k => k in message) || !CONTENT_KEYS.some(k => message[k] != null)) return;
    const topicId = message.message_thread_id;
    if (!topicId) return;                                               // General 话题的消息不转发
    // General 里对某条消息的"回复"也带 message_thread_id，但不是话题消息，忽略
    if (message.reply_to_message && message.is_topic_message !== true) return;

    const privateChatId = await getPrivateChatId(topicId);
    if (!privateChatId) return;
    const msgText = message.text || '';

    if (/^\/admin(@\w+)?(\s|$)/.test(msgText)) {
      if (!(await isAdminMessage(message))) { await sendMessageToTopic(topicId, '只有管理员可以使用此功能。'); return; }
      await sendAdminPanel(topicId, privateChatId, message.message_id);
      return;
    }
    if (/^\/reset_user(@\w+)?(\s|$)/.test(msgText)) {
      await handleResetUser(topicId, message, msgText);
      return;
    }

    const r = await tg('copyMessage', { chat_id: privateChatId, from_chat_id: message.chat.id, message_id: message.message_id });
    if (r.ok) {
      bg(ackDelivered(topicId, message.message_id));
    } else {
      await sendMessageToTopic(topicId, `⚠️ 消息未能送达用户：${r.description || '未知错误'}`);
    }
  }

  // #9：给管理员"已发送"反馈。优先用 👍 表情(不打扰)；群里不允许表情时退化为一条 2 秒后自动删除的提示
  async function ackDelivered(topicId, messageId) {
    const r = await tg('setMessageReaction', { chat_id: GROUP_ID, message_id: messageId, reaction: [{ type: 'emoji', emoji: '👍' }] }, 1);
    if (r.ok) return;
    const n = await sendMessageToTopic(topicId, '✅ 已发送', { disable_notification: true });
    if (!n.ok) return;
    await sleep(2000);
    await deleteMessage(GROUP_ID, n.result.message_id);
  }

  async function getPrivateChatId(topicId) {
    const m = await D1.prepare('SELECT chat_id FROM chat_topic_mappings WHERE topic_id = ?').bind(String(topicId)).first();
    return m ? m.chat_id : null;
  }

  async function handleResetUser(topicId, message, msgText) {
    if (!(await isAdminMessage(message))) { await sendMessageToTopic(topicId, '只有管理员可以使用此功能。'); return; }
    const parts = msgText.trim().split(/\s+/);
    if (parts.length !== 2 || !/^-?\d+$/.test(parts[1])) { await sendMessageToTopic(topicId, '用法：/reset_user <chat_id>'); return; }
    await deleteUserData(parts[1]);
    await sendMessageToTopic(topicId, `用户 ${parts[1]} 的状态已重置。`);
  }

  async function deleteUserData(chatId) {
    await D1.batch([
      D1.prepare('DELETE FROM user_states WHERE chat_id = ?').bind(chatId),
      D1.prepare('DELETE FROM message_rates WHERE chat_id = ?').bind(chatId),
      D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ?').bind(chatId)
    ]);
  }

  // ───────────────────────── 用户 → 群组 ─────────────────────────
  async function onPrivateMessage(message, chatId) {
    if (message.from?.is_bot) return;
    if (SERVICE_KEYS.some(k => k in message) || !CONTENT_KEYS.some(k => message[k] != null)) return;
    const msgText = message.text || '';
    const isStart = /^\/start(@\w+)?(\s|$)/.test(msgText);
    const state = await getState(chatId);
    const count = await bumpMessageRate(chatId);

    if (state.is_blocked) {
      if (count <= 3) await sendMessageToUser(chatId, '您已被拉黑，无法发送消息。请联系管理员解除拉黑。');
      return;
    }

    const verificationEnabled = (await getSetting('verification_enabled')) !== 'false';   // 读取失败/缺失时按"开启"处理
    if (verificationEnabled) {
      const verified = !!state.is_verified && state.verified_expiry && nowSec() < state.verified_expiry;
      if (verified) {
        if (count > MAX_MESSAGES_PER_MINUTE) {
          // 发送过快：撤销验证状态，必须重新验证
          await D1.prepare('UPDATE user_states SET is_verified = 0, verified_expiry = NULL WHERE chat_id = ?').bind(chatId).run();
          await sendMessageToUser(chatId, '您发送消息过于频繁，请重新完成验证。');
          await issueChallenge(chatId, { force: true });
          return;
        }
      } else {
        if (count > Math.min(MAX_MESSAGES_PER_MINUTE, UNVERIFIED_MAX_PER_MIN)) return;   // 未验证用户刷屏：静默丢弃
        const status = await issueChallenge(chatId, { force: isStart && count <= 5 });
        if (status === 'pending') {
          await sendMessageToUser(chatId, '请先完成上方的验证后再发送消息。如果看不到验证消息，请发送 /start 重新获取。');
        }
        return;
      }
    } else if (count > MAX_MESSAGES_PER_MINUTE) {
      if (count === MAX_MESSAGES_PER_MINUTE + 1) {
        await sendMessageToUser(chatId, '您发送消息过于频繁，请稍后再试。');
      }
      return;
    }

    if (isStart) {
      if ((await bumpStartRate(chatId)) > 1) {
        await sendMessageToUser(chatId, '您发送 /start 命令过于频繁，请稍后再试！');
        return;
      }
      const raw = (await getSetting('user_raw_enabled')) === 'true';
      await sendMessageToUser(chatId, `${raw ? START_TEXT + '\n' : ''}你好，欢迎使用私聊机器人，现在发送信息吧！`);
      return;
    }

    await forwardToTopic(chatId, message);
  }

  function classifyTelegramError(desc) {
    const d = String(desc || '').toLowerCase();
    if (d.includes('topic_closed')) return 'closed';
    if (d.includes('thread not found') || d.includes('topic_deleted') || d.includes('topic_id_invalid') || d.includes('message thread')) return 'gone';
    return 'fail';
  }

  // 向话题发送文本，并校验消息真的落在目标话题里。
  // Telegram 在话题已被删除时，有时不报错而是把消息静默投递到 General（issue #13），这里检测并纠正。
  async function sendTextChecked(topicId, body, check, extra = {}) {
    const r = await sendMessageToTopic(topicId, body, extra);
    if (!r.ok) { const k = classifyTelegramError(r.description); if (k === 'fail') console.error('send to topic failed:', r.description); return k; }
    if (check && routingCheck && Number(r.result?.message_thread_id) !== Number(topicId)) {
      await deleteMessage(GROUP_ID, r.result.message_id);   // 清理误投到 General 的消息
      return 'gone';
    }
    return 'ok';
  }

  async function forwardToTopic(chatId, message) {
    const userInfo = await getUserInfo(chatId);
    const nickname = userInfo.nickname || userInfo.username;
    const body = message.text || '';
    const isPlain = !!body && body.length <= 3800;

    for (let attempt = 0; attempt < 3; attempt++) {
      const mapping = await getOrCreateTopic(chatId, userInfo);
      if (!mapping) { await sendMessageToUser(chatId, '无法创建话题，请稍后再试或联系管理员。'); return; }
      const { topicId, fresh } = mapping;
      const check = !fresh;          // 刚创建的话题不可能已被删除，无需校验
      let status;
      let verifiedNow = fresh;

      if (isPlain) {
        status = await sendTextChecked(topicId, `${nickname}:\n${body}`, check);
        if (status === 'ok') verifiedNow = true;
      } else {
        status = 'ok';
        // 非文本消息(copyMessage 返回值不含话题信息)：路由校验过期时原子抢占发送一条静音探针，相册并发也只发一条
        if (check && routingCheck && nowSec() - (Number(mapping.verified_at) || 0) > PROBE_INTERVAL) {
          const claimed = await D1.prepare(
            'UPDATE chat_topic_mappings SET verified_at = ?1 WHERE chat_id = ?2 AND topic_id = ?3 AND (verified_at IS NULL OR ?1 - verified_at > ?4)'
          ).bind(nowSec(), chatId, String(topicId), PROBE_INTERVAL).run();
          if (claimed.meta.changes === 1) {
            status = await sendTextChecked(topicId, `📎 ${nickname}:`, true, { disable_notification: true });
            if (status === 'ok') verifiedNow = true;
          }
        }
        if (status === 'ok') {
          let r = await tg('copyMessage', { chat_id: GROUP_ID, from_chat_id: message.chat.id, message_id: message.message_id, message_thread_id: Number(topicId) });
          if (!r.ok && /can't be copied|message to copy|poll|dice|story/i.test(r.description || '')) {
            // 骰子/测验投票/动态等不支持 copyMessage 的消息，仅在「用户 → 后台群」方向回退为 forwardMessage
            r = await tg('forwardMessage', { chat_id: GROUP_ID, from_chat_id: message.chat.id, message_id: message.message_id, message_thread_id: Number(topicId) });
          }
          if (!r.ok) { status = classifyTelegramError(r.description); if (status === 'fail') console.error('copyMessage failed:', redact(r.description)); }
        }
      }

      if (status === 'ok') {
        await D1.prepare('UPDATE chat_topic_mappings SET last_active = ?1, verified_at = CASE WHEN ?2 = 1 THEN ?1 ELSE verified_at END WHERE chat_id = ?3 AND topic_id = ?4')
          .bind(nowSec(), verifiedNow ? 1 : 0, chatId, String(topicId)).run();
        return;
      }
      if (status === 'closed') {
        const re = await tg('reopenForumTopic', { chat_id: GROUP_ID, message_thread_id: Number(topicId) });
        if (re.ok) continue;
        break;
      }
      if (status === 'gone') {
        // 仅当映射仍指向这个失效话题时才删除，避免误删并发创建的新映射
        await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ?').bind(chatId, String(topicId)).run();
        continue;
      }
      break;   // 其它错误：不要重试，避免重复发送
    }
    await sendMessageToUser(chatId, '消息转发失败，请稍后再试或联系管理员。');
  }

  async function getUserInfo(chatId) {
    const cached = userInfoCache.get(chatId);
    if (cached && cached.exp > nowMs()) return cached.info;
    const data = await tg('getChat', { chat_id: chatId });
    if (!data.ok) return { id: chatId, username: `User_${chatId}`, rawUsername: null, nickname: `User_${chatId}` };   // 失败不缓存
    const r = data.result;
    const rawName = r.first_name ? `${r.first_name}${r.last_name ? ' ' + r.last_name : ''}` : '';
    const nickname = sanitizeTopicTitle(rawName, r.username || `User_${chatId}`);
    const info = { id: r.id || chatId, username: r.username || `User_${chatId}`, rawUsername: r.username || null, nickname };
    userInfoCache.set(chatId, { info, exp: nowMs() + 600000 });
    return info;
  }

  async function getMapping(chatId) {
    const r = await D1.prepare('SELECT topic_id, verified_at FROM chat_topic_mappings WHERE chat_id = ?').bind(chatId).first();
    return r ? { topicId: String(r.topic_id), verified_at: r.verified_at, fresh: false } : null;
  }

  // 话题创建用 D1 互斥锁：并发消息只会创建一个话题，且都发往同一个话题
  async function getOrCreateTopic(chatId, userInfo) {
    let m = await getMapping(chatId);
    if (m) return m;

    const lockName = `topic:${chatId}`;
    const owner = randHex(8);
    for (let i = 0; i < 15; i++) {
      if (await acquireLock(lockName, owner, 30000)) {
        try {
          m = await getMapping(chatId);                        // 拿到锁后再次检查
          if (m) return m;
          const topicId = await createForumTopic(userInfo);
          if (!topicId) return null;
          const t = nowSec();
          await D1.prepare('INSERT OR REPLACE INTO chat_topic_mappings (chat_id, topic_id, last_active, verified_at) VALUES (?, ?, ?, ?)')
            .bind(chatId, String(topicId), t, t).run();
          return { topicId: String(topicId), verified_at: t, fresh: true };
        } finally {
          await releaseLock(lockName, owner);
        }
      }
      await sleep(Math.min(200 + i * 150, 1000));              // 其他请求正在创建，退避等待（总计约 11.5 秒，D1 查询保持在免费限额内）
      m = await getMapping(chatId);
      if (m) return m;
    }
    return null;
  }

  async function createForumTopic(userInfo) {
    const nickname = userInfo.nickname || userInfo.username;
    const fallbackTitle = `User_${userInfo.id}`;
    const title = sanitizeTopicTitle(nickname, fallbackTitle);
    let created = await tg('createForumTopic', { chat_id: GROUP_ID, name: title });
    if (!created.ok && title !== fallbackTitle && /topic_title_empty/i.test(created.description || '')) {
      created = await tg('createForumTopic', { chat_id: GROUP_ID, name: fallbackTitle });
    }
    if (!created.ok) { console.error('createForumTopic failed:', created.description); return null; }
    const topicId = created.result.message_thread_id;
    const time = new Date().toISOString().replace('T', ' ').substring(0, 19);
    const uname = userInfo.rawUsername ? `@${userInfo.rawUsername}` : '无';
    const pinned = await sendMessageToTopic(topicId,
      `昵称: ${nickname}\n用户名: ${uname}\nUserID: ${userInfo.id}\n发起时间: ${time}\n\n${NOTIFICATION_TEXT}`);
    if (pinned.ok) {
      // 自校准：新建话题里的第一条消息一定在该话题内。若返回值里没有 message_thread_id，说明无法用它做路由校验，关闭校验以免误判
      if (Number(pinned.result?.message_thread_id) !== Number(topicId) && routingCheck) {
        routingCheck = false;
        console.error('sendMessage result lacks message_thread_id; routing check disabled');
      }
      await tg('pinChatMessage', { chat_id: GROUP_ID, message_id: pinned.result.message_id, message_thread_id: Number(topicId), disable_notification: true });
    }
    return topicId;
  }

  // ───────────────────────── 验证码 ─────────────────────────
  function buildMathChallenge() {
    const a = randInt(6, 19), b = randInt(6, 19), c = randInt(10, 99);
    const sub = randInt(0, 1) === 1;
    const answer = sub ? a * b - c : a * b + c;
    const question = `${a} × ${b} ${sub ? '−' : '+'} ${c}`;
    const options = new Set([answer]);
    while (options.size < 4) {
      options.add(answer + randInt(1, 12) * (randInt(0, 1) ? 1 : -1));
    }
    return { question, answer: String(answer), options: shuffle([...options]) };
  }

  // 下发验证。返回 'issued' | 'pending'(已有未过期验证) | 'locked'(失败过多冷却中) | 'error'
  // 原子"抢占"：并发多条消息只会有一个请求真正下发验证，其余返回 pending
  async function issueChallenge(chatId, { force = false } = {}) {
    const t = nowSec();
    const token = randHex(16);
    const expiry = t + CHALLENGE_TTL;
    const ch = USE_TURNSTILE ? null : buildMathChallenge();

    const claimed = await D1.prepare(
      `UPDATE user_states SET verify_token = ?1, verification_code = ?2, code_expiry = ?3, is_verifying = 1
       WHERE chat_id = ?4
         AND (verify_locked_until IS NULL OR verify_locked_until <= ?5)
         AND (?6 = 1 OR verify_token IS NULL OR code_expiry IS NULL OR code_expiry <= ?5)
       RETURNING last_verification_message_id`
    ).bind(token, ch ? ch.answer : null, expiry, chatId, t, force ? 1 : 0).first();

    if (!claimed) {
      const s = await D1.prepare('SELECT verify_locked_until FROM user_states WHERE chat_id = ?').bind(chatId).first();
      if (s && s.verify_locked_until > t) {
        const mins = Math.max(1, Math.ceil((s.verify_locked_until - t) / 60));
        await sendMessageToUser(chatId, `验证失败次数过多，请 ${mins} 分钟后再试。`);
        return 'locked';
      }
      return 'pending';
    }

    if (claimed.last_verification_message_id) await deleteMessage(chatId, claimed.last_verification_message_id);

    let msgText, markup;
    if (USE_TURNSTILE) {
      msgText = '请先点击下方按钮，在网页中完成人机验证（5 分钟内有效）。完成后即可直接发送消息。';
      markup = { inline_keyboard: [[{ text: '🔐 点击进行人机验证', url: `${BASE_URL || origin}/verify?t=${token}` }]] };
    } else {
      msgText = `请先完成验证后再发送消息。\n请计算：${ch.question} = ?（点击下方按钮完成验证）`;
      // callback_data 只含一次性 token 与所选值，不含对错信息；答案只存在服务端
      markup = { inline_keyboard: [ch.options.map(o => ({ text: String(o), callback_data: `v:${token}:${o}` }))] };
    }
    const r = await sendMessageToUser(chatId, msgText, { reply_markup: markup });
    if (r.ok) {
      await D1.prepare('UPDATE user_states SET last_verification_message_id = ? WHERE chat_id = ? AND verify_token = ?')
        .bind(String(r.result.message_id), chatId, token).run();
      return 'issued';
    }
    // 发送失败：释放占位，允许用户下次重试
    await D1.prepare('UPDATE user_states SET verify_token = NULL, verification_code = NULL, code_expiry = NULL, is_verifying = 0 WHERE chat_id = ? AND verify_token = ?').bind(chatId, token).run();
    console.error('send challenge failed:', r.description);
    return 'error';
  }

  async function markVerified(chatId) {
    await D1.batch([
      D1.prepare(
        `UPDATE user_states SET is_verified = 1, verified_expiry = ?, verification_code = NULL, code_expiry = NULL, verify_token = NULL,
         verify_attempts = 0, verify_locked_until = NULL, last_verification_message_id = NULL, is_first_verification = 0, is_verifying = 0
         WHERE chat_id = ?`
      ).bind(nowSec() + VERIFIED_TTL, chatId),
      D1.prepare('UPDATE message_rates SET message_count = 0, window_start = ? WHERE chat_id = ?').bind(nowMs(), chatId)
    ]);
  }

  async function onVerified(chatId) {
    const raw = (await getSetting('user_raw_enabled')) === 'true';
    await sendMessageToUser(chatId, `✅ 验证成功！${raw ? '\n' + START_TEXT : ''}\n你好，欢迎使用私聊机器人，现在可以发送消息了。`);
    const info = await getUserInfo(chatId);
    await getOrCreateTopic(chatId, info);
  }

  // 数学题回调（未启用 Turnstile 时）
  async function handleVerifyCallback(cb) {
    const chatId = String(cb.message?.chat?.id ?? '');
    const msgId = cb.message?.message_id;
    const parts = (cb.data || '').split(':');
    let answered = false;
    const ack = async (t, alert) => { answered = true; await answerCb(cb.id, t, alert); };
    try {
      if (USE_TURNSTILE) {
        await ack('验证方式已更新，请重新发送消息获取新验证', true);
        if (chatId && msgId) await deleteMessage(chatId, msgId);
        return;
      }
      if (!chatId || String(cb.from?.id ?? '') !== chatId || parts.length !== 3 || !/^[a-f0-9]{32}$/.test(parts[1]) || !/^-?\d{1,6}$/.test(parts[2])) {
        await ack(); return;
      }
      const [, token, value] = parts;

      // 原子"消费"：同一个 token 只有一次点击能拿到答案，并发点击多个选项无法穷举
      const row = await D1.prepare(
        `UPDATE user_states SET verify_token = NULL WHERE chat_id = ?1 AND verify_token = ?2 AND code_expiry > ?3 AND verification_code IS NOT NULL
         RETURNING verification_code, verify_attempts`
      ).bind(chatId, token, nowSec()).first();

      if (!row) {
        const cur = await D1.prepare('SELECT verify_token, code_expiry, is_verified, verified_expiry FROM user_states WHERE chat_id = ?').bind(chatId).first();
        if (cur && cur.is_verified && cur.verified_expiry > nowSec()) { await ack('您已通过验证'); await deleteMessage(chatId, msgId); return; }
        if (cur && cur.verify_token && cur.code_expiry > nowSec()) { await ack('该验证已失效，请使用最新的验证消息', true); await deleteMessage(chatId, msgId); return; }
        await ack('验证已过期，已为您发送新的验证');
        await deleteMessage(chatId, msgId);
        await issueChallenge(chatId);
        return;
      }

      if (value === row.verification_code) {
        await ack('✅ 验证成功');
        await deleteMessage(chatId, msgId);
        await markVerified(chatId);
        await onVerified(chatId);
        return;
      }

      const fails = (Number(row.verify_attempts) || 0) + 1;
      await deleteMessage(chatId, msgId);
      if (fails >= MAX_FAILS) {
        await D1.prepare('UPDATE user_states SET verify_attempts = 0, verify_locked_until = ?, is_verifying = 0, verification_code = NULL, code_expiry = NULL WHERE chat_id = ?')
          .bind(nowSec() + FAIL_LOCK_SECONDS, chatId).run();
        await ack('答错次数过多，请稍后再试', true);
        await sendMessageToUser(chatId, `验证失败次数过多，请 ${FAIL_LOCK_SECONDS / 60} 分钟后再试。`);
        return;
      }
      await D1.prepare('UPDATE user_states SET verify_attempts = ? WHERE chat_id = ?').bind(fails, chatId).run();
      await ack(`答案错误，还可尝试 ${MAX_FAILS - fails} 次`);
      await issueChallenge(chatId);
    } finally {
      if (!answered) await answerCb(cb.id);     // 保证按钮不会一直转圈（issue #5/#11）
    }
  }

  // ───────────────────────── Turnstile 网页验证 ─────────────────────────
  function htmlResponse(body, status = 200) {
    return new Response(`<!doctype html><html><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>人机验证</title><style>body{font-family:system-ui,sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0;background:#f5f6f8}
.card{background:#fff;padding:32px;border-radius:12px;box-shadow:0 2px 12px rgba(0,0,0,.1);text-align:center;max-width:90vw}
button{margin-top:16px;padding:10px 24px;border:0;border-radius:8px;background:#2481cc;color:#fff;font-size:16px;cursor:pointer}</style></head>
<body><div class="card">${body}</div></body></html>`, {
      status,
      headers: {
        'Content-Type': 'text/html; charset=utf-8',
        'Cache-Control': 'no-store',
        'Referrer-Policy': 'no-referrer',
        'X-Content-Type-Options': 'nosniff',
        'X-Frame-Options': 'DENY',
        'Content-Security-Policy': "frame-ancestors 'none'"
      }
    });
  }

  async function handleTurnstilePage(u) {
    const token = u.searchParams.get('t') || '';
    if (!/^[a-f0-9]{32}$/.test(token)) return htmlResponse('<p>链接无效。</p>', 400);
    const row = await D1.prepare('SELECT chat_id FROM user_states WHERE verify_token = ? AND code_expiry > ?').bind(token, nowSec()).first();
    if (!row) return htmlResponse('<p>验证链接已失效，请回到 Telegram 重新发送消息获取新的验证。</p>', 410);
    return htmlResponse(`<h3>请完成人机验证</h3>
<form id="f" method="POST" action="/verify" onsubmit="if(window._s)return false;window._s=true;"><input type="hidden" name="t" value="${escapeHtml(token)}">
<div class="cf-turnstile" data-sitekey="${escapeHtml(TURNSTILE_SITE_KEY)}" data-callback="ctt_done"></div>
<p id="err" style="display:none;color:#c00;font-size:14px">验证组件加载失败，请检查网络或关闭广告拦截后刷新重试。</p>
<button type="submit">提交</button></form>
<script>function ctt_done(){var f=document.getElementById('f');if(!window._s&&f){window._s=true;f.submit();}}</script>
<script src="https://challenges.cloudflare.com/turnstile/v0/api.js" async defer onerror="document.getElementById('err').style.display='block'"></script>`);
  }

  async function handleTurnstilePost(req) {
    let form;
    try { form = await req.formData(); } catch (_) { return htmlResponse('<p>请求无效。</p>', 400); }
    const token = String(form.get('t') || '');
    const response = String(form.get('cf-turnstile-response') || '');
    if (!/^[a-f0-9]{32}$/.test(token)) return htmlResponse('<p>链接无效。</p>', 400);
    const retryLink = `<p><a href="/verify?t=${escapeHtml(token)}">点击重新验证</a></p>`;
    if (!response) return htmlResponse(`<p>请先完成人机验证再提交。</p>${retryLink}`, 400);

    // 先确认 token 仍然有效（不消费），避免对无效 token 调用 siteverify
    const live = await D1.prepare('SELECT chat_id FROM user_states WHERE verify_token = ? AND code_expiry > ?').bind(token, nowSec()).first();
    if (!live) return htmlResponse('<p>验证链接已失效或已使用。若 Telegram 中已收到「验证成功」提示，直接返回聊天即可；否则请重新发送消息获取新链接。</p>', 410);

    const body = new URLSearchParams({ secret: TURNSTILE_SECRET, response, idempotency_key: crypto.randomUUID() });
    const ip = req.headers.get('CF-Connecting-IP');
    if (ip) body.set('remoteip', ip);
    let result;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    try {
      const r = await fetch('https://challenges.cloudflare.com/turnstile/v0/siteverify', { method: 'POST', body, signal: controller.signal });
      result = await r.json();
    } catch (_) {
      return htmlResponse(`<p>验证服务暂时不可用，请稍后重试。</p>${retryLink}`, 503);
    } finally {
      clearTimeout(timer);
    }
    if (!result || !result.success) return htmlResponse(`<p>验证失败，请重试。</p>${retryLink}`, 403);

    // 原子消费 token：并发重复提交只有一个成功
    const row = await D1.prepare(
      'UPDATE user_states SET verify_token = NULL WHERE verify_token = ? AND code_expiry > ? RETURNING chat_id, last_verification_message_id'
    ).bind(token, nowSec()).first();
    if (!row) return htmlResponse('<p>验证链接已失效或已使用。若 Telegram 中已收到「验证成功」提示，直接返回聊天即可；否则请重新发送消息获取新链接。</p>', 410);

    await markVerified(row.chat_id);
    bg((async () => {
      await deleteMessage(row.chat_id, row.last_verification_message_id);
      await onVerified(row.chat_id);
    })());
    return htmlResponse('<h3>✅ 验证成功</h3><p>请回到 Telegram 发送消息。</p>');
  }

  // ───────────────────────── 回调（按钮） ─────────────────────────
  async function onCallbackQuery(cb) {
    if (!cb?.id) return;
    const data = cb.data || '';
    if (data.startsWith('v:')) { await handleVerifyCallback(cb); return; }

    // 其余均为管理员面板操作，只接受来自后台群组的回调
    const chatId = String(cb.message?.chat?.id ?? '');
    if (chatId !== GROUP_ID) { await answerCb(cb.id); return; }
    const topicId = cb.message.message_thread_id;
    const messageId = cb.message.message_id;

    const m = data.match(/^(toggle_verification|toggle_user_raw|check_blocklist|unblock|block|delete_user)_(-?\d+)$/);
    if (!m) { await answerCb(cb.id, '未知操作'); return; }
    const [, action, privateChatId] = m;

    if (!(await checkIfAdmin(cb.from?.id))) { await answerCb(cb.id, '只有管理员可以使用此功能', true); return; }
    await answerCb(cb.id);
    if (!topicId) return;

    if (action === 'block') {
      await D1.prepare('INSERT INTO user_states (chat_id, is_blocked) VALUES (?, 1) ON CONFLICT(chat_id) DO UPDATE SET is_blocked = 1').bind(privateChatId).run();
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 已被拉黑，消息将不再转发。`);
    } else if (action === 'unblock') {
      await D1.prepare('INSERT INTO user_states (chat_id, is_blocked, is_first_verification) VALUES (?, 0, 1) ON CONFLICT(chat_id) DO UPDATE SET is_blocked = 0, is_first_verification = 1, verify_locked_until = NULL, verify_attempts = 0').bind(privateChatId).run();
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 已解除拉黑，消息将继续转发。`);
    } else if (action === 'toggle_verification') {
      const next = (await getSetting('verification_enabled')) === 'false';
      await setSetting('verification_enabled', String(next));
      await sendMessageToTopic(topicId, `验证码功能已${next ? '开启' : '关闭'}。`);
    } else if (action === 'check_blocklist') {
      const rows = await D1.prepare('SELECT chat_id FROM user_states WHERE is_blocked = 1').all();
      const all = rows.results.map(r => r.chat_id);
      const list = !all.length
        ? '当前没有被拉黑的用户。'
        : all.length <= 250
          ? all.join('\n')
          : `${all.slice(0, 250).join('\n')}\n...（共 ${all.length} 人，仅显示前 250 人）`;
      await sendMessageToTopic(topicId, `黑名单列表：\n${list}`);
    } else if (action === 'toggle_user_raw') {
      const next = (await getSetting('user_raw_enabled')) !== 'true';
      await setSetting('user_raw_enabled', String(next));
      await sendMessageToTopic(topicId, `用户端项目链接已${next ? '开启' : '关闭'}。`);
    } else if (action === 'delete_user') {
      await deleteUserData(privateChatId);
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 的状态、消息记录和话题映射已删除，用户需重新发起会话。`);
    }
    await sendAdminPanel(topicId, privateChatId, messageId);
  }

  async function checkIfAdmin(userId) {
    if (!userId) return false;
    const key = String(userId);
    const cached = adminCache.get(key);
    if (cached && cached.exp > nowMs()) return cached.ok;
    const data = await tg('getChatMember', { chat_id: GROUP_ID, user_id: userId });
    if (!data.ok) return false;                      // API 出错时不缓存
    const ok = data.result.status === 'administrator' || data.result.status === 'creator';
    adminCache.set(key, { ok, exp: nowMs() + (ok ? 60000 : 10000) });
    return ok;
  }

  async function sendAdminPanel(topicId, privateChatId, messageId) {
    const verificationEnabled = (await getSetting('verification_enabled')) !== 'false';
    const userRawEnabled = (await getSetting('user_raw_enabled')) === 'true';
    const buttons = [
      [{ text: '拉黑用户', callback_data: `block_${privateChatId}` }, { text: '解除拉黑', callback_data: `unblock_${privateChatId}` }],
      [{ text: verificationEnabled ? '关闭验证码' : '开启验证码', callback_data: `toggle_verification_${privateChatId}` }, { text: '查询黑名单', callback_data: `check_blocklist_${privateChatId}` }],
      [{ text: userRawEnabled ? '关闭用户Raw' : '开启用户Raw', callback_data: `toggle_user_raw_${privateChatId}` }, { text: 'GitHub项目', url: REPO_URL }],
      [{ text: '删除用户', callback_data: `delete_user_${privateChatId}` }]
    ];
    await sendMessageToTopic(topicId, '管理员面板：请选择操作', { reply_markup: { inline_keyboard: buttons } });
    await deleteMessage(GROUP_ID, messageId);
  }

  return { handleRequest, maintenance };
}
