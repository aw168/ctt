/**
 * CFTeleTrans (CTT) v2.0.0 - Telegram 私聊消息分组转发机器人 (Cloudflare Workers / Pages + D1)
 * 项目主页: https://github.com/iawooo/ctt
 *
 * ───────────────────────── 环境变量说明 (Workers: 设置 > 变量和机密) ─────────────────────────
 *   BOT_TOKEN_ENV                [必填] Telegram Bot Token (形如 123456789:AAH...)
 *   GROUP_ID_ENV                 [必填] 后台话题超级群组 ID (形如 -100xxxxxxxxxx，需开启话题功能并将机器人设为管理员)
 *   D1                           [必填] Cloudflare D1 数据库绑定 (绑定变量名必须大写 D1)
 *
 *   MAX_MESSAGES_PER_MINUTE_ENV  [可选] 单用户每分钟最大消息数，默认 40
 *   VERIFY_MODE_ENV              [可选] 默认验证模式: image (内置图形验证码，默认) | button (多题型按钮) | turnstile (Turnstile 网页验证)
 *                                       注：若同时配置了下方两个 Turnstile 密钥且未指定 VERIFY_MODE_ENV，则自动优先使用 turnstile；
 *                                       未配置 Turnstile 时默认启用零配置 SVG 图形验证码；管理员也可随时在群话题发送 /admin 一键切换。
 *   TURNSTILE_SITE_KEY_ENV       [可选] Cloudflare Turnstile Site Key  ┐ 两个同时配置即可启用 Turnstile 人机验证
 *   TURNSTILE_SECRET_KEY_ENV     [可选] Cloudflare Turnstile Secret Key ┘ (强烈推荐，彻底拦截脚本广告号)
 *   VERIFY_TTL_HOURS_ENV         [可选] 验证通过后的记忆时长(小时)，默认 0 = 永久记忆免重复验证（除非触发刷屏频率限制或管理员重置）
 *   STRANGER_GATE_ENV            [可选] 陌生新访客门禁模式: smart (默认，疑似广告进 General 点同意才放行) | strict (所有新访客首信均需在 General 点同意) | auto_only (仅自动拦截高危广告)
 *   WEBHOOK_SECRET_ENV           [可选] 自定义 Webhook secret_token；不填则基于 BOT_TOKEN 自动派生高强度密钥
 *   ADMIN_KEY_ENV                [可选] 管理维护接口密钥；配置后访问 /registerWebhook、/unRegisterWebhook、/checkTables 需带 ?key=密钥
 *                                       不配置时 /registerWebhook 与 /checkTables 可直接访问（兼容 1.x），/unRegisterWebhook 需页面确认
 *   TOPIC_TTL_DAYS_ENV           [可选] 话题超过多少天无消息后自动清理删除，默认 0 (不自动删除)
 *   BASE_URL_ENV                 [可选] 固定外部访问域名 (如 https://bot.example.com)，绑定自定义域名时建议填写
 *   START_MESSAGE_ENV            [可选] 自定义验证通过 /start 顶部欢迎说明文本（优先于远程 start.md）
 *   NOTIFICATION_MESSAGE_ENV     [可选] 自定义新建话题置顶消息底部说明文本（优先于远程 notification.md）
 *   DISABLE_UPDATE_CHECK_ENV     [可选] 设为 true 时关闭首页 GitHub 最新版本检查
 *
 * ───────────────────────── 部署与无损升级说明 ─────────────────────────
 *   1. 首次部署：绑定 D1 并填好 BOT_TOKEN_ENV、GROUP_ID_ENV 后，浏览器打开一次 Worker 域名（或 /registerWebhook）即可自动建表并绑定 Webhook。
 *   2. 老版本升级：直接用本文件全选覆盖旧的 _worker.js 点击部署即可，1.x 原有用户状态、黑名单、话题映射均自动无损升级保留。
 */

const VERSION = '2.0.0';
const GITHUB_REPO = 'iawooo/ctt';
const REPO_URL = `https://github.com/${GITHUB_REPO}`;

// ───────────────────────── 核心运行参数 ─────────────────────────
const PERMANENT_VERIFIED_TTL_SECONDS = 100 * 365 * 86400; // 默认永久记忆验证状态（100年），除非触发频繁刷屏限制或管理员重置
const CHALLENGE_TTL_SECONDS = 300;            // 单次验证挑战有效期：5 分钟
const MAX_VERIFY_FAILS = 3;                   // 连续验证错误次数上限：3 次
const FAIL_LOCK_SECONDS = 600;                // 连续答错后的冷却封禁时长：10 分钟
const START_RATE_WINDOW_MS = 5 * 60 * 1000;   // 已验证用户 /start 频率限制窗口：5 分钟
const RATE_WINDOW_MS = 60 * 1000;             // 普通消息频率限制窗口：1 分钟
const UNVERIFIED_MAX_PER_MIN = 10;            // 未验证用户每分钟最大交互上限，超出后静默丢弃防刷额度
const PROBE_INTERVAL_SECONDS = 120;           // 媒体/复制类消息的话题存活探针最小间隔：120 秒
const MAINTENANCE_INTERVAL_MS = 3600 * 1000;  // 自动清理维护任务执行间隔：1 小时
const RAW_CACHE_TTL_MS = 30 * 60 * 1000;      // 远程 start.md / notification.md 内存缓存时间：30 分钟
const MAX_WEBHOOK_BODY_BYTES = 1024 * 1024;   // Webhook 最大请求体：1 MB
const MAX_FORM_BODY_BYTES = 64 * 1024;        // 验证表单最大请求体：64 KB
const ADS_SCAN_BATCH_SIZE = 18;               // 单次智能扫描话题批大小（严格控制在 CF Workers 50 子请求限额以内）
const ADS_DELETE_BATCH_SIZE = 22;             // 单次批量清理删除话题批大小（严格控制在 CF Workers 50 子请求限额以内）
const SUSPECT_IDLE_SECONDS = 24 * 3600;       // 疑似“单次群发即走”历史潜伏广告的静默阈值：24 小时

// 远程 Raw 地址（兼容 1.x 动态说明，带严格超时与本地兜底，绝不阻塞主流程）
const RAW_START_URL = 'https://raw.githubusercontent.com/iawooo/ctt/refs/heads/main/CFTeleTrans/start.md';
const RAW_NOTIFICATION_URL = 'https://raw.githubusercontent.com/iawooo/ctt/refs/heads/main/CFTeleTrans/notification.md';

const DEFAULT_START_TEXT =
  `本机器人项目地址：\n${REPO_URL}\n\n欢迎 fork，留下你的 star 再走吧！`;

const DEFAULT_NOTIFICATION_TEXT =
  '🛡️管理员面板按钮功能说明\n' +
  '=================\n' +
  '⚙️在本话题发送 /admin 打开管理面板；在主话题(General)或任意话题发送 /clean_ads 打开智能历史广告清理中心！\n' +
  '⌨️快捷命令：/clean_ads、/keep、/status、/block、/unblock、/verify_user、/reset_user <ID>\n\n' +
  '--- 🔘按钮功能 ---\n' +
  '➡️拉黑 / 拉黑并删话题：屏蔽该用户或一键连同垃圾话题直接删除\n' +
  '➡️智能清理广告：自动扫描并批量清理历史广告、注销死号与群发残留话题\n' +
  '➡️开关验证码 / 切换模式：内置图形验证码(默认) / 多题型按钮 / Turnstile\n' +
  '➡️设为信任用户：永久加白保护，不被广告清理误删\n' +
  '➡️查询黑名单 / 开关用户Raw / 删除用户';

// Telegram 服务类通知字段（不作为聊天内容转发）
const SERVICE_KEYS = [
  'forum_topic_created', 'forum_topic_edited', 'forum_topic_closed', 'forum_topic_reopened',
  'general_forum_topic_hidden', 'general_forum_topic_unhidden', 'pinned_message',
  'new_chat_members', 'left_chat_member', 'new_chat_title', 'new_chat_photo', 'delete_chat_photo',
  'group_chat_created', 'supergroup_chat_created', 'channel_chat_created',
  'message_auto_delete_timer_changed', 'migrate_to_chat_id', 'migrate_from_chat_id',
  'write_access_allowed', 'video_chat_scheduled', 'video_chat_started', 'video_chat_ended',
  'video_chat_participants_invited', 'chat_background_set', 'boost_added',
  'giveaway_created', 'giveaway', 'giveaway_winners', 'giveaway_completed',
  'successful_payment', 'refunded_payment', 'users_shared', 'chat_shared'
];

// Telegram 有效用户内容字段（至少命中其一才转发）
const CONTENT_KEYS = [
  'text', 'caption', 'photo', 'video', 'audio', 'voice', 'document', 'sticker',
  'animation', 'video_note', 'contact', 'location', 'venue', 'poll', 'dice',
  'game', 'story', 'paid_media', 'invoice'
];

// ───────────────────────── D1 数据库表结构定义 ─────────────────────────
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
    verify_locked_until: 'INTEGER',
    is_trusted: 'INTEGER DEFAULT 0',
    approval_status: 'TEXT',
    held_msg_id: 'TEXT',
    held_text: 'TEXT',
    held_reason: 'TEXT',
    review_msg_id: 'TEXT'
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
    verified_at: 'INTEGER',
    admin_replied: 'INTEGER DEFAULT 0',
    user_msg_count: 'INTEGER DEFAULT 0',
    last_msg_preview: 'TEXT',
    nickname_snapshot: 'TEXT',
    spam_score: 'INTEGER DEFAULT 0',
    spam_reason: 'TEXT',
    scanned_at: 'INTEGER'
  },
  settings: {
    key: 'TEXT PRIMARY KEY',
    value: 'TEXT'
  },
  processed_updates: {
    update_id: 'INTEGER PRIMARY KEY',
    created_at: 'INTEGER'
  },
  locks: {
    name: 'TEXT PRIMARY KEY',
    owner: 'TEXT',
    expires_at: 'INTEGER'
  }
};

// 自动计算表结构指纹：当 SCHEMA 变化时自动触发建表/补列，平时冷启动只需 1 次轻量查询
const SCHEMA_VERSION = (() => {
  let hash = 5381;
  const serialized = JSON.stringify(SCHEMA);
  for (let i = 0; i < serialized.length; i++) {
    hash = ((hash << 5) + hash + serialized.charCodeAt(i)) >>> 0;
  }
  return 'v' + hash.toString(16);
})();

// ───────────────────────── 带容量上限与过期时间的 LRU 缓存 ─────────────────────────
class TTLCache {
  constructor(maxSize) {
    this.maxSize = maxSize;
    this.cache = new Map();
  }

  get(key) {
    const entry = this.cache.get(key);
    if (!entry) return undefined;
    if (entry.exp <= Date.now()) {
      this.cache.delete(key);
      return undefined;
    }
    this.cache.delete(key);
    this.cache.set(key, entry);
    return entry.val;
  }

  set(key, val, ttlMs) {
    this.cache.delete(key);
    if (this.cache.size >= this.maxSize) {
      const now = Date.now();
      for (const [k, v] of this.cache) {
        if (v.exp <= now) this.cache.delete(k);
        if (this.cache.size < this.maxSize) break;
      }
      if (this.cache.size >= this.maxSize) {
        const oldestKey = this.cache.keys().next().value;
        if (oldestKey !== undefined) this.cache.delete(oldestKey);
      }
    }
    this.cache.set(key, { val, exp: Date.now() + ttlMs });
  }

  delete(key) {
    this.cache.delete(key);
  }

  clear() {
    this.cache.clear();
  }
}

// 模块级只读辅助缓存（所有核心业务状态如验证、黑名单、话题映射、限流计数均严格以 D1 为准，确保多实例强一致）
const userInfoCache = new TTLCache(1000);
const adminStatusCache = new TTLCache(256);
const rawContentCache = new TTLCache(16);

let schemaInitPromise = null;
let forceSchemaRepair = false;
let updateCheckCache = { exp: 0, text: '' };
let webhookSetupState = { key: null, promise: null };
let lastWebhookAutoFixMs = 0;
let lastMaintenanceMs = 0;
let homeDiagCache = { key: null, exp: 0, report: null };
let routingThreadCheckEnabled = true;

// ───────────────────────── 基础工具与密码学安全随机函数 ─────────────────────────
const nowMs = () => Date.now();
const nowSec = () => Math.floor(Date.now() / 1000);
const sleep = (ms) => new Promise((resolve) => setTimeout(resolve, ms));

// 兼容 1.x 旧版 D1 中可能存储的 BOOLEAN (0/1, true/false, 'true'/'false')
function asBool(val) {
  if (val === true || val === 1 || val === '1') return true;
  if (typeof val === 'string' && val.trim().toLowerCase() === 'true') return true;
  return false;
}

// 使用 Web Crypto CSPRNG + 拒绝采样生成无模偏差的随机整数 [min, max]
function randInt(min, max) {
  const range = max - min + 1;
  if (range <= 1) return min;
  const limit = Math.floor(0x100000000 / range) * range;
  const buf = new Uint32Array(1);
  do {
    crypto.getRandomValues(buf);
  } while (buf[0] >= limit);
  return min + (buf[0] % range);
}

function randHex(byteLen) {
  const buf = new Uint8Array(byteLen);
  crypto.getRandomValues(buf);
  let out = '';
  for (let i = 0; i < buf.length; i++) {
    out += buf[i].toString(16).padStart(2, '0');
  }
  return out;
}

function shuffle(arr) {
  for (let i = arr.length - 1; i > 0; i--) {
    const j = randInt(0, i);
    const tmp = arr[i];
    arr[i] = arr[j];
    arr[j] = tmp;
  }
  return arr;
}

async function sha256Hex(input) {
  const digest = await crypto.subtle.digest('SHA-256', new TextEncoder().encode(String(input)));
  return Array.from(new Uint8Array(digest), (b) => b.toString(16).padStart(2, '0')).join('');
}

// 常量时间字符串比对，防止时序侧信道攻击
function timingSafeEqual(a, b) {
  if (typeof a !== 'string' || typeof b !== 'string') return false;
  const len = Math.max(a.length, b.length);
  let diff = a.length ^ b.length;
  for (let i = 0; i < len; i++) {
    diff |= (a.charCodeAt(i) || 0) ^ (b.charCodeAt(i) || 0);
  }
  return diff === 0;
}

function compareVersions(a, b) {
  const pa = String(a).split('.').map((n) => parseInt(n, 10) || 0);
  const pb = String(b).split('.').map((n) => parseInt(n, 10) || 0);
  const maxLen = Math.max(pa.length, pb.length);
  for (let i = 0; i < maxLen; i++) {
    const diff = (pa[i] || 0) - (pb[i] || 0);
    if (diff !== 0) return diff > 0 ? 1 : -1;
  }
  return 0;
}

// 按 Unicode 码点安全截断，绝不切碎 Emoji 代理对
function sliceCodePoints(str, maxPoints) {
  return Array.from(String(str || '')).slice(0, maxPoints).join('');
}

// 清理不可见字符与控制字符，生成合法的 Telegram 话题标题 (1~120 码点)
function sanitizeTopicTitle(raw, fallback) {
  const cleaned = String(raw || '')
    .replace(/[\u0000-\u001F\u007F-\u009F\u200B-\u200F\u202A-\u202E\u2060-\u206F\uFEFF\u3164\u2800]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  const sliced = sliceCodePoints(cleaned, 120).trim();
  return sliced || fallback;
}

function sanitizePreviewText(raw, maxPoints = 24) {
  const cleaned = String(raw || '')
    .replace(/[\u0000-\u001F\u007F-\u009F]+/g, ' ')
    .replace(/\s+/g, ' ')
    .trim();
  if (!cleaned) return '';
  const points = Array.from(cleaned);
  return points.length > maxPoints ? points.slice(0, maxPoints).join('') + '…' : cleaned;
}

function escapeHtml(str) {
  return String(str ?? '').replace(/[&<>"']/g, (ch) => ({
    '&': '&amp;',
    '<': '&lt;',
    '>': '&gt;',
    '"': '&quot;',
    "'": '&#39;'
  }[ch]));
}

// 识别 Cloudflare 在线代码编辑器预览沙箱或非 HTTPS 本地调试请求，避免将临时预览域名误注册为正式 Webhook
function isEphemeralPreviewOrigin(originStr, request) {
  if (!originStr || !originStr.startsWith('https://')) return true;
  if (request && (request.headers.has('cf-ew-preview-server') || request.headers.get('x-cf-preview') === '1')) {
    return true;
  }
  try {
    const host = new URL(originStr).hostname.toLowerCase();
    if (host === 'localhost' || host === '127.0.0.1' || host.endsWith('.cloudflareworkers.com')) {
      return true;
    }
    return false;
  } catch (_) {
    return true;
  }
}

// 域名优先级：自定义域名 (3) > 正式 workers.dev / pages.dev (2) > Pages 分支预览域名 (1) > 无效/临时域名 (0)
function domainRank(originStr) {
  if (!originStr || !originStr.startsWith('https://')) return 0;
  try {
    const host = new URL(originStr).hostname.toLowerCase();
    if (host.endsWith('.cloudflareworkers.com') || host === 'localhost' || host === '127.0.0.1') return 0;
    if (host.endsWith('.pages.dev') && host.split('.').length > 3) return 1;
    if (host.endsWith('.workers.dev') || host.endsWith('.pages.dev')) return 2;
    return 3;
  } catch (_) {
    return 0;
  }
}

function extractWebhookOrigin(webhookUrl) {
  if (!webhookUrl || typeof webhookUrl !== 'string' || !webhookUrl.startsWith('https://')) return null;
  try {
    return new URL(webhookUrl).origin;
  } catch (_) {
    return null;
  }
}

// ───────────────────────── 多题型人机验证与内置 SVG 图形验证码引擎 ─────────────────────────
const CN_DIGITS = ['零', '一', '二', '三', '四', '五', '六', '七', '八', '九', '十'];

function toChineseNumber(n) {
  if (n <= 10) return CN_DIGITS[n];
  if (n < 20) return '十' + (n % 10 === 0 ? '' : CN_DIGITS[n % 10]);
  const tens = Math.floor(n / 10);
  const ones = n % 10;
  return CN_DIGITS[tens] + '十' + (ones === 0 ? '' : CN_DIGITS[ones]);
}

function buildNumericDistractors(answer, count = 4) {
  const set = new Set([answer]);
  // 加入一个同个位数的干扰项，防止尾数猜测
  const sameUnitOffset = (randInt(1, 3) * 10) * (randInt(0, 1) === 1 ? 1 : -1);
  if (answer + sameUnitOffset > 0 || answer < 0) {
    set.add(answer + sameUnitOffset);
  }
  while (set.size < count) {
    const delta = randInt(1, 15) * (randInt(0, 1) === 1 ? 1 : -1);
    const candidate = answer + delta;
    if (candidate !== answer) set.add(candidate);
  }
  return shuffle(Array.from(set).slice(0, count)).map(String);
}

/**
 * 生成防脚本破解的多题型 Telegram 按钮验证题：
 * 包含两位数乘加混合运算、中文数字运算、数组极值逻辑筛选、水果图形计数四大类，
 * 彻底挫败针对单一 `num1 + num2` 正则匹配的群发广告脚本。
 */
function buildHumanChallenge() {
  const kind = randInt(0, 3);

  if (kind === 0) {
    // 题型 1：两位数混合乘加/乘减运算
    const a = randInt(6, 19);
    const b = randInt(6, 19);
    const c = randInt(10, 89);
    const isSub = randInt(0, 1) === 1;
    const answer = isSub ? a * b - c : a * b + c;
    const options = buildNumericDistractors(answer, 4);
    return {
      prompt: `请计算：${a} × ${b} ${isSub ? '−' : '+'} ${c} = ?`,
      options,
      correctIndex: options.indexOf(String(answer)),
      answerText: String(answer)
    };
  }

  if (kind === 1) {
    // 题型 2：中文数字混合运算（防阿拉伯数字正则提取）
    const a = randInt(6, 16);
    const b = randInt(3, 9);
    const c = randInt(5, 25);
    const isSub = randInt(0, 1) === 1;
    const answer = isSub ? a * b - c : a * b + c;
    const options = buildNumericDistractors(answer, 4);
    return {
      prompt: `请计算中文算式：${toChineseNumber(a)} × ${toChineseNumber(b)} ${isSub ? '减去' : '加上'} ${toChineseNumber(c)} 等于多少？`,
      options,
      correctIndex: options.indexOf(String(answer)),
      answerText: String(answer)
    };
  }

  if (kind === 2) {
    // 题型 3：数字大小逻辑比对
    const pool = new Set();
    while (pool.size < 4) {
      pool.add(randInt(15, 98));
    }
    const nums = Array.from(pool);
    const findMax = randInt(0, 1) === 1;
    const target = findMax ? Math.max(...nums) : Math.min(...nums);
    const displayList = nums.join('、');
    const options = shuffle(nums.map(String));
    return {
      prompt: `请在「${displayList}」这四个数中，选出【${findMax ? '最大' : '最小'}】的一个：`,
      options,
      correctIndex: options.indexOf(String(target)),
      answerText: String(target)
    };
  }

  // 题型 4：Emoji 图标分类计数
  const targets = [
    { icon: '🍎', name: '红苹果 🍎' },
    { icon: '⭐', name: '星星 ⭐' },
    { icon: '🍀', name: '四叶草 🍀' },
    { icon: '💎', name: '钻石 💎' }
  ];
  const fillers = ['🍊', '🍋', '🍇', '🍉', '🎈', '🌙', '🔔'];
  const chosen = targets[randInt(0, targets.length - 1)];
  const targetCount = randInt(2, 5);
  const totalLen = 8;
  const seq = [];
  for (let i = 0; i < targetCount; i++) seq.push(chosen.icon);
  while (seq.length < totalLen) {
    seq.push(fillers[randInt(0, fillers.length - 1)]);
  }
  shuffle(seq);
  const optionNums = shuffle([2, 3, 4, 5]);
  const options = optionNums.map((n) => `${n} 个`);
  const answerText = `${targetCount} 个`;
  return {
    prompt: `请数一数下方共有几个${chosen.name}？\n${seq.join(' ')}`,
    options,
    correctIndex: options.indexOf(answerText),
    answerText
  };
}

// 生成无易混字符 (去除 0/O/1/I/L) 的图形验证码文本
const CAPTCHA_ALPHABET = '23456789ABCDEFGHJKMNPQRSTUVWXYZ';

function generateCaptchaCode(length = 5) {
  let code = '';
  for (let i = 0; i < length; i++) {
    code += CAPTCHA_ALPHABET[randInt(0, CAPTCHA_ALPHABET.length - 1)];
  }
  return code;
}

// 内置 31 字符纯矢量笔画字库 (0..10 x 0..14 网格)：生成纯 <path> 曲线轮廓，HTML/SVG 源码中零 <text> 明文泄露，防正则扒取与基础 OCR
const VECTOR_GLYPH_STROKES = {
  '2': [[1, 3, 3, 0, 8, 0, 10, 3, 10, 6, 0, 14, 10, 14]],
  '3': [[1, 2, 3, 0, 8, 0, 10, 3, 8, 7, 4, 7], [8, 7, 10, 10, 8, 14, 3, 14, 1, 12]],
  '4': [[8, 14, 8, 0, 0, 10, 10, 10]],
  '5': [[10, 0, 1, 0, 1, 6, 7, 6, 10, 9, 8, 14, 2, 14, 0, 12]],
  '6': [[9, 2, 6, 0, 2, 2, 0, 7, 2, 14, 8, 14, 10, 10, 8, 7, 1, 7]],
  '7': [[0, 0, 10, 0, 4, 14]],
  '8': [[3, 7, 1, 4, 3, 0, 7, 0, 9, 4, 7, 7, 3, 7, 0, 10, 2, 14, 8, 14, 10, 10, 7, 7]],
  '9': [[9, 7, 2, 7, 0, 4, 2, 0, 8, 0, 10, 5, 8, 12, 4, 14, 1, 13]],
  'A': [[0, 14, 5, 0, 10, 14], [2, 9, 8, 9]],
  'B': [[1, 0, 1, 14], [1, 0, 7, 0, 9, 3, 7, 7, 1, 7], [7, 7, 10, 10, 8, 14, 1, 14]],
  'C': [[10, 3, 7, 0, 3, 0, 0, 4, 0, 10, 3, 14, 7, 14, 10, 11]],
  'D': [[1, 0, 1, 14], [1, 0, 6, 0, 10, 4, 10, 10, 6, 14, 1, 14]],
  'E': [[10, 0, 1, 0, 1, 14, 10, 14], [1, 7, 8, 7]],
  'F': [[10, 0, 1, 0, 1, 14], [1, 7, 8, 7]],
  'G': [[10, 3, 7, 0, 2, 0, 0, 4, 0, 10, 2, 14, 8, 14, 10, 10, 10, 7, 5, 7]],
  'H': [[1, 0, 1, 14], [9, 0, 9, 14], [1, 7, 9, 7]],
  'J': [[3, 0, 10, 0], [7, 0, 7, 11, 5, 14, 2, 14, 0, 11]],
  'K': [[1, 0, 1, 14], [10, 0, 1, 7, 10, 14]],
  'M': [[0, 14, 0, 0, 5, 8, 10, 0, 10, 14]],
  'N': [[1, 14, 1, 0, 9, 14, 9, 0]],
  'P': [[1, 14, 1, 0, 7, 0, 10, 3, 7, 7, 1, 7]],
  'Q': [[3, 0, 7, 0, 10, 4, 10, 10, 7, 14, 3, 14, 0, 10, 0, 4, 3, 0], [6, 10, 10, 14]],
  'R': [[1, 14, 1, 0, 7, 0, 10, 3, 7, 7, 1, 7], [5, 7, 10, 14]],
  'S': [[9, 2, 7, 0, 2, 0, 0, 3, 2, 6, 8, 8, 10, 11, 8, 14, 2, 14, 0, 12]],
  'T': [[0, 0, 10, 0], [5, 0, 5, 14]],
  'U': [[1, 0, 1, 11, 4, 14, 7, 14, 10, 11, 10, 0]],
  'V': [[0, 0, 5, 14, 10, 0]],
  'W': [[0, 0, 2, 14, 5, 6, 8, 14, 10, 0]],
  'X': [[0, 0, 10, 14], [10, 0, 0, 14]],
  'Y': [[0, 0, 5, 7, 10, 0], [5, 7, 5, 14]],
  'Z': [[0, 0, 10, 0, 0, 14, 10, 14]]
};

// 纯原生生成零 <text> 节点、乱序 DOM 矢量 <path> 笔画、带旋转扭曲与贝塞尔干扰层的抗 OCR 图形验证码
function renderCaptchaSvg(code) {
  const width = 248;
  const height = 88;
  const palette = ['#1d4ed8', '#0f766e', '#7c2d12', '#6d28d9', '#be123c', '#1e293b', '#0369a1'];
  const bgNodes = [
    `<rect width="100%" height="100%" fill="#f4f7fb"/>`
  ];

  // 背景斜向网格细线
  for (let i = 0; i < 8; i++) {
    bgNodes.push(
      `<line x1="${randInt(0, width)}" y1="${randInt(0, height)}" x2="${randInt(0, width)}" y2="${randInt(0, height)}" stroke="#cbd5e1" stroke-width="1" opacity="0.6"/>`
    );
  }

  // 干扰噪点
  for (let i = 0; i < 24; i++) {
    const color = palette[randInt(0, palette.length - 1)];
    bgNodes.push(
      `<circle cx="${randInt(6, width - 6)}" cy="${randInt(6, height - 6)}" r="${randInt(1, 3)}" fill="${color}" opacity="0.26"/>`
    );
  }

  // 将所有字符矢量笔画与同风格伪造干扰曲线混合洗牌输出，彻底消除 DOM 字符顺序特征
  const pathPool = [];
  for (let i = 0; i < 7; i++) {
    const color = palette[randInt(0, palette.length - 1)];
    const d = `M ${randInt(0, 45)} ${randInt(8, height - 8)} C ${randInt(50, 115)} ${randInt(-12, height + 12)}, ${randInt(130, 195)} ${randInt(-12, height + 12)}, ${randInt(200, width)} ${randInt(8, height - 8)}`;
    pathPool.push(`<path d="${d}" fill="none" stroke="${color}" stroke-width="${(randInt(14, 24) / 10).toFixed(1)}" stroke-linecap="round" opacity="0.45"/>`);
  }

  const chars = Array.from(String(code).toUpperCase());
  const step = Math.floor((width - 38) / Math.max(chars.length, 1));
  for (let i = 0; i < chars.length; i++) {
    const strokes = VECTOR_GLYPH_STROKES[chars[i]] || VECTOR_GLYPH_STROKES['A'];
    const baseX = 20 + i * step + randInt(-3, 3);
    const baseY = 24 + randInt(-6, 6);
    const scaleX = randInt(21, 25) / 10;
    const scaleY = randInt(23, 27) / 10;
    const angleRad = (randInt(-22, 22) * Math.PI) / 180;
    const cosA = Math.cos(angleRad);
    const sinA = Math.sin(angleRad);
    const cx = 5 * scaleX;
    const cy = 7 * scaleY;
    const color = palette[randInt(0, palette.length - 1)];
    const strokeW = (randInt(26, 34) / 10).toFixed(1);

    for (const poly of strokes) {
      const cmds = [];
      for (let p = 0; p < poly.length; p += 2) {
        const lx = poly[p] * scaleX - cx;
        const ly = poly[p + 1] * scaleY - cy;
        const jitterX = (randInt(-6, 6) / 10);
        const jitterY = (randInt(-6, 6) / 10);
        const tx = (baseX + cx + lx * cosA - ly * sinA + jitterX).toFixed(1);
        const ty = (baseY + cy + lx * sinA + ly * cosA + jitterY).toFixed(1);
        cmds.push(`${p === 0 ? 'M' : 'L'} ${tx} ${ty}`);
      }
      pathPool.push(
        `<path d="${cmds.join(' ')}" fill="none" stroke="${color}" stroke-width="${strokeW}" stroke-linecap="round" stroke-linejoin="round"/>`
      );
    }
  }

  shuffle(pathPool);
  return [
    `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${width} ${height}" width="${width}" height="${height}" role="img" aria-label="安全验证码" style="border-radius:10px;border:1px solid #dbe2ea;background:#f8fafc;user-select:none">`,
    ...bgNodes,
    ...pathPool,
    '</svg>'
  ].join('');
}

function formatVerifyModeLabel(mode) {
  if (mode === 'turnstile') return 'Cloudflare Turnstile 网页验证';
  if (mode === 'image') return '内置 SVG 图形验证码';
  return '多题型按钮验证';
}

function formatVerifyModeShort(mode) {
  if (mode === 'turnstile') return 'Turnstile';
  if (mode === 'image') return '图形验证码';
  return '多题型按钮';
}

function formatStrangerGateLabel(mode) {
  if (mode === 'strict') return '严格门禁（陌生人首信全进 General 点同意）';
  if (mode === 'auto_only') return '仅自动拦截高危广告';
  return '智能门禁（疑似广告进 General 点同意）';
}

function formatStrangerGateShort(mode) {
  if (mode === 'strict') return '陌生人全审';
  if (mode === 'auto_only') return '仅拦高危';
  return '疑似进General审核';
}

// 去除零宽字符与常见插字符号（破解 "云.端.监.听"、"全 球 静 态 I P"、"飞_机_会_员" 等拆字绕过手法）
function normalizeAntiObfuscation(input) {
  return String(input || '')
    .replace(/[\u200B-\u200F\u202A-\u202E\u2060-\u206F\uFEFF\u3164\u2800\s._\-*·•|/\\~`^]+/g, '');
}

// 提取 Telegram 消息对象中的深层营销/外链/转发/内联按钮特征
function extractMessageSignals(message) {
  if (!message || typeof message !== 'object') {
    return {
      hasExternalLink: false,
      hasMentionOrContact: false,
      isForwarded: false,
      hasViaBot: false,
      hasInlineButtons: false,
      mediaTypeLabel: ''
    };
  }
  const rawBody = `${message.text || ''}\n${message.caption || ''}`;
  const entities = [...(message.entities || []), ...(message.caption_entities || [])];

  const hasEntityLink = entities.some((e) => e && (e.type === 'url' || e.type === 'text_link'));
  const hasRegexLink = /https?:\/\/\S+|t\.me\/[A-Za-z0-9_+]{3,}|telegram\.me\/[A-Za-z0-9_+]{3,}/i.test(rawBody);
  const hasExternalLink = hasEntityLink || hasRegexLink;

  const hasEntityMention = entities.some((e) => e && (e.type === 'mention' || e.type === 'phone_number'));
  const hasRegexContact = /@[A-Za-z0-9_]{4,}|(?:加微|微信|薇信|vx|v信)\s*[:：]?\s*[A-Za-z0-9_-]{5,}|私聊客服|联系客服/iu.test(rawBody);
  const hasMentionOrContact = hasEntityMention || hasRegexContact;

  const isForwarded = !!(
    message.forward_origin ||
    message.forward_from_chat ||
    message.forward_from ||
    message.forward_sender_name ||
    message.is_automatic_forward
  );
  const hasViaBot = !!(message.via_bot && message.via_bot.id);
  const hasInlineButtons = Array.isArray(message.reply_markup?.inline_keyboard) && message.reply_markup.inline_keyboard.length > 0;

  let mediaTypeLabel = '';
  if (message.photo) mediaTypeLabel = '[图片]';
  else if (message.video || message.video_note) mediaTypeLabel = '[视频]';
  else if (message.document) mediaTypeLabel = '[文件]';
  else if (message.voice || message.audio) mediaTypeLabel = '[语音/音频]';
  else if (message.sticker || message.animation) mediaTypeLabel = '[贴纸/动图]';
  else if (message.contact || message.location || message.venue) mediaTypeLabel = '[名片/位置]';
  else if (message.story || message.poll || message.paid_media) mediaTypeLabel = '[动态/投票]';

  return {
    hasExternalLink,
    hasMentionOrContact,
    isForwarded,
    hasViaBot,
    hasInlineButtons,
    mediaTypeLabel
  };
}

// ───────────────────────── 智能历史与实时广告识别引擎 ─────────────────────────
const HIGH_CONFIDENCE_AD_RULES = [
  {
    re: /^(点击|点我|查看|请看|看我|点头像|进)?\s*(主页|简介|资料|头像|置顶|签名|频道)(看业务|联系|有惊喜|解锁|获取)?$/iu,
    field: 'nickname',
    score: 92,
    label: '昵称引导点击主页广告号'
  },
  {
    re: /点击主页|点我主页|看我主页|看简介联系|点头像看简介|主页有惊喜|业务看主页|详情看简介/iu,
    field: 'any',
    score: 90,
    label: '主页/简介引流广告'
  },
  {
    re: /(云端|手机|微信|同步|无感|远程).{0,4}(监听|远控|监控|木马)|ios无感|无感远控|定位查档|开盒查档|社工库|查个人轨迹|查开房记录/iu,
    field: 'any',
    score: 96,
    label: '监听/远控/查档灰产广告'
  },
  {
    re: /tg科技号|科技号批发|协议号|直登号|tdata号|session号|飞机号批发|老号批发|抗封号|代发广告|群发引流|强拉活人|克隆群组|霸屏推广|代拉群|炸群软件|炒群软件/iu,
    field: 'any',
    score: 94,
    label: 'TG科技号/协议号/拉群广告'
  },
  {
    re: /公开公示\d+万|押金\d*(万|u\b|usdt)|汇旺担保|好旺担保|新币担保|公群担保|专群担保|跑分车队|代收代付|承兑洗u|黑u换|白资换u|卡接回u/iu,
    field: 'any',
    score: 96,
    label: '担保公群/跑分洗U灰产广告'
  },
  {
    re: /🔍快搜|极搜|神马官(方|网)|【神马|搜群神器|tg中文搜索|全网资源搜索/iu,
    field: 'any',
    score: 92,
    label: 'TG搜索索引引流广告'
  },
  {
    re: /百家乐|哈希竞猜|加拿大28|六合彩|体育投注|首存彩金|高赔率返水|同城约炮|全国外围|上门服务|裸聊直播|福利姬资源|暗网猎奇/iu,
    field: 'any',
    score: 94,
    label: '博彩/色情违规群发广告'
  },
  {
    re: /(全球|海外|各国|独享|原生|双isp|家宽).{0,8}(静态|动态|住宅)ip/iu,
    field: 'any',
    score: 88,
    label: '代理IP批量营销广告'
  },
  {
    re: /您的账号涉嫌违规|24小时内限制登录|点击.{0,8}解除限制|官方安全中心认证/iu,
    field: 'any',
    score: 96,
    label: '仿冒官方封号钓鱼诈骗'
  }
];

// 中风险疑似软广词库（命中即进入 General 主话题待管理员同意，既不漏掉软广，也允许真实业务由管理员一键放行）
const SUSPECT_SOFT_AD_RULES = [
  {
    re: /飞机会员|tg会员.{0,6}(代开|低价|折|年付)|免费领.{0,6}会员|premium代开/iu,
    score: 68,
    label: '疑似TG会员代开/钓鱼推销'
  },
  {
    re: /trx能量|能量租赁|笔数套餐|免手续费转u|usdt闪兑|秒换trx/iu,
    score: 68,
    label: '疑似TRX能量/闪兑营销'
  },
  {
    re: /海外推广|引流获客|精准粉|兼职日结|宝妈兼职|手机做单|挂机赚钱|招商代理|合营计划|负盈利分红/iu,
    score: 72,
    label: '疑似推广引流/兼职招商广告'
  }
];

/**
 * 多维智能广告评分器：
 * - tier === 'high' (score >= 85): 高确信黑灰产垃圾广告（实时直接拦截拉黑；历史扫描归入一键安全清理）
 * - tier === 'quarantine' (35 <= score < 85): 疑似广告/外链/转发/带按钮/频道导流（实时拦截到 General 主话题待管理员点“同意”才放行）
 * - tier === 'suspect' (历史 >24h 单次发完即走旧话题): 归入 /clean_ads 第二档供管理员核对清理
 * - tier === 'safe' (score < 35 或管理员已回复/已同意): 正常放行
 */
function evaluateAdRisk({
  nickname = '',
  username = '',
  bio = '',
  messageText = '',
  hasPersonalChannel = false,
  hasBusinessIntro = false,
  msgSignals = null,
  isDeactivated = false,
  isBlocked = false,
  adminReplied = false,
  totalMsgs = 0,
  ageSeconds = 0
} = {}) {
  if (asBool(adminReplied)) {
    return { score: 0, tier: 'safe', reason: null };
  }
  if (asBool(isBlocked)) {
    return { score: 100, tier: 'high', reason: '已拉黑用户的残留话题' };
  }
  if (isDeactivated) {
    return { score: 95, tier: 'high', reason: '账号已注销或被官方封禁' };
  }

  const nickStr = String(nickname || '').trim();
  const userStr = String(username || '').trim();
  const bioStr = String(bio || '').trim();
  const msgStr = String(messageText || '').trim();
  const combinedRaw = `${nickStr}\n${bioStr}\n${msgStr}`;
  const combinedNorm = `${normalizeAntiObfuscation(nickStr)}\n${normalizeAntiObfuscation(bioStr)}\n${normalizeAntiObfuscation(msgStr)}`;
  const nickNorm = normalizeAntiObfuscation(nickStr);

  let score = 0;
  const reasons = [];

  for (const rule of HIGH_CONFIDENCE_AD_RULES) {
    const rawTarget = rule.field === 'nickname' ? nickStr : combinedRaw;
    const normTarget = rule.field === 'nickname' ? nickNorm : combinedNorm;
    if ((rawTarget && rule.re.test(rawTarget)) || (normTarget && rule.re.test(normTarget))) {
      score = Math.max(score, rule.score);
      if (!reasons.includes(rule.label)) reasons.push(rule.label);
    }
  }

  for (const rule of SUSPECT_SOFT_AD_RULES) {
    if (rule.re.test(combinedRaw) || rule.re.test(combinedNorm)) {
      score = Math.max(score, rule.score);
      if (!reasons.includes(rule.label)) reasons.push(rule.label);
    }
  }

  // 组合特征与消息结构风险加权
  let comboScore = 0;
  const comboReasons = [];

  if (/[🔥📢💥💎💰🧧]\s*【[^】]{2,26}】/u.test(combinedRaw) || /🔥.{0,10}老板(需要|有需要|看过来|合作|了解)/u.test(combinedNorm)) {
    comboScore += 50;
    comboReasons.push('营销标题党横幅');
  }
  if (/(主营|承接|供应|一手货源|稀缺资源|稀缺渠道|全网最低|诚招代理|日结兼职|实力对接|合作共赢|24小时客服|官方频道|认准唯一|免费测试|白菜价)/u.test(combinedNorm)) {
    comboScore += 45;
    comboReasons.push('商业推销话术');
  }
  if (/@[A-Za-z0-9_]{4,}|t\.me\/[A-Za-z0-9_+]{4,}/i.test(bioStr)) {
    comboScore += 45;
    comboReasons.push('个人简介挂外链/频道');
  }
  if (hasPersonalChannel) {
    comboScore += 50;
    comboReasons.push('主页绑定公开频道');
  }
  if (hasBusinessIntro) {
    comboScore += 40;
    comboReasons.push('商业营销主页');
  }
  if (msgSignals) {
    if (msgSignals.hasInlineButtons) {
      comboScore += 65;
      comboReasons.push('携带内联广告按钮');
    }
    if (msgSignals.hasViaBot) {
      comboScore += 60;
      comboReasons.push('通过第三方发帖机器人发送');
    }
    if (msgSignals.isForwarded) {
      comboScore += 52;
      comboReasons.push('陌生人转发外部频道/消息');
    }
    if (msgSignals.hasExternalLink) {
      comboScore += 50;
      comboReasons.push('首信携带外部链接');
    }
    if (msgSignals.hasMentionOrContact) {
      comboScore += 45;
      comboReasons.push('首信携带@账号或导流联系方式');
    }
  } else if (/@[A-Za-z0-9_]{4,}|t\.me\/[A-Za-z0-9_+]{4,}/i.test(msgStr)) {
    comboScore += 35;
    comboReasons.push('外链导流账号');
  }

  if (/^(jaiqun|jiaqun|laqun|qunfa|tuiguang|yinliu|kefu|daili|ushang)\d{3,}$/i.test(userStr) || /^[a-z]{4,10}\d{6,}$/.test(userStr)) {
    comboScore += 25;
    comboReasons.push('批量营销用户名');
  }

  // 组合与软广特征封顶 82 分 (< 85)：实时对话中一律送进 General 主话题请管理员点“同意/拒绝”（避免误杀挂了个人频道的真实博主），而在 /clean_ads 历史扫描中 (>= 80) 仍可一键清理
  const cappedCombo = Math.min(82, comboScore);
  if (cappedCombo > score) {
    score = cappedCombo;
  }
  for (const cr of comboReasons) {
    if (reasons.length < 3 && !reasons.includes(cr)) reasons.push(cr);
  }

  if (score >= 85) {
    return {
      score,
      tier: 'high',
      reason: reasons.slice(0, 2).join(' + ') || '命中高危灰产广告特征'
    };
  }

  if (score >= 35 && ageSeconds < SUSPECT_IDLE_SECONDS) {
    return {
      score,
      tier: 'quarantine',
      reason: reasons.slice(0, 2).join(' + ') || '疑似营销推广内容'
    };
  }

  // 历史潜伏“发完即走”疑似广告分层（仅对 >24 小时未互动、总消息 <=3 且管理员从未回复过的旧话题生效，保护当日新访客）
  if (ageSeconds >= SUSPECT_IDLE_SECONDS && totalMsgs <= 3) {
    if (totalMsgs === 0 && score >= 35) {
      return {
        score: 85,
        tier: 'high',
        reason: (reasons[0] ? `${reasons[0]} + ` : '') + '过验证未发言僵尸号'
      };
    }
    const days = Math.max(1, Math.floor(ageSeconds / 86400));
    const suspectReason = totalMsgs === 0
      ? `验证后超 ${days} 天未发消息的空话题`
      : `超 ${days} 天未互动且仅单向发过 ≤${totalMsgs} 条消息`;
    return {
      score: Math.max(score, 45),
      tier: 'suspect',
      reason: reasons.length > 0 ? `${reasons[0]} / ${suspectReason}` : suspectReason
    };
  }

  if (score >= 35) {
    return {
      score,
      tier: 'quarantine',
      reason: reasons.slice(0, 2).join(' + ') || '疑似营销推广内容'
    };
  }

  return { score, tier: 'safe', reason: null };
}

// ───────────────────────── Worker 入口导出 ─────────────────────────
export default {
  async fetch(request, env, ctx) {
    let origin;
    try {
      origin = new URL(request.url).origin;
    } catch (_) {
      return new Response('Bad Request', { status: 400 });
    }
    try {
      const bot = makeBot(env, ctx, origin);
      return await bot.handleRequest(request);
    } catch (error) {
      console.error('Unhandled top-level error:', (error && error.stack) || error);
      return new Response('Internal Server Error', { status: 500 });
    }
  },

  async scheduled(event, env, ctx) {
    const bot = makeBot(env, ctx, null);
    const task = bot.maintenance(true).catch((err) => console.error('Scheduled maintenance error:', err));
    if (ctx && typeof ctx.waitUntil === 'function') {
      ctx.waitUntil(task);
    } else {
      await task;
    }
  }
};

// ───────────────────────── 核心机器人实例工厂 ─────────────────────────
function makeBot(env, ctx, origin) {
  const cleanEnv = (v) => (v == null ? null : String(v).trim() || null);

  const BOT_TOKEN = cleanEnv(env?.BOT_TOKEN_ENV);
  const BOT_ID = BOT_TOKEN && /^\d+:[A-Za-z0-9_-]+$/.test(BOT_TOKEN) ? BOT_TOKEN.split(':')[0] : null;
  const GROUP_ID = cleanEnv(env?.GROUP_ID_ENV);

  const parsedMaxPerMin = parseInt(env?.MAX_MESSAGES_PER_MINUTE_ENV, 10);
  const MAX_MESSAGES_PER_MINUTE = parsedMaxPerMin > 0 ? parsedMaxPerMin : 40;

  const TURNSTILE_SITE_KEY = cleanEnv(env?.TURNSTILE_SITE_KEY_ENV);
  const TURNSTILE_SECRET = cleanEnv(env?.TURNSTILE_SECRET_KEY_ENV);
  const HAS_TURNSTILE_KEYS = !!(TURNSTILE_SITE_KEY && TURNSTILE_SECRET);

  const ENV_VERIFY_MODE_RAW = (cleanEnv(env?.VERIFY_MODE_ENV) || '').toLowerCase();
  const ENV_STRANGER_GATE_RAW = (cleanEnv(env?.STRANGER_GATE_ENV) || '').toLowerCase();
  const parsedVerifyTtlHours = parseFloat(env?.VERIFY_TTL_HOURS_ENV);
  const VERIFY_TTL_HOURS = parsedVerifyTtlHours > 0 ? parsedVerifyTtlHours : 0;
  const EFFECTIVE_VERIFIED_TTL_SECONDS = VERIFY_TTL_HOURS > 0
    ? Math.floor(VERIFY_TTL_HOURS * 3600)
    : PERMANENT_VERIFIED_TTL_SECONDS;
  const CUSTOM_WEBHOOK_SECRET_RAW = cleanEnv(env?.WEBHOOK_SECRET_ENV);
  const ADMIN_KEY = cleanEnv(env?.ADMIN_KEY_ENV);
  const BASE_URL = (cleanEnv(env?.BASE_URL_ENV) || '').replace(/\/+$/, '') || null;
  const CUSTOM_START_MSG = cleanEnv(env?.START_MESSAGE_ENV);
  const CUSTOM_NOTIFICATION_MSG = cleanEnv(env?.NOTIFICATION_MESSAGE_ENV);
  const DISABLE_UPDATE_CHECK = (cleanEnv(env?.DISABLE_UPDATE_CHECK_ENV) || '').toLowerCase() === 'true';

  const parsedTtlDays = parseFloat(env?.TOPIC_TTL_DAYS_ENV);
  const TOPIC_TTL_DAYS = parsedTtlDays > 0 ? parsedTtlDays : 0;

  const D1 = env?.D1 || null;

  // 敏感凭据全局脱敏：防止任何异常日志或响应泄露 Token / 密钥
  function redact(input) {
    let out = String(input ?? '');
    const secrets = [BOT_TOKEN, TURNSTILE_SECRET, ADMIN_KEY, CUSTOM_WEBHOOK_SECRET_RAW];
    for (const sec of secrets) {
      if (sec && sec.length >= 4) {
        out = out.split(sec).join('[REDACTED]');
      }
    }
    return out;
  }

  function bg(promise) {
    const safePromise = Promise.resolve(promise).catch((err) => {
      console.error('Background task error:', redact((err && err.stack) || err));
    });
    try {
      if (ctx && typeof ctx.waitUntil === 'function') {
        ctx.waitUntil(safePromise);
      }
    } catch (_) {
      // 忽略非标准运行时的 waitUntil 异常
    }
    return safePromise;
  }

  // 计算 Webhook Secret Token：支持用户自定义 WEBHOOK_SECRET_ENV，否则由 BOT_TOKEN 派生确定性密钥
  async function computeWebhookSecret() {
    if (CUSTOM_WEBHOOK_SECRET_RAW) {
      if (/^[A-Za-z0-9_-]{16,256}$/.test(CUSTOM_WEBHOOK_SECRET_RAW)) {
        return CUSTOM_WEBHOOK_SECRET_RAW;
      }
      return (await sha256Hex(`${CUSTOM_WEBHOOK_SECRET_RAW}:ctt-custom-webhook`)).slice(0, 48);
    }
    return (await sha256Hex(`${BOT_TOKEN}:ctt-webhook`)).slice(0, 48);
  }

  // ───────────────────────── Telegram API 安全调用封装 ─────────────────────────
  // 非幂等发送类方法仅在 429 限流时等待重试，网络超时/5xx 绝不盲目重发，杜绝重复建话题与重复发消息
  const NON_IDEMPOTENT_METHODS = new Set(['sendMessage', 'copyMessage', 'createForumTopic', 'forwardMessage']);

  async function tg(method, body = {}, retries = 3) {
    const isIdempotent = !NON_IDEMPOTENT_METHODS.has(method);
    let lastErrorMsg = 'unknown error';

    for (let attempt = 0; attempt < retries; attempt++) {
      const controller = new AbortController();
      const timeoutId = setTimeout(() => controller.abort(), 10000);
      try {
        const res = await fetch(`https://api.telegram.org/bot${BOT_TOKEN}/${method}`, {
          method: 'POST',
          headers: { 'Content-Type': 'application/json' },
          body: JSON.stringify(body || {}),
          signal: controller.signal
        });

        let data = null;
        try {
          data = await res.json();
        } catch (_) {
          data = null;
        }

        if (res.status === 429) {
          const retryAfterHeader = Number(res.headers?.get?.('Retry-After'));
          const retryAfterBody = Number(data?.parameters?.retry_after);
          const waitSec = Math.min(Math.max(retryAfterBody || retryAfterHeader || 2, 1), 10);
          lastErrorMsg = 'rate limited (429)';
          if (attempt < retries - 1) {
            await sleep(waitSec * 1000);
            continue;
          }
          return data || { ok: false, error_code: 429, description: 'Too Many Requests: rate limited' };
        }

        if (res.status >= 500 && isIdempotent && attempt < retries - 1) {
          lastErrorMsg = `HTTP ${res.status}`;
          await sleep(400 * Math.pow(2, attempt));
          continue;
        }

        if (data && typeof data === 'object') {
          if (!data.ok && data.description) {
            data.description = redact(data.description);
          }
          return data;
        }
        return { ok: false, error_code: res.status, description: `Telegram HTTP ${res.status}` };
      } catch (err) {
        lastErrorMsg = redact((err && err.message) || String(err));
        if (!isIdempotent || attempt === retries - 1) {
          break;
        }
        await sleep(400 * Math.pow(2, attempt));
      } finally {
        clearTimeout(timeoutId);
      }
    }

    return { ok: false, description: redact(`request failed: ${lastErrorMsg}`) };
  }

  function sendMessageToUser(chatId, textBody, extra = {}) {
    return tg('sendMessage', { chat_id: chatId, text: textBody, ...extra });
  }

  function sendMessageToTopic(topicId, textBody, extra = {}) {
    return tg('sendMessage', {
      chat_id: GROUP_ID,
      message_thread_id: Number(topicId),
      text: textBody,
      ...extra
    });
  }

  // 支持同时在 General 主话题（无 topicId）或指定子话题中发送群消息
  function sendMessageToGroup(topicId, textBody, extra = {}) {
    const payload = {
      chat_id: GROUP_ID,
      text: textBody,
      ...extra
    };
    if (topicId && Number(topicId) > 0) {
      payload.message_thread_id = Number(topicId);
    }
    return tg('sendMessage', payload);
  }

  async function editOrSendGroupMessage(topicId, messageId, textBody, extra = {}) {
    if (messageId) {
      const editRes = await tg('editMessageText', {
        chat_id: GROUP_ID,
        message_id: Number(messageId),
        text: textBody,
        ...extra
      }, 1);
      if (editRes.ok || /message is not modified/i.test(editRes.description || '')) {
        return editRes;
      }
    }
    return await sendMessageToGroup(topicId, textBody, extra);
  }

  async function deleteMessage(chatId, messageId) {
    if (!chatId || !messageId) return;
    await tg('deleteMessage', { chat_id: chatId, message_id: Number(messageId) }, 1);
  }

  async function answerCb(callbackQueryId, textBody, showAlert = false) {
    if (!callbackQueryId) return;
    const payload = { callback_query_id: callbackQueryId };
    if (textBody) {
      payload.text = sliceCodePoints(textBody, 180);
      payload.show_alert = !!showAlert;
    }
    await tg('answerCallbackQuery', payload, 1);
  }

  // ───────────────────────── 远程 Raw 文本拉取与降级兜底 (兼容 1.x start.md / notification.md) ─────────────────────────
  async function fetchRemoteTextSafe(url, fallbackText) {
    const cached = rawContentCache.get(url);
    if (cached !== undefined) return cached;

    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 2500);
    try {
      const res = await fetch(url, {
        headers: { 'User-Agent': `CFTeleTrans/${VERSION}` },
        signal: controller.signal
      });
      if (res.ok) {
        const raw = await res.text();
        const cleaned = sliceCodePoints(
          String(raw || '').replace(/[\u0000-\u0008\u000B\u000C\u000E-\u001F\u007F]/g, '').trim(),
          1500
        );
        if (cleaned) {
          rawContentCache.set(url, cleaned, RAW_CACHE_TTL_MS);
          return cleaned;
        }
      }
    } catch (_) {
      // GitHub Raw 超时或不可达时静默降级为内置文本，绝不影响业务功能
    } finally {
      clearTimeout(timer);
    }

    rawContentCache.set(url, fallbackText, 5 * 60 * 1000);
    return fallbackText;
  }

  async function getVerificationSuccessHeader() {
    const rawEnabled = (await getSetting('user_raw_enabled')) === 'true';
    if (!rawEnabled) return '';
    if (CUSTOM_START_MSG) return CUSTOM_START_MSG;
    return await fetchRemoteTextSafe(RAW_START_URL, DEFAULT_START_TEXT);
  }

  async function getNotificationContent() {
    if (CUSTOM_NOTIFICATION_MSG) return CUSTOM_NOTIFICATION_MSG;
    const rawEnabled = (await getSetting('user_raw_enabled')) !== 'false';
    if (!rawEnabled) return DEFAULT_NOTIFICATION_TEXT;
    return await fetchRemoteTextSafe(RAW_NOTIFICATION_URL, DEFAULT_NOTIFICATION_TEXT);
  }

  // ───────────────────────── D1 数据库初始化、自愈与原子操作 (100% 标准位置参数 ?) ─────────────────────────
  async function ensureSchema(force = false) {
    if (!force) {
      try {
        const rows = await D1.prepare(
          `SELECT key, value FROM settings WHERE key IN ('schema_version', 'last_maintenance')`
        ).all();
        const map = Object.fromEntries((rows.results || []).map((r) => [r.key, r.value]));
        if (map.last_maintenance) {
          lastMaintenanceMs = Math.max(lastMaintenanceMs, Number(map.last_maintenance) || 0);
        }
        if (map.schema_version === SCHEMA_VERSION) {
          return;
        }
      } catch (_) {
        // settings 表尚未创建，进入完整建表补列流程
      }
    }

    for (const [tableName, columns] of Object.entries(SCHEMA)) {
      const colDefs = Object.entries(columns)
        .map(([colName, colType]) => `${colName} ${colType}`)
        .join(', ');
      await D1.prepare(`CREATE TABLE IF NOT EXISTS ${tableName} (${colDefs})`).run();

      const info = await D1.prepare(`PRAGMA table_info(${tableName})`).all();
      const existingCols = new Set((info.results || []).map((col) => col.name));

      for (const [colName, colType] of Object.entries(columns)) {
        if (existingCols.has(colName)) continue;
        const alterType = colType.replace(/\bPRIMARY\s+KEY\b/gi, '').trim();
        try {
          await D1.prepare(`ALTER TABLE ${tableName} ADD COLUMN ${colName} ${alterType}`).run();
        } catch (err) {
          if (!/duplicate column/i.test((err && err.message) || '')) {
            throw err;
          }
        }
      }
    }

    const initTs = nowMs();
    await D1.batch([
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('verification_enabled', 'true')`),
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('user_raw_enabled', 'true')`),
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('ad_shield_enabled', 'true')`),
      D1.prepare(`INSERT OR IGNORE INTO settings (key, value) VALUES ('last_maintenance', ?)`).bind(String(initTs)),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_topic_mappings_topic ON chat_topic_mappings (topic_id)`),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_topic_mappings_scanned ON chat_topic_mappings (scanned_at, spam_score)`),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_processed_updates_created ON processed_updates (created_at)`),
      D1.prepare(`CREATE INDEX IF NOT EXISTS idx_user_states_verify_token ON user_states (verify_token)`),
      // 从 1.x 升级时利用 message_rates.window_start 自动回填旧话题的真实最后活跃时间，精准区分历史旧广告与当日新访客
      D1.prepare(
        `UPDATE chat_topic_mappings
         SET last_active = (
           SELECT CAST(mr.window_start / 1000 AS INTEGER)
           FROM message_rates mr
           WHERE mr.chat_id = chat_topic_mappings.chat_id
             AND mr.window_start IS NOT NULL
             AND mr.window_start > 0
         )
         WHERE last_active IS NULL`
      ),
      D1.prepare(`INSERT OR REPLACE INTO settings (key, value) VALUES ('schema_version', ?)`).bind(SCHEMA_VERSION)
    ]);
    lastMaintenanceMs = Math.max(lastMaintenanceMs, initTs);
  }

  function ensureSchemaOnce() {
    if (!schemaInitPromise) {
      const shouldForce = forceSchemaRepair;
      schemaInitPromise = ensureSchema(shouldForce)
        .then(() => {
          if (shouldForce) forceSchemaRepair = false;
        })
        .catch((err) => {
          schemaInitPromise = null;
          throw err;
        });
    }
    return schemaInitPromise;
  }

  async function getSetting(key) {
    const row = await D1.prepare('SELECT value FROM settings WHERE key = ?').bind(key).first();
    return row ? row.value : null;
  }

  async function setSetting(key, value) {
    await D1.prepare('INSERT OR REPLACE INTO settings (key, value) VALUES (?, ?)').bind(key, String(value)).run();
    if (key === 'verification_enabled' && String(value) === 'false') {
      // 关闭验证码时仅清理进行中的验证题，不将未验证用户提权为已验证（防止重开验证码后被绕过）
      await D1.prepare(
        `UPDATE user_states
         SET is_verifying = 0, verification_code = NULL, code_expiry = NULL, verify_token = NULL
         WHERE is_verifying IN (1, '1', 'true', 'TRUE')`
      ).run();
    } else if (key === 'verify_mode') {
      // 管理员切换验证模式时清理尚未完成的旧验证题，让未验证用户下次发消息直接获取新模式验证
      await D1.prepare(
        `UPDATE user_states
         SET is_verifying = 0, verification_code = NULL, code_expiry = NULL, verify_token = NULL
         WHERE is_verifying IN (1, '1', 'true', 'TRUE') OR verify_token IS NOT NULL`
      ).run();
    }
  }

  // 解析当前生效的验证模式：优先读取后台 /admin 面板设置，其次环境变量 VERIFY_MODE_ENV；配置了 Turnstile 则优先 Turnstile，否则默认启用内置 SVG 图形验证码
  async function getEffectiveVerifyMode() {
    const dbMode = (await getSetting('verify_mode') || '').toLowerCase();
    const candidate = dbMode || ENV_VERIFY_MODE_RAW || (HAS_TURNSTILE_KEYS ? 'turnstile' : 'image');
    const webBase = BASE_URL || origin;
    const canServeWebCaptcha = !!(webBase && webBase.startsWith('https://'));

    if (candidate === 'turnstile') {
      if (HAS_TURNSTILE_KEYS) return 'turnstile';
      return canServeWebCaptcha ? 'image' : 'button';
    }
    if (candidate === 'image') {
      return canServeWebCaptcha ? 'image' : 'button';
    }
    return 'button';
  }

  async function getStrangerGateMode() {
    const dbGate = (await getSetting('stranger_gate_mode') || '').toLowerCase();
    const candidate = dbGate || ENV_STRANGER_GATE_RAW || 'smart';
    if (candidate === 'strict' || candidate === 'auto_only') return candidate;
    return 'smart';
  }

  async function getState(chatId) {
    const res = await D1.batch([
      D1.prepare(
        `INSERT OR IGNORE INTO user_states (chat_id, is_blocked, is_verified, is_first_verification, is_verifying, verify_attempts)
         VALUES (?, 0, 0, 1, 0, 0)`
      ).bind(chatId),
      D1.prepare('SELECT * FROM user_states WHERE chat_id = ?').bind(chatId)
    ]);
    return res[1]?.results?.[0] || {
      chat_id: chatId,
      is_blocked: 0,
      is_verified: 0,
      is_first_verification: 1,
      is_verifying: 0,
      verify_attempts: 0
    };
  }

  // D1 事务内原子消息频率计数（纯标准位置参数 ?，无读-改-写竞态，兼容全部 SQLite/D1 版本）
  async function bumpMessageRate(chatId) {
    const now = nowMs();
    const res = await D1.batch([
      D1.prepare(
        `INSERT INTO message_rates (chat_id, message_count, window_start)
         VALUES (?, 1, ?)
         ON CONFLICT(chat_id) DO UPDATE SET
           message_count = CASE
             WHEN window_start IS NULL OR (? - window_start) > ? THEN 1
             ELSE COALESCE(message_count, 0) + 1
           END,
           window_start = CASE
             WHEN window_start IS NULL OR (? - window_start) > ? THEN ?
             ELSE window_start
           END`
      ).bind(chatId, now, now, RATE_WINDOW_MS, now, RATE_WINDOW_MS, now),
      D1.prepare('SELECT message_count FROM message_rates WHERE chat_id = ?').bind(chatId)
    ]);
    return Number(res[1]?.results?.[0]?.message_count) || 1;
  }

  // D1 事务内原子 /start 频率计数
  async function bumpStartRate(chatId) {
    const now = nowMs();
    const res = await D1.batch([
      D1.prepare(
        `INSERT INTO message_rates (chat_id, start_count, start_window_start)
         VALUES (?, 1, ?)
         ON CONFLICT(chat_id) DO UPDATE SET
           start_count = CASE
             WHEN start_window_start IS NULL OR (? - start_window_start) > ? THEN 1
             ELSE COALESCE(start_count, 0) + 1
           END,
           start_window_start = CASE
             WHEN start_window_start IS NULL OR (? - start_window_start) > ? THEN ?
             ELSE start_window_start
           END`
      ).bind(chatId, now, now, START_RATE_WINDOW_MS, now, START_RATE_WINDOW_MS, now),
      D1.prepare('SELECT start_count FROM message_rates WHERE chat_id = ?').bind(chatId)
    ]);
    return Number(res[1]?.results?.[0]?.start_count) || 1;
  }

  // 基于 D1 的跨实例分布式互斥锁（带 TTL 防死锁、带 owner 防误删）
  async function acquireLock(lockName, owner, ttlMs) {
    const now = nowMs();
    const expiresAt = now + ttlMs;
    const res = await D1.prepare(
      `INSERT INTO locks (name, owner, expires_at)
       VALUES (?, ?, ?)
       ON CONFLICT(name) DO UPDATE SET
         owner = excluded.owner,
         expires_at = excluded.expires_at
       WHERE locks.expires_at < ?`
    ).bind(lockName, owner, expiresAt, now).run();
    return (res?.meta?.changes || 0) === 1;
  }

  async function releaseLock(lockName, owner) {
    try {
      await D1.prepare('DELETE FROM locks WHERE name = ? AND owner = ?').bind(lockName, owner).run();
    } catch (_) {
      // 锁设有 TTL 自动过期兜底，释放异常不阻塞业务
    }
  }

  // ───────────────────────── 定期维护与不活跃话题自动清理 (Issue #3) ─────────────────────────
  async function maintenance(force = false) {
    if (!D1 || !BOT_TOKEN || !GROUP_ID) return;
    const now = nowMs();
    if (!force && now - lastMaintenanceMs < MAINTENANCE_INTERVAL_MS) return;
    lastMaintenanceMs = now;

    await ensureSchemaOnce();
    const sec = nowSec();
    await D1.batch([
      D1.prepare("INSERT OR REPLACE INTO settings (key, value) VALUES ('last_maintenance', ?)").bind(String(now)),
      D1.prepare('DELETE FROM processed_updates WHERE created_at < ?').bind(sec - 2 * 86400),
      D1.prepare('DELETE FROM locks WHERE expires_at < ?').bind(now),
      D1.prepare(
        `UPDATE user_states
         SET verification_code = NULL, code_expiry = NULL, verify_token = NULL, is_verifying = 0
         WHERE code_expiry IS NOT NULL AND code_expiry < ?`
      ).bind(sec)
    ]);

    await cleanupInactiveTopics(10);
  }

  async function cleanupInactiveTopics(batchLimit) {
    if (!TOPIC_TTL_DAYS) return;
    const sec = nowSec();
    await D1.prepare('UPDATE chat_topic_mappings SET last_active = ? WHERE last_active IS NULL').bind(sec).run();

    const cutoff = sec - Math.floor(TOPIC_TTL_DAYS * 86400);
    const expiredRows = await D1.prepare(
      'SELECT chat_id, topic_id FROM chat_topic_mappings WHERE last_active < ? LIMIT ?'
    ).bind(cutoff, batchLimit).all();

    for (const row of expiredRows.results || []) {
      const del = await D1.prepare(
        'DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ? AND last_active < ?'
      ).bind(row.chat_id, row.topic_id, cutoff).run();
      if ((del?.meta?.changes || 0) !== 1) continue;

      const res = await tg('deleteForumTopic', {
        chat_id: GROUP_ID,
        message_thread_id: Number(row.topic_id)
      });
      if (!res.ok) {
        console.error('deleteForumTopic failed:', row.topic_id, res.description);
      }
    }
  }

  // ───────────────────────── Webhook 注册、域名防劫持与群组部署自检 ─────────────────────────
  let webhookSecret = null;

  async function resolveBestWebhookOrigin(request) {
    if (BASE_URL) return BASE_URL;
    let existingOrigin = null;
    const info = await tg('getWebhookInfo', {}, 1);
    if (info.ok) {
      existingOrigin = extractWebhookOrigin(info.result?.url);
    }
    if (request && isEphemeralPreviewOrigin(origin, request)) {
      return existingOrigin;
    }
    return domainRank(existingOrigin) > domainRank(origin) ? existingOrigin : origin;
  }

  async function registerWebhook(targetOrigin) {
    if (!webhookSecret) webhookSecret = await computeWebhookSecret();
    const res = await tg('setWebhook', {
      url: `${targetOrigin}/webhook`,
      secret_token: webhookSecret,
      allowed_updates: ['message', 'callback_query'],
      max_connections: 40
    });
    return res;
  }

  function ensureWebhookOnce(targetOrigin) {
    const cacheKey = `${targetOrigin}|${webhookSecret}`;
    if (webhookSetupState.key !== cacheKey || !webhookSetupState.promise) {
      webhookSetupState = {
        key: cacheKey,
        promise: registerWebhook(targetOrigin).then((res) => {
          if (!res.ok) {
            webhookSetupState = { key: null, promise: null };
            console.error('setWebhook failed:', res.description);
          }
          return res;
        })
      };
    }
    return webhookSetupState.promise;
  }

  async function diagnoseGroup() {
    const chat = await tg('getChat', { chat_id: GROUP_ID }, 1);
    if (!chat.ok) {
      const prefixHint = !GROUP_ID.startsWith('-100') ? '（超级群组 ID 通常以 -100 开头）' : '';
      return `无法访问群组 (${redact(chat.description)})。请检查 GROUP_ID_ENV 是否正确${prefixHint}、机器人是否已拉入该群`;
    }
    const issues = [];
    if (!chat.result?.is_forum) {
      issues.push('群组未开启「话题」功能');
    }
    if (chat.result?.username) {
      issues.push('群组当前为公开群，外人可查看私聊转发记录，请务必改为私密群组');
    }
    const me = await tg('getChatMember', { chat_id: GROUP_ID, user_id: Number(BOT_ID) }, 1);
    if (!me.ok) {
      issues.push(`无法读取机器人群成员权限 (${redact(me.description)})`);
    } else if (me.result?.status !== 'administrator' && me.result?.status !== 'creator') {
      issues.push('机器人不是群管理员');
    } else if (me.result?.status === 'administrator' && me.result?.can_manage_topics === false) {
      issues.push('机器人缺少「管理话题」管理员权限');
    }
    return issues.length > 0 ? '有问题 - ' + issues.join('；') : '正常';
  }

  async function checkUpdate() {
    if (DISABLE_UPDATE_CHECK) return '';
    if (updateCheckCache.exp > nowMs()) return updateCheckCache.text;

    let notice = '';
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 2500);
    try {
      const res = await fetch(`https://api.github.com/repos/${GITHUB_REPO}/releases/latest`, {
        headers: {
          'User-Agent': 'CFTeleTrans',
          Accept: 'application/vnd.github+json'
        },
        signal: controller.signal
      });
      if (res.ok) {
        const payload = await res.json();
        const tag = String(payload?.tag_name || '').replace(/^v/i, '');
        if (/^\d+(\.\d+){0,3}$/.test(tag)) {
          notice = compareVersions(tag, VERSION) > 0
            ? `⚠️ 发现新版本 v${tag}（当前 v${VERSION}），请前往 ${REPO_URL}/releases 更新\n`
            : '版本：已是最新\n';
        }
      }
    } catch (_) {
      // GitHub API 限流或网络异常时静默跳过
    } finally {
      clearTimeout(timer);
    }

    updateCheckCache = {
      exp: nowMs() + (notice ? 6 : 1) * 3600 * 1000,
      text: notice
    };
    return notice;
  }

  // ───────────────────────── HTTP 响应构造与路由分发 ─────────────────────────
  function textResponse(body, status = 200) {
    return new Response(body, {
      status,
      headers: {
        'Content-Type': 'text/plain; charset=utf-8',
        'Cache-Control': 'no-store',
        'X-Content-Type-Options': 'nosniff'
      }
    });
  }

  function htmlCardResponse(title, innerHtml, status = 200) {
    const html = `<!doctype html><html lang="zh-CN"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>${escapeHtml(title)}</title>
<style>
  *{box-sizing:border-box}
  body{font-family:system-ui,-apple-system,"Segoe UI",Roboto,"PingFang SC","Microsoft YaHei",sans-serif;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0;padding:16px;background:#f1f5f9;color:#0f172a}
  .card{background:#fff;padding:28px 24px;border-radius:16px;box-shadow:0 4px 20px rgba(15,23,42,.08);text-align:center;width:100%;max-width:440px}
  h2,h3{margin:0 0 12px;font-weight:700;color:#0f172a}
  p{margin:8px 0;line-height:1.6;color:#475569;font-size:15px}
  .input-box{width:100%;max-width:240px;padding:11px 14px;margin-top:12px;font-size:20px;font-weight:700;letter-spacing:4px;text-align:center;text-transform:uppercase;border:2px solid #cbd5e1;border-radius:10px;outline:none;transition:border-color .15s}
  .input-box:focus{border-color:#2563eb}
  button,.btn{display:inline-block;margin-top:16px;padding:11px 28px;border:0;border-radius:10px;background:#2563eb;color:#fff;font-size:15px;font-weight:600;cursor:pointer;text-decoration:none;transition:background .15s}
  button:hover,.btn:hover{background:#1d4ed8}
  .btn-danger{background:#dc2626}
  .btn-danger:hover{background:#b91c1c}
  .sub-link{display:inline-block;margin-top:12px;font-size:13px;color:#2563eb;text-decoration:none}
  .sub-link:hover{text-decoration:underline}
  .status-list{text-align:left;background:#f8fafc;border:1px solid #e2e8f0;border-radius:12px;padding:14px 16px;margin:14px 0;font-size:14px;line-height:1.8}
  .badge-ok{color:#15803d;font-weight:600}
  .badge-warn{color:#b45309;font-weight:600}
  .badge-err{color:#b91c1c;font-weight:600}
</style></head><body><div class="card">${innerHtml}</div></body></html>`;

    return new Response(html, {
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

  function wantsHtml(request, url) {
    if (url.searchParams.get('format') === 'text') return false;
    if (url.searchParams.get('format') === 'html') return true;
    const accept = request.headers.get('Accept') || '';
    return accept.includes('text/html');
  }

  function renderHomeResponse(request, url, report) {
    const plainLines = [
      `CTT v${VERSION} 运行中。`,
      `数据库：${report.dbLine}`,
      `Webhook：${report.webhookLine}`,
      `群组：${report.groupLine}`,
      `验证方式：${report.verifyLine}`,
      `话题自动清理：${report.ttlLine}`
    ];
    const plainBody = plainLines.join('\n') + '\n' + (report.updateLine || '');

    if (!wantsHtml(request, url)) {
      return textResponse(plainBody, report.status);
    }

    const fmtBadge = (val) => {
      const cls = /^(正常|已设置)$/.test(val)
        ? 'badge-ok'
        : /失败|有问题|无法/.test(val)
          ? 'badge-err'
          : 'badge-warn';
      return `<span class="${cls}">${escapeHtml(val)}</span>`;
    };

    const htmlInner = `
      <h2>🚀 CTT v${escapeHtml(VERSION)} 运行中。</h2>
      <p style="font-size:13px;color:#64748b">CFTeleTrans 私聊分组转发机器人自检面板</p>
      <div class="status-list">
        <div>🗄️ 数据库：${fmtBadge(report.dbLine)}</div>
        <div>🔗 Webhook：${fmtBadge(report.webhookLine)}</div>
        <div>👥 群组：${fmtBadge(report.groupLine)}</div>
        <div>🛡️ 验证方式：<span>${escapeHtml(report.verifyLine)}</span></div>
        <div>🧹 话题自动清理：<span>${escapeHtml(report.ttlLine)}</span></div>
        ${report.updateLine ? `<div>📦 ${escapeHtml(report.updateLine.trim())}</div>` : ''}
      </div>
      <p style="font-size:12px;color:#94a3b8;margin-top:10px">在后台话题发送 <code>/admin</code> 即可管理验证码开关与验证模式</p>`;
    return htmlCardResponse(`CTT v${VERSION} 状态自检`, htmlInner, report.status);
  }

  function adminAuthPassed(url) {
    if (!ADMIN_KEY) return true;
    const provided = url.searchParams.get('key') || '';
    return timingSafeEqual(provided, ADMIN_KEY);
  }

  async function handleRequest(request) {
    const url = new URL(request.url);

    // 1) 首页一键激活与可视化部署自检
    if (url.pathname === '/') {
      const missing = [];
      if (!D1) missing.push('D1 (数据库绑定，绑定变量名必须是大写 D1)');
      if (!BOT_TOKEN) missing.push('BOT_TOKEN_ENV');
      else if (!BOT_ID) missing.push('BOT_TOKEN_ENV (Token 格式不正确)');
      if (!GROUP_ID) missing.push('GROUP_ID_ENV');

      if (missing.length > 0) {
        const msg = `CTT 配置不完整，缺少或无效：\n- ${missing.join('\n- ')}\n`;
        if (wantsHtml(request, url)) {
          return htmlCardResponse(
            'CTT 配置不完整',
            `<h3 class="badge-err">⚠️ CTT 配置不完整</h3><div class="status-list">${missing.map((m) => `<div>• ${escapeHtml(m)}</div>`).join('')}</div><p>请在 Cloudflare 控制台「设置 &gt; 变量和机密 / 绑定」中补齐后刷新本页。</p>`,
            500
          );
        }
        return textResponse(msg, 500);
      }

      try {
        await ensureSchemaOnce();
        webhookSecret = await computeWebhookSecret();
        const verifyMode = await getEffectiveVerifyMode();
        const isPreview = !BASE_URL && isEphemeralPreviewOrigin(origin, request);
        const cfgKey = `${BOT_TOKEN}|${GROUP_ID}|${verifyMode}|${TOPIC_TTL_DAYS}|${BASE_URL || origin}|${isPreview}`;

        if (homeDiagCache.key === cfgKey && homeDiagCache.exp > nowMs() && homeDiagCache.report) {
          return renderHomeResponse(request, url, homeDiagCache.report);
        }

        const targetOrigin = await resolveBestWebhookOrigin(request);
        let webhookOk = false;
        let webhookLine;
        if (!targetOrigin || !targetOrigin.startsWith('https://')) {
          webhookLine = isPreview
            ? '未自动设置（当前为编辑器预览或 HTTP 地址，请访问部署后的正式 HTTPS 域名完成绑定）'
            : '未自动设置（当前为 HTTP，部署到 HTTPS 域名后访问即可）';
        } else {
          const whRes = await ensureWebhookOnce(targetOrigin);
          webhookOk = !!whRes.ok;
          webhookLine = whRes.ok ? '已设置' : `设置失败 - ${redact(whRes.description)}`;
        }

        const groupLine = await diagnoseGroup();
        const updateLine = await checkUpdate();
        const verifyLine = verifyMode === 'turnstile'
          ? 'Turnstile'
          : verifyMode === 'image'
            ? '内置 SVG 图形验证码（默认防广告模式）'
            : '多题型按钮验证（可在 /admin 切换为图形验证码或配置 Turnstile）';
        const ttlLine = TOPIC_TTL_DAYS ? `${TOPIC_TTL_DAYS} 天` : '未开启';

        const report = {
          status: 200,
          dbLine: '正常',
          webhookLine,
          groupLine,
          verifyLine,
          ttlLine,
          updateLine
        };
        homeDiagCache = {
          key: cfgKey,
          exp: nowMs() + (webhookOk && groupLine === '正常' ? 30000 : 2000),
          report
        };
        return renderHomeResponse(request, url, report);
      } catch (err) {
        console.error('Home init error:', redact((err && err.stack) || err));
        return textResponse(`初始化失败：${redact((err && err.message) || err)}\n`, 500);
      }
    }

    // 其余接口均要求基础配置齐全
    if (!D1) return textResponse('Server configuration error: D1 database is not bound', 500);
    if (!BOT_TOKEN || !BOT_ID || !GROUP_ID) {
      return textResponse('Server configuration error: Missing required environment variables', 500);
    }

    webhookSecret = await computeWebhookSecret();

    // 2) Telegram Webhook 接收端点
    if (url.pathname === '/webhook') {
      if (request.method !== 'POST') return textResponse('Method Not Allowed', 405);

      const contentLen = Number(request.headers.get('content-length') || 0);
      if (contentLen > MAX_WEBHOOK_BODY_BYTES) {
        return textResponse('Payload Too Large', 413);
      }

      const incomingSecret = request.headers.get('X-Telegram-Bot-Api-Secret-Token') || '';
      if (!timingSafeEqual(incomingSecret, webhookSecret)) {
        // 兼容从 1.x 直接覆盖代码升级但未访问首页的情况：仅在 Telegram 已配置旧版无密钥 Webhook 时限频自动补齐密钥
        if (!CUSTOM_WEBHOOK_SECRET_RAW && nowMs() - lastWebhookAutoFixMs > 5 * 60 * 1000) {
          lastWebhookAutoFixMs = nowMs();
          bg((async () => {
            const info = await tg('getWebhookInfo', {}, 1);
            const currentUrl = info.ok ? String(info.result?.url || '').trim() : '';
            if (!currentUrl) return;
            const exOrigin = extractWebhookOrigin(currentUrl);
            const target = BASE_URL || exOrigin || (!isEphemeralPreviewOrigin(origin, request) ? origin : null);
            if (target && target.startsWith('https://')) {
              await registerWebhook(target);
            }
          })());
        }
        return textResponse('Forbidden', 403);
      }

      await ensureSchemaOnce();

      let rawBody;
      try {
        rawBody = await request.text();
      } catch (_) {
        return textResponse('Bad Request', 400);
      }
      if (rawBody.length > MAX_WEBHOOK_BODY_BYTES) {
        return textResponse('Payload Too Large', 413);
      }

      let update;
      try {
        update = JSON.parse(rawBody);
      } catch (_) {
        return textResponse('Bad Request', 400);
      }
      if (!update || typeof update !== 'object' || Array.isArray(update)) {
        return textResponse('Bad Request', 400);
      }

      // 业务异常一律捕获并返回 200 OK，防止 Telegram 队列死循环重投单条异常消息
      try {
        await processUpdateWithAutoRepair(update);
      } catch (err) {
        console.error('handleUpdate error:', redact((err && err.stack) || err));
        const chat = update?.message?.chat;
        if (chat && chat.type === 'private' && chat.id != null) {
          bg(sendMessageToUser(String(chat.id), '处理消息时出现临时错误，请稍后重试。'));
        }
        if (update?.callback_query?.id) {
          bg(answerCb(update.callback_query.id, '处理失败，请稍后重试', true));
        }
      }

      bg(maintenance());
      return textResponse('OK');
    }

    // 3) 网页人机验证端点（同时支持 Cloudflare Turnstile 与内置零配置 SVG 图形验证码）
    if (url.pathname === '/verify') {
      if (!['GET', 'HEAD', 'POST'].includes(request.method)) {
        return textResponse('Method Not Allowed', 405);
      }
      await ensureSchemaOnce();
      const verifyMode = await getEffectiveVerifyMode();
      if (verifyMode === 'turnstile') {
        return request.method === 'POST'
          ? await handleTurnstilePost(request)
          : await handleTurnstilePage(url);
      }
      if (verifyMode === 'image') {
        return request.method === 'POST'
          ? await handleImageCaptchaPost(request)
          : await handleImageCaptchaPage(url, request.method);
      }
      return textResponse('Not Found', 404);
    }

    // 4) 运维管理端点（100% 兼容 1.x /registerWebhook、/checkTables、/unRegisterWebhook，并支持 ADMIN_KEY_ENV 保护）
    if (['/registerWebhook', '/unRegisterWebhook', '/checkTables'].includes(url.pathname)) {
      if (!adminAuthPassed(url)) {
        return textResponse('Not Found', 404);
      }
      await ensureSchemaOnce();

      if (url.pathname === '/checkTables') {
        await ensureSchema(true);
        homeDiagCache = { key: null, exp: 0, report: null };
        return textResponse('Database tables checked and repaired');
      }

      if (url.pathname === '/registerWebhook') {
        const target = BASE_URL || (!isEphemeralPreviewOrigin(origin, request) ? origin : await resolveBestWebhookOrigin(request));
        if (!target || !target.startsWith('https://')) {
          return textResponse('Cannot register webhook on non-HTTPS or preview origin', 400);
        }
        const res = await registerWebhook(target);
        homeDiagCache = { key: null, exp: 0, report: null };
        return textResponse(res.ok ? 'Webhook set successfully' : redact(JSON.stringify(res, null, 2)), res.ok ? 200 : 502);
      }

      if (url.pathname === '/unRegisterWebhook') {
        // 未配置 ADMIN_KEY_ENV 时，普通浏览器/爬虫裸 GET 需二次确认，防止扫描器误删 Webhook；带 ADMIN_KEY 或 confirm=1 或 POST 直接执行
        const confirmed = !!ADMIN_KEY || request.method === 'POST' || url.searchParams.get('confirm') === '1';
        if (!confirmed) {
          return htmlCardResponse(
            '确认移除 Webhook',
            `<h3>⚠️ 确认移除 Webhook？</h3>
             <p>移除后机器人将暂停接收所有 Telegram 消息，直到重新访问首页或 <code>/registerWebhook</code>。</p>
             <form method="POST" action="/unRegisterWebhook">
               <button type="submit" class="btn-danger">确认移除 Webhook</button>
             </form>`,
            200
          );
        }
        const res = await tg('deleteWebhook', {});
        webhookSetupState = { key: null, promise: null };
        homeDiagCache = { key: null, exp: 0, report: null };
        return textResponse(res.ok ? 'Webhook removed' : redact(JSON.stringify(res, null, 2)), res.ok ? 200 : 502);
      }
    }

    return textResponse('Not Found', 404);
  }

  // ───────────────────────── Update 幂等去重与数据库缺表实时自愈 ─────────────────────────
  async function processUpdateWithAutoRepair(update) {
    try {
      await handleUpdate(update);
    } catch (err) {
      if (/no such (table|column)/i.test((err && err.message) || '')) {
        schemaInitPromise = null;
        forceSchemaRepair = true;
        await ensureSchemaOnce();
        // 若去重表刚才被删或已写入但业务表缺失，清理本次 update_id 记录后无缝重试一次
        if (typeof update.update_id === 'number') {
          try {
            await D1.prepare('DELETE FROM processed_updates WHERE update_id = ?').bind(update.update_id).run();
          } catch (_) { /* ignore */ }
        }
        await handleUpdate(update);
        return;
      }
      throw err;
    }
  }

  async function handleUpdate(update) {
    if (typeof update.update_id === 'number') {
      const dedup = await D1.prepare(
        'INSERT OR IGNORE INTO processed_updates (update_id, created_at) VALUES (?, ?)'
      ).bind(update.update_id, nowSec()).run();
      if ((dedup?.meta?.changes || 0) === 0) {
        return;
      }
    }

    if (update.message) {
      await onMessage(update.message);
    } else if (update.callback_query) {
      await onCallbackQuery(update.callback_query);
    }
  }

  async function onMessage(message) {
    if (!message || !message.chat || message.chat.id == null) return;
    const chatId = String(message.chat.id);
    if (chatId === GROUP_ID) {
      await onGroupMessage(message);
      return;
    }
    if (message.chat.type !== 'private') {
      return;
    }
    await onPrivateMessage(message, chatId);
  }

  // ───────────────────────── 群组话题 → 私聊用户 (含管理员命令与送达反馈) ─────────────────────────
  async function isAdminMessage(message) {
    if (message.sender_chat && String(message.sender_chat.id) === GROUP_ID) {
      return true;
    }
    return await checkIfAdmin(message.from?.id);
  }

  async function onGroupMessage(message) {
    const isAnonGroupAdmin = !!(message.sender_chat && String(message.sender_chat.id) === GROUP_ID);
    if (message.from && (String(message.from.id) === BOT_ID || (message.from.is_bot && !isAnonGroupAdmin))) {
      return;
    }
    if (SERVICE_KEYS.some((k) => k in message) || !CONTENT_KEYS.some((k) => message[k] != null)) {
      return;
    }

    const topicId = message.message_thread_id;
    // General 中回复普通消息也可能携带 message_thread_id，将其视为 General 主话题上下文而非用户子话题
    const isGeneralReply = !!(message.reply_to_message && message.is_topic_message !== true);
    const effectiveTopicId = (!topicId || isGeneralReply) ? null : topicId;
    const msgText = (message.text || '').trim();

    // 全局智能广告清理命令：支持在 General 主话题及任意子话题中直接运行
    if (/^\/(clean_ads|ads)(@\w+)?(\s|$)/.test(msgText)) {
      if (!(await isAdminMessage(message))) {
        await sendMessageToGroup(effectiveTopicId, '只有管理员可以使用此功能。');
        return;
      }
      await handleCleanAdsCommand(effectiveTopicId);
      return;
    }

    if (!effectiveTopicId) {
      // General 主话题中仅响应带明确 chat_id 参数的管理员维护指令，普通群聊消息绝不转发给私聊用户
      if (/^\/reset_user(@\w+)?(\s|$)/.test(msgText)) {
        await handleResetUserCommand(null, message, msgText);
      } else if (/^\/(block|unblock|verify_user|keep)(@\w+)?\s+(-?\d+)(\s|$)/.test(msgText)) {
        if (!(await isAdminMessage(message))) {
          await sendMessageToGroup(null, '只有管理员可以使用此功能。');
          return;
        }
        await handleQuickAdminCommand(null, null, msgText);
      }
      return;
    }

    // /reset_user <chat_id> 或 /keep <chat_id> 允许在任意子话题中使用
    const privateChatId = await getPrivateChatId(effectiveTopicId);
    if (!privateChatId) {
      if (/^\/reset_user(@\w+)?(\s|$)/.test(msgText)) {
        await handleResetUserCommand(effectiveTopicId, message, msgText);
      } else if (/^\/(block|unblock|verify_user|keep)(@\w+)?\s+(-?\d+)(\s|$)/.test(msgText)) {
        if (await isAdminMessage(message)) {
          await handleQuickAdminCommand(effectiveTopicId, null, msgText);
        }
      }
      return;
    }

    // 话题内管理员命令路由
    if (/^\/admin(@\w+)?(\s|$)/.test(msgText)) {
      if (!(await isAdminMessage(message))) {
        await sendMessageToTopic(effectiveTopicId, '只有管理员可以使用此功能。');
        return;
      }
      await sendAdminPanel(effectiveTopicId, privateChatId, message.message_id);
      return;
    }

    if (/^\/reset_user(@\w+)?(\s|$)/.test(msgText)) {
      await handleResetUserCommand(effectiveTopicId, message, msgText);
      return;
    }

    if (/^\/status(@\w+)?(\s|$)/.test(msgText)) {
      if (!(await isAdminMessage(message))) {
        await sendMessageToTopic(effectiveTopicId, '只有管理员可以使用此功能。');
        return;
      }
      await sendUserStatusSummary(effectiveTopicId, privateChatId);
      return;
    }

    if (/^\/(block|unblock|verify_user|keep)(@\w+)?(\s|$)/.test(msgText)) {
      if (!(await isAdminMessage(message))) {
        await sendMessageToTopic(effectiveTopicId, '只有管理员可以使用此功能。');
        return;
      }
      await handleQuickAdminCommand(effectiveTopicId, privateChatId, msgText);
      return;
    }

    // 正常管理员回复转发至用户私聊（一旦管理员回复成功，自动将该会话标记为受保护正常联系人 admin_replied = 1）
    const copyRes = await tg('copyMessage', {
      chat_id: privateChatId,
      from_chat_id: message.chat.id,
      message_id: message.message_id
    });

    if (copyRes.ok) {
      bg(D1.batch([
        D1.prepare(
          `UPDATE chat_topic_mappings
           SET last_active = ?, admin_replied = 1, spam_score = 0, spam_reason = NULL
           WHERE chat_id = ? AND topic_id = ?`
        ).bind(nowSec(), privateChatId, String(effectiveTopicId)),
        D1.prepare(
          `UPDATE user_states
           SET is_trusted = 1, approval_status = 'approved'
           WHERE chat_id = ?`
        ).bind(privateChatId)
      ]));
      bg(ackDelivered(effectiveTopicId, message.message_id));
    } else {
      await sendMessageToTopic(effectiveTopicId, `⚠️ 消息未能送达用户：${copyRes.description || '未知错误（可能用户已停用并屏蔽机器人）'}`);
    }
  }

  // Issue #9：管理员消息送达确认。优先点 👍 表情响应；若群组关闭了表情反应，自动降级为 2 秒后销毁的轻提示
  async function ackDelivered(topicId, messageId) {
    const reactRes = await tg('setMessageReaction', {
      chat_id: GROUP_ID,
      message_id: messageId,
      reaction: [{ type: 'emoji', emoji: '👍' }]
    }, 1);
    if (reactRes.ok) return;

    const notice = await sendMessageToTopic(topicId, '✅ 已发送', { disable_notification: true });
    if (!notice.ok || !notice.result?.message_id) return;
    await sleep(2000);
    await deleteMessage(GROUP_ID, notice.result.message_id);
  }

  async function getPrivateChatId(topicId) {
    const row = await D1.prepare('SELECT chat_id FROM chat_topic_mappings WHERE topic_id = ?')
      .bind(String(topicId))
      .first();
    return row ? String(row.chat_id) : null;
  }

  async function handleResetUserCommand(topicId, message, msgText) {
    if (!(await isAdminMessage(message))) {
      await sendMessageToGroup(topicId, '只有管理员可以使用此功能。');
      return;
    }
    const parts = msgText.trim().split(/\s+/);
    if (parts.length !== 2 || !/^-?\d+$/.test(parts[1])) {
      await sendMessageToGroup(topicId, '用法：/reset_user <chat_id>');
      return;
    }
    const targetChatId = parts[1];
    await deleteUserData(targetChatId);
    await sendMessageToGroup(topicId, `用户 ${targetChatId} 的状态已重置。`);
  }

  async function trustUser(targetChatId) {
    await D1.batch([
      D1.prepare(
        `INSERT INTO user_states (chat_id, is_blocked, is_trusted, approval_status)
         VALUES (?, 0, 1, 'approved')
         ON CONFLICT(chat_id) DO UPDATE SET
           is_blocked = 0,
           is_trusted = 1,
           approval_status = 'approved',
           held_msg_id = NULL,
           held_text = NULL,
           held_reason = NULL,
           review_msg_id = NULL`
      ).bind(targetChatId),
      D1.prepare(
        `UPDATE chat_topic_mappings
         SET admin_replied = 1, spam_score = 0, spam_reason = NULL, scanned_at = ?
         WHERE chat_id = ?`
      ).bind(nowSec(), targetChatId)
    ]);
  }

  async function handleQuickAdminCommand(topicId, currentPrivateChatId, msgText) {
    const parts = msgText.trim().split(/\s+/);
    const cmd = parts[0].replace(/^\/|@\w+$/g, '').toLowerCase();
    const targetId = parts[1] && /^-?\d+$/.test(parts[1]) ? parts[1] : currentPrivateChatId;
    if (!targetId) {
      await sendMessageToGroup(topicId, `用法：/${cmd} <chat_id>`);
      return;
    }

    if (cmd === 'block') {
      await blockUser(targetId);
      await sendMessageToGroup(topicId, `🚫 用户 ${targetId} 已被拉黑，消息将不再转发。`);
    } else if (cmd === 'unblock') {
      await unblockUser(targetId);
      await sendMessageToGroup(topicId, `✅ 用户 ${targetId} 已解除拉黑并清除验证冷却。`);
    } else if (cmd === 'verify_user') {
      await markVerified(targetId);
      await sendMessageToGroup(topicId, `✅ 已手动将用户 ${targetId} 标记为验证通过（有效期 24 小时）。`);
    } else if (cmd === 'keep') {
      await trustUser(targetId);
      await sendMessageToGroup(topicId, `🛡️ 已将用户 ${targetId} 标记为信任联系人，智能广告清理将永久跳过该话题。`);
    }
  }

  async function sendUserStatusSummary(topicId, privateChatId) {
    const [state, extraBatch, verifyMode] = await Promise.all([
      getState(privateChatId),
      D1.batch([
        D1.prepare('SELECT message_count, window_start FROM message_rates WHERE chat_id = ?').bind(privateChatId),
        D1.prepare('SELECT topic_id, last_active FROM chat_topic_mappings WHERE chat_id = ?').bind(privateChatId)
      ]),
      getEffectiveVerifyMode()
    ]);
    const rate = extraBatch[0]?.results?.[0] || null;
    const mapping = extraBatch[1]?.results?.[0] || null;
    const sec = nowSec();
    const blocked = asBool(state.is_blocked);
    const verified = asBool(state.is_verified) && (
      VERIFY_TTL_HOURS === 0
        ? (!state.verified_expiry || sec < Number(state.verified_expiry))
        : (!!state.verified_expiry && sec < Number(state.verified_expiry))
    );
    const trusted = asBool(state.is_trusted) || state.approval_status === 'approved';
    const remainHoursNum = verified && state.verified_expiry ? ((Number(state.verified_expiry) - sec) / 3600) : 0;
    const verifiedDesc = !verified
      ? '⏳ 未验证 / 已过期'
      : (VERIFY_TTL_HOURS === 0 || remainHoursNum > 8760)
        ? '✅ 已永久记忆验证（除非触发频繁刷屏）'
        : `✅ 已验证（剩余 ${remainHoursNum.toFixed(1)} 小时）`;
    const locked = state.verify_locked_until && Number(state.verify_locked_until) > sec
      ? `冷却中（剩余 ${Math.ceil((Number(state.verify_locked_until) - sec) / 60)} 分钟）`
      : '无';
    const recentRate = rate && rate.window_start && (nowMs() - Number(rate.window_start) <= RATE_WINDOW_MS)
      ? Number(rate.message_count) || 0
      : 0;
    const lastActiveStr = mapping?.last_active
      ? new Date(Number(mapping.last_active) * 1000).toISOString().replace('T', ' ').substring(0, 19)
      : '未知';

    const summary =
      `📊 用户状态详情\n` +
      `━━━━━━━━━━━━━━\n` +
      `• 用户 ID：${privateChatId}\n` +
      `• 话题 ID：${mapping?.topic_id || topicId}\n` +
      `• 拉黑状态：${blocked ? '🚫 已拉黑' : (trusted ? '🛡️ 信任联系人' : '✅ 正常')}\n` +
      `• 验证状态：${verifiedDesc}\n` +
      `• 连续答错：${Number(state.verify_attempts) || 0} / ${MAX_VERIFY_FAILS} 次（锁定：${locked}）\n` +
      `• 当前分钟消息数：${recentRate} / ${MAX_MESSAGES_PER_MINUTE}\n` +
      `• 最近活跃时间：${lastActiveStr}\n` +
      `• 当前验证模式：${formatVerifyModeLabel(verifyMode)}`;
    await sendMessageToTopic(topicId, summary);
  }

  async function blockUser(targetChatId) {
    await D1.prepare(
      `INSERT INTO user_states (chat_id, is_blocked, is_trusted, approval_status, held_msg_id, held_text, held_reason, review_msg_id)
       VALUES (?, 1, 0, 'none', NULL, NULL, NULL, NULL)
       ON CONFLICT(chat_id) DO UPDATE SET
         is_blocked = 1,
         is_trusted = 0,
         approval_status = 'none',
         held_msg_id = NULL,
         held_text = NULL,
         held_reason = NULL,
         review_msg_id = NULL`
    ).bind(targetChatId).run();
  }

  async function unblockUser(targetChatId) {
    await D1.prepare(
      `INSERT INTO user_states (chat_id, is_blocked, is_first_verification, verify_attempts, verify_locked_until, approval_status, held_msg_id, held_text)
       VALUES (?, 0, 1, 0, NULL, 'none', NULL, NULL)
       ON CONFLICT(chat_id) DO UPDATE SET
         is_blocked = 0,
         is_first_verification = 1,
         verify_attempts = 0,
         verify_locked_until = NULL,
         approval_status = 'none',
         held_msg_id = NULL,
         held_text = NULL`
    ).bind(targetChatId).run();
  }

  async function resetUserVerification(targetChatId) {
    await D1.prepare(
      `INSERT INTO user_states (chat_id, is_verified, verified_expiry, verification_code, code_expiry, verify_token, verify_attempts, verify_locked_until, is_verifying)
       VALUES (?, 0, NULL, NULL, NULL, NULL, 0, NULL, 0)
       ON CONFLICT(chat_id) DO UPDATE SET
         is_verified = 0,
         verified_expiry = NULL,
         verification_code = NULL,
         code_expiry = NULL,
         verify_token = NULL,
         verify_attempts = 0,
         verify_locked_until = NULL,
         is_verifying = 0`
    ).bind(targetChatId).run();
  }

  async function deleteUserData(targetChatId) {
    userInfoCache.delete(String(targetChatId));
    await D1.batch([
      D1.prepare('DELETE FROM user_states WHERE chat_id = ?').bind(targetChatId),
      D1.prepare('DELETE FROM message_rates WHERE chat_id = ?').bind(targetChatId),
      D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ?').bind(targetChatId)
    ]);
  }

  // ───────────────────────── 私聊用户 → 群组话题 ─────────────────────────
  async function onPrivateMessage(message, chatId) {
    if (message.from?.is_bot) return;
    if (SERVICE_KEYS.some((k) => k in message) || !CONTENT_KEYS.some((k) => message[k] != null)) {
      return;
    }

    const msgText = message.text || '';
    const isStart = /^\/start(@\w+)?(\s|$)/.test(msgText);
    const state = await getState(chatId);
    const rateCount = await bumpMessageRate(chatId);

    // 1) 黑名单拦截（每分钟最多提示 3 次，防止黑名单用户刷屏消耗配额）
    if (asBool(state.is_blocked)) {
      if (rateCount <= 3) {
        await sendMessageToUser(chatId, '您已被拉黑，无法发送消息。请联系管理员解除拉黑。');
      }
      return;
    }

    // 2) 人机验证与防刷限流检查（首次验证通过后默认永久记忆，仅在触发每分钟频繁刷屏上限时撤回验证要求重验）
    const verificationEnabled = (await getSetting('verification_enabled')) !== 'false';
    if (verificationEnabled) {
      const sec = nowSec();
      const isVerified = asBool(state.is_verified) && (
        VERIFY_TTL_HOURS === 0
          ? (!state.verified_expiry || sec < Number(state.verified_expiry))
          : (!!state.verified_expiry && sec < Number(state.verified_expiry))
      );

      if (isVerified) {
        if (rateCount > MAX_MESSAGES_PER_MINUTE) {
          await D1.prepare(
            'UPDATE user_states SET is_verified = 0, verified_expiry = NULL WHERE chat_id = ?'
          ).bind(chatId).run();
          await sendMessageToUser(chatId, '您发送消息过于频繁，请重新完成人机验证后再试。');
          await issueChallenge(chatId, { force: true });
          return;
        }
      } else {
        // 未验证用户刷屏保护：超出每分钟 10 次直接静默丢弃
        if (rateCount > Math.min(MAX_MESSAGES_PER_MINUTE, UNVERIFIED_MAX_PER_MIN)) {
          return;
        }
        const preview = !isStart ? sanitizePreviewText(msgText || message.caption || '') : '';
        const status = await issueChallenge(chatId, {
          force: isStart && rateCount <= 5,
          previewText: preview
        });
        if (status === 'pending') {
          const hint = preview
            ? `请先完成上方的验证后再发送消息（刚才的「${preview}」暂未转发）。如果看不到验证消息，请发送 /start 重新获取。`
            : '请先完成上方的验证后再发送消息。如果看不到验证消息，请发送 /start 重新获取。';
          await sendMessageToUser(chatId, hint);
        }
        return;
      }
    } else if (rateCount > MAX_MESSAGES_PER_MINUTE) {
      if (rateCount === MAX_MESSAGES_PER_MINUTE + 1) {
        await sendMessageToUser(chatId, '您发送消息过于频繁，请稍后再试。');
      }
      return;
    }

    // 3) 已验证（或免验证）用户的 /start 命令处理
    if (isStart) {
      if ((await bumpStartRate(chatId)) > 1) {
        await sendMessageToUser(chatId, '您发送 /start 命令过于频繁，请稍后再试！');
        return;
      }
      const header = await getVerificationSuccessHeader();
      const welcome = header
        ? `${header}\n你好，欢迎使用私聊机器人，现在发送信息吧！`
        : '你好，欢迎使用私聊机器人，现在发送信息吧！';
      await sendMessageToUser(chatId, welcome);
      const userInfo = await getUserInfo(chatId, message.from);
      await maybePreCreateTopicForCleanUser(chatId, userInfo, state);
      return;
    }

    // 4) 若该用户的首条疑似广告消息正在 General 等待管理员点“同意”，阻止继续刷屏并礼貌提示
    if (state.approval_status === 'pending' && !asBool(state.is_trusted)) {
      if (rateCount <= 2) {
        await sendMessageToUser(chatId, '⏳ 您的消息正在等待管理员同意后建立会话，请耐心等待，无需重复发送。');
      }
      return;
    }

    // 5) 转发用户消息至对应群话题（或拦截进入 General 疑似广告审核门禁）
    await forwardToTopic(chatId, message, state);
  }

  function classifyTopicError(description) {
    const d = String(description || '').toLowerCase();
    if (d.includes('topic_closed')) return 'closed';
    if (
      d.includes('thread not found') ||
      d.includes('topic_deleted') ||
      d.includes('topic_id_invalid') ||
      d.includes('message thread')
    ) {
      return 'gone';
    }
    return 'fail';
  }

  // 向目标话题发送文本并校验是否真实落入该话题，彻底根治话题被删后 Telegram 静默将消息投递到 General 的顽疾 (Issue #13)
  async function sendTextChecked(topicId, textBody, verifyRouting, extra = {}) {
    const res = await sendMessageToTopic(topicId, textBody, extra);
    if (!res.ok) {
      const kind = classifyTopicError(res.description);
      if (kind === 'fail') {
        console.error('sendMessageToTopic failed:', res.description);
      }
      return kind;
    }
    if (verifyRouting && routingThreadCheckEnabled && Number(res.result?.message_thread_id) !== Number(topicId)) {
      await deleteMessage(GROUP_ID, res.result?.message_id);
      return 'gone';
    }
    return 'ok';
  }

  // 媒体/相册并发安全探针：使用分布式锁确保同一相册多图并发时仅发 1 条探针，且在探针确认话题存活前不会把其余图片漏进 General
  async function verifyTopicForMedia(chatId, mapping, nickname) {
    const { topicId } = mapping;
    if (!routingThreadCheckEnabled) return { status: 'ok', probed: false };
    if (nowSec() - (Number(mapping.verified_at) || 0) <= PROBE_INTERVAL_SECONDS) {
      return { status: 'ok', probed: false };
    }

    const lockName = `probe:${chatId}`;
    const owner = randHex(8);
    for (let i = 0; i < 10; i++) {
      if (await acquireLock(lockName, owner, 8000)) {
        try {
          const freshMap = await getMapping(chatId);
          if (!freshMap || freshMap.topicId !== String(topicId)) {
            return { status: 'gone', probed: false };
          }
          if (nowSec() - (Number(freshMap.verified_at) || 0) <= PROBE_INTERVAL_SECONDS) {
            return { status: 'ok', probed: false };
          }
          const probeStatus = await sendTextChecked(topicId, `📎 ${nickname}:`, true, { disable_notification: true });
          if (probeStatus === 'ok') {
            const ts = nowSec();
            await D1.prepare(
              'UPDATE chat_topic_mappings SET verified_at = ?, last_active = ? WHERE chat_id = ? AND topic_id = ?'
            ).bind(ts, ts, chatId, String(topicId)).run();
            return { status: 'ok', probed: true };
          }
          return { status: probeStatus, probed: true };
        } finally {
          await releaseLock(lockName, owner);
        }
      }
      await sleep(120 + i * 80);
      const afterWait = await getMapping(chatId);
      if (!afterWait || afterWait.topicId !== String(topicId)) {
        return { status: 'gone', probed: false };
      }
      if (nowSec() - (Number(afterWait.verified_at) || 0) <= PROBE_INTERVAL_SECONDS) {
        return { status: 'ok', probed: false };
      }
    }
    return { status: 'ok', probed: false };
  }

  // 将疑似广告或严格门禁下的陌生人首信暂存并投递到 General 主话题，由管理员点“同意”后才建话题并转入消息
  async function quarantineToGeneralForApproval(chatId, userInfo, message, reasonLabel, riskScore, preMapping) {
    if (preMapping && Number(preMapping.user_msg_count || 0) === 0 && !asBool(preMapping.admin_replied)) {
      await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ?')
        .bind(chatId, String(preMapping.topicId)).run();
      await tg('deleteForumTopic', {
        chat_id: GROUP_ID,
        message_thread_id: Number(preMapping.topicId)
      });
    }

    const nickname = userInfo.nickname || userInfo.username || `User_${chatId}`;
    const uname = userInfo.rawUsername ? `@${userInfo.rawUsername}` : '无用户名';
    const sig = extractMessageSignals(message);
    const rawText = message.text || '';
    const rawBody = String(rawText || message.caption || '').trim();
    const previewContent = sliceCodePoints(
      `${sig.mediaTypeLabel ? sig.mediaTypeLabel + ' ' : ''}${rawBody || '(无文字说明媒体消息)'}`.replace(/\s+/g, ' ').trim(),
      240
    );

    const cardLines = [
      riskScore >= 35 ? '🚨 疑似广告拦截审核' : '🔔 新访客首信对话审核',
      '━━━━━━━━━━━━━━',
      `👤 用户：${nickname} (${uname})`,
      `🆔 ID：${chatId}`,
      `🚩 触发原因：${reasonLabel}${riskScore > 0 ? `（风险分 ${riskScore}）` : ''}`
    ];
    if (userInfo.bio) {
      cardLines.push(`📝 个人简介：${sliceCodePoints(userInfo.bio.replace(/\s+/g, ' '), 120)}`);
    }
    if (userInfo.hasPersonalChannel && userInfo.personalChannelTitle) {
      cardLines.push(`📢 主页绑定频道：${sliceCodePoints(userInfo.personalChannelTitle, 60)}`);
    }
    cardLines.push(
      `💬 待审内容：${previewContent}`,
      '━━━━━━━━━━━━━━',
      '点击「同意并建话题」后将自动为该用户建话题并送达此消息：'
    );

    const reviewButtons = [
      [
        { text: '✅ 同意并建话题', callback_data: `appr_ok_${chatId}` },
        { text: '🚫 拒绝并拉黑', callback_data: `appr_block_${chatId}` }
      ],
      [
        { text: '🙈 忽略本次', callback_data: `appr_ignore_${chatId}` }
      ]
    ];

    const sentCard = await sendMessageToGroup(null, cardLines.join('\n'), {
      reply_markup: { inline_keyboard: reviewButtons }
    });

    if (!sentCard.ok) {
      console.error('Failed to send General approval card:', sentCard.description);
      return false;
    }

    const reviewMsgId = sentCard.result?.message_id ? String(sentCard.result.message_id) : null;
    const prevQ = Number(await getSetting('quarantined_ads_count')) || 0;
    await D1.batch([
      D1.prepare(
        `UPDATE user_states
         SET approval_status = 'pending', held_msg_id = ?, held_text = ?, held_reason = ?, review_msg_id = ?
         WHERE chat_id = ?`
      ).bind(String(message.message_id), rawText || null, reasonLabel, reviewMsgId, chatId),
      D1.prepare("INSERT OR REPLACE INTO settings (key, value) VALUES ('quarantined_ads_count', ?)").bind(String(prevQ + 1))
    ]);

    await sendMessageToUser(
      chatId,
      '⏳ 您的消息已提交管理员审核，管理员点击同意后将立即送达并开启对话，请稍候。'
    );
    return true;
  }

  async function forwardToTopic(chatId, message, preloadedState = null) {
    const userInfo = await getUserInfo(chatId, message.from);
    const nickname = userInfo.nickname || userInfo.username;
    const rawText = message.text || '';
    const contentSample = sliceCodePoints(String(rawText || message.caption || '').trim(), 300);

    // 一次性批量读取当前话题映射与反广告/门禁配置，节省 D1 往返开销
    const preBatch = await D1.batch([
      D1.prepare('SELECT topic_id, verified_at, last_active, admin_replied, user_msg_count FROM chat_topic_mappings WHERE chat_id = ?').bind(chatId),
      D1.prepare("SELECT key, value FROM settings WHERE key IN ('ad_shield_enabled', 'stranger_gate_mode')")
    ]);
    const rawMapRow = preBatch[0]?.results?.[0] || null;
    const preMapping = rawMapRow
      ? {
          topicId: String(rawMapRow.topic_id),
          verified_at: rawMapRow.verified_at,
          last_active: rawMapRow.last_active,
          admin_replied: rawMapRow.admin_replied,
          user_msg_count: rawMapRow.user_msg_count,
          fresh: false
        }
      : null;
    const cfgMap = Object.fromEntries((preBatch[1]?.results || []).map((r) => [r.key, r.value]));
    const shieldEnabled = cfgMap.ad_shield_enabled !== 'false';
    const rawGate = (cfgMap.stranger_gate_mode || ENV_STRANGER_GATE_RAW || 'smart').toLowerCase();
    const gateMode = (rawGate === 'strict' || rawGate === 'auto_only') ? rawGate : 'smart';

    const stateObj = preloadedState || await getState(chatId);
    const isTrusted = asBool(stateObj?.is_trusted) || stateObj?.approval_status === 'approved' || asBool(preMapping?.admin_replied);

    // 实时智能反广告护盾 + General 疑似广告审核门禁（对尚未获得信任的新访客生效）
    if (!isTrusted) {
      const msgSignals = extractMessageSignals(message);
      const risk = evaluateAdRisk({
        nickname,
        username: userInfo.rawUsername || '',
        bio: userInfo.bio || '',
        messageText: contentSample,
        hasPersonalChannel: !!userInfo.hasPersonalChannel,
        hasBusinessIntro: !!userInfo.hasBusinessIntro,
        msgSignals,
        isDeactivated: !!userInfo.isDeactivated,
        adminReplied: false,
        totalMsgs: Number(preMapping?.user_msg_count) || 0,
        ageSeconds: 0
      });

      // 1) 高确信黑灰产垃圾广告 (score >= 85)：直接自动拉黑并秒删刚预建的空话题，零打扰
      if (shieldEnabled && risk.tier === 'high' && risk.score >= 85) {
        await blockUser(chatId);
        const prevCnt = Number(await getSetting('intercepted_ads_count')) || 0;
        await setSetting('intercepted_ads_count', String(prevCnt + 1));
        if (preMapping && Number(preMapping.user_msg_count || 0) <= 2) {
          await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ?')
            .bind(chatId, String(preMapping.topicId)).run();
          await tg('deleteForumTopic', {
            chat_id: GROUP_ID,
            message_thread_id: Number(preMapping.topicId)
          });
        }
        await sendMessageToUser(chatId, '⚠️ 您的消息触发反垃圾广告风控已被系统自动拦截。');
        return;
      }

      // 2) 疑似广告 (35 <= score < 85) 或 严格陌生人首信全审模式：拦截到 General 主话题提示管理员点“同意”后才放行
      const shouldQuarantine = gateMode === 'strict' || (shieldEnabled && gateMode === 'smart' && risk.tier === 'quarantine');
      if (shouldQuarantine) {
        const reasonText = risk.reason || '严格门禁：新访客首次发起对话需管理员同意';
        const heldOk = await quarantineToGeneralForApproval(chatId, userInfo, message, reasonText, risk.score, preMapping);
        if (heldOk) return;
      }
    }

    const formattedText = rawText ? `${nickname}:\n${rawText}` : '';
    const isSendablePlainText = !!rawText && formattedText.length <= 4000;

    for (let attempt = 0; attempt < 3; attempt++) {
      const mapping = (attempt === 0 && preMapping) ? preMapping : await getOrCreateTopic(chatId, userInfo);
      if (!mapping) {
        await sendMessageToUser(chatId, '无法创建话题，请稍后再试或联系管理员。');
        return;
      }

      const { topicId, fresh } = mapping;
      const shouldCheckRouting = !fresh;
      let status = 'ok';
      let verifiedNow = fresh;

      if (isSendablePlainText) {
        status = await sendTextChecked(topicId, formattedText, shouldCheckRouting);
        if (status === 'ok') verifiedNow = true;
      } else {
        if (shouldCheckRouting) {
          const probeRes = await verifyTopicForMedia(chatId, mapping, nickname);
          status = probeRes.status;
          if (probeRes.probed && status === 'ok') verifiedNow = true;
        }
        if (status === 'ok') {
          let copyRes = await tg('copyMessage', {
            chat_id: GROUP_ID,
            from_chat_id: message.chat.id,
            message_id: message.message_id,
            message_thread_id: Number(topicId)
          });
          if (!copyRes.ok && /can't be copied|message to copy|poll|dice|story|game/i.test(copyRes.description || '')) {
            // 骰子、测验投票、动态等不支持 copyMessage 的特殊消息自动回退为 forwardMessage
            copyRes = await tg('forwardMessage', {
              chat_id: GROUP_ID,
              from_chat_id: message.chat.id,
              message_id: message.message_id,
              message_thread_id: Number(topicId)
            });
          }
          if (!copyRes.ok) {
            status = classifyTopicError(copyRes.description);
            if (status === 'fail') {
              console.error('copyMessage to topic failed:', redact(copyRes.description));
            }
          }
        }
      }

      if (status === 'ok') {
        const ts = nowSec();
        const previewVal = contentSample || null;
        if (verifiedNow) {
          await D1.prepare(
            `UPDATE chat_topic_mappings
             SET last_active = ?, verified_at = ?, user_msg_count = COALESCE(user_msg_count, 0) + 1,
                 last_msg_preview = COALESCE(?, last_msg_preview), nickname_snapshot = ?
             WHERE chat_id = ? AND topic_id = ?`
          ).bind(ts, ts, previewVal, nickname, chatId, String(topicId)).run();
        } else {
          await D1.prepare(
            `UPDATE chat_topic_mappings
             SET last_active = ?, user_msg_count = COALESCE(user_msg_count, 0) + 1,
                 last_msg_preview = COALESCE(?, last_msg_preview), nickname_snapshot = ?
             WHERE chat_id = ? AND topic_id = ?`
          ).bind(ts, previewVal, nickname, chatId, String(topicId)).run();
        }
        return;
      }

      if (status === 'closed') {
        const reopen = await tg('reopenForumTopic', {
          chat_id: GROUP_ID,
          message_thread_id: Number(topicId)
        });
        if (reopen.ok) continue;
        break;
      }

      if (status === 'gone') {
        await D1.prepare(
          'DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ?'
        ).bind(chatId, String(topicId)).run();
        continue;
      }

      break;
    }

    await sendMessageToUser(chatId, '消息转发失败，请稍后再试或联系管理员。');
  }

  async function getUserInfo(chatId, fromObj = null) {
    const cached = userInfoCache.get(chatId);
    if (cached) return cached;

    const data = await tg('getChat', { chat_id: chatId });
    if (!data.ok) {
      // getChat 失败时尝试利用 message.from 兜底，且不写入长期缓存以便后续自动恢复
      if (fromObj && (fromObj.first_name || fromObj.username)) {
        const rawFromName = fromObj.first_name
          ? `${fromObj.first_name}${fromObj.last_name ? ' ' + fromObj.last_name : ''}`
          : '';
        const fallbackNick = sanitizeTopicTitle(rawFromName, fromObj.username || `User_${chatId}`);
        return {
          id: fromObj.id || chatId,
          username: fromObj.username || `User_${chatId}`,
          rawUsername: fromObj.username || null,
          nickname: fallbackNick
        };
      }
      return {
        id: chatId,
        username: `User_${chatId}`,
        rawUsername: null,
        nickname: `User_${chatId}`
      };
    }

    const r = data.result || {};
    const isDeactivated = !r.first_name && !r.last_name && !r.username;
    const rawName = r.first_name ? `${r.first_name}${r.last_name ? ' ' + r.last_name : ''}` : '';
    const nickname = sanitizeTopicTitle(rawName, r.username || `User_${chatId}`);
    const bio = r.bio ? sliceCodePoints(String(r.bio).trim(), 300) : '';
    const hasPersonalChannel = !!(r.personal_chat && r.personal_chat.id);
    const personalChannelTitle = r.personal_chat
      ? String(r.personal_chat.title || r.personal_chat.username || '').trim()
      : '';
    const hasBusinessIntro = !!(r.business_intro || r.business_location || r.business_opening_hours);
    const info = {
      id: r.id || chatId,
      username: r.username || `User_${chatId}`,
      rawUsername: r.username || null,
      nickname,
      bio,
      hasPersonalChannel,
      personalChannelTitle,
      hasBusinessIntro,
      isDeactivated
    };
    userInfoCache.set(chatId, info, 10 * 60 * 1000);
    return info;
  }

  async function getMapping(chatId) {
    const row = await D1.prepare(
      'SELECT topic_id, verified_at, last_active, admin_replied, user_msg_count FROM chat_topic_mappings WHERE chat_id = ?'
    ).bind(chatId).first();
    return row
      ? {
          topicId: String(row.topic_id),
          verified_at: row.verified_at,
          last_active: row.last_active,
          admin_replied: row.admin_replied,
          user_msg_count: row.user_msg_count,
          fresh: false
        }
      : null;
  }

  // 跨实例安全的话题获取与创建（D1 分布式锁保证同一用户高并发多消息绝不重复创建两个话题）
  async function getOrCreateTopic(chatId, userInfo) {
    let mapping = await getMapping(chatId);
    if (mapping) return mapping;

    const lockName = `topic:${chatId}`;
    const owner = randHex(8);
    for (let i = 0; i < 15; i++) {
      if (await acquireLock(lockName, owner, 30000)) {
        try {
          mapping = await getMapping(chatId);
          if (mapping) return mapping;

          const topicId = await createForumTopic(userInfo);
          if (!topicId) return null;

          const ts = nowSec();
          const nickSnap = userInfo.nickname || userInfo.username || `User_${chatId}`;
          await D1.prepare(
            `INSERT INTO chat_topic_mappings (chat_id, topic_id, last_active, verified_at, nickname_snapshot)
             VALUES (?, ?, ?, ?, ?)
             ON CONFLICT(chat_id) DO UPDATE SET
               topic_id = excluded.topic_id,
               last_active = excluded.last_active,
               verified_at = excluded.verified_at,
               nickname_snapshot = COALESCE(excluded.nickname_snapshot, chat_topic_mappings.nickname_snapshot)`
          ).bind(chatId, String(topicId), ts, ts, nickSnap).run();

          return {
            topicId: String(topicId),
            verified_at: ts,
            last_active: ts,
            admin_replied: 0,
            user_msg_count: 0,
            fresh: true
          };
        } finally {
          await releaseLock(lockName, owner);
        }
      }

      await sleep(Math.min(200 + i * 150, 1000));
      mapping = await getMapping(chatId);
      if (mapping) return mapping;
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
    if (!created.ok || !created.result?.message_thread_id) {
      console.error('createForumTopic failed:', created.description);
      return null;
    }

    const topicId = created.result.message_thread_id;
    const formattedTime = new Date(nowMs()).toISOString().replace('T', ' ').substring(0, 19);
    const displayUsername = userInfo.rawUsername ? `@${userInfo.rawUsername}` : '无';
    const notificationFooter = await getNotificationContent();
    const cardText =
      `昵称: ${nickname}\n` +
      `用户名: ${displayUsername}\n` +
      `UserID: ${userInfo.id}\n` +
      `发起时间: ${formattedTime}\n\n` +
      `${notificationFooter}`;

    const pinned = await sendMessageToTopic(topicId, cardText);
    if (pinned.ok && pinned.result?.message_id) {
      // 自适应路由检测校准：若服务端对新建话题首条消息不回传 message_thread_id，则自动停用该字段比对以防误判删话题
      if (Number(pinned.result?.message_thread_id) !== Number(topicId) && routingThreadCheckEnabled) {
        routingThreadCheckEnabled = false;
        console.error('sendMessage result lacks message_thread_id; automatic thread routing check disabled');
      }
      await tg('pinChatMessage', {
        chat_id: GROUP_ID,
        message_id: pinned.result.message_id,
        message_thread_id: Number(topicId),
        disable_notification: true
      });
    }

    return topicId;
  }

  // ───────────────────────── 人机验证下发、原子核销与三种验证模式实现 ─────────────────────────
  async function issueChallenge(chatId, { force = false, previewText = '' } = {}) {
    const sec = nowSec();
    const token = randHex(16);
    const expiry = sec + CHALLENGE_TTL_SECONDS;
    const mode = await getEffectiveVerifyMode();

    let buttonChallenge = null;
    let storedSecretCode = null;
    if (mode === 'button') {
      buttonChallenge = buildHumanChallenge();
      storedSecretCode = `idx:${buttonChallenge.correctIndex}`;
    } else if (mode === 'image') {
      storedSecretCode = generateCaptchaCode(5);
    }

    const forceFlag = force ? 1 : 0;
    const claimRes = await D1.batch([
      D1.prepare(
        `INSERT OR IGNORE INTO user_states (chat_id, is_blocked, is_verified, is_first_verification, is_verifying, verify_attempts)
         VALUES (?, 0, 0, 1, 0, 0)`
      ).bind(chatId),
      D1.prepare(
        'SELECT is_blocked, last_verification_message_id, verify_locked_until FROM user_states WHERE chat_id = ?'
      ).bind(chatId),
      D1.prepare(
        `UPDATE user_states
         SET verify_token = ?, verification_code = ?, code_expiry = ?, is_verifying = 1
         WHERE chat_id = ?
           AND is_blocked NOT IN (1, '1', 'true', 'TRUE')
           AND (verify_locked_until IS NULL OR verify_locked_until <= ?)
           AND (? = 1 OR verify_token IS NULL OR code_expiry IS NULL OR code_expiry <= ?)`
      ).bind(token, storedSecretCode, expiry, chatId, sec, forceFlag, sec)
    ]);

    const prevState = claimRes[1]?.results?.[0] || null;
    const wonClaim = (claimRes[2]?.meta?.changes || 0) === 1;

    if (!wonClaim) {
      if (prevState && asBool(prevState.is_blocked)) {
        return 'blocked';
      }
      if (prevState && prevState.verify_locked_until && Number(prevState.verify_locked_until) > sec) {
        const remainMins = Math.max(1, Math.ceil((Number(prevState.verify_locked_until) - sec) / 60));
        await sendMessageToUser(chatId, `验证失败次数过多，请 ${remainMins} 分钟后再试。`);
        return 'locked';
      }
      return 'pending';
    }

    if (prevState?.last_verification_message_id) {
      await deleteMessage(chatId, prevState.last_verification_message_id);
    }

    const previewNotice = previewText
      ? `（刚才发送的「${previewText}」暂未转发，请验证通过后重新发送）\n`
      : '';
    const webBase = BASE_URL || origin;

    let promptBody;
    let replyMarkup;

    if (mode === 'turnstile') {
      promptBody =
        `🔐 请先点击下方按钮，在网页中完成人机验证（5 分钟内有效）。\n${previewNotice}` +
        `验证完成后即可直接返回发送消息。`;
      replyMarkup = {
        inline_keyboard: [[{ text: '🔐 点击进行人机验证', url: `${webBase}/verify?t=${token}` }]]
      };
    } else if (mode === 'image') {
      promptBody =
        `🖼️ 请先点击下方按钮，打开网页输入图形验证码完成验证（5 分钟内有效）。\n${previewNotice}` +
        `验证完成后即可直接返回发送消息。`;
      replyMarkup = {
        inline_keyboard: [[{ text: '🖼️ 点击打开图形验证码', url: `${webBase}/verify?t=${token}` }]]
      };
    } else {
      promptBody =
        `🛡️ 请先完成人机验证后再发送消息（5 分钟内有效）。\n${previewNotice}` +
        `${buttonChallenge.prompt}（点击下方按钮完成验证）`;
      // callback_data 仅包含一次性随机 token 与选项序号 0..3，绝不暴露答案或对错标记
      const rowButtons = buttonChallenge.options.map((label, idx) => ({
        text: String(label),
        callback_data: `v:${token}:${idx}`
      }));
      replyMarkup = {
        inline_keyboard: [rowButtons]
      };
    }

    const sent = await sendMessageToUser(chatId, promptBody, { reply_markup: replyMarkup });
    if (sent.ok && sent.result?.message_id) {
      await D1.prepare(
        'UPDATE user_states SET last_verification_message_id = ? WHERE chat_id = ? AND verify_token = ?'
      ).bind(String(sent.result.message_id), chatId, token).run();
      return 'issued';
    }

    // 发送失败时立即回滚占位，避免用户卡在“待验证”状态无法重试
    await D1.prepare(
      `UPDATE user_states
       SET verify_token = NULL, verification_code = NULL, code_expiry = NULL, is_verifying = 0
       WHERE chat_id = ? AND verify_token = ?`
    ).bind(chatId, token).run();
    console.error('Failed to send verification challenge:', sent.description);
    return 'error';
  }

  // 在 D1 单事务中原子消费一次性 token：并发多次点击或重放只有第一次能成功拿到记录
  async function consumeVerifyToken(token, expectedChatId = null) {
    const sec = nowSec();
    if (expectedChatId) {
      const res = await D1.batch([
        D1.prepare(
          `SELECT chat_id, verification_code, verify_attempts, last_verification_message_id
           FROM user_states
           WHERE chat_id = ? AND verify_token = ? AND code_expiry > ? AND verification_code IS NOT NULL`
        ).bind(expectedChatId, token, sec),
        D1.prepare(
          `UPDATE user_states
           SET verify_token = NULL
           WHERE chat_id = ? AND verify_token = ? AND code_expiry > ? AND verification_code IS NOT NULL`
        ).bind(expectedChatId, token, sec)
      ]);
      if ((res[1]?.meta?.changes || 0) !== 1) return null;
      return res[0]?.results?.[0] || null;
    }

    const res = await D1.batch([
      D1.prepare(
        `SELECT chat_id, verification_code, verify_attempts, last_verification_message_id
         FROM user_states
         WHERE verify_token = ? AND code_expiry > ?`
      ).bind(token, sec),
      D1.prepare(
        `UPDATE user_states
         SET verify_token = NULL
         WHERE verify_token = ? AND code_expiry > ?`
      ).bind(token, sec)
    ]);
    if ((res[1]?.meta?.changes || 0) !== 1) return null;
    return res[0]?.results?.[0] || null;
  }

  async function markVerified(chatId) {
    const verifiedUntil = nowSec() + EFFECTIVE_VERIFIED_TTL_SECONDS;
    const windowMs = nowMs();
    await D1.batch([
      D1.prepare(
        `INSERT INTO user_states (chat_id, is_blocked, is_verified, verified_expiry, is_first_verification, is_verifying, verify_attempts)
         VALUES (?, 0, 1, ?, 0, 0, 0)
         ON CONFLICT(chat_id) DO UPDATE SET
           is_verified = 1,
           verified_expiry = ?,
           verification_code = NULL,
           code_expiry = NULL,
           verify_token = NULL,
           verify_attempts = 0,
           verify_locked_until = NULL,
           last_verification_message_id = NULL,
           is_first_verification = 0,
           is_verifying = 0`
      ).bind(chatId, verifiedUntil, verifiedUntil),
      D1.prepare(
        `INSERT INTO message_rates (chat_id, message_count, window_start)
         VALUES (?, 0, ?)
         ON CONFLICT(chat_id) DO UPDATE SET message_count = 0, window_start = ?`
      ).bind(chatId, windowMs, windowMs)
    ]);
  }

  // 仅在用户资料干净且未开启“陌生人全审严格门禁”时预建话题，避免广告号刚过验证就在左侧列表制造空垃圾话题
  async function maybePreCreateTopicForCleanUser(chatId, info, stateObj = null) {
    const st = stateObj || await getState(chatId);
    if (asBool(st?.is_trusted) || st?.approval_status === 'approved') {
      await getOrCreateTopic(chatId, info);
      return;
    }
    const gateMode = await getStrangerGateMode();
    if (gateMode === 'strict') return;

    const shieldEnabled = (await getSetting('ad_shield_enabled')) !== 'false';
    if (shieldEnabled) {
      const profileRisk = evaluateAdRisk({
        nickname: info.nickname,
        username: info.rawUsername || '',
        bio: info.bio || '',
        hasPersonalChannel: !!info.hasPersonalChannel,
        hasBusinessIntro: !!info.hasBusinessIntro,
        isDeactivated: !!info.isDeactivated
      });
      if (profileRisk.score >= 35) {
        return;
      }
    }
    await getOrCreateTopic(chatId, info);
  }

  async function onVerifiedSuccess(chatId) {
    const header = await getVerificationSuccessHeader();
    const textBody = header
      ? `✅ 验证成功！\n${header}\n你好，欢迎使用私聊机器人，现在可以发送消息了。`
      : '✅ 验证成功！\n你好，欢迎使用私聊机器人，现在可以发送消息了。';
    await sendMessageToUser(chatId, textBody);
    const info = await getUserInfo(chatId);
    await maybePreCreateTopicForCleanUser(chatId, info);
  }

  // Telegram 内联按钮验证回调处理 (Issues #5, #11, #14)
  async function handleVerifyCallback(cb) {
    const chatId = String(cb.message?.chat?.id ?? '');
    const msgId = cb.message?.message_id;
    const parts = String(cb.data || '').split(':');
    let answered = false;

    const ack = async (notice, alert = false) => {
      answered = true;
      await answerCb(cb.id, notice, alert);
    };

    try {
      const mode = await getEffectiveVerifyMode();
      if (mode !== 'button') {
        await ack('验证方式已更新，请重新发送消息获取最新验证链接', true);
        if (chatId && msgId) await deleteMessage(chatId, msgId);
        return;
      }

      if (
        !chatId ||
        String(cb.from?.id ?? '') !== chatId ||
        parts.length !== 3 ||
        !/^[a-f0-9]{32}$/.test(parts[1]) ||
        !/^-?\d{1,6}$/.test(parts[2])
      ) {
        await ack();
        return;
      }

      const [, token, selectedChoice] = parts;
      const consumed = await consumeVerifyToken(token, chatId);

      if (!consumed) {
        const cur = await D1.prepare(
          'SELECT verify_token, code_expiry, is_verified, verified_expiry FROM user_states WHERE chat_id = ?'
        ).bind(chatId).first();
        const sec = nowSec();

        if (cur && asBool(cur.is_verified) && Number(cur.verified_expiry) > sec) {
          await ack('您已通过验证');
          await deleteMessage(chatId, msgId);
          return;
        }
        if (cur && cur.verify_token && Number(cur.code_expiry) > sec) {
          await ack('该验证按钮已失效，请使用最新一条验证消息', true);
          await deleteMessage(chatId, msgId);
          return;
        }
        await ack('验证码已过期，已为您发送新的验证');
        await deleteMessage(chatId, msgId);
        await issueChallenge(chatId);
        return;
      }

      const storedCode = String(consumed.verification_code || '');
      const isCorrect = storedCode.startsWith('idx:')
        ? `idx:${selectedChoice}` === storedCode
        : selectedChoice === storedCode;

      if (isCorrect) {
        await ack('✅ 验证成功');
        await deleteMessage(chatId, msgId);
        await markVerified(chatId);
        await onVerifiedSuccess(chatId);
        return;
      }

      const fails = (Number(consumed.verify_attempts) || 0) + 1;
      await deleteMessage(chatId, msgId);

      if (fails >= MAX_VERIFY_FAILS) {
        await D1.prepare(
          `UPDATE user_states
           SET verify_attempts = 0, verify_locked_until = ?, is_verifying = 0, verification_code = NULL, code_expiry = NULL
           WHERE chat_id = ?`
        ).bind(nowSec() + FAIL_LOCK_SECONDS, chatId).run();
        await ack('答错次数过多，请稍后再试', true);
        await sendMessageToUser(chatId, `验证失败次数过多，请 ${FAIL_LOCK_SECONDS / 60} 分钟后再试。`);
        return;
      }

      await D1.prepare('UPDATE user_states SET verify_attempts = ? WHERE chat_id = ?').bind(fails, chatId).run();
      await ack(`答案错误，还可尝试 ${MAX_VERIFY_FAILS - fails} 次`);
      await issueChallenge(chatId);
    } finally {
      if (!answered) {
        await answerCb(cb.id);
      }
    }
  }

  // 兼容刚从 1.x 升级时用户点击历史遗留的 `verify_...` 旧按钮：友好提示并自动换发新版验证题，绝不卡死
  async function handleLegacyV1VerifyCallback(cb) {
    const chatId = String(cb.message?.chat?.id ?? '');
    const msgId = cb.message?.message_id;
    await answerCb(cb.id, '验证系统已升级，已为您生成新验证题');
    if (chatId && String(cb.from?.id ?? '') === chatId) {
      if (msgId) await deleteMessage(chatId, msgId);
      await issueChallenge(chatId, { force: true });
    }
  }

  // ───────────────────────── 模式 2：内置零配置 SVG 图形验证码网页处理 ─────────────────────────
  async function handleImageCaptchaPage(url, method = 'GET') {
    const token = url.searchParams.get('t') || '';
    if (!/^[a-f0-9]{32}$/.test(token)) {
      return htmlCardResponse('链接无效', '<h3>⚠️ 链接无效</h3><p>验证链接格式不正确，请返回 Telegram 重新获取。</p>', 400);
    }

    const sec = nowSec();
    const row = await D1.prepare(
      'SELECT chat_id, verification_code, verify_locked_until FROM user_states WHERE verify_token = ? AND code_expiry > ?'
    ).bind(token, sec).first();

    if (!row || (row.verify_locked_until && Number(row.verify_locked_until) > sec)) {
      return htmlCardResponse(
        '链接已失效',
        '<h3>⏳ 验证链接已失效</h3><p>请回到 Telegram 重新发送任意消息或 <code>/start</code> 获取新的验证链接。</p>',
        410
      );
    }

    let code = String(row.verification_code || '');
    // 若用户通过 GET 点击“换一张”或原先模式切换尚未生成图形码，则实时刷新验证码字符（HEAD 预检不修改状态）
    if (method === 'GET' && (url.searchParams.get('refresh') === '1' || !/^[A-Z0-9]{5}$/.test(code))) {
      code = generateCaptchaCode(5);
      const upd = await D1.prepare(
        'UPDATE user_states SET verification_code = ? WHERE verify_token = ? AND code_expiry > ?'
      ).bind(code, token, sec).run();
      if ((upd?.meta?.changes || 0) !== 1) {
        return htmlCardResponse('链接已失效', '<h3>⏳ 验证链接已失效</h3><p>请回到 Telegram 重新获取。</p>', 410);
      }
    }

    const svgGraphic = renderCaptchaSvg(code);
    return htmlCardResponse(
      '图形验证码 - 人机验证',
      `<h3>🛡️ 请输入图形验证码</h3>
       <p>请输入下方图片中的 5 位字符（不区分大小写）</p>
       <div style="margin:14px auto">${svgGraphic}</div>
       <div><a class="sub-link" href="/verify?t=${escapeHtml(token)}&amp;refresh=1">🔄 看不清？点击换一张</a></div>
       <form id="f" method="POST" action="/verify" onsubmit="if(window._s)return false;window._s=true;">
         <input type="hidden" name="t" value="${escapeHtml(token)}">
         <div style="position:absolute;left:-9999px;top:-9999px" aria-hidden="true">
           <input type="text" name="website_url" tabindex="-1" autocomplete="off">
         </div>
         <div>
           <input class="input-box" type="text" name="code" maxlength="5" minlength="5" autocomplete="off" autocapitalize="characters" spellcheck="false" placeholder="5位验证码" required autofocus>
         </div>
         <button type="submit">确认提交</button>
       </form>`
    );
  }

  async function handleImageCaptchaPost(request) {
    const contentLen = Number(request.headers.get('content-length') || 0);
    if (contentLen > MAX_FORM_BODY_BYTES) {
      return htmlCardResponse('请求过大', '<p>提交内容超出限制。</p>', 413);
    }

    let form;
    try {
      form = await request.formData();
    } catch (_) {
      return htmlCardResponse('请求无效', '<p>表单格式无效，请刷新重试。</p>', 400);
    }

    // 蜜罐字段防自动化填表爬虫
    if (String(form.get('website_url') || '').trim() !== '') {
      return htmlCardResponse('验证拒绝', '<p>检测到异常自动化提交。</p>', 403);
    }

    const token = String(form.get('t') || '').trim();
    const inputCode = String(form.get('code') || '').trim().toUpperCase();
    if (!/^[a-f0-9]{32}$/.test(token)) {
      return htmlCardResponse('链接无效', '<p>验证链接无效。</p>', 400);
    }

    const retryLink = `<p><a class="btn" href="/verify?t=${escapeHtml(token)}">重新输入</a></p>`;
    if (!/^[A-Z0-9]{4,8}$/.test(inputCode)) {
      return htmlCardResponse('请输入验证码', `<p>请输入图片中的 5 位字母或数字。</p>${retryLink}`, 400);
    }

    const sec = nowSec();
    const row = await D1.prepare(
      `SELECT chat_id, verification_code, verify_attempts, last_verification_message_id, verify_locked_until
       FROM user_states WHERE verify_token = ? AND code_expiry > ?`
    ).bind(token, sec).first();

    if (!row || !row.verification_code || (row.verify_locked_until && Number(row.verify_locked_until) > sec)) {
      return htmlCardResponse(
        '链接已失效',
        '<p>验证链接已失效或已使用。若 Telegram 中已收到「验证成功」提示，直接返回聊天即可；否则请重新发送消息获取新链接。</p>',
        410
      );
    }

    if (timingSafeEqual(inputCode, String(row.verification_code).toUpperCase())) {
      const consumed = await consumeVerifyToken(token, String(row.chat_id));
      if (!consumed) {
        return htmlCardResponse('链接已使用', '<p>该验证链接已完成核销，请直接返回 Telegram 聊天。</p>', 410);
      }
      await markVerified(consumed.chat_id);
      bg((async () => {
        await deleteMessage(consumed.chat_id, consumed.last_verification_message_id);
        await onVerifiedSuccess(consumed.chat_id);
      })());
      return htmlCardResponse('验证成功', '<h3>✅ 验证成功</h3><p>请回到 Telegram 继续发送消息。</p>', 200);
    }

    // 验证码输入错误：原子递增错误次数并立即更换新图形码，防止同一张图片被脚本反复穷举
    const fails = (Number(row.verify_attempts) || 0) + 1;
    if (fails >= MAX_VERIFY_FAILS) {
      await D1.prepare(
        `UPDATE user_states
         SET verify_token = NULL, verification_code = NULL, code_expiry = NULL, is_verifying = 0,
             verify_attempts = 0, verify_locked_until = ?
         WHERE chat_id = ? AND verify_token = ?`
      ).bind(sec + FAIL_LOCK_SECONDS, row.chat_id, token).run();

      bg((async () => {
        await deleteMessage(row.chat_id, row.last_verification_message_id);
        await sendMessageToUser(row.chat_id, `验证失败次数过多，请 ${FAIL_LOCK_SECONDS / 60} 分钟后再试。`);
      })());

      return htmlCardResponse(
        '验证暂时锁定',
        `<h3>🚫 错误次数过多</h3><p>您已连续输入错误 ${MAX_VERIFY_FAILS} 次，请 ${FAIL_LOCK_SECONDS / 60} 分钟后回到 Telegram 重试。</p>`,
        429
      );
    }

    const rotatedCode = generateCaptchaCode(5);
    await D1.prepare(
      'UPDATE user_states SET verify_attempts = ?, verification_code = ? WHERE chat_id = ? AND verify_token = ?'
    ).bind(fails, rotatedCode, row.chat_id, token).run();

    return htmlCardResponse(
      '验证码错误',
      `<h3>❌ 验证码不正确</h3><p>还剩余 <b>${MAX_VERIFY_FAILS - fails}</b> 次机会，验证码已自动刷新。</p>${retryLink}`,
      403
    );
  }

  // ───────────────────────── 模式 3：Cloudflare Turnstile 网页人机验证处理 ─────────────────────────
  async function handleTurnstilePage(url) {
    const token = url.searchParams.get('t') || '';
    if (!/^[a-f0-9]{32}$/.test(token)) {
      return htmlCardResponse('链接无效', '<p>链接无效。</p>', 400);
    }
    const row = await D1.prepare(
      'SELECT chat_id FROM user_states WHERE verify_token = ? AND code_expiry > ?'
    ).bind(token, nowSec()).first();

    if (!row) {
      return htmlCardResponse('链接已失效', '<p>验证链接已失效，请回到 Telegram 重新发送消息获取新的验证。</p>', 410);
    }

    return htmlCardResponse(
      '人机验证',
      `<h3>🔐 请完成人机验证</h3>
       <p>通过下方安全检测后将自动提交</p>
       <form id="f" method="POST" action="/verify" onsubmit="if(window._s)return false;window._s=true;">
         <input type="hidden" name="t" value="${escapeHtml(token)}">
         <div style="display:flex;justify-content:center;margin:16px 0">
           <div class="cf-turnstile" data-sitekey="${escapeHtml(TURNSTILE_SITE_KEY)}" data-callback="ctt_done"></div>
         </div>
         <p id="err" style="display:none;color:#dc2626;font-size:14px">验证组件加载失败，请检查网络或关闭广告拦截插件后刷新重试。</p>
         <button type="submit">提交验证</button>
       </form>
       <script>function ctt_done(){var f=document.getElementById('f');if(!window._s&&f){window._s=true;f.submit();}}</script>
       <script src="https://challenges.cloudflare.com/turnstile/v0/api.js" async defer onerror="document.getElementById('err').style.display='block'"></script>`
    );
  }

  async function handleTurnstilePost(request) {
    const contentLen = Number(request.headers.get('content-length') || 0);
    if (contentLen > MAX_FORM_BODY_BYTES) {
      return htmlCardResponse('请求过大', '<p>提交数据过大。</p>', 413);
    }

    let form;
    try {
      form = await request.formData();
    } catch (_) {
      return htmlCardResponse('请求无效', '<p>请求无效。</p>', 400);
    }

    const token = String(form.get('t') || '').trim();
    const cfResponse = sliceCodePoints(String(form.get('cf-turnstile-response') || '').trim(), 4096);
    if (!/^[a-f0-9]{32}$/.test(token)) {
      return htmlCardResponse('链接无效', '<p>链接无效。</p>', 400);
    }

    const retryLink = `<p><a class="btn" href="/verify?t=${escapeHtml(token)}">点击重新验证</a></p>`;
    if (!cfResponse) {
      return htmlCardResponse('请完成验证', `<p>请先勾选完成人机验证再提交。</p>${retryLink}`, 400);
    }

    const live = await D1.prepare(
      'SELECT chat_id FROM user_states WHERE verify_token = ? AND code_expiry > ?'
    ).bind(token, nowSec()).first();

    if (!live) {
      return htmlCardResponse(
        '链接已失效',
        '<p>验证链接已失效或已使用。若 Telegram 中已收到「验证成功」提示，直接返回聊天即可；否则请重新发送消息获取新链接。</p>',
        410
      );
    }

    const verifyBody = new URLSearchParams({
      secret: TURNSTILE_SECRET,
      response: cfResponse,
      idempotency_key: crypto.randomUUID()
    });
    const clientIp = request.headers.get('CF-Connecting-IP');
    if (clientIp) verifyBody.set('remoteip', clientIp);

    let verifyJson = null;
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 8000);
    try {
      const verifyRes = await fetch('https://challenges.cloudflare.com/turnstile/v0/siteverify', {
        method: 'POST',
        body: verifyBody,
        signal: controller.signal
      });
      verifyJson = await verifyRes.json();
    } catch (_) {
      return htmlCardResponse('服务暂时不可用', `<p>验证服务连接超时，请稍后重试。</p>${retryLink}`, 503);
    } finally {
      clearTimeout(timer);
    }

    if (!verifyJson || !verifyJson.success) {
      return htmlCardResponse('验证未通过', `<p>人机验证未通过，请重试。</p>${retryLink}`, 403);
    }

    const consumed = await consumeVerifyToken(token);
    if (!consumed) {
      return htmlCardResponse(
        '链接已使用',
        '<p>验证链接已失效或已使用。若 Telegram 中已收到「验证成功」提示，直接返回聊天即可；否则请重新发送消息获取新链接。</p>',
        410
      );
    }

    await markVerified(consumed.chat_id);
    bg((async () => {
      await deleteMessage(consumed.chat_id, consumed.last_verification_message_id);
      await onVerifiedSuccess(consumed.chat_id);
    })());

    return htmlCardResponse('验证成功', '<h3>✅ 验证成功</h3><p>请回到 Telegram 发送消息。</p>', 200);
  }

  // ───────────────────────── 智能历史广告扫描与批量清理中心 ─────────────────────────
  async function scanHistoricalAdsBatch(batchLimit = ADS_SCAN_BATCH_SIZE) {
    const sec = nowSec();
    // 先将旧版 1.x 未回填 last_active 的记录从 message_rates 同步一次
    await D1.prepare(
      `UPDATE chat_topic_mappings
       SET last_active = (
         SELECT CAST(mr.window_start / 1000 AS INTEGER)
         FROM message_rates mr
         WHERE mr.chat_id = chat_topic_mappings.chat_id
           AND mr.window_start IS NOT NULL
           AND mr.window_start > 0
       )
       WHERE last_active IS NULL`
    ).run();

    const rowsRes = await D1.prepare(
      `SELECT m.chat_id, m.topic_id, m.last_active, m.admin_replied, m.user_msg_count,
              m.last_msg_preview, m.nickname_snapshot,
              u.is_blocked,
              r.message_count AS rate_msg_count
       FROM chat_topic_mappings m
       LEFT JOIN user_states u ON u.chat_id = m.chat_id
       LEFT JOIN message_rates r ON r.chat_id = m.chat_id
       WHERE COALESCE(m.admin_replied, 0) = 0 AND m.scanned_at IS NULL
       ORDER BY COALESCE(m.last_active, 0) ASC
       LIMIT ?`
    ).bind(batchLimit).all();

    const candidates = rowsRes.results || [];
    let scannedNow = 0;

    for (const row of candidates) {
      scannedNow++;
      const isBlocked = asBool(row.is_blocked);
      let nickname = row.nickname_snapshot || `User_${row.chat_id}`;
      let username = '';
      let bio = '';
      let isDeactivated = false;

      if (!isBlocked) {
        const chatRes = await tg('getChat', { chat_id: row.chat_id }, 1);
        if (!chatRes.ok) {
          if (/deactivated|chat not found|peer_id_invalid|user_is_blocked|forbidden/i.test(chatRes.description || '')) {
            isDeactivated = true;
          }
        } else {
          const info = chatRes.result || {};
          if (!info.first_name && !info.last_name && !info.username) {
            isDeactivated = true;
            nickname = '已注销账号';
          } else {
            const fullName = info.first_name
              ? `${info.first_name}${info.last_name ? ' ' + info.last_name : ''}`
              : '';
            nickname = sanitizeTopicTitle(fullName, info.username || nickname);
            username = info.username || '';
            bio = info.bio ? sliceCodePoints(String(info.bio).trim(), 300) : '';
          }
        }
      }

      const totalMsgs = Math.max(Number(row.user_msg_count) || 0, Number(row.rate_msg_count) || 0);
      const ageSeconds = row.last_active ? Math.max(0, sec - Number(row.last_active)) : 7 * 86400;
      const risk = evaluateAdRisk({
        nickname,
        username,
        bio,
        messageText: row.last_msg_preview || '',
        isDeactivated,
        isBlocked,
        adminReplied: false,
        totalMsgs,
        ageSeconds
      });

      await D1.prepare(
        `UPDATE chat_topic_mappings
         SET spam_score = ?, spam_reason = ?, scanned_at = ?, nickname_snapshot = ?
         WHERE chat_id = ? AND topic_id = ?`
      ).bind(risk.score, risk.reason, sec, nickname, row.chat_id, row.topic_id).run();
    }

    return scannedNow;
  }

  async function purgeFlaggedTopics(tierMode, currentTopicId = null, batchLimit = ADS_DELETE_BATCH_SIZE) {
    const excludeTid = currentTopicId ? String(currentTopicId) : '';
    const sql = tierMode === 'suspect'
      ? `SELECT chat_id, topic_id, nickname_snapshot, spam_reason
         FROM chat_topic_mappings
         WHERE COALESCE(admin_replied, 0) = 0
           AND spam_score >= 40 AND spam_score < 80
           AND topic_id != ?
         LIMIT ?`
      : `SELECT chat_id, topic_id, nickname_snapshot, spam_reason
         FROM chat_topic_mappings
         WHERE COALESCE(admin_replied, 0) = 0
           AND spam_score >= 80
           AND topic_id != ?
         LIMIT ?`;

    const rowsRes = await D1.prepare(sql).bind(excludeTid, batchLimit).all();
    const targets = rowsRes.results || [];
    let deletedCount = 0;

    for (const row of targets) {
      const delTopicRes = await tg('deleteForumTopic', {
        chat_id: GROUP_ID,
        message_thread_id: Number(row.topic_id)
      });
      const alreadyGone = !delTopicRes.ok &&
        /thread not found|topic_deleted|topic_id_invalid|message_id_invalid/i.test(delTopicRes.description || '');

      if (delTopicRes.ok || alreadyGone) {
        await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ? AND topic_id = ?')
          .bind(row.chat_id, row.topic_id).run();
        if (tierMode === 'high') {
          await blockUser(row.chat_id);
        }
        deletedCount++;
      } else {
        console.error('purgeFlaggedTopics deleteForumTopic failed:', row.topic_id, delTopicRes.description);
      }
    }

    return { attempted: targets.length, deletedCount };
  }

  async function buildAdsCleanerReport(currentTopicId = null, actionBanner = '') {
    const excludeTid = currentTopicId ? String(currentTopicId) : '';
    const batchRes = await D1.batch([
      D1.prepare('SELECT COUNT(*) AS total FROM chat_topic_mappings'),
      D1.prepare('SELECT COUNT(*) AS trusted FROM chat_topic_mappings WHERE COALESCE(admin_replied, 0) = 1'),
      D1.prepare('SELECT COUNT(*) AS unscanned FROM chat_topic_mappings WHERE COALESCE(admin_replied, 0) = 0 AND scanned_at IS NULL'),
      D1.prepare(
        `SELECT chat_id, topic_id, nickname_snapshot, spam_score, spam_reason
         FROM chat_topic_mappings
         WHERE COALESCE(admin_replied, 0) = 0 AND spam_score >= 80 AND topic_id != ?
         ORDER BY spam_score DESC, COALESCE(last_active, 0) ASC`
      ).bind(excludeTid),
      D1.prepare(
        `SELECT chat_id, topic_id, nickname_snapshot, last_active, spam_reason
         FROM chat_topic_mappings
         WHERE COALESCE(admin_replied, 0) = 0 AND spam_score >= 40 AND spam_score < 80 AND topic_id != ?
         ORDER BY COALESCE(last_active, 0) ASC`
      ).bind(excludeTid),
      D1.prepare("SELECT key, value FROM settings WHERE key IN ('ad_shield_enabled', 'intercepted_ads_count', 'quarantined_ads_count', 'stranger_gate_mode')")
    ]);

    const total = Number(batchRes[0]?.results?.[0]?.total) || 0;
    const trusted = Number(batchRes[1]?.results?.[0]?.trusted) || 0;
    const unscanned = Number(batchRes[2]?.results?.[0]?.unscanned) || 0;
    const highList = batchRes[3]?.results || [];
    const suspectList = batchRes[4]?.results || [];
    const settingsMap = Object.fromEntries((batchRes[5]?.results || []).map((r) => [r.key, r.value]));
    const shieldOn = settingsMap.ad_shield_enabled !== 'false';
    const interceptedTotal = Number(settingsMap.intercepted_ads_count) || 0;
    const quarantinedTotal = Number(settingsMap.quarantined_ads_count) || 0;
    const rawGate = (settingsMap.stranger_gate_mode || ENV_STRANGER_GATE_RAW || 'smart').toLowerCase();
    const gateMode = (rawGate === 'strict' || rawGate === 'auto_only') ? rawGate : 'smart';
    const scannedDone = Math.max(0, total - trusted - unscanned);
    const needScanTotal = Math.max(0, total - trusted);

    const lines = [
      '🧹 智能广告话题扫描与清理中心',
      '━━━━━━━━━━━━━━'
    ];
    if (actionBanner) {
      lines.push(`✨ ${actionBanner}`, '━━━━━━━━━━━━━━');
    }
    lines.push(
      `📊 话题总览：共 ${total} 个（🛡️ 已回复/加白保护：${trusted} 个）`,
      `🔍 扫描进度：${scannedDone} / ${needScanTotal} 个${unscanned > 0 ? `（待扫 ${unscanned} 个）` : '（已全部扫完）'}`,
      `🛡️ 实时反广告护盾：${shieldOn ? '✅ 已开启' : '⏸️ 已关闭'}（已自动拦截 ${interceptedTotal} 条 | General 待审拦截 ${quarantinedTotal} 条）`,
      `🚪 新访客门禁策略：${formatStrangerGateLabel(gateMode)}`,
      `🎯 高确信广告 / 销号死号 / 黑名单残留：${highList.length} 个`,
      `🕵️ 疑似单次群发旧话题 (>24h未互动)：${suspectList.length} 个`
    );

    if (highList.length > 0) {
      lines.push('\n🎯【高确信广告与死号预览】（可放心一键清理）：');
      for (const item of highList.slice(0, 10)) {
        const name = sliceCodePoints(item.nickname_snapshot || `User_${item.chat_id}`, 18);
        lines.push(`• ${name} (${item.chat_id}) — ${item.spam_reason || '高危广告'}`);
      }
      if (highList.length > 10) {
        lines.push(`  …等共 ${highList.length} 个广告/死号话题`);
      }
    }

    if (suspectList.length > 0) {
      lines.push('\n🕵️【疑似“发完即走”旧话题预览】（可用 /keep <ID> 加白保护）：');
      for (const item of suspectList.slice(0, 8)) {
        const name = sliceCodePoints(item.nickname_snapshot || `User_${item.chat_id}`, 16);
        const dateStr = item.last_active
          ? new Date(Number(item.last_active) * 1000).toISOString().substring(0, 10)
          : '早期记录';
        lines.push(`• ${name} (${item.chat_id}) [${dateStr}] — ${item.spam_reason || '长期未互动'}`);
      }
      if (suspectList.length > 8) {
        lines.push(`  …等共 ${suspectList.length} 个疑似旧话题`);
      }
    }

    if (unscanned === 0 && highList.length === 0 && suspectList.length === 0) {
      lines.push('\n✅ 当前群组非常干净，未发现残留广告或死号话题！');
    }

    const keyboard = [];
    if (unscanned > 0) {
      keyboard.push([{ text: `▶️ 继续智能扫描剩余 (${unscanned} 个)`, callback_data: 'ads_scan' }]);
    }
    if (highList.length > 0) {
      keyboard.push([{ text: `🧹 一键清理高确信广告/死号 (${highList.length} 个)`, callback_data: 'ads_clean_high' }]);
    }
    if (suspectList.length > 0) {
      keyboard.push([{ text: `🗑️ 清理疑似单次群发旧话题 (${suspectList.length} 个)`, callback_data: 'ads_clean_suspect' }]);
    }
    keyboard.push([
      { text: '🔄 重新全量扫描', callback_data: 'ads_rescan' },
      { text: `🛡️ 实时拦截: ${shieldOn ? '开启' : '关闭'}`, callback_data: 'ads_toggle_shield' }
    ]);
    keyboard.push([
      { text: `🚪 门禁: ${formatStrangerGateShort(gateMode)}`, callback_data: 'ads_cycle_gate' }
    ]);

    return {
      text: sliceCodePoints(lines.join('\n'), 3950),
      reply_markup: { inline_keyboard: keyboard }
    };
  }

  async function handleCleanAdsCommand(topicId, editMessageId = null) {
    const lockName = 'ads:cleaner';
    const owner = randHex(8);
    let banner = '';
    if (await acquireLock(lockName, owner, 25000)) {
      try {
        const scanned = await scanHistoricalAdsBatch(ADS_SCAN_BATCH_SIZE);
        if (scanned > 0) {
          banner = `本次已智能扫描 ${scanned} 个话题`;
        }
      } finally {
        await releaseLock(lockName, owner);
      }
    } else {
      banner = '后台正在执行另一批扫描任务，已展示当前最新进度';
    }

    const panel = await buildAdsCleanerReport(topicId, banner);
    await editOrSendGroupMessage(topicId, editMessageId, panel.text, { reply_markup: panel.reply_markup });
  }

  async function handleAdsCallback(cb) {
    const chatId = String(cb.message?.chat?.id ?? '');
    if (chatId !== GROUP_ID) {
      await answerCb(cb.id);
      return;
    }
    if (!(await checkIfAdmin(cb.from?.id))) {
      await answerCb(cb.id, '只有管理员可以使用此功能', true);
      return;
    }

    const action = String(cb.data || '');
    const rawTopicId = cb.message?.message_thread_id;
    const topicId = rawTopicId && Number(rawTopicId) > 0 ? rawTopicId : null;
    const messageId = cb.message?.message_id;

    if (action === 'ads_toggle_shield') {
      const next = (await getSetting('ad_shield_enabled')) === 'false';
      await setSetting('ad_shield_enabled', String(next));
      await answerCb(cb.id, `实时广告拦截护盾已${next ? '开启' : '关闭'}`);
      const panel = await buildAdsCleanerReport(topicId, `实时广告拦截护盾已${next ? '开启' : '关闭'}`);
      await editOrSendGroupMessage(topicId, messageId, panel.text, { reply_markup: panel.reply_markup });
      return;
    }

    if (action === 'ads_cycle_gate') {
      const cur = await getStrangerGateMode();
      const order = ['smart', 'strict', 'auto_only'];
      const nextGate = order[(order.indexOf(cur) + 1) % order.length];
      await setSetting('stranger_gate_mode', nextGate);
      const label = formatStrangerGateLabel(nextGate);
      await answerCb(cb.id, `已切换为：${formatStrangerGateShort(nextGate)}`);
      const panel = await buildAdsCleanerReport(topicId, `门禁策略已切换为：${label}`);
      await editOrSendGroupMessage(topicId, messageId, panel.text, { reply_markup: panel.reply_markup });
      return;
    }

    const lockName = 'ads:cleaner';
    const owner = randHex(8);
    if (!(await acquireLock(lockName, owner, 25000))) {
      await answerCb(cb.id, '正在执行扫描或清理，请稍候再点', true);
      return;
    }

    let banner = '';
    try {
      await answerCb(cb.id, '正在处理，请稍候...');
      if (action === 'ads_rescan') {
        await D1.prepare(
          'UPDATE chat_topic_mappings SET scanned_at = NULL, spam_score = 0, spam_reason = NULL WHERE COALESCE(admin_replied, 0) = 0'
        ).run();
        const n = await scanHistoricalAdsBatch(ADS_SCAN_BATCH_SIZE);
        banner = `已重置并重新扫描 ${n} 个话题`;
      } else if (action === 'ads_scan') {
        const n = await scanHistoricalAdsBatch(ADS_SCAN_BATCH_SIZE);
        banner = n > 0 ? `本批成功扫描 ${n} 个话题` : '所有话题均已扫描完毕';
      } else if (action === 'ads_clean_high') {
        const res = await purgeFlaggedTopics('high', topicId, ADS_DELETE_BATCH_SIZE);
        banner = res.attempted > 0 && res.deletedCount === 0
          ? '⚠️ 删除话题失败，请检查机器人是否具备群组「管理话题」权限'
          : `已成功清理并拉黑 ${res.deletedCount} 个高确信广告/死号话题`;
      } else if (action === 'ads_clean_suspect') {
        const res = await purgeFlaggedTopics('suspect', topicId, ADS_DELETE_BATCH_SIZE);
        banner = res.attempted > 0 && res.deletedCount === 0
          ? '⚠️ 删除话题失败，请检查机器人是否具备群组「管理话题」权限'
          : `已成功清理 ${res.deletedCount} 个疑似单次群发旧话题`;
      }
    } finally {
      await releaseLock(lockName, owner);
    }

    const panel = await buildAdsCleanerReport(topicId, banner);
    await editOrSendGroupMessage(topicId, messageId, panel.text, { reply_markup: panel.reply_markup });
  }

  // 处理 General 主话题中的「疑似广告 / 新访客对话申请」审核按钮回调 (同意放行并建话题 / 拒绝拉黑 / 忽略)
  async function handleApprovalCallback(cb) {
    const groupChatId = String(cb.message?.chat?.id ?? '');
    if (groupChatId !== GROUP_ID) {
      await answerCb(cb.id);
      return;
    }
    if (!(await checkIfAdmin(cb.from?.id))) {
      await answerCb(cb.id, '只有管理员可以审核对话请求', true);
      return;
    }

    const match = String(cb.data || '').match(/^appr_(ok|block|ignore)_(-?\d+)$/);
    if (!match) {
      await answerCb(cb.id, '无效的审核操作');
      return;
    }

    const [, decision, targetChatId] = match;
    const reviewMessageId = cb.message?.message_id;

    if (decision === 'block') {
      const existingMap = await getMapping(targetChatId);
      await blockUser(targetChatId);
      if (existingMap) {
        await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ?').bind(targetChatId).run();
        await tg('deleteForumTopic', { chat_id: GROUP_ID, message_thread_id: Number(existingMap.topicId) });
      }
      await answerCb(cb.id, `🚫 已拒绝并永久拉黑用户 ${targetChatId}`);
      if (reviewMessageId) await deleteMessage(GROUP_ID, reviewMessageId);
      return;
    }

    if (decision === 'ignore') {
      await D1.prepare(
        `UPDATE user_states
         SET approval_status = 'none', held_msg_id = NULL, held_text = NULL, held_reason = NULL, review_msg_id = NULL
         WHERE chat_id = ?`
      ).bind(targetChatId).run();
      await answerCb(cb.id, '已忽略本次待审消息');
      if (reviewMessageId) await deleteMessage(GROUP_ID, reviewMessageId);
      return;
    }

    // decision === 'ok': 同意放行，永久信任该用户，创建专属话题并将刚才暂存的消息自动转入新话题
    const userRow = await D1.prepare(
      'SELECT held_msg_id, held_text, approval_status FROM user_states WHERE chat_id = ?'
    ).bind(targetChatId).first();

    await D1.prepare(
      `INSERT INTO user_states (chat_id, is_blocked, is_trusted, approval_status, held_msg_id, held_text, held_reason, review_msg_id)
       VALUES (?, 0, 1, 'approved', NULL, NULL, NULL, NULL)
       ON CONFLICT(chat_id) DO UPDATE SET
         is_blocked = 0,
         is_trusted = 1,
         approval_status = 'approved',
         held_msg_id = NULL,
         held_text = NULL,
         held_reason = NULL,
         review_msg_id = NULL`
    ).bind(targetChatId).run();

    const userInfo = await getUserInfo(targetChatId);
    const nickname = userInfo.nickname || userInfo.username || `User_${targetChatId}`;
    const mapping = await getOrCreateTopic(targetChatId, userInfo);

    if (!mapping) {
      await answerCb(cb.id, '已设为信任用户，但创建话题失败，请检查群话题权限', true);
      return;
    }

    const { topicId } = mapping;
    const heldText = userRow?.held_text ? String(userRow.held_text) : '';
    const heldMsgId = userRow?.held_msg_id ? Number(userRow.held_msg_id) : 0;

    if (heldText && `${nickname}:\n${heldText}`.length <= 4000) {
      await sendMessageToTopic(topicId, `${nickname}:\n${heldText}`);
    } else if (heldMsgId > 0) {
      let cp = await tg('copyMessage', {
        chat_id: GROUP_ID,
        from_chat_id: targetChatId,
        message_id: heldMsgId,
        message_thread_id: Number(topicId)
      });
      if (!cp.ok) {
        await tg('forwardMessage', {
          chat_id: GROUP_ID,
          from_chat_id: targetChatId,
          message_id: heldMsgId,
          message_thread_id: Number(topicId)
        });
      }
    }

    const ts = nowSec();
    await D1.prepare(
      `UPDATE chat_topic_mappings
       SET admin_replied = 1, spam_score = 0, spam_reason = NULL, last_active = ?,
           user_msg_count = COALESCE(user_msg_count, 0) + 1, nickname_snapshot = ?
       WHERE chat_id = ? AND topic_id = ?`
    ).bind(ts, nickname, targetChatId, String(topicId)).run();

    await answerCb(cb.id, '✅ 已同意放行并转入专属话题');
    if (reviewMessageId) {
      await editOrSendGroupMessage(
        null,
        reviewMessageId,
        `✅ 已同意放行 ${nickname} (${targetChatId})，刚才拦截的消息已自动转入其专属话题。`
      );
    }
    bg(sendMessageToUser(
      targetChatId,
      '✅ 管理员已同意您的对话请求，您刚才发送的消息已转达，现在可以正常聊天了！'
    ));
  }

  // ───────────────────────── 管理员面板与按钮回调分发 ─────────────────────────
  async function onCallbackQuery(cb) {
    if (!cb || !cb.id) return;
    const data = String(cb.data || '');

    if (data.startsWith('v:')) {
      await handleVerifyCallback(cb);
      return;
    }

    if (data.startsWith('verify_')) {
      await handleLegacyV1VerifyCallback(cb);
      return;
    }

    if (data.startsWith('ads_')) {
      await handleAdsCallback(cb);
      return;
    }

    if (data.startsWith('appr_')) {
      await handleApprovalCallback(cb);
      return;
    }

    // 管理员面板回调必须来自后台群组
    const chatId = String(cb.message?.chat?.id ?? '');
    if (chatId !== GROUP_ID) {
      await answerCb(cb.id);
      return;
    }

    const topicId = cb.message?.message_thread_id;
    const messageId = cb.message?.message_id;
    const match = data.match(
      /^(toggle_verification|toggle_user_raw|cycle_verify_mode|reset_verify|check_blocklist|open_ads_cleaner|trust_user|block_kill|unblock|block|delete_user)_(-?\d+)$/
    );
    if (!match) {
      await answerCb(cb.id, '未知操作');
      return;
    }

    const [, action, privateChatId] = match;
    if (!(await checkIfAdmin(cb.from?.id))) {
      await answerCb(cb.id, '只有管理员可以使用此功能', true);
      return;
    }

    await answerCb(cb.id);
    if (!topicId) return;

    if (action === 'open_ads_cleaner') {
      await handleCleanAdsCommand(topicId);
      return;
    }

    if (action === 'block_kill') {
      await blockUser(privateChatId);
      await D1.prepare('DELETE FROM chat_topic_mappings WHERE chat_id = ?').bind(privateChatId).run();
      await tg('deleteForumTopic', { chat_id: GROUP_ID, message_thread_id: Number(topicId) });
      return;
    }

    if (action === 'trust_user') {
      await trustUser(privateChatId);
      await sendMessageToTopic(topicId, `🛡️ 用户 ${privateChatId} 已设为信任联系人，智能广告清理与实时拦截将永久跳过该用户。`);
    } else if (action === 'block') {
      await blockUser(privateChatId);
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 已被拉黑，消息将不再转发。`);
    } else if (action === 'unblock') {
      await unblockUser(privateChatId);
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 已解除拉黑，消息将继续转发。`);
    } else if (action === 'toggle_verification') {
      const nextEnabled = (await getSetting('verification_enabled')) === 'false';
      await setSetting('verification_enabled', String(nextEnabled));
      homeDiagCache = { key: null, exp: 0, report: null };
      await sendMessageToTopic(topicId, `验证码功能已${nextEnabled ? '开启' : '关闭'}。`);
    } else if (action === 'cycle_verify_mode') {
      const currentMode = await getEffectiveVerifyMode();
      const webAvailable = !!((BASE_URL || origin) && (BASE_URL || origin).startsWith('https://'));
      const modes = [];
      if (webAvailable) modes.push('image');
      modes.push('button');
      if (HAS_TURNSTILE_KEYS) modes.push('turnstile');
      const nextMode = modes[(modes.indexOf(currentMode) + 1) % modes.length];
      await setSetting('verify_mode', nextMode);
      homeDiagCache = { key: null, exp: 0, report: null };
      await sendMessageToTopic(topicId, `验证模式已切换为：${formatVerifyModeLabel(nextMode)}。`);
    } else if (action === 'reset_verify') {
      await resetUserVerification(privateChatId);
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 的验证状态与错误冷却已重置，下次发消息时将重新验证。`);
    } else if (action === 'check_blocklist') {
      const rows = await D1.prepare(
        `SELECT chat_id FROM user_states WHERE is_blocked IN (1, '1', 'true', 'TRUE')`
      ).all();
      const allBlocked = (rows.results || []).map((r) => r.chat_id);
      const listBody = allBlocked.length === 0
        ? '当前没有被拉黑的用户。'
        : allBlocked.length <= 250
          ? allBlocked.join('\n')
          : `${allBlocked.slice(0, 250).join('\n')}\n...（共 ${allBlocked.length} 人，仅显示前 250 人）`;
      await sendMessageToTopic(topicId, `黑名单列表：\n${listBody}`);
    } else if (action === 'toggle_user_raw') {
      const nextRaw = (await getSetting('user_raw_enabled')) !== 'true';
      await setSetting('user_raw_enabled', String(nextRaw));
      await sendMessageToTopic(topicId, `用户端 Raw 链接已${nextRaw ? '开启' : '关闭'}。`);
    } else if (action === 'delete_user') {
      await deleteUserData(privateChatId);
      await sendMessageToTopic(topicId, `用户 ${privateChatId} 的状态、消息记录和话题映射已删除，用户需重新发起会话。`);
    }

    await sendAdminPanel(topicId, privateChatId, messageId);
  }

  async function checkIfAdmin(userId) {
    if (!userId) return false;
    const key = String(userId);
    const cached = adminStatusCache.get(key);
    if (cached !== undefined) return cached;

    const data = await tg('getChatMember', { chat_id: GROUP_ID, user_id: userId });
    if (!data.ok) return false;

    const isAdmin = data.result?.status === 'administrator' || data.result?.status === 'creator';
    adminStatusCache.set(key, isAdmin, isAdmin ? 60 * 1000 : 10 * 1000);
    return isAdmin;
  }

  async function sendAdminPanel(topicId, privateChatId, messageIdToDelete) {
    const [batchRes, verifyMode] = await Promise.all([
      D1.batch([
        D1.prepare("SELECT key, value FROM settings WHERE key IN ('verification_enabled', 'user_raw_enabled')"),
        D1.prepare('SELECT is_blocked, is_verified, verified_expiry, verify_locked_until, is_trusted, approval_status FROM user_states WHERE chat_id = ?').bind(privateChatId),
        D1.prepare("SELECT COUNT(*) AS cnt FROM user_states WHERE is_blocked IN (1, '1', 'true', 'TRUE')")
      ]),
      getEffectiveVerifyMode()
    ]);

    const settingsMap = Object.fromEntries((batchRes[0]?.results || []).map((r) => [r.key, r.value]));
    const userRow = batchRes[1]?.results?.[0] || null;
    const blockedCountRow = batchRes[2]?.results?.[0] || null;

    const verificationEnabled = settingsMap.verification_enabled !== 'false';
    const userRawEnabled = settingsMap.user_raw_enabled === 'true';
    const sec = nowSec();
    const isBlocked = userRow ? asBool(userRow.is_blocked) : false;
    const isTrusted = userRow ? (asBool(userRow.is_trusted) || userRow.approval_status === 'approved') : false;
    const isVerified = userRow
      ? (asBool(userRow.is_verified) && (VERIFY_TTL_HOURS === 0 ? (!userRow.verified_expiry || sec < Number(userRow.verified_expiry)) : (!!userRow.verified_expiry && sec < Number(userRow.verified_expiry))))
      : false;
    const isLocked = userRow && userRow.verify_locked_until && Number(userRow.verify_locked_until) > sec;
    const blockedTotal = Number(blockedCountRow?.cnt) || 0;

    const userStatusParts = [
      isBlocked ? '🚫 已拉黑' : (isTrusted ? '🛡️ 信任联系人' : '✅ 正常'),
      isVerified ? (VERIFY_TTL_HOURS === 0 ? '已永久验证' : '已验证') : (isLocked ? '验证冷却中' : '未验证')
    ];

    const panelText =
      `🛡️ 管理员面板：请选择操作\n` +
      `━━━━━━━━━━━━━━\n` +
      `👤 当前用户：${privateChatId}（${userStatusParts.join(' | ')}）\n` +
      `🔐 全局验证：${verificationEnabled ? `开启（${formatVerifyModeShort(verifyMode)}）` : '已关闭'}\n` +
      `🔗 用户 Raw：${userRawEnabled ? '开启' : '关闭'}  |  🚫 黑名单：${blockedTotal} 人`;

    const buttons = [
      [
        { text: '拉黑用户', callback_data: `block_${privateChatId}` },
        { text: '解除拉黑', callback_data: `unblock_${privateChatId}` }
      ],
      [
        { text: '🚫 拉黑并删话题', callback_data: `block_kill_${privateChatId}` },
        { text: '🛡️ 设为信任用户', callback_data: `trust_user_${privateChatId}` }
      ],
      [
        { text: verificationEnabled ? '关闭验证码' : '开启验证码', callback_data: `toggle_verification_${privateChatId}` },
        { text: '查询黑名单', callback_data: `check_blocklist_${privateChatId}` }
      ],
      [
        { text: `验证模式: ${formatVerifyModeShort(verifyMode)}`, callback_data: `cycle_verify_mode_${privateChatId}` },
        { text: '重置用户验证', callback_data: `reset_verify_${privateChatId}` }
      ],
      [
        { text: '🧹 智能清理广告', callback_data: `open_ads_cleaner_${privateChatId}` },
        { text: '删除用户', callback_data: `delete_user_${privateChatId}` }
      ],
      [
        { text: userRawEnabled ? '关闭用户Raw' : '开启用户Raw', callback_data: `toggle_user_raw_${privateChatId}` },
        { text: 'GitHub项目', url: REPO_URL }
      ]
    ];

    await sendMessageToTopic(topicId, panelText, {
      reply_markup: { inline_keyboard: buttons }
    });
    if (messageIdToDelete) {
      await deleteMessage(GROUP_ID, messageIdToDelete);
    }
  }

  return { handleRequest, maintenance };
}
