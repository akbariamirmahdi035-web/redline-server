const http = require("http");
const fs = require("fs");
const path = require("path");
const { WebSocketServer } = require("ws");

const PORT = Number(process.env.PORT || 3000);
const SERVER_NAME = process.env.SERVER_NAME || "Redline-1";
const MAX_PLAYERS = Number(process.env.MAX_PLAYERS || 50);
const MAX_HUMANS_PER_ROOM = Number(process.env.MAX_HUMANS_PER_ROOM || 4);
const TOTAL_NATIONS = 10;
const LOBBY_WAIT_SEC = Number(process.env.LOBBY_WAIT_SEC || 15);
const GROQ_API_KEY = (process.env.GROQ_API_KEY || process.env.BACKUP_AI_KEY || "").trim();
const GROQ_API_URL = (process.env.GROQ_API_URL || "https://api.groq.com/openai/v1/chat/completions").trim();
const GROQ_MODEL = (process.env.GROQ_MODEL || "llama-3.1-8b-instant").trim();
const GEMINI_API_KEY = (process.env.GEMINI_API_KEY || "").trim();
const MOD_STORE_PATH = path.join(__dirname, "moderation_store.json");
const ACC_STORE_PATH = path.join(__dirname, "accounts_store.json");

const BOT_NAMES = [
  "آرش_77", "سارا_K", "مهدی_پرو", "امیر_تاکسی", "نازنین_X",
  "کیان_99", "رضا_اسنایپر", "الناز_R", "پارسا_گیمر", "سینا_توربو",
  "نیما_شبح", "هستی_V", "عرفان_کینگ", "دانیال_M", "مریم_استار"
];

let nextClientId = 1;
let nextRoomId = 1;
const clients = new Map(); // id -> { id, ws, name, cmdIdx, deviceId, roomId, inChat, lastChatAt, alive }
const rooms = new Map();   // roomId -> { id, status, createdAt, countdown, mapIdx, seed, hostId, players: [] }
const chatHistory = [];
const MAX_CHAT_HISTORY = 25;
const CHAT_TTL_MS = 15 * 60 * 1000; // Auto-delete chat messages after 15 minutes

function pruneChatHistory() {
  const cutoff = Date.now() - CHAT_TTL_MS;
  while (chatHistory.length > 0 && (chatHistory[0].ts < cutoff || chatHistory.length > MAX_CHAT_HISTORY)) {
    chatHistory.shift();
  }
}
setInterval(pruneChatHistory, 60000);

// === PERSISTENT STORES (MODERATION & ACCOUNTS) ===
function loadJsonSafe(filePath, fallback) {
  try {
    if (fs.existsSync(filePath)) {
      const parsed = JSON.parse(fs.readFileSync(filePath, "utf8"));
      if (parsed && typeof parsed === "object") return parsed;
    }
  } catch {}
  return fallback;
}

function saveJsonSafe(filePath, data) {
  try {
    fs.writeFileSync(filePath, JSON.stringify(data, null, 2), "utf8");
  } catch {}
}

let modStore = loadJsonSafe(MOD_STORE_PATH, {});
let accStore = loadJsonSafe(ACC_STORE_PATH, {}); // lowerUsername -> { username, passHash, onlineWins, totalWins, bestPercent, flagIdx, cmdIdx, updatedAt }

function getRankTitle(totalWins, onlineWins) {
  const score = (Number(totalWins) || 0) + (Number(onlineWins) || 0) * 2;
  if (score >= 30) return "مارشال کل";
  if (score >= 22) return "سرلشکر";
  if (score >= 15) return "سرتیپ";
  if (score >= 10) return "سرهنگ";
  if (score >= 6) return "سرگرد";
  if (score >= 3) return "سروان";
  if (score >= 1) return "ستوان";
  return "سرباز";
}

function getRealLeaderboard(limit = 5) {
  // Strictly real players with onlineWins > 0 — ZERO fake/placeholder players
  return Object.values(accStore)
    .filter((a) => a && Number(a.onlineWins) > 0)
    .sort((a, b) => {
      if (b.onlineWins !== a.onlineWins) return b.onlineWins - a.onlineWins;
      return (b.bestPercent || 0) - (a.bestPercent || 0);
    })
    .slice(0, limit)
    .map((a, i) => ({
      pos: i + 1,
      username: a.username,
      online_wins: Number(a.onlineWins) || 0,
      total_wins: Number(a.totalWins) || 0,
      best_percent: Number(a.bestPercent) || 0,
      flag_idx: Number(a.flagIdx) || 0,
      rank_title: getRankTitle(a.totalWins, a.onlineWins)
    }));
}

function getDeviceRecord(deviceId) {
  const key = String(deviceId || "unknown").slice(0, 80);
  if (!modStore[key]) {
    modStore[key] = {
      offenses: 0,
      banUntil: 0,
      banWeeks: 0,
      lastReason: ""
    };
  }
  return modStore[key];
}

function getBanStatusPayload(deviceId) {
  const rec = getDeviceRecord(deviceId);
  const now = Date.now();
  const remainingSec = rec.banUntil > now ? Math.ceil((rec.banUntil - now) / 1000) : 0;
  return {
    banned: remainingSec > 0,
    remaining_sec: remainingSec,
    offenses: rec.offenses,
    ban_weeks: remainingSec > 0 ? rec.banWeeks : 0,
    reason: rec.lastReason || ""
  };
}

// === PERSIAN & FINGLISH PROFANITY & DISRESPECT ENGINE + GEMINI AI ===
const BAD_STEMS_FA = [
  "کیر", "کص", "کسکش", "کونی", "کون", "جنده", "حرومزاده", "حرامزاده",
  "مادرجنده", "مادرقهوه", "پدرسگ", "تخمی", "گوه", "گهخور", "عنتر",
  "خفهشو", "گمشو", "بیپدر", "بیشرف", "بیناموس", "دیوث", "لاشی",
  "عوضی", "اشغال", "آشغال", "کثافت", "احمق", "خاکبرسر", "ننت",
  "ننهجنده", "خوارکسده", "خارکسده", "جاکش", "قرمساق", "پفیوز",
  "شاش", "بگام", "میگام", "بگا", "سگپدر", "حرومی",
  "بیشعور", "عقبمونده", "خاکتوسرت", "گوربابات", "شاسکول", "شاسگول",
  "مادرخراب", "پدرسوخته", "بیشخصیت", "بیتربیت", "بیفرهنگ", "زرنزن",
  "دهنتوببند", "برومیر", "بروبمیر", "مرتیکه", "پستفطرت"
];

// Exact/word-boundary personal insults (catches "خر", "خری", "گاو", "اسکل" without false-positives on "آخر" or "خرید")
const BAD_WORDS_FA = new Set([
  "خر", "خری", "خره", "خرا", "خرها", "گاو", "گاوی", "گاوه", "الاغ", "الاغی",
  "حمار", "سگ", "سگی", "توله", "اسکل", "اسگل", "اوسکل", "اوسگول", "اوسکول",
  "نفهم", "نفهمی", "خنگ", "خنگول", "دلقک", "چاقال", "انگل", "لجن", "روانی",
  "دیوونه", "دیوانه", "مریض", "کثیف", "بیعقل", "بیادب", "بیوجود", "مفتخور",
  "کودن", "ابله", "اوبی", "اوبنه", "خفه", "بمیر", "حیوون", "حیوان", "وحشی",
  "بیشعوری", "اشغالی", "عوضیه", "احمقی", "بیشرفی", "لاشیه", "گدا", "پست", "ریدم", "برین", "ریدی", "ریده"
]);

const BAD_STEMS_EN = [
  "fuck", "fuk", "fck", "bitch", "asshole", "shit", "dick", "pussy",
  "bastard", "whore", "slut", "motherfucker", "koskesh", "kooni",
  "jende", "madarjende", "kir", "kiri", "dayoos", "lashi", "haroomzade",
  "bisharaf", "binamoos", "pedarsag", "tokhmi", "goh", "khafesho", "gomsho",
  "bishoor", "oskol", "osgol", "nafahm", "ahmagh", "olagh", "ravani", "divoone"
];

const BAD_WORDS_EN = new Set([
  "khar", "khari", "gav", "gavi", "sag", "kheng", "idiot", "stupid", "moron", "dumb", "trash", "loser"
]);

function cleanFaToken(input) {
  return String(input || "")
    .toLowerCase()
    .replace(/[\u200c\u200d\u200e\u200f\u0640\u064b-\u065f]/g, "")
    .replace(/[يیئ]/g, "ی")
    .replace(/[كک]/g, "ک")
    .replace(/[أإآ]/g, "ا")
    .replace(/ة/g, "ه")
    .replace(/[0-9۰-۹_\-.,*!@#$%^&()+=~`|\\/:;"'<>?\[\]{}]+/g, "")
    .replace(/(.)\1{2,}/g, "$1");
}

function normalizeFa(input) {
  return cleanFaToken(input).replace(/\s+/g, "");
}

function normalizeEn(input) {
  return String(input || "")
    .toLowerCase()
    .replace(/0/g, "o")
    .replace(/1/g, "i")
    .replace(/3/g, "e")
    .replace(/4/g, "a")
    .replace(/5/g, "s")
    .replace(/[^a-z]/g, "")
    .replace(/(.)\1{2,}/g, "$1");
}

const OBFUSCATED_PATTERNS_FA = [
  /ک[\s._\-*+،,و0-9۰-۹]*[صسث]/,
  /ک[\s._\-*+،,0-9۰-۹]*ی[\s._\-*+،,0-9۰-۹]*ر/,
  /ک[\s._\-*+،,0-9۰-۹]*و[\s._\-*+،,0-9۰-۹]*ن[\s._\-*+،,0-9۰-۹]*ی/,
  /ج[\s._\-*+،,0-9۰-۹]*ن[\s._\-*+،,0-9۰-۹]*د[\s._\-*+،,0-9۰-۹]*ه/,
  /گ[\s._\-*+،,0-9۰-۹]*و[\s._\-*+،,0-9۰-۹]*ه/,
  /پ[\s._\-*+،,0-9۰-۹]*د[\s._\-*+،,0-9۰-۹]*ر[\s._\-*+،,0-9۰-۹]*س[\s._\-*+،,0-9۰-۹]*گ/,
  /ب[\s._\-*+،,0-9۰-۹]*ی[\s._\-*+،,0-9۰-۹]*ش[\s._\-*+،,0-9۰-۹]*ع[\s._\-*+،,0-9۰-۹]*و[\s._\-*+،,0-9۰-۹]*ر/,
  /ب[\s._\-*+،,0-9۰-۹]*ی[\s._\-*+،,0-9۰-۹]*ش[\s._\-*+،,0-9۰-۹]*ر[\s._\-*+،,0-9۰-۹]*ف/,
  /د[\s._\-*+،,0-9۰-۹]*ی[\s._\-*+،,0-9۰-۹]*و[\s._\-*+،,0-9۰-۹]*ث/,
  /ح[\s._\-*+،,0-9۰-۹]*ر[\s._\-*+،,0-9۰-۹]*و[\s._\-*+،,0-9۰-۹]*م[\s._\-*+،,0-9۰-۹]*ز[\s._\-*+،,0-9۰-۹]*ا[\s._\-*+،,0-9۰-۹]*د[\s._\-*+،,0-9۰-۹]*ه/,
  /ن[\s._\-*+،,0-9۰-۹]*ن[\s._\-*+،,0-9۰-۹]*ت/
];

function normalizeFaPhonetic(input) {
  return normalizeFa(input)
    .replace(/[صث]/g, "س")
    .replace(/ط/g, "ت")
    .replace(/[ذضظ]/g, "ز")
    .replace(/ح/g, "ه")
    .replace(/ق/g, "غ");
}

const PHONETIC_BAD_STEMS_FA = [
  "کوس", "کسکش", "کونی", "جنده", "دیوس", "لاشی", "حرومزاده", "حرامزاده",
  "بیشعور", "بیشرف", "بیناموس", "پدرسگ", "مادرجنده", "مادرغحبه", "مادرغهوه",
  "خفهشو", "گمشو", "تخمی", "گوه", "جاکش", "پفیوز", "غرمساغ", "قرمساق"
].map(s => normalizeFaPhonetic(s));

function isSuspiciousMessage(text) {
  const raw = String(text || "").trim();
  if (!raw) return false;
  // Detect spaced single/two-letter obfuscation tricks (e.g. "ک وص", "م و ک ص", "ب ی ش ع و ر")
  const tokens = raw.split(/\s+/).filter(Boolean);
  const shortToks = tokens.filter(t => t.length <= 2).length;
  if (tokens.length >= 2 && shortToks >= 2) return true;
  if (tokens.length >= 2 && tokens.some(t => t.length === 1)) return true;
  // Weird punctuation/symbols/digits embedded inside letters (e.g. "ک.ص", "ک_و_ص")
  if (/[آ-یa-z][._\-*+،,0-9۰-۹]+[آ-یa-z]/i.test(raw)) return true;
  // Repeated stretched characters (e.g. "کوووص", "بییییشعور")
  if (/(.)\1{2,}/.test(raw)) return true;
  // Finglish / Latin characters mixed in Persian chat
  if (/[a-z]{3,}/i.test(raw)) return true;
  return false;
}

function isLocalProfane(text) {
  const raw = String(text || "");
  const faCompact = normalizeFa(raw);
  for (const stem of BAD_STEMS_FA) {
    if (faCompact.includes(stem)) return true;
  }
  const faPhonetic = normalizeFaPhonetic(raw);
  for (const pstem of PHONETIC_BAD_STEMS_FA) {
    if (pstem.length >= 3 && faPhonetic.includes(pstem)) return true;
  }
  const faNormSpaced = raw
    .toLowerCase()
    .replace(/[\u200c\u200d\u200e\u200f\u0640\u064b-\u065f]/g, "")
    .replace(/[يیئ]/g, "ی")
    .replace(/[كک]/g, "ک")
    .replace(/[أإآ]/g, "ا");
  for (const rx of OBFUSCATED_PATTERNS_FA) {
    if (rx.test(faNormSpaced)) return true;
  }
  const faTokens = raw.split(/[\s.,!?؟،؛:\-_()\[\]{}"'«»/\\]+/);
  for (const tok of faTokens) {
    const c = cleanFaToken(tok);
    if (c && BAD_WORDS_FA.has(c)) return true;
  }
  const enCompact = normalizeEn(raw);
  if (enCompact.length >= 3) {
    for (const stem of BAD_STEMS_EN) {
      if (enCompact.includes(stem)) return true;
    }
  }
  const enTokens = raw.toLowerCase().split(/[^a-z0-9]+/);
  for (const tok of enTokens) {
    const c = normalizeEn(tok);
    if (c && BAD_WORDS_EN.has(c)) return true;
  }
  return false;
}

const AI_MOD_PROMPT =
  "You are an ULTRA-STRICT Persian, Finglish & English chat security moderator for the Redline strategy game. " +
  "You will receive the ORIGINAL message AND its GLUED/NO-SPACE version (letters stuck together). " +
  "Inspect BOTH versions carefully: glue separated letters together, swap Persian homophones (ص/س/ث, ط/ت, ز/ذ/ض/ظ, ق/غ, ح/ه), remove filler letters/dots/numbers, and check if it hides ANY profanity, sexual/anatomical swear word, family insult, personal disrespect, humiliation, or derogatory animal name (e.g. کص، کس، کوص، کوس، کیر، کون، جنده، دیوث، لاشی، بیشعور، خر، گاو، سگ، اسکل، آشغال، خفه شو). " +
  "Respond ONLY with JSON {\"profane\":true} or {\"profane\":false}. " +
  "If there is ANY doubt that spaced/glued letters hide a Persian swear word or insult, return {\"profane\":true}. " +
  "Return {\"profane\":false} ONLY if the message clearly has a clean, respectful meaning or normal competitive game talk (e.g. 'سلام', 'بازیت ضعیفه', 'میبرمت', 'حمله کن به شمال', 'خرید موشک').\n";

let groqCooldownUntil = 0;
let geminiCooldownUntil = 0;
const modCache = new Map();
const MOD_CACHE_MAX = 300;
const MOD_CACHE_TTL_MS = 10 * 60 * 1000;

function getModCache(key) {
  const hit = modCache.get(key);
  if (!hit) return null;
  if (Date.now() - hit.ts > MOD_CACHE_TTL_MS) {
    modCache.delete(key);
    return null;
  }
  return hit.profane;
}

function setModCache(key, profane) {
  if (modCache.size >= MOD_CACHE_MAX) {
    const oldestKey = modCache.keys().next().value;
    if (oldestKey !== undefined) modCache.delete(oldestKey);
  }
  modCache.set(key, { profane, ts: Date.now() });
}

const AI_MOD_PROMPT_LIGHT =
  "You are a strict Persian, Finglish, and English chat safety classifier for a strategy game. Classify the user message (T=original, G=no-space glued). Reply with ONLY '1' if it contains profanity, slurs, sexual or family insults, harassment, or spaced/obfuscated swearing. Reply with ONLY '0' if clean or normal game talk.";

const QUICK_CHAT_WHITELIST = new Set([
  "سلام فرماندهان!",
  "بیایید نبرد آنلاین!",
  "بازی عالی بود!",
  "اتحاد می‌بندیم؟",
  "آماده حمله باشید!",
  "آفرین، برد خوبی بود!"
]);

let aiRoundRobinTurn = 0; const aiDiag = { groq_key_set: Boolean(GROQ_API_KEY), gemini_key_set: Boolean(GEMINI_API_KEY), groq_last_status: "idle", gemini_last_status: "idle" };

function buildAiAnalysisPayload(text) {
  const raw = String(text || "").slice(0, 160);
  const glued = normalizeFa(raw) || raw.replace(/\s+/g, "");
  return `T:${raw}\nG:${glued}`;
}

function parseBinaryAiReply(out) {
  const s = String(out || "").trim();
  if (!s) return null;
  if (s.startsWith("1") || /"profane"\s*:\s*true/i.test(s)) return true;
  if (s.startsWith("0") || /"profane"\s*:\s*false/i.test(s)) return false;
  return null;
}

async function checkGroqAi(text) {
  if (!GROQ_API_KEY || !GROQ_API_URL) return null;
  if (Date.now() < groqCooldownUntil) return null;
  try {
    const controller = new AbortController();
    const timer = setTimeout(() => controller.abort(), 3200);
    const resp = await fetch(GROQ_API_URL, {
      method: "POST",
      headers: {
        "Content-Type": "application/json",
        "Authorization": `Bearer ${GROQ_API_KEY}`
      },
      body: JSON.stringify({
        model: GROQ_MODEL,
        temperature: 0,
        max_tokens: 4,
        messages: [
          { role: "system", content: AI_MOD_PROMPT_LIGHT },
          { role: "user", content: buildAiAnalysisPayload(text) }
        ]
      }),
      signal: controller.signal
    });
    clearTimeout(timer);
    if (resp.status === 429 || resp.status >= 500) {
      aiDiag.groq_last_status = "http_" + resp.status; groqCooldownUntil = Date.now() + 25000;
      return null;
    }
    if (!resp.ok) { aiDiag.groq_last_status = "http_" + resp.status; return null; }
    const data = await resp.json();
    aiDiag.groq_last_status = "ok"; return parseBinaryAiReply(data?.choices?.[0]?.message?.content || "");
  } catch {
    return null;
  }
}

async function checkGeminiAi(text) {
  if (!GEMINI_API_KEY) return null;
  if (Date.now() < geminiCooldownUntil) return null;
  const models = [
    { name: "gemini-2.5-flash", useThinking: true },
    { name: "gemini-2.0-flash", useThinking: false }
  ];
  for (const m of models) {
    try {
      const controller = new AbortController();
      const timer = setTimeout(() => controller.abort(), 4500);
      const url = `https://generativelanguage.googleapis.com/v1beta/models/${m.name}:generateContent?key=${encodeURIComponent(GEMINI_API_KEY)}`;
      const generationConfig = { temperature: 0, maxOutputTokens: 12 };
      if (m.useThinking) generationConfig.thinkingConfig = { thinkingBudget: 0 };
      const resp = await fetch(url, {
        method: "POST",
        headers: { "Content-Type": "application/json" },
        body: JSON.stringify({
          contents: [{ parts: [{ text: AI_MOD_PROMPT_LIGHT + "\n" + buildAiAnalysisPayload(text) }] }], safetySettings: [{ category: "HARM_CATEGORY_HARASSMENT", threshold: "BLOCK_NONE" }, { category: "HARM_CATEGORY_HATE_SPEECH", threshold: "BLOCK_NONE" }, { category: "HARM_CATEGORY_SEXUALLY_EXPLICIT", threshold: "BLOCK_NONE" }, { category: "HARM_CATEGORY_DANGEROUS_CONTENT", threshold: "BLOCK_NONE" }],
          generationConfig
        }),
        signal: controller.signal
      });
      clearTimeout(timer);
      if (resp.ok) {
        const data = await resp.json();
        const gText = (data?.candidates?.[0]?.content?.parts || []).map(p => p?.text || "").join(" ");
        aiDiag.gemini_last_status = "ok"; return parseBinaryAiReply(gText);
      }
      if (m.name === "gemini-2.0-flash" && (resp.status === 429 || resp.status >= 500)) {
        aiDiag.gemini_last_status = "http_" + resp.status; geminiCooldownUntil = Date.now() + 25000;
      }
    } catch {
      if (m.name === "gemini-2.0-flash") { aiDiag.gemini_last_status = "err"; return null; }
    }
  }
  return null;
}

// Returns "profane", "clean", or "busy" (Fail-Closed when both AIs are overloaded/unavailable)
async function checkProfanity(text) {
  const trimmed = String(text || "").trim();
  if (QUICK_CHAT_WHITELIST.has(trimmed)) return "clean";
  const safeShort = trimmed.toLowerCase().replace(/[!?.,،؟\s]+/g, " ").trim();
  const SAFE_GREETINGS = new Set(["سلام","سلام دوستان","سلام بچه ها","سلام فرماندهان","درود","خوبی","خوبین","چطوری","مرسی","ممنون","دمت گرم","باشه","اوکی","ok","hi","hello","gg","بزن بریم","آماده ام","آفرین","عالی","خوش اومدی"]);
  if (SAFE_GREETINGS.has(safeShort)) return "clean";

  // Layer 1: Instant local Persian + Phonetic + Obfuscation detector (0ms, zero API quota)
  if (isLocalProfane(trimmed)) return "profane";

  const cacheKey = trimmed.toLowerCase().slice(0, 160);
  const cached = getModCache(cacheKey);
  if (cached !== null) return cached ? "profane" : "clean";

  // Layer 2: Strict Round-Robin alternation (msg 1 -> Groq, msg 2 -> Gemini, etc.)
  // NEVER runs both AIs on the same message; instant failover to the other AI if primary fails!
  const useGroqFirst = (aiRoundRobinTurn % 2 === 0);
  aiRoundRobinTurn = (aiRoundRobinTurn + 1) % 1000000;

  const firstFn = useGroqFirst ? checkGroqAi : checkGeminiAi;
  const secondFn = useGroqFirst ? checkGeminiAi : checkGroqAi;

  const firstRes = await firstFn(trimmed);
  if (firstRes !== null) {
    setModCache(cacheKey, firstRes);
    return firstRes ? "profane" : "clean";
  }

  const secondRes = await secondFn(trimmed);
  if (secondRes !== null) {
    setModCache(cacheKey, secondRes);
    return secondRes ? "profane" : "clean";
  }

  // Fail-Closed: both AIs are busy/overloaded -> block send temporarily WITHOUT penalizing user
  if (isSuspiciousMessage(trimmed)) return "busy";
  return "clean";
}

// Pure time-based escalating device-ID penalty ladder (zero money/fines):
// 1: Warning 1 | 2: Warning 2 | 3: 1h ban | 4: 2h ban | 5+: 1 week, +2 offenses -> 2 weeks, 3 weeks...
function applyProfanityPenalty(deviceId) {
  const rec = getDeviceRecord(deviceId);
  rec.offenses += 1;
  rec.lastReason = "ارسال پیام نامناسب / توهین در چت آنلاین";
  const now = Date.now();
  const n = rec.offenses;

  let action = "warning";
  let title = "";
  let detail = "";

  if (n === 1) {
    action = "warning";
    title = "اخطار اول (۱ از ۲)";
    detail = "پیام شما به دلیل الفاظ نامناسب ارسال نشد. در صورت تکرار، چت روی این گوشی مسدود می‌شود.";
  } else if (n === 2) {
    action = "warning";
    title = "اخطار دوم (آخرین هشدار!)";
    detail = "تکرار بعدی باعث مسدود شدن فوری چت به مدت ۱ ساعت روی این گوشی خواهد شد.";
  } else if (n === 3) {
    action = "ban";
    rec.banUntil = now + 1 * 3600 * 1000;
    rec.banWeeks = 0;
    title = "مسدودیت ۱ ساعته چت";
    detail = "به دلیل تکرار سوم، چت آنلاین روی این گوشی به مدت ۱ ساعت قفل شد.";
  } else if (n === 4) {
    action = "ban";
    rec.banUntil = now + 2 * 3600 * 1000;
    rec.banWeeks = 0;
    title = "مسدودیت ۲ ساعته چت";
    detail = "به دلیل تکرار چهارم، چت آنلاین روی این گوشی به مدت ۲ ساعت قفل شد. تکرار بعدی بن ۱ هفته‌ای دارد.";
  } else {
    action = "ban";
    const weeks = 1 + Math.floor((n - 5) / 2); // 5,6 -> 1w; 7,8 -> 2w; 9,10 -> 3w...
    rec.banUntil = now + weeks * 7 * 24 * 3600 * 1000;
    rec.banWeeks = weeks;
    title = `مسدودیت ${weeks} هفته‌ای چت روی دستگاه`;
    detail = `به دلیل تکرار شماره ${n}، چت آنلاین روی این گوشی به مدت ${weeks} هفته قفل شد تا زمان محدودیت به پایان برسد.`;
  }

  saveJsonSafe(MOD_STORE_PATH, modStore);
  return {
    action,
    title,
    detail,
    status: getBanStatusPayload(deviceId)
  };
}

function sendJson(ws, payload) {
  if (ws && ws.readyState === 1) {
    ws.send(JSON.stringify(payload));
  }
}

function broadcastChat(payload) {
  const raw = JSON.stringify(payload);
  for (const c of clients.values()) {
    if (c.inChat && c.ws.readyState === 1) {
      c.ws.send(raw);
    }
  }
}

function broadcastRoom(room, payload, excludeId = null) {
  const raw = JSON.stringify(payload);
  for (const p of room.players) {
    if (p.id === excludeId) continue;
    const c = clients.get(p.id);
    if (c && c.ws.readyState === 1) {
      c.ws.send(raw);
    }
  }
}

function getLobbyPayload(room) {
  return {
    type: "lobby_state",
    room_id: room.id,
    server: SERVER_NAME,
    countdown: room.countdown,
    max_humans: MAX_HUMANS_PER_ROOM,
    map_idx: room.mapIdx,
    host_id: room.hostId,
    players: room.players.map((p, idx) => ({
      id: p.id,
      slot: idx,
      name: p.name,
      cmd_idx: p.cmdIdx,
      is_bot: false
    }))
  };
}

function startRoomMatch(room) {
  if (room.status !== "waiting") return;
  room.status = "playing";
  room.seed = Math.floor(Math.random() * 2147483000) + 1;

  const roster = room.players.map((p, idx) => ({
    id: p.id,
    slot: idx,
    name: p.name,
    cmd_idx: p.cmdIdx,
    is_bot: false
  }));

  const usedNames = new Set(roster.map((r) => r.name));
  const pool = BOT_NAMES.filter((n) => !usedNames.has(n)).sort(() => Math.random() - 0.5);
  let botIdx = 0;
  while (roster.length < TOTAL_NATIONS) {
    const bName = pool[botIdx % pool.length] || `فرمانده_${roster.length + 1}`;
    roster.push({
      id: -100 - roster.length,
      slot: roster.length,
      name: bName,
      cmd_idx: Math.floor(Math.random() * 6),
      is_bot: true
    });
    botIdx++;
  }

  broadcastRoom(room, {
    type: "match_start",
    room_id: room.id,
    seed: room.seed,
    map_idx: room.mapIdx,
    host_id: room.hostId,
    roster
  });
}

function removeClientFromRoom(client) {
  if (!client.roomId) return;
  const room = rooms.get(client.roomId);
  client.roomId = null;
  if (!room) return;

  room.players = room.players.filter((p) => p.id !== client.id);
  if (room.players.length === 0) {
    rooms.delete(room.id);
    return;
  }

  if (room.hostId === client.id) {
    room.hostId = room.players[0].id;
    broadcastRoom(room, { type: "host_migrated", host_id: room.hostId });
  }

  if (room.status === "waiting") {
    broadcastRoom(room, getLobbyPayload(room));
  } else {
    broadcastRoom(room, { type: "player_left", player_id: client.id });
  }
}

function findOrCreateRoom(client, mapIdx) {
  let target = null;
  for (const room of rooms.values()) {
    if (room.status === "waiting" && room.players.length < MAX_HUMANS_PER_ROOM) {
      target = room;
      break;
    }
  }
  if (!target) {
    const rid = `R${nextRoomId++}`;
    target = {
      id: rid,
      status: "waiting",
      createdAt: Date.now(),
      countdown: LOBBY_WAIT_SEC,
      mapIdx: Number.isInteger(mapIdx) ? mapIdx : 0,
      seed: 0,
      hostId: client.id,
      players: []
    };
    rooms.set(rid, target);
  }
  target.players.push({ id: client.id, name: client.name, cmdIdx: client.cmdIdx });
  client.roomId = target.id;
  broadcastRoom(target, getLobbyPayload(target));

  if (target.players.length >= MAX_HUMANS_PER_ROOM) {
    startRoomMatch(target);
  }
}

function readHttpBody(req) {
  return new Promise((resolve) => {
    let body = "";
    req.on("data", (chunk) => {
      body += chunk.toString("utf8");
      if (body.length > 16384) req.destroy();
    });
    req.on("end", () => {
      try {
        resolve(JSON.parse(body || "{}"));
      } catch {
        resolve({});
      }
    });
    req.on("error", () => resolve({}));
  });
}

const server = http.createServer(async (req, res) => {
  res.setHeader("Access-Control-Allow-Origin", "*");
  res.setHeader("Access-Control-Allow-Headers", "Content-Type");
  res.setHeader("Content-Type", "application/json; charset=utf-8");

  if (req.method === "OPTIONS") {
    res.writeHead(204);
    res.end();
    return;
  }

  const urlPath = (req.url || "/").split("?")[0];

  if ((urlPath === "/leaderboard" || urlPath === "/api/leaderboard") && req.method === "GET") {
    res.writeHead(200);
    res.end(JSON.stringify({ ok: true, leaderboard: getRealLeaderboard(5) }));
    return;
  }

  if (urlPath === "/api/account/sync" && req.method === "POST") {
    const data = await readHttpBody(req);
    const rawUser = String(data.username || "").trim().slice(0, 20);
    if (rawUser.length >= 2) {
      const key = rawUser.toLowerCase();
      const passHash = String(data.password_hash || "guest").trim().slice(0, 128);
      let rec = accStore[key];
      if (!rec) {
        rec = {
          username: rawUser,
          passHash,
          onlineWins: Math.max(0, Number(data.online_wins) || 0),
          totalWins: Math.max(0, Number(data.total_wins) || 0),
          bestPercent: Math.min(100, Math.max(0, Number(data.best_percent) || 0)),
          flagIdx: Number.isInteger(data.flag_idx) ? data.flag_idx : 0,
          cmdIdx: Number.isInteger(data.cmd_idx) ? data.cmd_idx : 0,
          updatedAt: Date.now()
        };
        accStore[key] = rec;
      } else {
        rec.onlineWins = Math.max(Number(rec.onlineWins) || 0, Number(data.online_wins) || 0);
        rec.totalWins = Math.max(Number(rec.totalWins) || 0, Number(data.total_wins) || 0, rec.onlineWins);
        rec.bestPercent = Math.min(100, Math.max(Number(rec.bestPercent) || 0, Number(data.best_percent) || 0));
        if (Number.isInteger(data.flag_idx)) rec.flagIdx = data.flag_idx;
        rec.updatedAt = Date.now();
      }
      saveJsonSafe(ACC_STORE_PATH, accStore);
    }
    res.writeHead(200);
    res.end(JSON.stringify({ ok: true, leaderboard: getRealLeaderboard(5) }));
    return;
  }

  if (urlPath === "/api/account/auth" && req.method === "POST") {
    const data = await readHttpBody(req);
    const rawUser = String(data.username || "").trim().slice(0, 20);
    const passHash = String(data.password_hash || "").trim().slice(0, 128);
    if (rawUser.length < 2 || passHash.length < 8) {
      res.writeHead(400);
      res.end(JSON.stringify({ ok: false, error: "نام کاربری حداقل ۲ حرف و رمز عبور معتبر لازم است." }));
      return;
    }
    const key = rawUser.toLowerCase();
    const existing = accStore[key];
    if (existing) {
      if (existing.passHash !== passHash) {
        res.writeHead(403);
        res.end(JSON.stringify({ ok: false, error: "این نام کاربری قبلاً ثبت شده و رمز عبور اشتباه است." }));
        return;
      }
      if (Number.isInteger(data.flag_idx)) existing.flagIdx = data.flag_idx;
      if (Number.isInteger(data.cmd_idx)) existing.cmdIdx = data.cmd_idx;
      existing.updatedAt = Date.now();
      saveJsonSafe(ACC_STORE_PATH, accStore);
      res.writeHead(200);
      res.end(JSON.stringify({
        ok: true,
        mode: "logged_in",
        account: {
          username: existing.username,
          online_wins: existing.onlineWins,
          total_wins: existing.totalWins,
          best_percent: existing.bestPercent,
          flag_idx: existing.flagIdx,
          cmd_idx: existing.cmdIdx,
          rank_title: getRankTitle(existing.totalWins, existing.onlineWins)
        }
      }));
      return;
    }

    const created = {
      username: rawUser,
      passHash,
      onlineWins: Math.max(0, Number(data.online_wins) || 0),
      totalWins: Math.max(0, Number(data.total_wins) || 0),
      bestPercent: Math.max(0, Number(data.best_percent) || 0),
      flagIdx: Number.isInteger(data.flag_idx) ? data.flag_idx : 0,
      cmdIdx: Number.isInteger(data.cmd_idx) ? data.cmd_idx : 0,
      updatedAt: Date.now()
    };
    accStore[key] = created;
    saveJsonSafe(ACC_STORE_PATH, accStore);
    res.writeHead(200);
    res.end(JSON.stringify({
      ok: true,
      mode: "registered",
      account: {
        username: created.username,
        online_wins: created.onlineWins,
        total_wins: created.totalWins,
        best_percent: created.bestPercent,
        flag_idx: created.flagIdx,
        cmd_idx: created.cmdIdx,
        rank_title: getRankTitle(created.totalWins, created.onlineWins)
      }
    }));
    return;
  }

  if (urlPath === "/api/account/win" && req.method === "POST") {
    const data = await readHttpBody(req);
    const rawUser = String(data.username || "").trim().slice(0, 20);
    const passHash = String(data.password_hash || "").trim().slice(0, 128);
    const key = rawUser.toLowerCase();
    if (!rawUser) {
      res.writeHead(400);
      res.end(JSON.stringify({ ok: false, error: "نام کاربری معتبر نیست." }));
      return;
    }
    let rec = accStore[key];
    if (!rec) {
      // Auto-create/restore account record on win (prevents lost wins after Render restarts or guest play)
      rec = {
        username: rawUser,
        passHash: passHash || "guest",
        flagIdx: Number.isInteger(data.flag_idx) ? data.flag_idx : 0,
        onlineWins: 0,
        totalWins: 0,
        bestPercent: 0,
        createdAt: Date.now(),
        updatedAt: Date.now()
      };
      accStore[key] = rec;
    } else if (rec.passHash && passHash && rec.passHash !== "guest" && rec.passHash !== passHash) {
      res.writeHead(403);
      res.end(JSON.stringify({ ok: false, error: "اکانت تایید نشد." }));
      return;
    }
    rec.onlineWins = (Number(rec.onlineWins) || 0) + 1;
    rec.totalWins = Math.max((Number(rec.totalWins) || 0) + 1, rec.onlineWins);
    const pct = Number(data.best_percent) || 0;
    if (pct > (Number(rec.bestPercent) || 0)) rec.bestPercent = Math.min(100, pct);
    if (Number.isInteger(data.flag_idx)) rec.flagIdx = data.flag_idx;
    rec.updatedAt = Date.now();
    saveJsonSafe(ACC_STORE_PATH, accStore);
    res.writeHead(200);
    res.end(JSON.stringify({
      ok: true,
      online_wins: rec.onlineWins,
      rank_title: getRankTitle(rec.totalWins, rec.onlineWins),
      leaderboard: getRealLeaderboard(5)
    }));
    return;
  }

  const payload = {
    ok: true,
    server: SERVER_NAME,
    players: clients.size,
    max_players: MAX_PLAYERS,
    rooms: rooms.size,
    chat_online: Array.from(clients.values()).filter((c) => c.inChat).length,
    leaderboard_count: getRealLeaderboard(5).length,
    ai_moderation: Boolean(GEMINI_API_KEY || GROQ_API_KEY),
    ai_round_robin: true, ai_diag: aiDiag,
    full: clients.size >= MAX_PLAYERS
  };
  res.writeHead(200);
  res.end(JSON.stringify(payload));
});

const wss = new WebSocketServer({ server });

wss.on("connection", (ws) => {
  if (clients.size >= MAX_PLAYERS) {
    sendJson(ws, { type: "server_full", server: SERVER_NAME, max_players: MAX_PLAYERS });
    ws.close(1013, "Server full");
    return;
  }

  const id = nextClientId++;
  const client = {
    id,
    ws,
    name: `فرمانده_${id}`,
    cmdIdx: 0,
    deviceId: `anon_${id}`,
    roomId: null,
    inChat: false,
    lastChatAt: 0,
    alive: true
  };
  clients.set(id, client);

  sendJson(ws, {
    type: "welcome",
    client_id: id,
    server: SERVER_NAME,
    players: clients.size,
    max_players: MAX_PLAYERS
  });

  ws.on("pong", () => {
    client.alive = true;
  });

  ws.on("message", async (raw) => {
    let msg;
    try {
      msg = JSON.parse(raw.toString("utf8"));
    } catch {
      return;
    }
    if (!msg || typeof msg.type !== "string") return;

    if (typeof msg.device_id === "string" && msg.device_id.trim().length > 0) {
      client.deviceId = msg.device_id.trim().slice(0, 80);
    }

    if (msg.type === "join_queue") {
      removeClientFromRoom(client);
      if (typeof msg.name === "string" && msg.name.trim().length > 0) {
        client.name = msg.name.trim().slice(0, 20);
      }
      client.cmdIdx = Number.isInteger(msg.cmd_idx) ? Math.max(0, Math.min(5, msg.cmd_idx)) : 0;
      findOrCreateRoom(client, Number.isInteger(msg.map_idx) ? msg.map_idx : 0);
      return;
    }

    if (msg.type === "leave_room") {
      removeClientFromRoom(client);
      return;
    }

    if (msg.type === "chat_join") {
      if (typeof msg.name === "string" && msg.name.trim().length > 0) {
        client.name = msg.name.trim().slice(0, 20);
      }
      client.cmdIdx = Number.isInteger(msg.cmd_idx) ? Math.max(0, Math.min(5, msg.cmd_idx)) : 0;
      if (Number.isInteger(msg.flag_idx)) client.flagIdx = msg.flag_idx;
      client.inChat = true;
      sendJson(ws, {
        type: "chat_history",
        online_count: Array.from(clients.values()).filter((c) => c.inChat).length,
        messages: (pruneChatHistory(), chatHistory),
        ban_status: getBanStatusPayload(client.deviceId)
      });
      return;
    }

    if (msg.type === "chat_leave") {
      client.inChat = false;
      return;
    }

    if (msg.type === "chat_send") {
      if (!client.inChat) client.inChat = true;
      const banStatus = getBanStatusPayload(client.deviceId);
      if (banStatus.banned) {
        sendJson(ws, { type: "chat_ban_status", ...banStatus });
        return;
      }

      const now = Date.now();
      if (now - client.lastChatAt < 2500) {
        sendJson(ws, {
          type: "chat_warning",
          title: "ارسال خیلی سریع",
          detail: "لطفاً ۲ ثانیه بین پیام‌ها صبر کن.",
          offenses: banStatus.offenses
        });
        return;
      }

      if (client.chatModPending) return;
      const text = String(msg.text || "").trim().slice(0, 160);
      if (!text) return;
      if (Number.isInteger(msg.flag_idx)) client.flagIdx = msg.flag_idx;
      client.lastChatAt = now;
      client.chatModPending = true;

      let modVerdict = "clean";
      try {
        modVerdict = await checkProfanity(text);
        if (modVerdict === "clean" && client.lastCleanMsg && (now - (client.lastCleanTs || 0) < 25000)) {
          const combined = `${client.lastCleanMsg} ${text}`;
          if (isLocalProfane(combined)) modVerdict = "profane";
        }
      } finally {
        client.chatModPending = false;
      }
      if (modVerdict === "busy") {
        sendJson(ws, {
          type: "chat_warning",
          title: "چت موقتاً شلوغ است",
          detail: "چت موقتاً شلوغ است، چند دقیقه دیگر دوباره امتحان کنید.",
          offenses: banStatus.offenses
        });
        return;
      }
      if (modVerdict === "profane") {
        const penalty = applyProfanityPenalty(client.deviceId);
        if (penalty.action === "warning") {
          sendJson(ws, {
            type: "chat_warning",
            title: penalty.title,
            detail: penalty.detail,
            offenses: penalty.status.offenses
          });
        } else {
          sendJson(ws, {
            type: "chat_ban_status",
            title: penalty.title,
            detail: penalty.detail,
            ...penalty.status
          });
        }
        return;
      }

      const entry = {
        id: `${now}_${client.id}`,
        from_id: client.id,
        name: client.name,
        cmd_idx: client.cmdIdx,
        flag_idx: Number.isInteger(client.flagIdx) ? client.flagIdx : 0,
        text,
        ts: now
      };
      client.lastCleanMsg = text;
      client.lastCleanTs = now;
      chatHistory.push(entry);
      pruneChatHistory();
      broadcastChat({
        type: "chat_msg",
        online_count: Array.from(clients.values()).filter((c) => c.inChat).length,
        message: entry
      });
      return;
    }

    if (msg.type === "cmd" || msg.type === "sync" || msg.type === "radio") {
      if (!client.roomId) return;
      const room = rooms.get(client.roomId);
      if (!room || room.status !== "playing") return;
      msg.from_id = client.id;
      broadcastRoom(room, msg, client.id);
      return;
    }

    if (msg.type === "ping") {
      sendJson(ws, { type: "pong", t: msg.t || Date.now() });
    }
  });

  ws.on("close", () => {
    removeClientFromRoom(client);
    clients.delete(id);
  });

  ws.on("error", () => {
    removeClientFromRoom(client);
    clients.delete(id);
  });
});

setInterval(() => {
  for (const room of rooms.values()) {
    if (room.status !== "waiting") continue;
    room.countdown -= 1;
    if (room.countdown <= 0) {
      startRoomMatch(room);
    } else {
      broadcastRoom(room, getLobbyPayload(room));
    }
  }
}, 1000);

setInterval(() => {
  for (const [id, c] of clients.entries()) {
    if (!c.alive) {
      try { c.ws.terminate(); } catch {}
      removeClientFromRoom(c);
      clients.delete(id);
      continue;
    }
    c.alive = false;
    try { c.ws.ping(); } catch {}
  }
}, 25000);

server.listen(PORT, () => {
  console.log(`[${SERVER_NAME}] listening on port ${PORT} (max=${MAX_PLAYERS}, aiMod=${Boolean(GEMINI_API_KEY)})`);
});
