// @bun
// sdk/ts/src/sdk.ts
import * as childProcess from "child_process";

// sdk/ts/src/detail.ts
var MAX_TOKEN_LENGTH = 120;
var MAX_SIGNATURE_LENGTH = 64;
var MAX_DETAIL_LENGTH = 2048;
var MAX_DETAIL_DEPTH = 6;
var TRUNCATED_KEY = "_truncated";
var OMIT = Symbol("omit");
var WIRE_I64_MIN = -(1n << 63n);
var WIRE_I64_MAX = (1n << 63n) - 1n;
var WIRE_I64_UPPER_EXCLUSIVE = 9223372036854776000;
var WIRE_I64_LOWER_INCLUSIVE = -9223372036854776000;
function toWireI64(value) {
  const truncated = Math.trunc(value);
  if (truncated >= WIRE_I64_UPPER_EXCLUSIVE) {
    return WIRE_I64_MAX;
  }
  if (truncated <= WIRE_I64_LOWER_INCLUSIVE) {
    return WIRE_I64_MIN;
  }
  return BigInt(truncated);
}
function sanitizeWireIdentifier(value, maxLength) {
  const cleaned = value.replace(/[^A-Za-z0-9_.:/-]+/g, "_").replace(/_+/g, "_").replace(/^_+|_+$/g, "");
  if (cleaned.length === 0) {
    return;
  }
  const truncated = cleaned.slice(0, maxLength).replace(/_+$/g, "");
  return truncated.length > 0 ? truncated : undefined;
}
function sanitizeToken(value) {
  return sanitizeWireIdentifier(value, MAX_TOKEN_LENGTH) ?? "empty";
}
function sanitizeSignature(value) {
  return sanitizeWireIdentifier(value, MAX_SIGNATURE_LENGTH);
}
function formatSignatureSuffix(options) {
  if (options === undefined || options === null) {
    return "";
  }
  const raw = typeof options === "string" ? options : options.signature;
  if (typeof raw !== "string") {
    return "";
  }
  const clean = sanitizeSignature(raw);
  return clean === undefined ? "" : ` sig=${clean}`;
}
function compareLex(a, b) {
  return a < b ? -1 : a > b ? 1 : 0;
}
function escapeJsonWhitespace(json) {
  return json.replace(/[\s\u0085\u007f-\u009f]/g, (ch) => `\\u${ch.charCodeAt(0).toString(16).padStart(4, "0")}`);
}
function encodeJson(value) {
  return escapeJsonWhitespace(JSON.stringify(value));
}
function normalizeDetailValue(value, depth, seen) {
  if (value === undefined) {
    return OMIT;
  }
  if (value === null || typeof value === "boolean" || typeof value === "string") {
    return value;
  }
  if (typeof value === "number") {
    if (!Number.isFinite(value)) {
      return String(value);
    }
    return Object.is(value, -0) ? 0 : value;
  }
  if (typeof value === "bigint") {
    return value.toString();
  }
  if (typeof value !== "object") {
    return OMIT;
  }
  if (seen.has(value)) {
    return "[Circular]";
  }
  if (depth >= MAX_DETAIL_DEPTH) {
    return "[MaxDepth]";
  }
  if (value instanceof Date) {
    return Number.isNaN(value.getTime()) ? "Invalid Date" : value.toISOString();
  }
  if (value instanceof RegExp) {
    return value.toString();
  }
  if (Array.isArray(value) || value instanceof Set) {
    seen.add(value);
    const out = [];
    for (const item of value) {
      const normalized = normalizeDetailValue(item, depth + 1, seen);
      out.push(normalized === OMIT ? null : normalized);
    }
    seen.delete(value);
    return out;
  }
  if (value instanceof Map) {
    seen.add(value);
    const entries = [];
    for (const [k, v] of value.entries()) {
      entries.push([String(k), v]);
    }
    entries.sort(([a], [b]) => compareLex(a, b));
    const out = {};
    for (const [k, v] of entries) {
      const normalized = normalizeDetailValue(v, depth + 1, seen);
      if (normalized !== OMIT) {
        out[k] = normalized;
      }
    }
    seen.delete(value);
    return out;
  }
  if (value instanceof Error) {
    const raw = {
      name: value.name,
      message: value.message
    };
    for (const key of Object.keys(value)) {
      raw[key] = value[key];
    }
    return normalizeRecordEntries(value, raw, depth, seen, false);
  }
  const maybeToJson = value.toJSON;
  if (typeof maybeToJson === "function") {
    seen.add(value);
    try {
      const converted = maybeToJson.call(value);
      return normalizeDetailValue(converted, depth + 1, seen);
    } catch {
      return "[Unserializable]";
    } finally {
      seen.delete(value);
    }
  }
  return normalizeRecordEntries(value, value, depth, seen, true);
}
function normalizeRecordEntries(tracked, record, depth, seen, guardGetters) {
  seen.add(tracked);
  const out = {};
  for (const key of Object.keys(record).sort(compareLex)) {
    let prop;
    if (guardGetters) {
      try {
        prop = record[key];
      } catch {
        prop = "[Unreadable]";
      }
    } else {
      prop = record[key];
    }
    const normalized = normalizeDetailValue(prop, depth + 1, seen);
    if (normalized !== OMIT) {
      out[key] = normalized;
    }
  }
  seen.delete(tracked);
  return out;
}
function truncateJsonString(raw, maxEncodedLen) {
  if (maxEncodedLen < 5) {
    return null;
  }
  const chars = Array.from(raw);
  let lo = 0;
  let hi = chars.length;
  while (lo < hi) {
    const mid = lo + hi + 1 >>> 1;
    const candidate = encodeJson(`${chars.slice(0, mid).join("")}...`);
    if (candidate.length <= maxEncodedLen) {
      lo = mid;
    } else {
      hi = mid - 1;
    }
  }
  const result = encodeJson(`${chars.slice(0, lo).join("")}...`);
  return result.length <= maxEncodedLen ? result : null;
}
function serializeStructuredDetail(detail) {
  const normalized = normalizeDetailValue(detail, 0, new Set);
  if (normalized === null || typeof normalized !== "object" || Array.isArray(normalized)) {
    return null;
  }
  const record = normalized;
  const keys = Object.keys(record);
  if (keys.length === 0) {
    return null;
  }
  const full = encodeJson(record);
  if (full.length <= MAX_DETAIL_LENGTH) {
    return full;
  }
  const kept = new Map;
  kept.set(TRUNCATED_KEY, "true");
  let currentLen = 2 + encodeJson(TRUNCATED_KEY).length + 1 + 4;
  const skipped = [];
  for (const key of keys) {
    if (key === TRUNCATED_KEY) {
      continue;
    }
    const encKey = encodeJson(key);
    const encVal = encodeJson(record[key]);
    const delta = 1 + encKey.length + 1 + encVal.length;
    if (currentLen + delta <= MAX_DETAIL_LENGTH) {
      kept.set(key, encVal);
      currentLen += delta;
    } else {
      skipped.push(key);
    }
  }
  for (const key of skipped) {
    const val = record[key];
    if (typeof val !== "string") {
      continue;
    }
    const encKey = encodeJson(key);
    const overhead = 1 + encKey.length + 1;
    const availForVal = MAX_DETAIL_LENGTH - currentLen - overhead;
    if (availForVal < 12) {
      continue;
    }
    const truncatedVal = truncateJsonString(val, availForVal);
    if (truncatedVal !== null) {
      kept.set(key, truncatedVal);
      currentLen += overhead + truncatedVal.length;
    }
  }
  const sortedKeptKeys = Array.from(kept.keys()).sort(compareLex);
  const body = sortedKeptKeys.map((key) => `${encodeJson(key)}:${kept.get(key)}`).join(",");
  return `{${body}}`;
}
function isSimpleDetailToken(value) {
  return value.length > 0 && value.length <= MAX_TOKEN_LENGTH && /^[A-Za-z0-9_.:/-]+$/.test(value) && !value.startsWith("_") && !value.endsWith("_");
}
function formatDetailSuffix(detail) {
  if (detail === undefined || detail === null) {
    return "";
  }
  if (typeof detail === "string") {
    const trimmed = detail.trim();
    if (trimmed.length === 0) {
      return "";
    }
    if (isSimpleDetailToken(trimmed)) {
      return ` detail=${trimmed}`;
    }
    const serialized = serializeStructuredDetail({ message: trimmed });
    return serialized === null ? "" : ` detail=${serialized}`;
  }
  if (typeof detail === "object") {
    const serialized = serializeStructuredDetail(detail);
    return serialized === null ? "" : ` detail=${serialized}`;
  }
  return "";
}

// sdk/ts/src/sdk_choices.ts
var NUMERIC_AMOUNT_EDGE_CASES = [
  0,
  -0,
  -1,
  0.01,
  0.005,
  0.001,
  0.1 + 0.2,
  0.0000001,
  0.00000001,
  99.999,
  10000000000000000,
  Number.MAX_SAFE_INTEGER,
  9007199254740992,
  1000000000000000000000,
  Number.NaN,
  Infinity,
  -Infinity
];
var STRING_AMOUNT_EDGE_CASES = [
  "0",
  "-0",
  "-1",
  "0.00",
  "0.005",
  "0.0001",
  "1e2",
  "1e-7",
  "1E+2",
  "0100",
  "+50",
  " 50 ",
  "50.00",
  "100.005",
  "1,000",
  "1_000",
  "9007199254740993",
  "NaN",
  "Infinity",
  "",
  "   "
];
var DEFAULT_STRING_ALPHABET = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-";
var STRING_EDGE_CASES = [
  "",
  " ",
  `	
`,
  "0",
  "-0",
  "-1",
  "1e-7",
  "1e2",
  "0100",
  "+50",
  "NaN",
  "null",
  "undefined",
  "__proto__",
  `'"\\`,
  "\x00"
];
function buildIntEdgeTable(min, max) {
  const simplest = min <= 0 && max >= 0 ? 0 : min > 0 ? min : max;
  const candidates = [
    simplest,
    min,
    max,
    0,
    1,
    -1,
    min + 1,
    max - 1,
    2,
    -2,
    10,
    100,
    127,
    128,
    255,
    256,
    32767,
    32768,
    65535,
    65536,
    2147483647,
    -2147483648,
    Number.MAX_SAFE_INTEGER,
    Number.MIN_SAFE_INTEGER
  ];
  const seen = new Set;
  const out = [];
  for (const value of candidates) {
    if (value >= min && value <= max && !seen.has(value)) {
      seen.add(value);
      out.push(value);
    }
  }
  return out;
}
var DEFAULT_KEY_PATH_SEGMENTS = [
  "a",
  "b",
  "app-1",
  "app_1",
  "ns-a",
  "ns_a",
  "item%1",
  "itemx1",
  "k0",
  "k1"
];
var SIMPLE_KEY_PATH_SEGMENTS = ["a", "b", "app-1", "k0", "k1"];
function buildKeyPathSegmentPool(segments, allowMetacharacters) {
  if (!segments || segments.length === 0) {
    return [...allowMetacharacters ? DEFAULT_KEY_PATH_SEGMENTS : SIMPLE_KEY_PATH_SEGMENTS];
  }
  const seen = new Set;
  const out = [];
  const pushUnique = (seg) => {
    if (seg.length > 0 && !seen.has(seg)) {
      seen.add(seg);
      out.push(seg);
    }
  };
  for (const seg of segments) {
    pushUnique(seg);
  }
  if (allowMetacharacters) {
    for (const seg of segments) {
      if (seg.includes("-")) {
        pushUnique(seg.replaceAll("-", "_"));
      } else if (seg.includes("_")) {
        pushUnique(seg.replaceAll("_", "-"));
      }
      if (seg.length >= 2) {
        pushUnique(`${seg.slice(0, 1)}%${seg.slice(1)}`);
      }
    }
  }
  return out.length > 0 ? out : ["a"];
}
function createChoiceGenerators(randomU32) {
  function randomInt(maxExclusive) {
    const bound = Math.trunc(maxExclusive);
    if (!(bound > 1)) {
      return 0;
    }
    return randomU32() % bound;
  }
  function randomChoice(items) {
    if (items.length === 0) {
      throw new RangeError("randomChoice requires a non-empty array");
    }
    return items[randomInt(items.length)];
  }
  function drawBool(trueProbability = 0.5) {
    const raw = randomU32();
    const p = Number.isFinite(trueProbability) ? trueProbability : 0.5;
    if (p <= 0) {
      return false;
    }
    if (p >= 1) {
      return true;
    }
    if (raw === 0) {
      return false;
    }
    const threshold = Math.floor((1 - p) * 4294967296);
    return raw >= threshold;
  }
  function drawInt(min, max) {
    const lo = Math.trunc(min);
    const hi = Math.trunc(max);
    if (!Number.isSafeInteger(lo) || !Number.isSafeInteger(hi) || lo > hi) {
      throw new RangeError(`drawInt requires safe integer bounds with min <= max, got [${min}, ${max}]`);
    }
    if (lo === hi) {
      return lo;
    }
    const raw = randomU32();
    const edges = buildIntEdgeTable(lo, hi);
    if (raw < edges.length) {
      return edges[raw];
    }
    const span = hi - lo + 1;
    const tag = raw >>> 24;
    if (tag < 48) {
      return edges[raw % edges.length];
    }
    if (tag < 112) {
      const bitWidth = 1 + (raw >>> 16 & 15);
      const smallBound = Math.min(span, 1 << bitWidth);
      const offset = (raw & 65535) % smallBound;
      const simplest = edges[0];
      if (simplest === 0 && lo < 0 && hi > 0 && (raw >>> 20 & 1) === 1) {
        const neg = -offset;
        if (neg >= lo) {
          return neg;
        }
      }
      const pos = simplest + offset;
      if (pos <= hi) {
        return pos;
      }
      return Math.max(lo, simplest - offset);
    }
    if (span <= 4294967296) {
      return lo + raw % span;
    }
    const hiWord = randomU32();
    const combined = (hiWord & 2097151) * 4294967296 + raw;
    return lo + combined % span;
  }
  function drawFloat(options = {}) {
    const min = options.min ?? -1e6;
    const max = options.max ?? 1e6;
    if (!Number.isFinite(min) || !Number.isFinite(max) || min > max) {
      throw new RangeError(`drawFloat requires finite bounds with min <= max, got [${min}, ${max}]`);
    }
    const allowNan = options.allowNan ?? false;
    const allowInfinity = options.allowInfinity ?? false;
    const allowNegativeZero = options.allowNegativeZero ?? (min <= 0 && max >= 0);
    const simplest = min <= 0 && max >= 0 ? 0 : min > 0 ? min : max;
    const edges = [simplest];
    const finiteCandidates = [
      min,
      max,
      0,
      1,
      -1,
      0.5,
      -0.5,
      0.1,
      0.2,
      0.1 + 0.2,
      0.01,
      0.005,
      0.001,
      0.0000001,
      0.000000000000001,
      Number.EPSILON,
      Number.MIN_VALUE,
      99.999,
      Number.MAX_SAFE_INTEGER
    ];
    for (const candidate of finiteCandidates) {
      if (candidate >= min && candidate <= max && !edges.includes(candidate)) {
        edges.push(candidate);
      }
    }
    if (allowNegativeZero && min <= 0 && max >= 0) {
      edges.push(-0);
    }
    if (allowInfinity) {
      edges.push(Infinity, -Infinity);
    }
    if (allowNan) {
      edges.push(Number.NaN);
    }
    const raw = randomU32();
    if (raw < edges.length) {
      return edges[raw];
    }
    const tag = raw >>> 24;
    if (tag < 64) {
      return edges[raw % edges.length];
    }
    const unit = raw / 4294967296;
    return min + unit * (max - min);
  }
  function drawAmount(options = {}) {
    const min = options.min ?? 1;
    const max = options.max ?? 1000;
    const decimals = Math.max(0, Math.min(6, Math.trunc(options.decimals ?? 2)));
    const allowStrings = options.allowStrings ?? false;
    const allowEdgeCases = options.allowEdgeCases ?? true;
    const simplest = min > 0 ? min : Math.min(1, max);
    const edges = [simplest];
    if (allowEdgeCases) {
      edges.push(...NUMERIC_AMOUNT_EDGE_CASES);
      if (allowStrings) {
        edges.push(...STRING_AMOUNT_EDGE_CASES);
      }
    }
    const raw = randomU32();
    if (raw < edges.length) {
      return edges[raw];
    }
    const tag = raw >>> 24;
    if (allowEdgeCases && tag < 64) {
      return edges[raw % edges.length];
    }
    const scale = 10 ** decimals;
    const loUnits = Math.round(min * scale);
    const hiUnits = Math.max(loUnits, Math.round(max * scale));
    const span = hiUnits - loUnits + 1;
    const units = loUnits + raw % span;
    const amount = decimals === 0 ? units : units / scale;
    if (allowStrings && (tag & 1) === 1) {
      return decimals === 0 ? String(amount) : amount.toFixed(decimals);
    }
    return amount;
  }
  function drawString(options = {}) {
    const minLength = Math.max(0, Math.trunc(options.minLength ?? 0));
    const maxLength = Math.max(minLength, Math.trunc(options.maxLength ?? 24));
    const alphabet = options.alphabet && options.alphabet.length > 0 ? options.alphabet : DEFAULT_STRING_ALPHABET;
    const allowEdgeCases = options.allowEdgeCases ?? true;
    const simplest = alphabet[0].repeat(minLength);
    const edges = [simplest];
    if (allowEdgeCases) {
      for (const candidate of STRING_EDGE_CASES) {
        if (candidate.length >= minLength && candidate.length <= maxLength && !edges.includes(candidate)) {
          edges.push(candidate);
        }
      }
    }
    const raw = randomU32();
    if (raw < edges.length) {
      return edges[raw];
    }
    const tag = raw >>> 24;
    if (allowEdgeCases && tag < 48) {
      return edges[raw % edges.length];
    }
    const lenSpan = maxLength - minLength + 1;
    const length = minLength + raw % lenSpan;
    let out = "";
    for (let i = 0;i < length; i++) {
      out += alphabet[randomU32() % alphabet.length];
    }
    return out;
  }
  function drawChoice(items) {
    if (items.length === 0) {
      throw new RangeError("drawChoice requires a non-empty array");
    }
    const raw = randomU32();
    return items[raw % items.length];
  }
  function drawWeighted(entries) {
    if (entries.length === 0) {
      throw new RangeError("drawWeighted requires at least one entry");
    }
    let totalWeight = 0;
    for (const [weight] of entries) {
      if (!Number.isFinite(weight) || weight <= 0) {
        throw new RangeError(`drawWeighted requires positive weights, got ${weight}`);
      }
      totalWeight += weight;
    }
    const raw = randomU32();
    if (raw === 0) {
      return entries[0][1];
    }
    let pick = raw / 4294967296 * totalWeight;
    for (const [weight, value] of entries) {
      pick -= weight;
      if (pick < 0) {
        return value;
      }
    }
    return entries[entries.length - 1][1];
  }
  function drawArray(drawItem, options = {}) {
    const minLength = Math.max(0, Math.trunc(options.minLength ?? 0));
    const maxLength = Math.max(minLength, Math.trunc(options.maxLength ?? 8));
    const raw = randomU32();
    const length = minLength === maxLength ? minLength : minLength + raw % (maxLength - minLength + 1);
    const out = [];
    for (let i = 0;i < length; i++) {
      out.push(drawItem());
    }
    return out;
  }
  function fillInactiveUniformly(mask, activeCount, required) {
    if (activeCount >= required) {
      return;
    }
    const inactive = [];
    for (let i = 0;i < mask.length; i++) {
      if (!mask[i]) {
        inactive.push(i);
      }
    }
    let active = activeCount;
    while (active < required && inactive.length > 0) {
      const pick = randomInt(inactive.length);
      const idx = inactive[pick];
      mask[idx] = true;
      inactive.splice(pick, 1);
      active += 1;
    }
  }
  function swarmProfile(featureCount, minActive = 1) {
    const count = Math.max(0, Math.trunc(featureCount));
    if (count === 0) {
      return [];
    }
    const required = Math.max(0, Math.min(count, Math.trunc(minActive)));
    const raw = randomU32();
    const mask = [];
    let active = 0;
    for (let i = 0;i < count; i++) {
      const bit = i < 32 ? (raw >>> i & 1) === 1 : (randomU32() & 1) === 1;
      mask.push(bit);
      if (bit) {
        active += 1;
      }
    }
    fillInactiveUniformly(mask, active, required);
    return mask;
  }
  function swarmFeaturesMask(features, options = {}) {
    const count = features.length;
    if (count === 0) {
      return [];
    }
    const required = Math.max(0, Math.min(count, Math.trunc(options.minActive ?? 1)));
    const defaultProb = Math.max(0, Math.min(1, options.defaultProbability ?? 0.5));
    const allOnProb = Math.max(0, Math.min(1, options.allOnProbability ?? 0.1));
    const probabilities = options.probabilities ?? {};
    if (allOnProb > 0 && drawBool(allOnProb)) {
      return new Array(count).fill(true);
    }
    const mask = [];
    let active = 0;
    for (let i = 0;i < count; i++) {
      const name = features[i];
      const rawProb = probabilities[name];
      const prob = rawProb !== undefined && Number.isFinite(rawProb) ? Math.max(0, Math.min(1, rawProb)) : defaultProb;
      const enabled = prob >= 1 ? true : prob <= 0 ? false : drawBool(prob);
      mask.push(enabled);
      if (enabled) {
        active += 1;
      }
    }
    fillInactiveUniformly(mask, active, required);
    return mask;
  }
  function drawBoundaryInt(min, max, options = {}) {
    const lo = Math.trunc(min);
    const hi = Math.trunc(max);
    if (!Number.isSafeInteger(lo) || !Number.isSafeInteger(hi) || lo > hi) {
      throw new RangeError(`drawBoundaryInt requires safe integer bounds with min <= max, got [${min}, ${max}]`);
    }
    const prob = Math.max(0, Math.min(1, options.outOfRangeProbability ?? 0.15));
    const defaults = [-1, 0, lo - 1, hi + 1].filter((v) => Number.isSafeInteger(v));
    const rawProbes = options.outOfRangeValues ?? defaults;
    const probes = [];
    const seen = new Set;
    for (const v of rawProbes) {
      const iv = Math.trunc(v);
      if (Number.isSafeInteger(iv) && !seen.has(iv)) {
        seen.add(iv);
        probes.push(iv);
      }
    }
    if (prob > 0 && probes.length > 0 && drawBool(prob)) {
      return drawChoice(probes);
    }
    return drawInt(lo, hi);
  }
  function drawKeyPath(options = {}) {
    const rawPrefix = options.prefix ?? "/";
    const normalizedPrefix = rawPrefix.endsWith("/") ? rawPrefix : `${rawPrefix}/`;
    const minDepth = Math.max(1, Math.trunc(options.minDepth ?? 1));
    const maxDepth = Math.max(minDepth, Math.trunc(options.maxDepth ?? 2));
    const allowMetacharacters = options.allowMetacharacters ?? true;
    const pool = buildKeyPathSegmentPool(options.segments, allowMetacharacters);
    const depth = drawInt(minDepth, maxDepth);
    const parts = [];
    for (let i = 0;i < depth; i++) {
      parts.push(drawChoice(pool));
    }
    let out = `${normalizedPrefix}${parts.join("/")}`;
    if (options.allowTrailingSlash && drawBool(0.15)) {
      out += "/";
    }
    if (options.allowTrailingNull && drawBool(0.12)) {
      out += "\x00";
    }
    return out;
  }
  return {
    randomInt,
    randomChoice,
    drawBool,
    drawInt,
    drawBoundaryInt,
    drawFloat,
    drawAmount,
    drawString,
    drawKeyPath,
    drawChoice,
    drawWeighted,
    drawArray,
    swarmProfile,
    swarmFeaturesMask
  };
}

// sdk/ts/src/transport.ts
import * as fs from "fs";
var DEFAULT_CHANNEL_PATH = "/dev/savescum";
var DEFAULT_CHOICE_PATH = "/dev/savescum-choice";
var DEFAULT_FAULT_RNG_PATH = "/dev/savescum-fault-rng";
var DEFAULT_CONFIG_PATH = "/dev/savescum-config";
var DEFAULT_URANDOM_PATH = "/dev/urandom";
var DEFAULT_BRIDGE_TIMEOUT_MS = 5000;
var MAX_HOST_CONFIG_BYTES = 65536;
var MAX_WORKLOAD_OP_WEIGHT = 1e4;
var FORBIDDEN_RECORD_KEYS = new Set(["__proto__", "constructor", "prototype"]);
function parseFeatureOverrideList(raw) {
  const out = new Set;
  if (!raw) {
    return out;
  }
  for (const part of raw.split(",")) {
    const trimmed = part.trim();
    if (trimmed.length > 0) {
      out.add(trimmed);
      out.add(sanitizeToken(trimmed));
    }
  }
  return out;
}
function readFeatureOverrides(cfg) {
  return {
    disabled: parseFeatureOverrideList(cfg.disable_features ?? process.env.SAVESCUM_DISABLE_FEATURES),
    enabled: parseFeatureOverrideList(cfg.enable_features ?? process.env.SAVESCUM_ENABLE_FEATURES)
  };
}
function isTruthyConfigValue(raw) {
  if (!raw) {
    return false;
  }
  const normalized = raw.trim().toLowerCase();
  return normalized === "true" || normalized === "1" || normalized === "yes" || normalized === "on";
}
function readBuggifyOverrides(cfg) {
  return {
    disabled: parseFeatureOverrideList(cfg.buggify_disable ?? process.env.SAVESCUM_BUGGIFY_DISABLE),
    enabled: parseFeatureOverrideList(cfg.buggify_enable ?? process.env.SAVESCUM_BUGGIFY_ENABLE),
    suppressAll: isTruthyConfigValue(cfg.fault_suppress_all)
  };
}
function readWorkloadOpWeights(hostConfig) {
  const raw = hostConfig.workload_op_weights;
  const out = {};
  if (!raw) {
    return out;
  }
  for (const part of raw.split(",")) {
    const trimmed = part.trim();
    if (trimmed.length === 0) {
      continue;
    }
    const colon = trimmed.lastIndexOf(":");
    if (colon <= 0) {
      continue;
    }
    const name = trimmed.slice(0, colon).trim();
    const weightRaw = trimmed.slice(colon + 1).trim();
    if (name.length === 0 || !/^\d+$/.test(weightRaw)) {
      continue;
    }
    const weight = Number(weightRaw);
    if (!Number.isSafeInteger(weight) || weight < 1 || weight > MAX_WORKLOAD_OP_WEIGHT) {
      continue;
    }
    if (FORBIDDEN_RECORD_KEYS.has(name)) {
      continue;
    }
    out[name] = weight;
    const clean = sanitizeToken(name);
    if (clean !== name && !FORBIDDEN_RECORD_KEYS.has(clean) && !Object.prototype.hasOwnProperty.call(out, clean)) {
      out[clean] = weight;
    }
  }
  return out;
}
function lookupWorkloadOpWeight(weights, opName) {
  if (Object.prototype.hasOwnProperty.call(weights, opName)) {
    return weights[opName];
  }
  const clean = sanitizeToken(opName);
  if (Object.prototype.hasOwnProperty.call(weights, clean)) {
    return weights[clean];
  }
  return;
}
function readWorkloadOpSequence(hostConfig) {
  const raw = hostConfig.workload_op_sequence;
  if (!raw) {
    return [];
  }
  const out = [];
  for (const part of raw.split(",")) {
    const trimmed = part.trim();
    if (trimmed.length > 0) {
      out.push(trimmed);
    }
  }
  return out;
}
function tryOpen(path, flags) {
  try {
    return fs.openSync(path, flags, 438);
  } catch {
    return null;
  }
}
function parseHostConfigText(text) {
  const out = {};
  for (const rawLine of text.split(/\r?\n/)) {
    const line = rawLine.trim();
    if (line.length === 0 || line.startsWith("#")) {
      continue;
    }
    const eq = line.indexOf("=");
    if (eq <= 0) {
      continue;
    }
    const key = line.slice(0, eq).trim();
    const value = line.slice(eq + 1).trim();
    if (key.length > 0) {
      out[key] = value;
    }
  }
  return out;
}
function normalizeBridgeUrl(raw) {
  if (!raw) {
    return null;
  }
  const trimmed = raw.trim().replace(/\/+$/, "");
  return trimmed.length > 0 ? trimmed : null;
}
function createTransport(options) {
  const envChannel = process.env.SAVESCUM_CHANNEL_PATH?.trim() || null;
  const resolvedChannelPath = options.channelPath === undefined ? envChannel ?? DEFAULT_CHANNEL_PATH : options.channelPath;
  const shouldCreateChannel = options.createChannel ?? (options.channelPath !== undefined ? options.channelPath !== null && options.channelPath !== DEFAULT_CHANNEL_PATH : envChannel !== null && envChannel !== DEFAULT_CHANNEL_PATH);
  const channelFlags = shouldCreateChannel ? fs.constants.O_WRONLY | fs.constants.O_CREAT | fs.constants.O_APPEND : fs.constants.O_WRONLY;
  let channelFd = resolvedChannelPath !== null ? tryOpen(resolvedChannelPath, channelFlags) : null;
  const bridgeUrl = options.bridgeUrl === undefined ? normalizeBridgeUrl(process.env.SAVESCUM_BRIDGE_URL) : normalizeBridgeUrl(options.bridgeUrl);
  const bridgeTimeoutMs = typeof options.bridgeTimeoutMs === "number" && Number.isFinite(options.bridgeTimeoutMs) && options.bridgeTimeoutMs > 0 ? Math.trunc(options.bridgeTimeoutMs) : DEFAULT_BRIDGE_TIMEOUT_MS;
  const envChoice = process.env.SAVESCUM_CHOICE_PATH?.trim() || null;
  const explicitUrandom = options.urandomPath !== undefined;
  let randomFd = null;
  if (options.choicePath !== undefined) {
    if (options.choicePath !== null) {
      randomFd = tryOpen(options.choicePath, fs.constants.O_RDONLY);
    }
  } else if (!explicitUrandom) {
    const choiceCandidate = envChoice ?? DEFAULT_CHOICE_PATH;
    randomFd = tryOpen(choiceCandidate, fs.constants.O_RDONLY);
  }
  if (randomFd === null) {
    const resolvedUrandomPath = options.urandomPath === undefined ? DEFAULT_URANDOM_PATH : options.urandomPath;
    if (resolvedUrandomPath !== null) {
      randomFd = tryOpen(resolvedUrandomPath, fs.constants.O_RDONLY);
    }
  }
  const envFaultRng = process.env.SAVESCUM_FAULT_RNG_PATH?.trim() || null;
  const resolvedFaultRngPath = options.faultRngPath === undefined ? envFaultRng ?? DEFAULT_FAULT_RNG_PATH : options.faultRngPath;
  let faultRngFd = resolvedFaultRngPath !== null ? tryOpen(resolvedFaultRngPath, fs.constants.O_RDONLY) : null;
  const envConfig = process.env.SAVESCUM_CONFIG_PATH?.trim() || null;
  const resolvedConfigPath = options.configPath === undefined ? envConfig ?? DEFAULT_CONFIG_PATH : options.configPath;
  let configFd = resolvedConfigPath !== null ? tryOpen(resolvedConfigPath, fs.constants.O_RDONLY) : null;
  const fetchFn = options.fetchImpl ?? (typeof globalThis.fetch === "function" ? (input, init) => globalThis.fetch(input, init) : null);
  const randBuf = Buffer.allocUnsafe(4);
  const configBuf = Buffer.allocUnsafe(MAX_HOST_CONFIG_BYTES);
  const emptyBuf = Buffer.alloc(0);
  let lastConfigBytes = null;
  let cachedHostConfig = {};
  let cachedBuggifyEnvDisable;
  let cachedBuggifyEnvEnable;
  let cachedBuggifyOverrides = null;
  let pendingBridge = Promise.resolve();
  let closed = false;
  function isActive() {
    return !closed && (channelFd !== null || bridgeUrl !== null);
  }
  function readConfigRawSlice() {
    if (closed || resolvedConfigPath === null) {
      return emptyBuf;
    }
    if (configFd !== null) {
      try {
        let total = 0;
        while (total < configBuf.length) {
          const n = fs.readSync(configFd, configBuf, total, configBuf.length - total, total);
          if (n <= 0) {
            break;
          }
          total += n;
        }
        return total === 0 ? emptyBuf : configBuf.subarray(0, total);
      } catch {
        return emptyBuf;
      }
    }
    try {
      return fs.readFileSync(resolvedConfigPath);
    } catch {
      return emptyBuf;
    }
  }
  function refreshHostConfig() {
    const raw = readConfigRawSlice();
    if (lastConfigBytes !== null && lastConfigBytes.length === raw.length && lastConfigBytes.equals(raw)) {
      return cachedHostConfig;
    }
    lastConfigBytes = raw.length === 0 ? emptyBuf : Buffer.from(raw);
    cachedHostConfig = raw.length === 0 ? {} : parseHostConfigText(raw.toString("utf8"));
    cachedBuggifyOverrides = null;
    return cachedHostConfig;
  }
  function readHostConfig() {
    return { ...refreshHostConfig() };
  }
  function readCachedBuggifyOverrides() {
    const cfg = refreshHostConfig();
    const envDisable = process.env.SAVESCUM_BUGGIFY_DISABLE;
    const envEnable = process.env.SAVESCUM_BUGGIFY_ENABLE;
    if (cachedBuggifyOverrides !== null && envDisable === cachedBuggifyEnvDisable && envEnable === cachedBuggifyEnvEnable) {
      return cachedBuggifyOverrides;
    }
    cachedBuggifyEnvDisable = envDisable;
    cachedBuggifyEnvEnable = envEnable;
    cachedBuggifyOverrides = readBuggifyOverrides(cfg);
    return cachedBuggifyOverrides;
  }
  function writeChannelSync(line) {
    if (channelFd === null) {
      return;
    }
    try {
      fs.writeSync(channelFd, `${line}
`);
    } catch {}
  }
  function bridgeEndpoint(path) {
    const normalizedPath = path.startsWith("/") ? path : `/${path}`;
    return `${bridgeUrl}${normalizedPath}`;
  }
  function createBridgeSignal() {
    return typeof AbortSignal !== "undefined" && typeof AbortSignal.timeout === "function" ? AbortSignal.timeout(bridgeTimeoutMs) : undefined;
  }
  async function cancelResponseBody(response) {
    if (response.body && typeof response.body.cancel === "function") {
      await response.body.cancel().catch(() => {});
    }
  }
  function postToBridge(line) {
    if (closed || !bridgeUrl) {
      return;
    }
    if (!fetchFn) {
      writeChannelSync(line);
      return;
    }
    const url = bridgeEndpoint("/sdk");
    pendingBridge = pendingBridge.then(async () => {
      if (closed) {
        return;
      }
      try {
        const signal = createBridgeSignal();
        const response = await fetchFn(url, {
          method: "POST",
          headers: { "content-type": "text/plain" },
          body: `${line}
`,
          ...signal ? { signal } : {}
        });
        await cancelResponseBody(response);
        if (!response.ok) {
          throw new Error(`bridge returned HTTP ${response.status}`);
        }
      } catch {
        writeChannelSync(line);
      }
    }).catch(() => {});
  }
  function emitLine(line, preferBridge = false) {
    if (closed) {
      return;
    }
    if (preferBridge && bridgeUrl) {
      postToBridge(line);
      return;
    }
    if (channelFd !== null) {
      writeChannelSync(line);
      return;
    }
    if (bridgeUrl) {
      postToBridge(line);
    }
  }
  async function flush() {
    await pendingBridge;
  }
  function closeFd(fd) {
    if (fd !== null) {
      try {
        fs.closeSync(fd);
      } catch {}
    }
    return null;
  }
  function close() {
    closed = true;
    channelFd = closeFd(channelFd);
    randomFd = closeFd(randomFd);
    faultRngFd = closeFd(faultRngFd);
    configFd = closeFd(configFd);
    lastConfigBytes = null;
    cachedHostConfig = {};
    cachedBuggifyOverrides = null;
  }
  function readU32FromFd(fd) {
    if (fd === null) {
      return null;
    }
    let offset = 0;
    try {
      while (offset < 4) {
        const n = fs.readSync(fd, randBuf, offset, 4 - offset, null);
        if (n <= 0) {
          break;
        }
        offset += n;
      }
    } catch {
      offset = 0;
    }
    return offset === 4 ? randBuf.readUInt32LE(0) : null;
  }
  function randomU32() {
    return readU32FromFd(randomFd) ?? Math.floor(Math.random() * 4294967296) >>> 0;
  }
  function faultRandomU32() {
    return readU32FromFd(faultRngFd) ?? randomU32();
  }
  async function queryBridgeJson(path) {
    if (closed || !bridgeUrl || !fetchFn) {
      return null;
    }
    const url = bridgeEndpoint(path);
    try {
      const signal = createBridgeSignal();
      const response = await fetchFn(url, {
        method: "GET",
        headers: {},
        ...signal ? { signal } : {}
      });
      if (!response.ok) {
        await cancelResponseBody(response);
        return null;
      }
      if (typeof response.json === "function") {
        return await response.json();
      }
      if (typeof response.text === "function") {
        const text = await response.text();
        return text.length > 0 ? JSON.parse(text) : null;
      }
      await cancelResponseBody(response);
      return null;
    } catch {
      return null;
    }
  }
  async function postBridge(path, body = "") {
    if (closed || !bridgeUrl || !fetchFn) {
      return false;
    }
    const url = bridgeEndpoint(path);
    try {
      const signal = createBridgeSignal();
      const response = await fetchFn(url, {
        method: "POST",
        headers: { "content-type": "text/plain" },
        body,
        ...signal ? { signal } : {}
      });
      await cancelResponseBody(response);
      return response.ok;
    } catch {
      return false;
    }
  }
  return {
    isActive,
    emitLine,
    flush,
    close,
    randomU32,
    faultRandomU32,
    readHostConfig,
    readBuggifyOverrides: readCachedBuggifyOverrides,
    queryBridgeJson,
    postBridge
  };
}

// sdk/ts/src/sdk_workload.ts
var HEGEL_DYNAMIC_MODULE = "@hegeldev/hegel";
var HEGEL_DYNAMIC_GENERATORS = "@hegeldev/hegel/generators";

class AssumeRejectedError extends Error {
  constructor() {
    super("workload rule assumption rejected");
  }
}
function resolveWorkloadEngine(defaultEngine = "swarm", envValue) {
  const raw = (envValue ?? process.env.SAVESCUM_WORKLOAD_ENGINE ?? "").trim().toLowerCase();
  if (raw === "swarm") {
    return "swarm";
  }
  if (raw === "hegel" || raw === "libhegel") {
    return "libhegel";
  }
  return defaultEngine;
}
async function loadHegelModules(options) {
  if (options?.hegel && options?.generators) {
    return { hegel: options.hegel, generators: options.generators };
  }
  const hegelMod = options?.hegel ?? await import(HEGEL_DYNAMIC_MODULE);
  const genMod = options?.generators ?? await import(HEGEL_DYNAMIC_GENERATORS);
  return { hegel: hegelMod, generators: genMod };
}
async function warmupHegelEngine(hegel, generators) {
  try {
    await hegel.testAsync(async (tc) => {
      await hegel.stateful.runAsync(tc, {
        rules: {
          warmup: async (t, s) => {
            s.n += t.draw(generators.integers({ minValue: 1, maxValue: 2 }));
            const flag = t.draw(generators.booleans());
            const pick = t.draw(generators.sampledFrom(["a", "b"]));
            if (!flag && pick === "z") {
              t.assume(false);
            }
          },
          rejected: async (t, s) => {
            t.assume(s.n > 100);
          }
        }
      }, { n: 0 }, { stepCount: 2 });
    }, {
      profile: "workload",
      seed: 1,
      testCases: 1,
      unboundedChoices: true,
      database: hegel.Database.disabled,
      phases: [hegel.Phase.Generate],
      verbosity: hegel.Verbosity.Quiet
    });
    return typeof hegel.engineVersion === "function" ? hegel.engineVersion() : null;
  } catch {
    return null;
  }
}
async function prepareWorkloadForSdk(sdk, options = {}) {
  const engine = resolveWorkloadEngine(options.defaultEngine ?? "swarm", options.engine);
  if (engine !== "libhegel") {
    return { engine, hegelVersion: null };
  }
  const { hegel, generators } = await loadHegelModules(options);
  const hegelVersion = await warmupHegelEngine(hegel, generators);
  if (hegelVersion) {
    sdk.explore("hegel_engine", hegelVersion);
  }
  return { engine, hegelVersion, hegel, generators };
}
function createSdkRuleContext(sdk) {
  return {
    assume(condition) {
      if (!condition) {
        throw new AssumeRejectedError;
      }
    },
    op(name, detail) {
      sdk.op(name, detail);
    },
    drawBool(trueProbability) {
      return sdk.drawBool(trueProbability);
    },
    drawInt(min, max) {
      return sdk.drawInt(min, max);
    },
    drawChoice(items) {
      return sdk.drawChoice(items);
    },
    drawString(options) {
      return sdk.drawString(options);
    },
    drawAmount(options) {
      return sdk.drawAmount(options);
    }
  };
}
function createHegelRuleContext(sdk, tc, gs) {
  return {
    tc,
    assume(condition) {
      tc.assume(condition);
    },
    op(name, detail) {
      sdk.op(name, detail);
    },
    drawBool(trueProbability) {
      if (trueProbability === undefined || trueProbability === 0.5) {
        return tc.draw(gs.booleans());
      }
      const p = Math.max(0, Math.min(1, trueProbability));
      if (p <= 0)
        return false;
      if (p >= 1)
        return true;
      return tc.draw(gs.integers({ minValue: 0, maxValue: 9999 })) < Math.round(p * 1e4);
    },
    drawInt(min, max) {
      const lo = Math.trunc(min);
      const hi = Math.trunc(max);
      if (lo >= hi) {
        return lo;
      }
      return tc.draw(gs.integers({ minValue: lo, maxValue: hi }));
    },
    drawChoice(items) {
      if (items.length === 0) {
        throw new RangeError("drawChoice requires a non-empty array");
      }
      return tc.draw(gs.sampledFrom(items));
    },
    drawString(options) {
      if (typeof gs.text === "function") {
        return tc.draw(gs.text({
          minSize: options?.minLength ?? 0,
          maxSize: options?.maxLength ?? 16
        }));
      }
      return sdk.drawString(options);
    },
    drawAmount(options) {
      if (options?.allowStrings) {
        const mode = tc.draw(gs.integers({ minValue: 0, maxValue: 3 }));
        if (mode === 0) {
          return tc.draw(gs.sampledFrom(STRING_AMOUNT_EDGE_CASES));
        }
      }
      const min = Math.trunc(options?.min ?? 1);
      const max = Math.trunc(options?.max ?? 200);
      return tc.draw(gs.integers({ minValue: min, maxValue: max }));
    }
  };
}
function normalizeRule(rule) {
  return typeof rule === "function" ? { apply: rule } : rule;
}
function normalizeInvariant(inv) {
  return typeof inv === "function" ? { check: inv } : inv;
}
function filterRulesByHostConfig(hostCfg, entries) {
  const { disabled, enabled } = readFeatureOverrides(hostCfg);
  if (disabled.size === 0 && enabled.size === 0) {
    return entries;
  }
  const filtered = entries.filter(([name]) => {
    const clean = sanitizeToken(name);
    if (enabled.size > 0 && !enabled.has(name) && !enabled.has(clean)) {
      return false;
    }
    if (disabled.has(name) || disabled.has(clean)) {
      return false;
    }
    return true;
  });
  return filtered.length > 0 ? filtered : entries;
}
function findMatchingEntry(entries, target) {
  for (const entry of entries) {
    if (entry[0] === target) {
      return entry;
    }
  }
  const cleanTarget = sanitizeToken(target);
  for (const entry of entries) {
    if (sanitizeToken(entry[0]) === cleanTarget) {
      return entry;
    }
  }
  return;
}
function findMatchingPoolEntry(pool, target) {
  for (const [, entry] of pool) {
    if (entry[0] === target) {
      return entry;
    }
  }
  const cleanTarget = sanitizeToken(target);
  for (const [, entry] of pool) {
    if (sanitizeToken(entry[0]) === cleanTarget) {
      return entry;
    }
  }
  return;
}
async function runInvariantCheck(sdk, invName, inv, ctx, state, rethrowInvariantErrors) {
  const shouldPause = Boolean(inv.pauseFaults && sdk.pauseFaults && sdk.unpauseFaults);
  if (shouldPause) {
    try {
      await sdk.pauseFaults();
    } catch {}
  }
  try {
    await inv.check(ctx, state);
  } catch (err) {
    sdk.always(invName, false, err instanceof Error ? err.message : String(err));
    if (rethrowInvariantErrors) {
      throw err;
    }
  } finally {
    if (shouldPause) {
      try {
        await sdk.flush?.();
      } catch {}
      try {
        await sdk.unpauseFaults();
      } catch {}
    }
  }
}
async function runWorkloadForSdk(sdk, options) {
  const engine = options.prepared?.engine ?? resolveWorkloadEngine(options.defaultEngine ?? "swarm", options.engine);
  sdk.explore("workload_engine", engine);
  const hostCfg = sdk.hostConfig();
  const opWeights = readWorkloadOpWeights(hostCfg);
  const opSequence = readWorkloadOpSequence(hostCfg);
  const allRuleEntries = Object.entries(options.rules).map(([name, raw]) => [name, normalizeRule(raw)]);
  if (allRuleEntries.length === 0) {
    throw new RangeError("runWorkload requires at least one rule");
  }
  const ruleEntries = filterRulesByHostConfig(hostCfg, allRuleEntries);
  const invariantEntries = Object.entries(options.invariants ?? {}).map(([name, raw]) => [name, normalizeInvariant(raw)]);
  const hasGuidedWeights = ruleEntries.some(([name]) => lookupWorkloadOpWeight(opWeights, name) !== undefined);
  if (hasGuidedWeights) {
    sdk.explore("workload_op_guided", "weights");
  }
  if (engine === "libhegel") {
    const loaded = options.prepared?.hegel && options.prepared?.generators ? { hegel: options.prepared.hegel, generators: options.prepared.generators } : await loadHegelModules(options);
    const { hegel, generators } = loaded;
    const stepCount = Math.max(1, Math.trunc(options.stepCount ?? 2000));
    const maxEpisodes = options.maxEpisodes ?? Number.POSITIVE_INFINITY;
    const allRuleNames = allRuleEntries.map(([name]) => name);
    let episode = 0;
    while (episode < maxEpisodes) {
      episode += 1;
      const seenRules = new Set;
      let stepsInEpisode = 0;
      let reportedMidEpisode = false;
      const reportObservedFeatures = () => {
        const enabled = allRuleNames.filter((n) => seenRules.has(n));
        const omitted = allRuleNames.filter((n) => !seenRules.has(n));
        sdk.reportSwarmFeatures(enabled, omitted);
      };
      const hegelRules = {};
      for (const [name, rule] of ruleEntries) {
        hegelRules[name] = {
          weight: lookupWorkloadOpWeight(opWeights, name) ?? rule.weight,
          apply: async (tc, state2) => {
            if (rule.when && !rule.when(state2)) {
              tc.assume(false);
              return;
            }
            const ctx2 = createHegelRuleContext(sdk, tc, generators);
            sdk.op(name);
            await rule.apply(ctx2, state2);
            seenRules.add(name);
            stepsInEpisode += 1;
            if (!reportedMidEpisode && stepsInEpisode >= 24) {
              reportedMidEpisode = true;
              reportObservedFeatures();
            }
          }
        };
      }
      const hegelInvariants = {};
      for (const [name, inv] of invariantEntries) {
        hegelInvariants[name] = {
          alwaysCheck: inv.alwaysCheck,
          pauseFaults: inv.pauseFaults,
          check: async (tc, state2) => {
            const ctx2 = createHegelRuleContext(sdk, tc, generators);
            await runInvariantCheck(sdk, name, inv, ctx2, state2, options.rethrowInvariantErrors);
          }
        };
      }
      await hegel.testAsync(async (tc) => {
        const state2 = options.initialState();
        await hegel.stateful.runAsync(tc, { rules: hegelRules, invariants: hegelInvariants }, state2, { stepCount });
        reportObservedFeatures();
      }, {
        profile: "workload",
        testCases: 1,
        unboundedChoices: true,
        phases: [hegel.Phase.Generate],
        verbosity: hegel.Verbosity.Quiet
      });
    }
    return;
  }
  const ruleEntryNames = new Set(ruleEntries.map(([name]) => name));
  const guidedRuleNames = new Set;
  for (const [name] of ruleEntries) {
    if (lookupWorkloadOpWeight(opWeights, name) !== undefined) {
      guidedRuleNames.add(name);
    }
  }
  let hasGuidedSequence = false;
  for (const target of opSequence) {
    const matched = findMatchingEntry(ruleEntries, target);
    if (matched) {
      guidedRuleNames.add(matched[0]);
      hasGuidedSequence = true;
    }
  }
  if (hasGuidedSequence) {
    sdk.explore("workload_op_guided", "sequence");
  }
  const probabilities = {};
  for (const [name, rule] of allRuleEntries) {
    if (rule.probability !== undefined) {
      probabilities[name] = rule.probability;
    }
  }
  const mask = sdk.swarmFeatures(allRuleEntries.map(([name]) => name), { minActive: 1, allOnProbability: 0.1, probabilities });
  const picked = allRuleEntries.filter(([name]) => mask[name] || ruleEntryNames.has(name) && guidedRuleNames.has(name));
  const activeRuleEntries = picked.length > 0 ? picked : ruleEntries;
  for (const [name] of activeRuleEntries) {
    if (!mask[name]) {
      sdk.explore("swarm_feature_on", name);
    }
  }
  const ctx = createSdkRuleContext(sdk);
  const state = options.initialState();
  const maxSteps = options.maxEpisodes !== undefined ? Math.max(1, Math.trunc(options.maxEpisodes * (options.stepCount ?? 200))) : Number.POSITIVE_INFINITY;
  const applicablePool = (entries) => {
    const out = [];
    for (const entry of entries) {
      const [name, rule] = entry;
      if (!rule.when || rule.when(state)) {
        const weight = lookupWorkloadOpWeight(opWeights, name) ?? rule.weight ?? 1;
        out.push([weight, entry]);
      }
    }
    return out;
  };
  const activeRuleNames = new Set(activeRuleEntries.map(([name]) => name));
  let step = 0;
  let consecutiveRejects = 0;
  const maxConsecutiveRejects = Math.max(64, activeRuleEntries.length * 16);
  let seqIndex = 0;
  let seqMisses = 0;
  const maxSeqMisses = 3;
  let deferredRuleName = null;
  while (step < maxSteps) {
    let pool = consecutiveRejects >= maxConsecutiveRejects ? applicablePool(ruleEntries) : applicablePool(activeRuleEntries);
    if (pool.length === 0) {
      pool = applicablePool(ruleEntries);
    }
    if (pool.length === 0) {
      break;
    }
    let chosen;
    let usedGuidedSequence = false;
    if (deferredRuleName === null && seqIndex < opSequence.length) {
      while (seqIndex < opSequence.length) {
        const target = opSequence[seqIndex];
        if (!findMatchingEntry(ruleEntries, target)) {
          seqIndex += 1;
          seqMisses = 0;
          continue;
        }
        const matchedInPool = findMatchingPoolEntry(pool, target);
        if (matchedInPool) {
          chosen = matchedInPool;
          usedGuidedSequence = true;
          break;
        }
        seqMisses += 1;
        if (seqMisses >= maxSeqMisses) {
          seqIndex += 1;
          seqMisses = 0;
          continue;
        }
        break;
      }
    }
    if (!chosen) {
      if (deferredRuleName !== null) {
        const altPool = pool.filter(([, [name]]) => name !== deferredRuleName);
        chosen = sdk.drawWeighted(altPool.length > 0 ? altPool : pool);
      } else {
        chosen = sdk.drawWeighted(pool);
      }
    }
    const [ruleName, rule] = chosen;
    try {
      if (!activeRuleNames.has(ruleName)) {
        activeRuleNames.add(ruleName);
        sdk.explore("swarm_feature_on", ruleName);
      }
      sdk.op(ruleName);
      await rule.apply(ctx, state);
      consecutiveRejects = 0;
      deferredRuleName = null;
      if (usedGuidedSequence) {
        seqIndex += 1;
        seqMisses = 0;
      }
    } catch (err) {
      if (err instanceof AssumeRejectedError) {
        consecutiveRejects += 1;
        if (usedGuidedSequence) {
          seqMisses += 1;
          if (seqMisses >= maxSeqMisses) {
            seqIndex += 1;
            seqMisses = 0;
            deferredRuleName = null;
          } else {
            deferredRuleName = ruleName;
          }
        }
        if (consecutiveRejects > maxConsecutiveRejects * 2) {
          break;
        }
        continue;
      }
      throw err;
    }
    step += 1;
    for (const [invName, inv] of invariantEntries) {
      if (inv.alwaysCheck || step % 5 === 0) {
        await runInvariantCheck(sdk, invName, inv, ctx, state, options.rethrowInvariantErrors);
      }
    }
  }
}

// sdk/ts/src/sdk.ts
function createSdk(options = {}) {
  const transport = createTransport(options);
  const { swarmProfile: rawSwarmProfile, swarmFeaturesMask, ...publicChoices } = createChoiceGenerators(transport.randomU32);
  const seenReachable = new Set;
  const seenExplore = new Set;
  const seenCov = new Set;
  const seenAlwaysOk = new Set;
  const seenSometimes = new Set;
  const seenAlwaysSomeBits = new Set;
  const seenSometimesAllBits = new Set;
  const localMaxima = new Map;
  const localMinima = new Map;
  const localLteMargin = new Map;
  const localGteMargin = new Map;
  const localSometimesGteMargin = new Map;
  const localSometimesLteMargin = new Map;
  const buggifySwarmEnabled = new Map;
  function setupComplete() {
    const covClear = globalThis.__savescumCovClear;
    if (typeof covClear === "function") {
      covClear();
    }
    if (!transport.isActive()) {
      return;
    }
    transport.emitLine("sdk setup_complete", true);
  }
  function always(id, ok, detail, options2) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    if (!ok) {
      transport.emitLine(`sdk always id=${cleanId} ok=false${formatSignatureSuffix(options2)}${formatDetailSuffix(detail)}`, true);
      return;
    }
    if (!seenAlwaysOk.has(cleanId)) {
      seenAlwaysOk.add(cleanId);
      transport.emitLine(`sdk always id=${cleanId} ok=true`);
    }
  }
  function emitBoundAssertion(kind, id, left, right, margins, detail, options2) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const sigSuffix = formatSignatureSuffix(options2);
    if (!Number.isFinite(left) || !Number.isFinite(right)) {
      const nonFiniteDetail = detail === undefined ? `non_finite_left_${left}_right_${right}` : detail;
      transport.emitLine(`sdk always id=${cleanId} ok=false${sigSuffix}${formatDetailSuffix(nonFiniteDetail)}`, true);
      return;
    }
    const rawLhs = Math.trunc(left);
    const rawRhs = Math.trunc(right);
    const violated = kind === "always_lte" ? rawLhs > rawRhs : rawLhs < rawRhs;
    const lhs = toWireI64(rawLhs);
    const rhs = toWireI64(rawRhs);
    if (violated) {
      const wireViolated = kind === "always_lte" ? lhs > rhs : lhs < rhs;
      if (wireViolated) {
        transport.emitLine(`sdk ${kind} id=${cleanId} left=${lhs} right=${rhs}${sigSuffix}${formatDetailSuffix(detail)}`, true);
      } else {
        const overflowDetail = detail === undefined ? `i64_overflow_left_${rawLhs}_right_${rawRhs}` : detail;
        transport.emitLine(`sdk always id=${cleanId} ok=false${sigSuffix}${formatDetailSuffix(overflowDetail)}`, true);
      }
      return;
    }
    const margin = kind === "always_lte" ? lhs - rhs : rhs - lhs;
    const prev = margins.get(cleanId);
    if (prev === undefined || margin > prev) {
      margins.set(cleanId, margin);
      transport.emitLine(`sdk ${kind} id=${cleanId} left=${lhs} right=${rhs}`);
    }
  }
  function alwaysLte(id, left, right, detail, options2) {
    emitBoundAssertion("always_lte", id, left, right, localLteMargin, detail, options2);
  }
  function alwaysGte(id, left, right, detail, options2) {
    emitBoundAssertion("always_gte", id, left, right, localGteMargin, detail, options2);
  }
  const MAX_CONDITION_BITS = 256;
  function encodeConditionBits(conditions, overflowMode) {
    const keys = Object.keys(conditions).sort();
    let bits = "";
    let trueCount = 0;
    const directLimit = keys.length > MAX_CONDITION_BITS ? MAX_CONDITION_BITS - 1 : keys.length;
    for (let i = 0;i < directLimit; i += 1) {
      if (conditions[keys[i]]) {
        bits += "1";
        trueCount += 1;
      } else {
        bits += "0";
      }
    }
    if (keys.length > MAX_CONDITION_BITS) {
      let overflowTrue = 0;
      const overflowCount = keys.length - directLimit;
      for (let i = directLimit;i < keys.length; i += 1) {
        if (conditions[keys[i]]) {
          overflowTrue += 1;
        }
      }
      trueCount += overflowTrue;
      const foldedBit = overflowMode === "some" ? overflowTrue > 0 : overflowTrue === overflowCount;
      bits += foldedBit ? "1" : "0";
    }
    return { bits, trueCount, total: keys.length };
  }
  function alwaysSome(id, conditions, detail, options2) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const { bits, trueCount } = encodeConditionBits(conditions, "some");
    const ok = trueCount > 0;
    if (!ok) {
      const failureDetail = detail !== undefined ? detail : { ...conditions };
      transport.emitLine(`sdk always_some id=${cleanId} ok=false bits=${bits}${formatSignatureSuffix(options2)}${formatDetailSuffix(failureDetail)}`, true);
      return;
    }
    const frontierKey = `${cleanId}:${bits}`;
    if (!seenAlwaysSomeBits.has(frontierKey)) {
      seenAlwaysSomeBits.add(frontierKey);
      transport.emitLine(`sdk always_some id=${cleanId} ok=true bits=${bits}`);
    }
  }
  function sometimes(id, ok) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const key = `${cleanId}:${ok ? "1" : "0"}`;
    if (!seenSometimes.has(key)) {
      seenSometimes.add(key);
      transport.emitLine(`sdk sometimes id=${cleanId} ok=${ok ? "true" : "false"}`);
    }
  }
  function sometimesAll(id, conditions) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const { bits, trueCount, total } = encodeConditionBits(conditions, "all");
    const ok = total > 0 && trueCount === total;
    const frontierKey = `${cleanId}:${bits}`;
    if (!seenSometimesAllBits.has(frontierKey)) {
      seenSometimesAllBits.add(frontierKey);
      transport.emitLine(`sdk sometimes_all id=${cleanId} ok=${ok ? "true" : "false"} bits=${bits}`);
    }
  }
  function emitSometimesBound(kind, id, left, right, margins) {
    if (!transport.isActive() || !Number.isFinite(left) || !Number.isFinite(right)) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const rawLhs = Math.trunc(left);
    const rawRhs = Math.trunc(right);
    const rawSatisfied = kind === "sometimes_gte" ? rawLhs >= rawRhs : rawLhs <= rawRhs;
    const lhs = toWireI64(rawLhs);
    const rhs = toWireI64(rawRhs);
    const wireSatisfied = kind === "sometimes_gte" ? lhs >= rhs : lhs <= rhs;
    if (rawSatisfied !== wireSatisfied) {
      sometimes(id, rawSatisfied);
      return;
    }
    const margin = kind === "sometimes_gte" ? lhs - rhs : rhs - lhs;
    const prev = margins.get(cleanId);
    if (prev === undefined || margin > prev) {
      margins.set(cleanId, margin);
      transport.emitLine(`sdk ${kind} id=${cleanId} left=${lhs} right=${rhs}`);
    }
  }
  function sometimesGte(id, left, right) {
    emitSometimesBound("sometimes_gte", id, left, right, localSometimesGteMargin);
  }
  function sometimesLte(id, left, right) {
    emitSometimesBound("sometimes_lte", id, left, right, localSometimesLteMargin);
  }
  function reachable(id) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    if (!seenReachable.has(cleanId)) {
      seenReachable.add(cleanId);
      transport.emitLine(`sdk reachable id=${cleanId}`);
    }
  }
  function explore(id, key) {
    if (!transport.isActive()) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const cleanKey = sanitizeToken(key);
    const composite = `${cleanId}=${cleanKey}`;
    if (!seenExplore.has(composite)) {
      seenExplore.add(composite);
      transport.emitLine(`sdk explore id=${cleanId} key=${cleanKey}`);
    }
  }
  function maximize(id, value) {
    if (!transport.isActive() || !Number.isFinite(value)) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const intVal = toWireI64(value);
    const prev = localMaxima.get(cleanId);
    if (prev === undefined || intVal > prev) {
      localMaxima.set(cleanId, intVal);
      transport.emitLine(`sdk maximize id=${cleanId} value=${intVal}`);
    }
  }
  function minimize(id, value) {
    if (!transport.isActive() || !Number.isFinite(value)) {
      return;
    }
    const cleanId = sanitizeToken(id);
    const intVal = toWireI64(value);
    const prev = localMinima.get(cleanId);
    if (prev === undefined || intVal < prev) {
      localMinima.set(cleanId, intVal);
      transport.emitLine(`sdk minimize id=${cleanId} value=${intVal}`);
    }
  }
  function cov(edge) {
    if (!transport.isActive()) {
      return;
    }
    const cleanEdge = sanitizeToken(edge);
    if (!seenCov.has(cleanEdge)) {
      seenCov.add(cleanEdge);
      transport.emitLine(`sdk cov edge=${cleanEdge}`);
    }
  }
  function op(name, detail) {
    if (!transport.isActive()) {
      return;
    }
    const cleanName = sanitizeToken(name);
    transport.emitLine(`sdk op name=${cleanName}${formatDetailSuffix(detail)}`);
  }
  function kvInvoke(client, id, opKind, key, value, expected) {
    const payload = { client, id, op: opKind, key };
    if (value !== undefined) {
      payload.value = value;
    }
    if (expected !== undefined) {
      payload.expected = expected;
    }
    op("kv_invoke", payload);
  }
  function kvComplete(client, id, outcome, result) {
    if (outcome === "fail") {
      op("kv_fail", { client, id });
      return;
    }
    if (outcome === "timeout" || outcome === "info") {
      op("kv_info", { client, id });
      return;
    }
    const payload = { client, id };
    if (outcome === "not_found") {
      payload.found = false;
      payload.existed = false;
    } else if (outcome === "deleted") {
      payload.existed = true;
    } else if (outcome === "false") {
      payload.swapped = false;
    }
    if (result) {
      if (result.value !== undefined)
        payload.value = result.value;
      if (result.found !== undefined)
        payload.found = result.found;
      if (result.existed !== undefined)
        payload.existed = result.existed;
      if (result.swapped !== undefined)
        payload.swapped = result.swapped;
    }
    op("kv_ok", payload);
  }
  function kvOp(record) {
    const payload = {
      op: record.op,
      key: record.key
    };
    if (record.client !== undefined)
      payload.client = record.client;
    if (record.id !== undefined)
      payload.id = record.id;
    if (record.value !== undefined)
      payload.value = record.value;
    if (record.expected !== undefined)
      payload.expected = record.expected;
    if (record.outcome !== undefined)
      payload.outcome = record.outcome;
    if (record.swapped !== undefined)
      payload.swapped = record.swapped;
    if (record.existed !== undefined)
      payload.existed = record.existed;
    if (record.invoke !== undefined)
      payload.invoke = record.invoke;
    if (record.complete !== undefined)
      payload.complete = record.complete;
    op("kv_op", payload);
  }
  function txRecord(txId, status, ops, timestamps) {
    const payload = {
      tx: txId,
      status,
      ops
    };
    if (timestamps?.invoke !== undefined)
      payload.invoke = timestamps.invoke;
    if (timestamps?.complete !== undefined)
      payload.complete = timestamps.complete;
    op("tx", payload);
  }
  function hostConfig() {
    return transport.readHostConfig();
  }
  function workloadOpWeights() {
    return readWorkloadOpWeights(transport.readHostConfig());
  }
  function workloadOpSequence() {
    return readWorkloadOpSequence(transport.readHostConfig());
  }
  function applyOpWeights(entries) {
    const weights = readWorkloadOpWeights(transport.readHostConfig());
    if (Object.keys(weights).length === 0) {
      return entries.map(([weight, opName]) => [weight, opName]);
    }
    let applied = false;
    const out = entries.map(([weight, opName]) => {
      const override = lookupWorkloadOpWeight(weights, opName);
      if (override !== undefined) {
        applied = true;
        return [override, opName];
      }
      return [weight, opName];
    });
    if (applied) {
      explore("workload_op_guided", "weights");
    }
    return out;
  }
  function createOpGuide(guideOptions = {}) {
    const maxMisses = Math.max(1, Math.trunc(guideOptions.maxMisses ?? 3));
    let sequence = readWorkloadOpSequence(transport.readHostConfig());
    let index = 0;
    let misses = 0;
    function findAvailable(available, target) {
      for (const candidate of available) {
        if (candidate === target) {
          return candidate;
        }
      }
      const cleanTarget = sanitizeToken(target);
      for (const candidate of available) {
        if (sanitizeToken(candidate) === cleanTarget) {
          return candidate;
        }
      }
      return;
    }
    return {
      nextOp(available) {
        if (index >= sequence.length || available.length === 0) {
          return null;
        }
        while (index < sequence.length) {
          const target = sequence[index];
          const matched = findAvailable(available, target);
          if (matched !== undefined) {
            index += 1;
            misses = 0;
            explore("workload_op_guided", "sequence");
            return matched;
          }
          misses += 1;
          if (misses >= maxMisses) {
            index += 1;
            misses = 0;
            continue;
          }
          return null;
        }
        return null;
      },
      get remaining() {
        return Math.max(0, sequence.length - index);
      },
      get exhausted() {
        return index >= sequence.length;
      },
      reset() {
        sequence = readWorkloadOpSequence(transport.readHostConfig());
        index = 0;
        misses = 0;
      }
    };
  }
  function parseStringList(raw) {
    if (!Array.isArray(raw)) {
      return [];
    }
    return raw.filter((item) => typeof item === "string");
  }
  function parseServiceFaultMap(raw) {
    if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      return {};
    }
    const out = {};
    for (const [k, v] of Object.entries(raw)) {
      out[k] = parseStringList(v);
    }
    return out;
  }
  function buildFaultState(available, active, everInjectedMap, globalActive, globalEverInjected) {
    function hasKind(list, kind) {
      if (!list || list.length === 0) {
        return false;
      }
      return kind === undefined ? true : list.includes(kind);
    }
    return {
      available,
      active,
      everInjectedMap,
      globalActive,
      globalEverInjected,
      isActive(service, kind) {
        return hasKind(active[service], kind) || hasKind(globalActive, kind);
      },
      everInjected(service, kind) {
        return hasKind(everInjectedMap[service], kind) || hasKind(globalEverInjected, kind);
      },
      anyEverInjected(kind) {
        if (globalEverInjected.includes(kind)) {
          return true;
        }
        return Object.values(everInjectedMap).some((list) => list.includes(kind));
      }
    };
  }
  async function faultState() {
    const raw = await transport.queryBridgeJson("/sdk/faults");
    if (typeof raw !== "object" || raw === null || Array.isArray(raw)) {
      return buildFaultState(false, {}, {}, [], []);
    }
    const obj = raw;
    return buildFaultState(true, parseServiceFaultMap(obj.active), parseServiceFaultMap(obj.ever_injected), parseStringList(obj.global_active), parseStringList(obj.global_ever_injected));
  }
  function buggify(id, probability = 0.25) {
    if (!transport.isActive()) {
      return false;
    }
    const p = Number.isFinite(probability) ? Math.min(1, Math.max(0, probability)) : 0.25;
    const safeId = sanitizeToken(id);
    let enabledBySwarm = buggifySwarmEnabled.get(safeId);
    if (enabledBySwarm === undefined) {
      const swarmDraw = transport.faultRandomU32();
      enabledBySwarm = swarmDraw % 100 < 50;
      buggifySwarmEnabled.set(safeId, enabledBySwarm);
      explore(enabledBySwarm ? "swarm_buggify_on" : "swarm_buggify_off", safeId);
    }
    const roll = transport.faultRandomU32();
    const { disabled, enabled, suppressAll } = transport.readBuggifyOverrides();
    let siteOn;
    if (enabled.has(id) || enabled.has(safeId) || enabled.has("*")) {
      siteOn = true;
    } else if (disabled.has(id) || disabled.has(safeId) || disabled.has("*")) {
      return false;
    } else if (suppressAll) {
      return false;
    } else {
      siteOn = enabledBySwarm;
    }
    if (!siteOn) {
      return false;
    }
    const fired = p >= 1 || p > 0 && roll / 4294967296 < p;
    if (fired) {
      reachable(`buggify_${safeId}`);
      explore("buggify_fired", safeId);
    }
    return fired;
  }
  function reportSwarmFeatures(enabled, omitted, telemetryId = "workload_swarm") {
    const cleanEnabled = [...new Set(enabled.map(sanitizeToken))].sort();
    const cleanOmitted = [...new Set(omitted.map(sanitizeToken))].sort();
    const summaryKey = cleanEnabled.length > 0 ? cleanEnabled.join("+") : "none";
    explore(telemetryId, summaryKey);
    for (const feature of cleanEnabled) {
      explore("swarm_feature_on", feature);
    }
    for (const feature of cleanOmitted) {
      explore("swarm_feature_off", feature);
    }
  }
  function swarmProfile(featureCount, minActive = 1) {
    const mask = rawSwarmProfile(featureCount, minActive);
    if (mask.length > 0) {
      const enabled = [];
      const omitted = [];
      for (let i = 0;i < mask.length; i++) {
        const label = `f${i}`;
        if (mask[i]) {
          enabled.push(label);
        } else {
          omitted.push(label);
        }
      }
      reportSwarmFeatures(enabled, omitted);
    }
    return mask;
  }
  function swarmFeatures(features, options2 = {}) {
    const mask = swarmFeaturesMask(features, options2);
    const { disabled, enabled: enabledOverride } = readFeatureOverrides(transport.readHostConfig());
    const result = {};
    const enabled = [];
    const omitted = [];
    for (let i = 0;i < features.length; i++) {
      const name = features[i];
      const cleanName = sanitizeToken(name);
      let active = mask[i] ?? false;
      if (enabledOverride.size > 0) {
        active = enabledOverride.has(name) || enabledOverride.has(cleanName);
      }
      if (disabled.has(name) || disabled.has(cleanName)) {
        active = false;
      }
      result[name] = active;
      if (active) {
        enabled.push(name);
      } else {
        omitted.push(name);
      }
    }
    if (features.length > 0) {
      reportSwarmFeatures(enabled, omitted, options2.telemetryId ?? "workload_swarm");
    }
    return result;
  }
  function isScopedTransientError(err, options2) {
    const obj = typeof err === "object" && err !== null ? err : null;
    const code = obj?.code;
    const rawMsg = typeof obj?.details === "string" && obj.details || typeof obj?.message === "string" && obj.message || String(err ?? "");
    const lowerMsg = rawMsg.toLowerCase();
    if (code !== undefined && options2.baseCodes && options2.baseCodes.includes(code)) {
      return true;
    }
    if (options2.basePatterns && options2.basePatterns.some((p) => lowerMsg.includes(p.toLowerCase()))) {
      return true;
    }
    if (options2.scoped) {
      for (const rule of options2.scoped) {
        if (!rule.when) {
          continue;
        }
        if (code !== undefined && rule.codes && rule.codes.includes(code)) {
          return true;
        }
        if (rule.patterns.some((p) => lowerMsg.includes(p.toLowerCase()))) {
          return true;
        }
      }
    }
    return false;
  }
  function mergeFailureDetail(detail, extra) {
    if (typeof detail === "object" && detail !== null) {
      return { ...detail, ...extra };
    }
    if (typeof detail === "string" && detail.length > 0) {
      return { message: detail, ...extra };
    }
    return extra;
  }
  async function eventuallyWithin(id, timeoutMs, probe, options2 = {}) {
    const budgetMs = Math.max(0, Math.trunc(timeoutMs));
    const pollMs = Math.max(1, Math.trunc(options2.pollIntervalMs ?? 25));
    const startedAt = performance.now();
    let attempts = 0;
    while (true) {
      attempts += 1;
      if (await probe()) {
        always(id, true);
        return true;
      }
      const elapsedMs = Math.max(0, Math.round(performance.now() - startedAt));
      if (elapsedMs >= budgetMs) {
        always(id, false, mergeFailureDetail(options2.detail, { timeoutMs: budgetMs, elapsedMs, attempts }), options2.signature !== undefined ? { signature: options2.signature } : undefined);
        return false;
      }
      const remaining = budgetMs - elapsedMs;
      await new Promise((resolve) => setTimeout(resolve, Math.min(pollMs, remaining)));
    }
  }
  async function runFaultControl(flag, faultControlPath) {
    const resolvedPath = faultControlPath === undefined ? process.env.ANTITHESIS_FAULT_CONTROL?.trim() || null : faultControlPath;
    if (resolvedPath) {
      const ok = await new Promise((resolve) => {
        try {
          childProcess.execFile(resolvedPath, [flag], { timeout: 5000 }, (err) => {
            resolve(err === null);
          });
        } catch {
          resolve(false);
        }
      });
      if (ok) {
        return true;
      }
    }
    const bridgePath = flag === "--pause" ? "/faults/pause" : flag === "--unpause" ? "/faults/unpause" : "/faults/heal";
    return transport.postBridge(bridgePath);
  }
  async function wipeRestart(service, options2 = {}) {
    const trimmed = service.trim();
    if (trimmed.length === 0 || trimmed.includes("/") || trimmed.includes("..") || /\s/.test(trimmed)) {
      return false;
    }
    const resolvedPath = options2.faultControlPath === undefined ? process.env.ANTITHESIS_FAULT_CONTROL?.trim() || null : options2.faultControlPath;
    if (resolvedPath) {
      const ok = await new Promise((resolve) => {
        try {
          childProcess.execFile(resolvedPath, ["--wipe-restart", trimmed], { timeout: 1e4 }, (err) => {
            resolve(err === null);
          });
        } catch {
          resolve(false);
        }
      });
      if (ok) {
        return true;
      }
    }
    return transport.postBridge(`/faults/wipe_restart/${encodeURIComponent(trimmed)}`);
  }
  async function fault(command) {
    const trimmed = command.trim();
    if (trimmed.length === 0) {
      return false;
    }
    return transport.postBridge("/faults/command", trimmed);
  }
  async function afterHealInvariant(id, checkFn, options2 = {}) {
    const shouldHeal = options2.heal ?? true;
    const settleMs = Math.max(0, Math.trunc(options2.settleMs ?? 0));
    const timeoutMs = options2.timeoutMs !== undefined ? Math.max(0, Math.trunc(options2.timeoutMs)) : 0;
    await runFaultControl("--pause", options2.faultControlPath);
    try {
      if (shouldHeal) {
        await runFaultControl("--heal", options2.faultControlPath);
      }
      if (settleMs > 0) {
        await new Promise((resolve) => setTimeout(resolve, settleMs));
      }
      if (timeoutMs > 0) {
        const pollOptions = {
          pollIntervalMs: options2.pollIntervalMs,
          detail: options2.detail,
          signature: options2.signature
        };
        return await eventuallyWithin(id, timeoutMs, async () => {
          try {
            const res = await checkFn();
            pollOptions.detail = options2.detail;
            return res !== false;
          } catch (err) {
            const errMsg = err instanceof Error ? err.message : String(err);
            pollOptions.detail = mergeFailureDetail(options2.detail, { error: errMsg });
            return false;
          }
        }, pollOptions);
      }
      try {
        const res = await checkFn();
        if (res !== false) {
          always(id, true);
          return true;
        }
        always(id, false, options2.detail, options2.signature !== undefined ? { signature: options2.signature } : undefined);
        return false;
      } catch (err) {
        const errMsg = err instanceof Error ? err.message : String(err);
        always(id, false, mergeFailureDetail(options2.detail, { error: errMsg }), options2.signature !== undefined ? { signature: options2.signature } : undefined);
        return false;
      }
    } finally {
      await transport.flush();
      await runFaultControl("--unpause", options2.faultControlPath);
    }
  }
  const sdkBase = {
    isActive: transport.isActive,
    flush: transport.flush,
    close: transport.close,
    randomU32: transport.randomU32,
    ...publicChoices,
    eventuallyWithin,
    afterHealInvariant,
    isScopedTransientError,
    swarmProfile,
    swarmFeatures,
    reportSwarmFeatures,
    workloadEngine: (defaultEngine) => resolveWorkloadEngine(defaultEngine),
    buggify,
    setupComplete,
    always,
    alwaysLte,
    alwaysGte,
    alwaysSome,
    sometimes,
    sometimesAll,
    sometimesGte,
    sometimesLte,
    reachable,
    explore,
    maximize,
    minimize,
    cov,
    op,
    kvInvoke,
    kvComplete,
    kvOp,
    txRecord,
    hostConfig,
    workloadOpWeights,
    workloadOpSequence,
    applyOpWeights,
    createOpGuide,
    faultState,
    wipeRestart,
    fault
  };
  const workloadSdk = {
    ...sdkBase,
    pauseFaults: () => runFaultControl("--pause"),
    unpauseFaults: () => runFaultControl("--unpause")
  };
  const runWorkload = (opts) => runWorkloadForSdk(workloadSdk, opts);
  return {
    ...sdkBase,
    prepareWorkload: (opts) => prepareWorkloadForSdk(workloadSdk, opts),
    runWorkload
  };
}
var cachedDefaultSdk = null;
var defaultSdkClosed = false;
function getDefaultSdk() {
  if (cachedDefaultSdk === null) {
    cachedDefaultSdk = createSdk();
    if (defaultSdkClosed) {
      cachedDefaultSdk.close();
    }
  }
  return cachedDefaultSdk;
}
var isActive = () => defaultSdkClosed ? false : getDefaultSdk().isActive();
var flush = () => cachedDefaultSdk === null ? Promise.resolve() : cachedDefaultSdk.flush();
var close = () => {
  defaultSdkClosed = true;
  if (cachedDefaultSdk !== null) {
    cachedDefaultSdk.close();
  }
};
var randomU32 = () => getDefaultSdk().randomU32();
var randomInt = (maxExclusive) => getDefaultSdk().randomInt(maxExclusive);
var randomChoice = (items) => getDefaultSdk().randomChoice(items);
var drawBool = (trueProbability) => getDefaultSdk().drawBool(trueProbability);
var drawInt = (min, max) => getDefaultSdk().drawInt(min, max);
var drawBoundaryInt = (min, max, extra) => getDefaultSdk().drawBoundaryInt(min, max, extra);
var drawFloat = (options) => getDefaultSdk().drawFloat(options);
var drawAmount = (options) => getDefaultSdk().drawAmount(options);
var drawString = (options) => getDefaultSdk().drawString(options);
var drawKeyPath = (options) => getDefaultSdk().drawKeyPath(options);
var drawChoice = (items) => getDefaultSdk().drawChoice(items);
var drawWeighted = (entries) => getDefaultSdk().drawWeighted(entries);
var drawArray = (drawItem, options) => getDefaultSdk().drawArray(drawItem, options);
var eventuallyWithin = (id, timeoutMs, probe, options) => getDefaultSdk().eventuallyWithin(id, timeoutMs, probe, options);
var afterHealInvariant = (id, checkFn, options) => getDefaultSdk().afterHealInvariant(id, checkFn, options);
var isScopedTransientError = (err, options) => getDefaultSdk().isScopedTransientError(err, options);
var swarmProfile = (featureCount, minActive) => getDefaultSdk().swarmProfile(featureCount, minActive);
var swarmFeatures = (features, options) => getDefaultSdk().swarmFeatures(features, options);
var reportSwarmFeatures = (enabled, omitted, telemetryId) => getDefaultSdk().reportSwarmFeatures(enabled, omitted, telemetryId);
var workloadEngine = (defaultEngine) => resolveWorkloadEngine(defaultEngine);
var prepareWorkload = (opts) => getDefaultSdk().prepareWorkload(opts);
var runWorkload = (opts) => getDefaultSdk().runWorkload(opts);
var buggify = (id, probability) => getDefaultSdk().buggify(id, probability);
var setupComplete = () => getDefaultSdk().setupComplete();
var always = (id, ok, detail, options) => getDefaultSdk().always(id, ok, detail, options);
var alwaysLte = (id, left, right, detail, options) => getDefaultSdk().alwaysLte(id, left, right, detail, options);
var alwaysGte = (id, left, right, detail, options) => getDefaultSdk().alwaysGte(id, left, right, detail, options);
var alwaysSome = (id, conditions, detail, options) => getDefaultSdk().alwaysSome(id, conditions, detail, options);
var sometimes = (id, ok) => getDefaultSdk().sometimes(id, ok);
var sometimesAll = (id, conditions) => getDefaultSdk().sometimesAll(id, conditions);
var sometimesGte = (id, left, right) => getDefaultSdk().sometimesGte(id, left, right);
var sometimesLte = (id, left, right) => getDefaultSdk().sometimesLte(id, left, right);
var reachable = (id) => getDefaultSdk().reachable(id);
var explore = (id, key) => getDefaultSdk().explore(id, key);
var maximize = (id, value) => getDefaultSdk().maximize(id, value);
var minimize = (id, value) => getDefaultSdk().minimize(id, value);
var cov = (edge) => getDefaultSdk().cov(edge);
var op = (name, detail) => getDefaultSdk().op(name, detail);
var kvInvoke = (client, id, opKind, key, value, expected) => getDefaultSdk().kvInvoke(client, id, opKind, key, value, expected);
var kvComplete = (client, id, outcome, result) => getDefaultSdk().kvComplete(client, id, outcome, result);
var kvOp = (record) => getDefaultSdk().kvOp(record);
var txRecord = (txId, status, ops, timestamps) => getDefaultSdk().txRecord(txId, status, ops, timestamps);
var hostConfig = () => getDefaultSdk().hostConfig();
var workloadOpWeights = () => getDefaultSdk().workloadOpWeights();
var workloadOpSequence = () => getDefaultSdk().workloadOpSequence();
var applyOpWeights = (entries) => getDefaultSdk().applyOpWeights(entries);
var createOpGuide = (options) => getDefaultSdk().createOpGuide(options);
var faultState = () => getDefaultSdk().faultState();
var wipeRestart = (service, options) => getDefaultSdk().wipeRestart(service, options);
var fault = (command) => getDefaultSdk().fault(command);
// sdk/ts/src/elle.ts
function resolveChecks(options) {
  const isolation = options?.isolation ?? "serializable";
  const base = isolation === "read_committed" ? {
    g0: true,
    g1a: true,
    g1b: true,
    p2: false,
    p4: false,
    g1c: true,
    gSingle: false,
    g2Item: false,
    durability: true
  } : isolation === "repeatable_read" ? {
    g0: true,
    g1a: true,
    g1b: true,
    p2: true,
    p4: true,
    g1c: true,
    gSingle: false,
    g2Item: false,
    durability: true
  } : isolation === "snapshot_isolation" ? {
    g0: true,
    g1a: true,
    g1b: true,
    p2: true,
    p4: true,
    g1c: true,
    gSingle: true,
    g2Item: false,
    durability: true
  } : {
    g0: true,
    g1a: true,
    g1b: true,
    p2: true,
    p4: true,
    g1c: true,
    gSingle: true,
    g2Item: true,
    durability: true
  };
  const overrides = options?.checks;
  if (overrides) {
    if (overrides.g0 !== undefined)
      base.g0 = overrides.g0;
    if (overrides.g1a !== undefined)
      base.g1a = overrides.g1a;
    if (overrides.g1b !== undefined)
      base.g1b = overrides.g1b;
    if (overrides.p2 !== undefined)
      base.p2 = overrides.p2;
    if (overrides.p4 !== undefined)
      base.p4 = overrides.p4;
    if (overrides.g1c !== undefined)
      base.g1c = overrides.g1c;
    if (overrides.gSingle !== undefined)
      base.gSingle = overrides.gSingle;
    if (overrides.g2Item !== undefined)
      base.g2Item = overrides.g2Item;
    if (overrides.durability !== undefined)
      base.durability = overrides.durability;
  }
  return { isolation, checks: base };
}
function isViolationEnabled(kind, checks) {
  switch (kind) {
    case "g0":
      return checks.g0;
    case "g1a":
      return checks.g1a;
    case "g1b":
      return checks.g1b;
    case "p2":
      return checks.p2;
    case "p4":
      return checks.p4;
    case "g1c":
      return checks.g1c;
    case "g_single":
      return checks.gSingle;
    case "g2_item":
      return checks.g2Item;
    case "durability":
      return checks.durability;
  }
}
function arraysEqual(a, b) {
  if (a.length !== b.length)
    return false;
  for (let i = 0;i < a.length; i++) {
    if (a[i] !== b[i])
      return false;
  }
  return true;
}
function isPrefix(shorter, longer) {
  if (shorter.length > longer.length)
    return false;
  for (let i = 0;i < shorter.length; i++) {
    if (shorter[i] !== longer[i])
      return false;
  }
  return true;
}
function normalizeFinalState(finalState) {
  if (finalState === undefined) {
    return null;
  }
  const out = new Map;
  if (finalState instanceof Map) {
    const keys2 = [...finalState.keys()].sort();
    for (const key of keys2) {
      const list = finalState.get(key);
      out.set(key, list ? [...list] : []);
    }
    return out;
  }
  const record = finalState;
  const keys = Object.keys(record).sort();
  for (const key of keys) {
    const list = record[key];
    out.set(key, list ? [...list] : []);
  }
  return out;
}
function cloneOp(op2) {
  if (op2.type === "r") {
    return {
      type: "r",
      key: op2.key,
      value: op2.value === null ? null : [...op2.value]
    };
  }
  return {
    type: "append",
    key: op2.key,
    value: op2.value
  };
}
function formatCycleMessage(label, cycleEdges) {
  if (cycleEdges.length === 0) {
    return label;
  }
  const parts = [`T${cycleEdges[0].from}`];
  for (const edge of cycleEdges) {
    const keyPart = edge.key !== undefined ? `(${edge.key})` : "";
    parts.push(`-${edge.kind}${keyPart}-> T${edge.to}`);
  }
  return `${label}: ${parts.join(" ")}`;
}
function formatViolationDetail(violations) {
  if (violations.length === 0) {
    return;
  }
  const first = violations[0];
  const out = {
    kind: first.kind,
    message: first.message,
    count: violations.length
  };
  if (first.key !== undefined)
    out.key = first.key;
  if (first.txns !== undefined)
    out.txns = first.txns;
  if (first.cycle !== undefined)
    out.cycle = first.cycle;
  if (first.detail !== undefined) {
    for (const [k, v] of Object.entries(first.detail)) {
      if (!(k in out)) {
        out[k] = v;
      }
    }
  }
  return out;
}
function isRwOnly(info) {
  return info.kinds.has("rw") && !info.kinds.has("ww") && !info.kinds.has("wr");
}
function hasWwOrWr(info) {
  return info.kinds.has("ww") || info.kinds.has("wr");
}
function computeSccs(nodes, adj, allowEdge) {
  let index = 0;
  const indices = new Map;
  const lowlink = new Map;
  const onStack = new Set;
  const tarjanStack = [];
  const sccOf = new Map;
  const sccs = [];
  for (const root of nodes) {
    if (indices.has(root))
      continue;
    const callStack = [];
    const pushNode = (node) => {
      indices.set(node, index);
      lowlink.set(node, index);
      index += 1;
      tarjanStack.push(node);
      onStack.add(node);
      const out = adj.get(node);
      const neighbors = [];
      if (out) {
        for (const [nbr, info] of out.entries()) {
          if (allowEdge(info)) {
            neighbors.push(nbr);
          }
        }
      }
      callStack.push({ node, neighbors, nextIdx: 0 });
    };
    pushNode(root);
    while (callStack.length > 0) {
      const frame = callStack[callStack.length - 1];
      if (frame.nextIdx < frame.neighbors.length) {
        const nbr = frame.neighbors[frame.nextIdx++];
        if (!indices.has(nbr)) {
          pushNode(nbr);
        } else if (onStack.has(nbr)) {
          const curLow = lowlink.get(frame.node);
          const nbrIdx = indices.get(nbr);
          if (nbrIdx < curLow) {
            lowlink.set(frame.node, nbrIdx);
          }
        }
      } else {
        callStack.pop();
        if (callStack.length > 0) {
          const parent = callStack[callStack.length - 1];
          const childLow = lowlink.get(frame.node);
          const parentLow = lowlink.get(parent.node);
          if (childLow < parentLow) {
            lowlink.set(parent.node, childLow);
          }
        }
        if (lowlink.get(frame.node) === indices.get(frame.node)) {
          const sccId = sccs.length;
          const comp = [];
          while (true) {
            const w = tarjanStack.pop();
            onStack.delete(w);
            sccOf.set(w, sccId);
            comp.push(w);
            if (w === frame.node)
              break;
          }
          sccs.push(comp);
        }
      }
    }
  }
  return { sccOf, sccs };
}
function buildCycleEdges(cycle, adj, pickKind) {
  const edges = [];
  for (let i = 0;i + 1 < cycle.length; i++) {
    const from = cycle[i];
    const to = cycle[i + 1];
    const info = adj.get(from)?.get(to);
    if (!info)
      continue;
    const kind = pickKind(info, i);
    const key = info.keyByKind.get(kind);
    edges.push(key !== undefined ? { from, to, kind, key } : { from, to, kind });
  }
  return edges;
}
function findSimpleCycleDfs(nodes, adj, allowEdge) {
  const color = new Map;
  const parent = new Map;
  for (const start of nodes) {
    if ((color.get(start) ?? 0) !== 0)
      continue;
    const stack = [];
    color.set(start, 1);
    stack.push({ node: start, iter: (adj.get(start) ?? new Map).entries() });
    while (stack.length > 0) {
      const top = stack[stack.length - 1];
      const next = top.iter.next();
      if (next.done) {
        color.set(top.node, 2);
        stack.pop();
        continue;
      }
      const [nbr, info] = next.value;
      if (!allowEdge(info))
        continue;
      const c = color.get(nbr) ?? 0;
      if (c === 1) {
        const cycle = [nbr];
        let cur = top.node;
        while (cur !== nbr) {
          cycle.push(cur);
          const p = parent.get(cur);
          if (p === undefined)
            break;
          cur = p;
        }
        cycle.push(nbr);
        cycle.reverse();
        return cycle;
      }
      if (c === 0) {
        parent.set(nbr, top.node);
        color.set(nbr, 1);
        stack.push({ node: nbr, iter: (adj.get(nbr) ?? new Map).entries() });
      }
    }
  }
  return null;
}
function findShortestPath(start, target, adj, allowEdge, sccOf, requiredScc) {
  const prev = new Map;
  const queue = [start];
  prev.set(start, null);
  let head = 0;
  while (head < queue.length) {
    const cur = queue[head++];
    const out = adj.get(cur);
    if (!out)
      continue;
    for (const [nxt, info] of out.entries()) {
      if (!allowEdge(info))
        continue;
      if (sccOf !== undefined && requiredScc !== undefined && sccOf.get(nxt) !== requiredScc) {
        continue;
      }
      if (nxt === target) {
        const path = [target];
        let p = cur;
        while (p !== null) {
          path.push(p);
          p = prev.get(p) ?? null;
        }
        path.reverse();
        return path;
      }
      if (!prev.has(nxt)) {
        prev.set(nxt, cur);
        queue.push(nxt);
      }
    }
  }
  return null;
}
function findG1cCycle(nodes, adj) {
  const { sccOf, sccs } = computeSccs(nodes, adj, hasWwOrWr);
  const nonTrivial = new Set;
  for (let i = 0;i < sccs.length; i++) {
    if (sccs[i].length >= 2)
      nonTrivial.add(i);
  }
  if (nonTrivial.size === 0)
    return null;
  for (const u of nodes) {
    const uScc = sccOf.get(u);
    if (uScc === undefined || !nonTrivial.has(uScc))
      continue;
    const out = adj.get(u);
    if (!out)
      continue;
    for (const [v, info] of out.entries()) {
      if (!info.kinds.has("wr"))
        continue;
      if (sccOf.get(v) !== uScc)
        continue;
      const path = findShortestPath(v, u, adj, hasWwOrWr, sccOf, uScc);
      if (path) {
        const cycle = [u, ...path];
        const edges = buildCycleEdges(cycle, adj, (edgeInfo, hopIdx) => {
          if (hopIdx === 0)
            return "wr";
          return edgeInfo.kinds.has("wr") ? "wr" : "ww";
        });
        return { cycle, edges };
      }
    }
  }
  return null;
}
function findGSingleCycle(nodes, adj, fullSccOf, nonTrivialFullSccs) {
  if (nonTrivialFullSccs.size === 0)
    return null;
  for (const u of nodes) {
    const uScc = fullSccOf.get(u);
    if (uScc === undefined || !nonTrivialFullSccs.has(uScc))
      continue;
    const out = adj.get(u);
    if (!out)
      continue;
    for (const [v, info] of out.entries()) {
      if (!isRwOnly(info))
        continue;
      if (fullSccOf.get(v) !== uScc)
        continue;
      const path = findShortestPath(v, u, adj, hasWwOrWr, fullSccOf, uScc);
      if (path) {
        const cycle = [u, ...path];
        const edges = buildCycleEdges(cycle, adj, (edgeInfo, hopIdx) => {
          if (hopIdx === 0)
            return "rw";
          return edgeInfo.kinds.has("ww") ? "ww" : "wr";
        });
        return { cycle, edges };
      }
    }
  }
  return null;
}
function findG2ItemCycle(nodes, adj, fullSccOf, nonTrivialFullSccs, hasStrongerCycle) {
  if (nonTrivialFullSccs.size === 0)
    return null;
  if (!hasStrongerCycle) {
    const cycle = findSimpleCycleDfs(nodes, adj, () => true);
    if (!cycle)
      return null;
    const edges = buildCycleEdges(cycle, adj, (info) => info.kinds.has("ww") ? "ww" : info.kinds.has("wr") ? "wr" : "rw");
    return { cycle, edges };
  }
  for (const u of nodes) {
    const uScc = fullSccOf.get(u);
    if (uScc === undefined || !nonTrivialFullSccs.has(uScc))
      continue;
    const out = adj.get(u);
    if (!out)
      continue;
    for (const [v, info] of out.entries()) {
      if (!isRwOnly(info))
        continue;
      if (fullSccOf.get(v) !== uScc)
        continue;
      const keyOf = (n, usedSecondRw) => `${n}:${usedSecondRw}`;
      const prev = new Map;
      const queue = [{ node: v, usedSecondRw: 0 }];
      prev.set(keyOf(v, 0), null);
      let head = 0;
      while (head < queue.length) {
        const cur = queue[head++];
        const curOut = adj.get(cur.node);
        if (!curOut)
          continue;
        for (const [nxt, nxtInfo] of curOut.entries()) {
          if (fullSccOf.get(nxt) !== uScc)
            continue;
          const nextRw = cur.usedSecondRw === 1 || isRwOnly(nxtInfo) ? 1 : 0;
          if (nxt === u) {
            if (nextRw === 1) {
              const path = [u];
              let trace = cur;
              while (trace !== null) {
                path.push(trace.node);
                trace = prev.get(keyOf(trace.node, trace.usedSecondRw)) ?? null;
              }
              path.push(u);
              path.reverse();
              const seenInternal = new Set;
              let simple = true;
              for (let i = 1;i < path.length - 1; i++) {
                const vertex = path[i];
                if (vertex === u || seenInternal.has(vertex)) {
                  simple = false;
                  break;
                }
                seenInternal.add(vertex);
              }
              if (simple) {
                const edges = buildCycleEdges(path, adj, (edgeInfo) => edgeInfo.kinds.has("ww") ? "ww" : edgeInfo.kinds.has("wr") ? "wr" : "rw");
                return { cycle: path, edges };
              }
            }
            continue;
          }
          const stateKey = keyOf(nxt, nextRw);
          if (!prev.has(stateKey)) {
            prev.set(stateKey, cur);
            queue.push({ node: nxt, usedSecondRw: nextRw });
          }
        }
      }
    }
  }
  return null;
}

class ElleListAppendHistory {
  nextValueCounter = 1;
  nextTxnIdCounter = 1;
  txnsById = new Map;
  txnOrder = [];
  nextValue(_key) {
    const val = this.nextValueCounter;
    this.nextValueCounter += 1;
    return val;
  }
  nextTxnId() {
    const id = this.nextTxnIdCounter;
    this.nextTxnIdCounter += 1;
    return id;
  }
  get size() {
    return this.txnOrder.length;
  }
  getTransactions() {
    return this.txnOrder;
  }
  clear() {
    this.txnsById.clear();
    this.txnOrder.length = 0;
    this.nextValueCounter = 1;
    this.nextTxnIdCounter = 1;
  }
  record(input) {
    let id;
    if (input.id !== undefined) {
      if (!Number.isInteger(input.id) || input.id <= 0) {
        throw new RangeError(`Elle transaction id must be a positive integer, got ${input.id}`);
      }
      if (this.txnsById.has(input.id)) {
        throw new RangeError(`Duplicate Elle transaction id: ${input.id}`);
      }
      id = input.id;
      if (id >= this.nextTxnIdCounter) {
        this.nextTxnIdCounter = id + 1;
      }
    } else {
      id = this.nextTxnId();
    }
    const txn = {
      id,
      status: input.status,
      ops: input.ops.map(cloneOp)
    };
    if (input.client !== undefined)
      txn.client = input.client;
    if (input.node !== undefined)
      txn.node = input.node;
    if (input.meta !== undefined)
      txn.meta = { ...input.meta };
    this.txnsById.set(id, txn);
    this.txnOrder.push(txn);
    return txn;
  }
  recordOk(ops, meta) {
    return this.record({ ...meta, status: "ok", ops });
  }
  recordAborted(ops, meta) {
    return this.record({ ...meta, status: "aborted", ops });
  }
  recordIndeterminate(ops, meta) {
    return this.record({ ...meta, status: "indeterminate", ops });
  }
  check(finalState, options) {
    const { isolation, checks } = resolveChecks(options);
    const normalizedFinal = normalizeFinalState(finalState);
    const byKind = {
      g0: [],
      g1a: [],
      g1b: [],
      p2: [],
      p4: [],
      g1c: [],
      g_single: [],
      g2_item: [],
      durability: []
    };
    const anomalies = [];
    const addAnomaly = (violation) => {
      byKind[violation.kind].push(violation);
      anomalies.push(violation);
    };
    const writersByKey = new Map;
    const txnKeyAppends = new Map;
    let okTxns = 0;
    let abortedTxns = 0;
    let indeterminateTxns = 0;
    for (const tx of this.txnOrder) {
      if (tx.status === "ok")
        okTxns += 1;
      else if (tx.status === "aborted")
        abortedTxns += 1;
      else
        indeterminateTxns += 1;
      const perKey = new Map;
      for (let opIdx = 0;opIdx < tx.ops.length; opIdx++) {
        const op2 = tx.ops[opIdx];
        if (op2.type !== "append")
          continue;
        let seq = perKey.get(op2.key);
        if (!seq) {
          seq = [];
          perKey.set(op2.key, seq);
        }
        const appendIndexOnKey = seq.length;
        seq.push(op2.value);
        let keyWriters = writersByKey.get(op2.key);
        if (!keyWriters) {
          keyWriters = new Map;
          writersByKey.set(op2.key, keyWriters);
        }
        keyWriters.set(op2.value, {
          txId: tx.id,
          key: op2.key,
          opIndex: opIdx,
          appendIndexOnKey
        });
      }
      if (perKey.size > 0) {
        txnKeyAppends.set(tx.id, perKey);
      }
    }
    const effectiveTxnIds = new Set;
    const pendingToScan = [];
    for (const tx of this.txnOrder) {
      if (tx.status === "ok") {
        effectiveTxnIds.add(tx.id);
        pendingToScan.push(tx.id);
      }
    }
    const promoteVisibleIndeterminates = (key, list) => {
      const keyWriters = writersByKey.get(key);
      if (!keyWriters)
        return;
      for (const v of list) {
        const writer = keyWriters.get(v);
        if (!writer)
          continue;
        const wTx = this.txnsById.get(writer.txId);
        if (wTx && wTx.status === "indeterminate" && !effectiveTxnIds.has(wTx.id)) {
          effectiveTxnIds.add(wTx.id);
          pendingToScan.push(wTx.id);
        }
      }
    };
    if (normalizedFinal) {
      for (const [key, list] of normalizedFinal.entries()) {
        promoteVisibleIndeterminates(key, list);
      }
    }
    let scanIdx = 0;
    while (scanIdx < pendingToScan.length) {
      const txId = pendingToScan[scanIdx++];
      const tx = this.txnsById.get(txId);
      if (!tx)
        continue;
      for (const op2 of tx.ops) {
        if (op2.type === "r" && op2.value !== null) {
          promoteVisibleIndeterminates(op2.key, op2.value);
        }
      }
    }
    const effectiveTxns = [];
    let effectiveIndeterminateTxns = 0;
    for (const tx of this.txnOrder) {
      if (effectiveTxnIds.has(tx.id)) {
        effectiveTxns.push(tx);
        if (tx.status === "indeterminate") {
          effectiveIndeterminateTxns += 1;
        }
      }
    }
    const listsByKey = new Map;
    const pushList = (key, txId, list) => {
      let arr = listsByKey.get(key);
      if (!arr) {
        arr = [];
        listsByKey.set(key, arr);
      }
      arr.push({ txId, list });
    };
    const seenP2 = new Set;
    for (const tx of effectiveTxns) {
      const prevReadNoWrite = new Map;
      for (const op2 of tx.ops) {
        if (op2.type === "r") {
          const val = op2.value ?? [];
          pushList(op2.key, tx.id, val);
          const prev = prevReadNoWrite.get(op2.key);
          if (prev !== undefined && !arraysEqual(prev, val)) {
            const p2Key = `${tx.id}:${op2.key}`;
            if (!seenP2.has(p2Key)) {
              seenP2.add(p2Key);
              addAnomaly({
                kind: "p2",
                key: op2.key,
                txns: [tx.id],
                message: `P2 non-repeatable read in T${tx.id} on key "${op2.key}"`,
                detail: {
                  firstRead: prev,
                  secondRead: val
                }
              });
            }
          }
          prevReadNoWrite.set(op2.key, val);
        } else {
          prevReadNoWrite.delete(op2.key);
        }
      }
    }
    if (normalizedFinal) {
      for (const [key, list] of normalizedFinal.entries()) {
        pushList(key, null, list);
      }
    }
    const versionOrderByKey = new Map;
    const seenG1a = new Set;
    const seenG1b = new Set;
    const seenG0Dup = new Set;
    const sortedKeys = [...listsByKey.keys()].sort();
    for (const key of sortedKeys) {
      const obs = listsByKey.get(key);
      const keyWriters = writersByKey.get(key);
      for (const { txId, list } of obs) {
        const seenInList = new Set;
        for (const v of list) {
          if (seenInList.has(v)) {
            const dupKey = `${key}:${v}:${txId ?? "final"}`;
            if (!seenG0Dup.has(dupKey)) {
              seenG0Dup.add(dupKey);
              addAnomaly({
                kind: "g0",
                key,
                txns: txId !== null ? [txId] : undefined,
                message: `G0 duplicate value ${v} observed on key "${key}"`,
                detail: {
                  subtype: "duplicate_element",
                  value: v,
                  readerTxn: txId ?? "finalState"
                }
              });
            }
          }
          seenInList.add(v);
          const writer = keyWriters?.get(v);
          if (!writer)
            continue;
          const wTx = this.txnsById.get(writer.txId);
          if (!wTx)
            continue;
          if (wTx.status === "aborted") {
            const g1aKey = `${key}:${v}:${wTx.id}:${txId ?? "final"}`;
            if (!seenG1a.has(g1aKey)) {
              seenG1a.add(g1aKey);
              addAnomaly({
                kind: "g1a",
                key,
                txns: txId !== null ? [wTx.id, txId] : [wTx.id],
                message: `G1a aborted read on key "${key}": value ${v} from aborted T${wTx.id}`,
                detail: {
                  value: v,
                  writerTxn: wTx.id,
                  readerTxn: txId ?? "finalState"
                }
              });
            }
            continue;
          }
          if (txId !== wTx.id) {
            const wSeq = txnKeyAppends.get(wTx.id)?.get(key);
            if (wSeq && writer.appendIndexOnKey < wSeq.length - 1) {
              const listSet = new Set(list);
              let missingLater;
              for (let j = writer.appendIndexOnKey + 1;j < wSeq.length; j++) {
                if (!listSet.has(wSeq[j])) {
                  missingLater = wSeq[j];
                  break;
                }
              }
              if (missingLater !== undefined) {
                const g1bKey = `${key}:${wTx.id}:${txId ?? "final"}:${v}`;
                if (!seenG1b.has(g1bKey)) {
                  seenG1b.add(g1bKey);
                  addAnomaly({
                    kind: "g1b",
                    key,
                    txns: txId !== null ? [wTx.id, txId] : [wTx.id],
                    message: `G1b intermediate read on key "${key}": observed ${v} from T${wTx.id} without later append ${missingLater}`,
                    detail: {
                      observedValue: v,
                      missingLaterValue: missingLater,
                      writerTxn: wTx.id,
                      readerTxn: txId ?? "finalState"
                    }
                  });
                }
              }
            }
          }
        }
      }
      const sortedObs = [...obs].sort((a, b) => a.list.length - b.list.length);
      let longest = [];
      let prefixOk = true;
      for (const item of sortedObs) {
        if (!isPrefix(longest, item.list)) {
          prefixOk = false;
          addAnomaly({
            kind: "g0",
            key,
            txns: item.txId !== null ? [item.txId] : undefined,
            message: `G0 divergent list histories on key "${key}"`,
            detail: {
              subtype: "divergent_prefix",
              listA: longest,
              listB: item.list,
              readerTxn: item.txId ?? "finalState"
            }
          });
          break;
        }
        longest = item.list;
      }
      if (prefixOk) {
        versionOrderByKey.set(key, longest);
      }
    }
    for (const [key, versionOrder] of versionOrderByKey.entries()) {
      const posByVal = new Map;
      for (let i = 0;i < versionOrder.length; i++) {
        posByVal.set(versionOrder[i], i);
      }
      for (const tx of effectiveTxns) {
        const seq = txnKeyAppends.get(tx.id)?.get(key);
        if (!seq || seq.length < 2)
          continue;
        let lastPos = -1;
        for (const v of seq) {
          const pos = posByVal.get(v);
          if (pos === undefined)
            continue;
          if (pos < lastPos) {
            addAnomaly({
              kind: "g0",
              key,
              txns: [tx.id],
              message: `G0 intra-transaction append reordering in T${tx.id} on key "${key}"`,
              detail: {
                subtype: "intra_txn_reorder",
                expectedOrder: seq,
                observedOrder: versionOrder
              }
            });
            break;
          }
          lastPos = pos;
        }
      }
    }
    if (normalizedFinal) {
      const finalValueSets = new Map;
      for (const [key, list] of normalizedFinal.entries()) {
        finalValueSets.set(key, new Set(list));
      }
      for (const tx of this.txnOrder) {
        if (tx.status !== "ok")
          continue;
        for (const op2 of tx.ops) {
          if (op2.type !== "append")
            continue;
          const set = finalValueSets.get(op2.key);
          if (!set || !set.has(op2.value)) {
            addAnomaly({
              kind: "durability",
              key: op2.key,
              txns: [tx.id],
              message: `Durability violation on key "${op2.key}": committed append ${op2.value} from T${tx.id} missing from finalState`,
              detail: {
                missingValue: op2.value,
                txn: tx.id,
                finalList: normalizedFinal.get(op2.key) ?? null
              }
            });
          }
        }
      }
    }
    const adj = new Map;
    const edgeList = [];
    const seenEdges = new Set;
    let wwEdges = 0;
    let wrEdges = 0;
    let rwEdges = 0;
    const addEdge = (from, to, kind, key) => {
      if (from === to)
        return;
      const edgeKey = `${from}->${to}:${kind}`;
      if (seenEdges.has(edgeKey))
        return;
      seenEdges.add(edgeKey);
      if (kind === "ww")
        wwEdges += 1;
      else if (kind === "wr")
        wrEdges += 1;
      else
        rwEdges += 1;
      edgeList.push({ from, to, kind, key });
      let neighbors = adj.get(from);
      if (!neighbors) {
        neighbors = new Map;
        adj.set(from, neighbors);
      }
      let info = neighbors.get(to);
      if (!info) {
        info = { kinds: new Set, keyByKind: new Map };
        neighbors.set(to, info);
      }
      info.kinds.add(kind);
      if (!info.keyByKind.has(kind)) {
        info.keyByKind.set(kind, key);
      }
    };
    for (const [key, versionOrder] of versionOrderByKey.entries()) {
      const keyWriters = writersByKey.get(key);
      if (!keyWriters)
        continue;
      let prevWriter;
      for (const v of versionOrder) {
        const writer = keyWriters.get(v)?.txId;
        if (writer === undefined)
          continue;
        const wTx = this.txnsById.get(writer);
        if (!wTx || wTx.status === "aborted")
          continue;
        if (prevWriter !== undefined && prevWriter !== writer) {
          addEdge(prevWriter, writer, "ww", key);
        }
        prevWriter = writer;
      }
    }
    const seenP4Pairs = new Set;
    const readBeforeAppendByKey = new Map;
    for (const tx of effectiveTxns) {
      const lastAppendOpIndex = new Map;
      for (let i = 0;i < tx.ops.length; i++) {
        const op2 = tx.ops[i];
        if (op2.type === "append") {
          lastAppendOpIndex.set(op2.key, i);
        }
      }
      for (let opIdx = 0;opIdx < tx.ops.length; opIdx++) {
        const op2 = tx.ops[opIdx];
        if (op2.type !== "r")
          continue;
        const readList = op2.value ?? [];
        const keyWriters = writersByKey.get(op2.key);
        const versionOrder = versionOrderByKey.get(op2.key);
        if (keyWriters) {
          for (let i = readList.length - 1;i >= 0; i--) {
            const writer = keyWriters.get(readList[i])?.txId;
            if (writer === undefined || writer === tx.id)
              continue;
            const wTx = this.txnsById.get(writer);
            if (!wTx || wTx.status === "aborted")
              continue;
            addEdge(writer, tx.id, "wr", op2.key);
            break;
          }
        }
        let missedWriterOnThisRead;
        if (versionOrder && keyWriters && readList.length < versionOrder.length && isPrefix(readList, versionOrder)) {
          for (let idx = readList.length;idx < versionOrder.length; idx++) {
            const nextVal = versionOrder[idx];
            const nextWriter = keyWriters.get(nextVal)?.txId;
            if (nextWriter === undefined)
              continue;
            if (nextWriter === tx.id) {
              break;
            }
            const nwTx = this.txnsById.get(nextWriter);
            if (!nwTx || nwTx.status === "aborted")
              continue;
            addEdge(tx.id, nextWriter, "rw", op2.key);
            missedWriterOnThisRead = nextWriter;
            break;
          }
        }
        const lastAppendIdx = lastAppendOpIndex.get(op2.key);
        if (lastAppendIdx !== undefined && opIdx < lastAppendIdx) {
          if (missedWriterOnThisRead !== undefined && versionOrder) {
            for (let j = opIdx + 1;j < tx.ops.length; j++) {
              const ao = tx.ops[j];
              if (ao.type !== "append" || ao.key !== op2.key)
                continue;
              const myIdx = versionOrder.indexOf(ao.value);
              if (myIdx > readList.length) {
                const pairKey = `${op2.key}:${Math.min(tx.id, missedWriterOnThisRead)}:${Math.max(tx.id, missedWriterOnThisRead)}`;
                if (!seenP4Pairs.has(pairKey)) {
                  seenP4Pairs.add(pairKey);
                  addAnomaly({
                    kind: "p4",
                    key: op2.key,
                    txns: [missedWriterOnThisRead, tx.id],
                    message: `P4 lost update on key "${op2.key}": T${tx.id} read prefix of length ${readList.length}, missed T${missedWriterOnThisRead}, and appended ${ao.value}`,
                    detail: {
                      readerTxn: tx.id,
                      missedTxn: missedWriterOnThisRead,
                      readPrefix: readList,
                      appendedValue: ao.value,
                      appendedIndex: myIdx
                    }
                  });
                }
                break;
              }
            }
          }
          const prefixSig = readList.join(",");
          let keyPrefixMap = readBeforeAppendByKey.get(op2.key);
          if (!keyPrefixMap) {
            keyPrefixMap = new Map;
            readBeforeAppendByKey.set(op2.key, keyPrefixMap);
          }
          const earlier = keyPrefixMap.get(prefixSig);
          if (earlier === undefined) {
            keyPrefixMap.set(prefixSig, { txId: tx.id, prefix: readList });
          } else if (earlier.txId !== tx.id) {
            const pairKey = `${op2.key}:${Math.min(earlier.txId, tx.id)}:${Math.max(earlier.txId, tx.id)}`;
            if (!seenP4Pairs.has(pairKey)) {
              seenP4Pairs.add(pairKey);
              addAnomaly({
                kind: "p4",
                key: op2.key,
                txns: [earlier.txId, tx.id],
                message: `P4 lost update on key "${op2.key}": T${earlier.txId} and T${tx.id} both read identical prefix [${readList.join(", ")}] before appending`,
                detail: {
                  txns: [earlier.txId, tx.id],
                  readPrefix: readList
                }
              });
            }
          }
        }
      }
    }
    const graphNodes = effectiveTxns.map((tx) => tx.id);
    const g0Cycle = findSimpleCycleDfs(graphNodes, adj, (info) => info.kinds.has("ww"));
    if (g0Cycle) {
      const g0Edges = buildCycleEdges(g0Cycle, adj, () => "ww");
      addAnomaly({
        kind: "g0",
        txns: g0Cycle.slice(0, -1),
        cycle: g0Cycle,
        cycleEdges: g0Edges,
        message: formatCycleMessage("G0 dirty write (ww cycle)", g0Edges),
        detail: {
          subtype: "ww_cycle",
          edges: g0Edges
        }
      });
    }
    const g1cFound = findG1cCycle(graphNodes, adj);
    if (g1cFound) {
      addAnomaly({
        kind: "g1c",
        txns: g1cFound.cycle.slice(0, -1),
        cycle: g1cFound.cycle,
        cycleEdges: g1cFound.edges,
        message: formatCycleMessage("G1c circular information flow", g1cFound.edges),
        detail: {
          edges: g1cFound.edges
        }
      });
    }
    const { sccOf: fullSccOf, sccs: fullSccs } = computeSccs(graphNodes, adj, () => true);
    const nonTrivialFullSccs = new Set;
    for (let i = 0;i < fullSccs.length; i++) {
      if (fullSccs[i].length >= 2)
        nonTrivialFullSccs.add(i);
    }
    const gSingleFound = findGSingleCycle(graphNodes, adj, fullSccOf, nonTrivialFullSccs);
    if (gSingleFound) {
      addAnomaly({
        kind: "g_single",
        txns: gSingleFound.cycle.slice(0, -1),
        cycle: gSingleFound.cycle,
        cycleEdges: gSingleFound.edges,
        message: formatCycleMessage("G-single (SI anomaly)", gSingleFound.edges),
        detail: {
          edges: gSingleFound.edges
        }
      });
    }
    const hasStrongerCycle = g0Cycle !== null || g1cFound !== null || gSingleFound !== null;
    const g2Found = findG2ItemCycle(graphNodes, adj, fullSccOf, nonTrivialFullSccs, hasStrongerCycle);
    if (g2Found) {
      addAnomaly({
        kind: "g2_item",
        txns: g2Found.cycle.slice(0, -1),
        cycle: g2Found.cycle,
        cycleEdges: g2Found.edges,
        message: formatCycleMessage("G2-item write skew", g2Found.edges),
        detail: {
          edges: g2Found.edges
        }
      });
    }
    const violations = anomalies.filter((v) => isViolationEnabled(v.kind, checks));
    return {
      ok: violations.length === 0,
      isolation,
      violations,
      anomalies,
      byKind,
      edges: edgeList,
      stats: {
        totalTxns: this.txnOrder.length,
        okTxns,
        abortedTxns,
        indeterminateTxns,
        effectiveIndeterminateTxns,
        keysObserved: listsByKey.size,
        wwEdges,
        wrEdges,
        rwEdges
      }
    };
  }
  assertWithSdk(sdk, finalState, options) {
    const prefix = options?.prefix ?? "elle";
    const { checks } = resolveChecks(options);
    const report = this.check(finalState, options);
    if (checks.g0) {
      sdk.always(`${prefix}_no_g0`, report.byKind.g0.length === 0, formatViolationDetail(report.byKind.g0));
    }
    if (checks.g1a) {
      sdk.always(`${prefix}_no_g1a`, report.byKind.g1a.length === 0, formatViolationDetail(report.byKind.g1a));
    }
    if (checks.g1b) {
      sdk.always(`${prefix}_no_g1b`, report.byKind.g1b.length === 0, formatViolationDetail(report.byKind.g1b));
    }
    if (checks.p2) {
      sdk.always(`${prefix}_no_p2`, report.byKind.p2.length === 0, formatViolationDetail(report.byKind.p2));
    }
    if (checks.p4) {
      sdk.always(`${prefix}_no_p4_lost_update`, report.byKind.p4.length === 0, formatViolationDetail(report.byKind.p4));
    }
    if (checks.g1c) {
      sdk.always(`${prefix}_no_g1c`, report.byKind.g1c.length === 0, formatViolationDetail(report.byKind.g1c));
    }
    if (checks.gSingle) {
      sdk.always(`${prefix}_no_si_cycle`, report.byKind.g_single.length === 0, formatViolationDetail(report.byKind.g_single));
    }
    if (checks.g2Item) {
      sdk.always(`${prefix}_no_g2_write_skew`, report.byKind.g2_item.length === 0, formatViolationDetail(report.byKind.g2_item));
    } else if (report.byKind.g2_item.length > 0) {
      sdk.reachable(`${prefix}_g2_write_skew`);
    }
    if (finalState !== undefined && checks.durability) {
      sdk.always(`${prefix}_durability`, report.byKind.durability.length === 0, formatViolationDetail(report.byKind.durability));
    }
    return report;
  }
}
function createElleListAppendHistory() {
  return new ElleListAppendHistory;
}
// sdk/ts/src/lifecycle.ts
function buildEntry(key, value, createFloor, deleteFloor) {
  return {
    key,
    value,
    ...createFloor !== undefined ? { createFloor } : {},
    ...deleteFloor !== undefined ? { deleteFloor } : {}
  };
}

class LifecycleTracker {
  active = new Map;
  pendingDelete = new Map;
  deleted = new Map;
  markCreated(key, value, createFloor) {
    this.pendingDelete.delete(key);
    this.deleted.delete(key);
    this.active.set(key, buildEntry(key, value, createFloor));
  }
  markDeleted(key, deleteFloor) {
    const existing = this.active.get(key) ?? this.pendingDelete.get(key) ?? this.deleted.get(key);
    if (!existing) {
      return;
    }
    this.active.delete(key);
    this.pendingDelete.delete(key);
    const nextDeleteFloor = deleteFloor ?? existing.deleteFloor;
    this.deleted.set(key, buildEntry(existing.key, existing.value, existing.createFloor, nextDeleteFloor));
  }
  markDeleteAmbiguous(key) {
    const existing = this.active.get(key);
    if (!existing) {
      return;
    }
    this.active.delete(key);
    this.pendingDelete.set(key, existing);
  }
  reconcileDeleted(key, deleteFloor) {
    const existing = this.pendingDelete.get(key) ?? this.active.get(key);
    if (!existing) {
      return false;
    }
    this.active.delete(key);
    this.pendingDelete.delete(key);
    this.deleted.set(key, buildEntry(existing.key, existing.value, existing.createFloor, deleteFloor));
    return true;
  }
  classifyDelete404(key, logVerdict, deleteFloor) {
    const existingDeleted = this.deleted.get(key);
    if (existingDeleted) {
      if (logVerdict === "deleted" && deleteFloor !== undefined) {
        this.deleted.set(key, buildEntry(existingDeleted.key, existingDeleted.value, existingDeleted.createFloor, deleteFloor));
      }
      return "reconciled_deleted";
    }
    const existingActive = this.active.get(key);
    const existingPending = this.pendingDelete.get(key);
    if (!existingActive && !existingPending) {
      return logVerdict === "deleted" ? "reconciled_deleted" : "ambiguous";
    }
    if (logVerdict === "deleted") {
      this.reconcileDeleted(key, deleteFloor);
      return "reconciled_deleted";
    }
    if (logVerdict === "unknown") {
      if (existingActive) {
        this.markDeleteAmbiguous(key);
      }
      return "ambiguous";
    }
    return "possible_loss";
  }
  activeValues() {
    return Array.from(this.active.values());
  }
  pendingDeletes() {
    return Array.from(this.pendingDelete.values());
  }
  deletedValues() {
    return Array.from(this.deleted.values());
  }
  stateOf(key) {
    if (this.active.has(key))
      return "active";
    if (this.pendingDelete.has(key))
      return "pendingDelete";
    if (this.deleted.has(key))
      return "deleted";
    return;
  }
  get(key) {
    return this.active.get(key) ?? this.pendingDelete.get(key) ?? this.deleted.get(key);
  }
}

class TailWindowTracker {
  _ackedTags = new Set;
  _maxPotentialSinceReset = 0;
  get ackedTags() {
    return this._ackedTags;
  }
  get maxPotentialSinceReset() {
    return this._maxPotentialSinceReset;
  }
  recordSendOk(tags) {
    for (const tag of tags) {
      this._ackedTags.add(tag);
    }
    this._maxPotentialSinceReset += tags.length;
  }
  recordSendAmbiguous(count) {
    if (!Number.isFinite(count)) {
      if (count === Number.POSITIVE_INFINITY) {
        this._maxPotentialSinceReset = Number.POSITIVE_INFINITY;
      }
      return;
    }
    const n = Math.trunc(count);
    if (n > 0) {
      this._maxPotentialSinceReset += n;
    }
  }
  recordReset() {
    this._ackedTags.clear();
    this._maxPotentialSinceReset = 0;
  }
  canAssertCompleteInTail(windowSize) {
    return this._ackedTags.size > 0 && this._maxPotentialSinceReset <= windowSize;
  }
  missingFromTail(seenTags) {
    const missing = [];
    for (const tag of this._ackedTags) {
      if (!seenTags.has(tag)) {
        missing.push(tag);
      }
    }
    return missing;
  }
}
function noKeepAliveRetryHeaders(headers) {
  const out = {};
  if (headers) {
    for (const [key, value] of Object.entries(headers)) {
      if (key.toLowerCase() === "connection") {
        continue;
      }
      out[key] = value;
    }
  }
  out.connection = "close";
  return out;
}

// sdk/ts/src/oracles.ts
function canonicalJson(value, seen = new WeakSet) {
  if (typeof value === "bigint") {
    return JSON.stringify({ $bigint: value.toString() });
  }
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value);
  }
  if (seen.has(value)) {
    throw new TypeError("Cannot canonicalize circular structure");
  }
  if (value instanceof Date) {
    return JSON.stringify({ $date: value.toISOString() });
  }
  seen.add(value);
  try {
    if (Array.isArray(value)) {
      return `[${value.map((item) => canonicalJson(item, seen)).join(",")}]`;
    }
    if (value instanceof Map) {
      const entries2 = Array.from(value.entries()).map(([k, v]) => [canonicalJson(k, seen), canonicalJson(v, seen)]).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
      return `{"$map":[${entries2.map(([k, v]) => `[${k},${v}]`).join(",")}]}`;
    }
    if (value instanceof Set) {
      const items = Array.from(value.values()).map((v) => canonicalJson(v, seen)).sort();
      return `{"$set":[${items.join(",")}]}`;
    }
    const entries = Object.entries(value).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
    return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalJson(v, seen)}`).join(",")}}`;
  } finally {
    seen.delete(value);
  }
}
function monotonicNowMs() {
  return typeof performance !== "undefined" && typeof performance.now === "function" ? performance.now() : Date.now();
}
async function checkConvergence(probes, options = {}, sdk, assertionId = "replicas_converged") {
  const minAvailable = Math.max(2, Math.trunc(options.minAvailable ?? 2));
  const timeoutMs = Math.max(0, Math.trunc(options.timeoutMs ?? 0));
  const pollMs = Math.max(10, Math.trunc(options.pollMs ?? 100));
  const canonicalize = options.canonicalize ?? ((v) => canonicalJson(v));
  const deadline = monotonicNowMs() + timeoutMs;
  let lastResult = {
    converged: false,
    inconclusive: true,
    respondedReplicas: [],
    digests: {},
    detail: "no replicas probed"
  };
  while (true) {
    const digests = {};
    const respondedReplicas = [];
    for (const entry of probes) {
      try {
        const val = await entry.probe();
        if (val !== null && val !== undefined) {
          const digest = canonicalize(val);
          digests[entry.replica] = digest;
          respondedReplicas.push(entry.replica);
        }
      } catch {}
    }
    if (respondedReplicas.length < minAvailable) {
      lastResult = {
        converged: false,
        inconclusive: true,
        respondedReplicas,
        digests,
        detail: `only ${respondedReplicas.length}/${minAvailable} replicas responded; postponing convergence verdict`
      };
    } else {
      const uniqueDigests = new Set(Object.values(digests));
      if (uniqueDigests.size === 1) {
        const okResult = {
          converged: true,
          inconclusive: false,
          respondedReplicas,
          digests,
          detail: `${respondedReplicas.length} replicas converged`
        };
        sdk?.always(assertionId, true, okResult.detail);
        return okResult;
      }
      lastResult = {
        converged: false,
        inconclusive: false,
        respondedReplicas,
        digests,
        detail: `replica state divergence across ${respondedReplicas.join(",")}: ${uniqueDigests.size} distinct digests`
      };
    }
    if (monotonicNowMs() >= deadline) {
      break;
    }
    await new Promise((resolve) => setTimeout(resolve, pollMs));
  }
  if (!lastResult.inconclusive) {
    sdk?.always(assertionId, false, lastResult.detail, { signature: "replica_divergence" });
  }
  return lastResult;
}
function checkQueueHistory(produces, consumes, options = {}, sdk) {
  const deliveryMode = options.deliveryMode ?? "at_least_once";
  const checkCompleteness = options.checkCompleteness ?? false;
  const checkFifo = options.checkFifo ?? true;
  const transactions = options.transactions ?? {};
  const violations = [];
  const durableAckedByKey = new Map;
  const abortedOnlyKeys = new Set;
  const nonAbortedKeys = new Set;
  for (const p of produces) {
    const key = `${p.partition}\x00${p.id}`;
    const txStatus = p.txId !== undefined ? transactions[p.txId] : undefined;
    if (txStatus === "aborted") {
      abortedOnlyKeys.add(key);
      continue;
    }
    if (p.outcome !== "failed") {
      nonAbortedKeys.add(key);
    }
    const txDurable = p.txId === undefined || txStatus === "committed";
    if (p.outcome === "acked" && txDurable) {
      durableAckedByKey.set(key, p);
    }
  }
  for (const key of nonAbortedKeys) {
    abortedOnlyKeys.delete(key);
  }
  const seenPerGroup = new Map;
  const lastOffsetByGroupPartition = new Map;
  const consumedKeySet = new Set;
  const firstConsumeIndexByKey = new Map;
  for (let idx = 0;idx < consumes.length; idx++) {
    const c = consumes[idx];
    const key = `${c.partition}\x00${c.id}`;
    const group = c.consumerGroup ?? "default";
    const gpKey = `${group}\x00${c.partition}`;
    consumedKeySet.add(key);
    if (!firstConsumeIndexByKey.has(key)) {
      firstConsumeIndexByKey.set(key, idx);
    }
    if (abortedOnlyKeys.has(key)) {
      violations.push({
        id: "queue_no_aborted_visibility",
        signature: "aborted_record_visible",
        detail: `aborted message id=${c.id} in partition=${c.partition} was delivered to group=${group}`
      });
    }
    if (deliveryMode === "exactly_once" && c.offset !== undefined) {
      const prev = lastOffsetByGroupPartition.get(gpKey);
      if (prev !== undefined && c.offset < prev) {
        violations.push({
          id: "queue_offset_monotonic",
          signature: "offset_regression",
          detail: `partition=${c.partition} group=${group} offset regressed from ${prev} to ${c.offset} on id=${c.id}`
        });
      }
      lastOffsetByGroupPartition.set(gpKey, c.offset);
    }
    let groupSeen = seenPerGroup.get(gpKey);
    if (!groupSeen) {
      groupSeen = new Set;
      seenPerGroup.set(gpKey, groupSeen);
    }
    if (deliveryMode === "exactly_once" && groupSeen.has(c.id)) {
      violations.push({
        id: "queue_no_duplicate_delivery",
        signature: "duplicate_delivery",
        detail: `message id=${c.id} in partition=${c.partition} delivered multiple times to group=${group}`
      });
    }
    groupSeen.add(c.id);
  }
  if (checkCompleteness) {
    for (const [key, p] of durableAckedByKey) {
      if (!consumedKeySet.has(key)) {
        violations.push({
          id: "queue_acked_durable",
          signature: "lost_acked_message",
          detail: `acknowledged message id=${p.id} in partition=${p.partition} missing after drain`
        });
      }
    }
  }
  if (checkFifo) {
    const producesByPart = new Map;
    for (const p of durableAckedByKey.values()) {
      if (p.invokeAt === undefined || p.completeAt === undefined)
        continue;
      const arr = producesByPart.get(p.partition) ?? [];
      arr.push(p);
      producesByPart.set(p.partition, arr);
    }
    for (const [partition, partProduces] of producesByPart) {
      const observed = partProduces.map((p) => ({
        produce: p,
        pos: firstConsumeIndexByKey.get(`${partition}\x00${p.id}`)
      })).filter((x) => x.pos !== undefined);
      for (let i = 0;i < observed.length; i++) {
        for (let j = i + 1;j < observed.length; j++) {
          const a = observed[i];
          const b = observed[j];
          if (a.produce.producer !== undefined && b.produce.producer !== undefined && a.produce.producer !== b.produce.producer) {
            continue;
          }
          if (a.produce.completeAt < b.produce.invokeAt && a.pos > b.pos) {
            violations.push({
              id: "queue_fifo_order",
              signature: "fifo_inversion",
              detail: `partition=${partition}: earlier acked msg id=${a.produce.id} consumed after later msg id=${b.produce.id}`
            });
            break;
          }
          if (b.produce.completeAt < a.produce.invokeAt && b.pos > a.pos) {
            violations.push({
              id: "queue_fifo_order",
              signature: "fifo_inversion",
              detail: `partition=${partition}: earlier acked msg id=${b.produce.id} consumed after later msg id=${a.produce.id}`
            });
            break;
          }
        }
      }
    }
  }
  if (sdk) {
    if (violations.length === 0) {
      sdk.always("queue_semantics", true, `checked ${durableAckedByKey.size} acked / ${consumes.length} consumed`);
    } else {
      for (const v of violations) {
        sdk.always(v.id, false, v.detail, { signature: v.signature });
      }
    }
  }
  return {
    ok: violations.length === 0,
    violations,
    ackedCount: durableAckedByKey.size,
    consumedCount: consumes.length
  };
}

class QueueOracle {
  produces = [];
  consumes = [];
  transactions = {};
  nextSeq = 1;
  recordProduce(event) {
    this.produces.push({ ...event, seq: event.seq ?? this.nextSeq++ });
  }
  recordConsume(event) {
    this.consumes.push(event);
  }
  recordTransaction(txId, status) {
    this.transactions[txId] = status;
  }
  check(options = {}, sdk) {
    return checkQueueHistory(this.produces, this.consumes, { ...options, transactions: this.transactions }, sdk);
  }
}
function checkLockHistory(holds, fencedWrites = [], options = {}, sdk) {
  const skew = Math.max(0, options.clockSkewBoundMs ?? 0);
  const checkMutualExclusion = options.checkMutualExclusion ?? true;
  const violations = [];
  const byResource = new Map;
  for (const h of holds) {
    const arr = byResource.get(h.resource) ?? [];
    arr.push(h);
    byResource.set(h.resource, arr);
  }
  for (const [resource, list] of byResource) {
    const seenTokens = new Map;
    for (const h of list) {
      if (h.fencingToken !== undefined) {
        const prevHolder = seenTokens.get(h.fencingToken);
        if (prevHolder !== undefined && prevHolder !== h.holder) {
          violations.push({
            id: "lock_fencing_monotonic",
            signature: "duplicate_fencing_token",
            detail: `resource=${resource}: fencing token ${h.fencingToken} issued to both ${prevHolder} and ${h.holder}`
          });
        } else if (prevHolder === undefined) {
          seenTokens.set(h.fencingToken, h.holder);
        }
      }
    }
    for (let i = 0;i < list.length; i++) {
      for (let j = i + 1;j < list.length; j++) {
        const a = list[i];
        const b = list[j];
        if (checkMutualExclusion && a.holder !== b.holder) {
          const overlapStart = Math.max(a.acquireEndMs, b.acquireEndMs);
          const overlapEnd = Math.min(a.releaseMs, b.releaseMs);
          if (overlapStart + skew < overlapEnd) {
            violations.push({
              id: "lock_mutual_exclusion",
              signature: "dual_lock_holders",
              detail: `resource=${resource}: ${a.holder} [${a.acquireEndMs},${a.releaseMs}] and ${b.holder} [${b.acquireEndMs},${b.releaseMs}] overlapped by ${overlapEnd - overlapStart}ms`
            });
          }
        }
        if (a.fencingToken !== undefined && b.fencingToken !== undefined) {
          const sameRenewal = a.holder === b.holder && a.fencingToken === b.fencingToken;
          if (!sameRenewal) {
            if (a.acquireEndMs + skew < b.acquireStartMs && b.fencingToken <= a.fencingToken) {
              violations.push({
                id: "lock_fencing_monotonic",
                signature: "fencing_token_regression",
                detail: `resource=${resource}: later holder ${b.holder} received token ${b.fencingToken} <= earlier ${a.holder} token ${a.fencingToken}`
              });
            } else if (b.acquireEndMs + skew < a.acquireStartMs && a.fencingToken <= b.fencingToken) {
              violations.push({
                id: "lock_fencing_monotonic",
                signature: "fencing_token_regression",
                detail: `resource=${resource}: later holder ${a.holder} received token ${a.fencingToken} <= earlier ${b.holder} token ${b.fencingToken}`
              });
            }
          }
        }
      }
    }
  }
  const writesByResource = new Map;
  for (const w of fencedWrites) {
    const arr = writesByResource.get(w.resource) ?? [];
    arr.push(w);
    writesByResource.set(w.resource, arr);
  }
  for (const [resource, writes] of writesByResource) {
    const hasTimestamps = writes.every((w) => w.invokeMs !== undefined && w.completeMs !== undefined);
    if (hasTimestamps) {
      for (const w of writes) {
        if (!w.accepted)
          continue;
        let maxPreceding;
        for (const prev of writes) {
          if (prev.accepted && prev.completeMs + skew < w.invokeMs) {
            maxPreceding = maxPreceding === undefined ? prev.fencingToken : Math.max(maxPreceding, prev.fencingToken);
          }
        }
        if (maxPreceding !== undefined && w.fencingToken < maxPreceding) {
          violations.push({
            id: "lock_fencing_rejected",
            signature: "stale_fencing_write_accepted",
            detail: `resource=${resource}: stale holder ${w.holder} write with token=${w.fencingToken} accepted after completed higher token=${maxPreceding}`
          });
        }
      }
    } else {
      let maxAccepted;
      for (const w of writes) {
        if (!w.accepted)
          continue;
        if (maxAccepted !== undefined && w.fencingToken < maxAccepted) {
          violations.push({
            id: "lock_fencing_rejected",
            signature: "stale_fencing_write_accepted",
            detail: `resource=${resource}: stale holder ${w.holder} write with token=${w.fencingToken} accepted after higher token=${maxAccepted}`
          });
        } else {
          maxAccepted = maxAccepted === undefined ? w.fencingToken : Math.max(maxAccepted, w.fencingToken);
        }
      }
    }
  }
  if (sdk) {
    if (violations.length === 0) {
      sdk.always("lock_safety", true, `checked ${holds.length} holds / ${fencedWrites.length} fenced writes`);
    } else {
      for (const v of violations) {
        sdk.always(v.id, false, v.detail, { signature: v.signature });
      }
    }
  }
  return {
    ok: violations.length === 0,
    violations,
    holdsChecked: holds.length,
    fencedWritesChecked: fencedWrites.length
  };
}

class LockOracle {
  holds = [];
  fencedWrites = [];
  recordHold(event) {
    this.holds.push(event);
  }
  recordFencedWrite(event) {
    this.fencedWrites.push(event);
  }
  check(options = {}, sdk) {
    return checkLockHistory(this.holds, this.fencedWrites, options, sdk);
  }
}
function parseStorageIntegrity(engine, rawOutput, exitCode = 0) {
  if (rawOutput === null || rawOutput === undefined) {
    return {
      ok: false,
      inconclusive: true,
      signature: "integrity_probe_unavailable",
      detail: `${engine} integrity probe returned no output`
    };
  }
  const trimmed = rawOutput.trim();
  const lower = trimmed.toLowerCase();
  switch (engine) {
    case "sqlite": {
      const lines = trimmed.split(/\r?\n/).map((l) => l.trim()).filter((l) => l.length > 0);
      if (exitCode === 0 && lines.length === 1 && lines[0].toLowerCase() === "ok") {
        return {
          ok: true,
          inconclusive: false,
          signature: "ok",
          detail: "sqlite integrity_check ok"
        };
      }
      const explicitCorrupt = lower.includes("database disk image is malformed") || lower.includes("in database ") || lower.includes("corrupt");
      if (exitCode === 0 || explicitCorrupt) {
        return {
          ok: false,
          inconclusive: false,
          signature: "sqlite_integrity_corruption",
          detail: `PRAGMA integrity_check failed (exit=${exitCode}): ${trimmed.slice(0, 240)}`
        };
      }
      return {
        ok: false,
        inconclusive: true,
        signature: "integrity_probe_inconclusive",
        detail: `sqlite integrity probe exited ${exitCode}: ${trimmed.slice(0, 160)}`
      };
    }
    case "mysql": {
      if (exitCode !== 0) {
        if (lower.includes("is marked as crashed") || lower.includes("corrupt")) {
          return {
            ok: false,
            inconclusive: false,
            signature: "mysql_check_table_corruption",
            detail: `CHECK TABLE reported corruption (exit=${exitCode}): ${trimmed.slice(0, 240)}`
          };
        }
        return {
          ok: false,
          inconclusive: true,
          signature: "integrity_probe_inconclusive",
          detail: `mysql CHECK TABLE exited ${exitCode}: ${trimmed.slice(0, 160)}`
        };
      }
      const rows = trimmed.split(/\r?\n/).map((l) => l.trim()).filter((l) => l.length > 0);
      let sawOkStatus = false;
      for (const row of rows) {
        const cols = row.split("\t");
        if (cols.length >= 4) {
          const msgType = cols[2].trim().toLowerCase();
          const msgText = cols.slice(3).join("\t").trim().toLowerCase();
          if (msgType === "note")
            continue;
          if (msgType === "status" && msgText === "ok") {
            sawOkStatus = true;
            continue;
          }
          if (msgType === "error" || msgText.includes("corrupt") || msgText.includes("crashed")) {
            return {
              ok: false,
              inconclusive: false,
              signature: "mysql_check_table_corruption",
              detail: `CHECK TABLE failed: ${row.slice(0, 240)}`
            };
          }
        }
      }
      if (sawOkStatus) {
        return { ok: true, inconclusive: false, signature: "ok", detail: "mysql CHECK TABLE ok" };
      }
      return {
        ok: false,
        inconclusive: true,
        signature: "integrity_probe_inconclusive",
        detail: `mysql CHECK TABLE output unrecognized: ${trimmed.slice(0, 160)}`
      };
    }
    case "postgres_amcheck": {
      if (exitCode === 0 && trimmed.length === 0) {
        return { ok: true, inconclusive: false, signature: "ok", detail: "pg_amcheck clean" };
      }
      const explicitCorrupt = exitCode === 2 || /corrupt|heap tuple|index .* inconsistent|block \d+.*invalid/i.test(trimmed);
      if (explicitCorrupt) {
        return {
          ok: false,
          inconclusive: false,
          signature: "postgres_amcheck_corruption",
          detail: `pg_amcheck reported corruption (exit=${exitCode}): ${trimmed.slice(0, 240)}`
        };
      }
      return {
        ok: false,
        inconclusive: true,
        signature: "integrity_probe_inconclusive",
        detail: `pg_amcheck did not complete cleanly (exit=${exitCode}): ${trimmed.slice(0, 160)}`
      };
    }
    case "bbolt": {
      const hasNonZeroErrors = /\b[1-9]\d*\s+errors?\b/i.test(trimmed) || lower.includes("corrupt");
      if (hasNonZeroErrors) {
        return {
          ok: false,
          inconclusive: false,
          signature: "bbolt_integrity_corruption",
          detail: `bbolt check reported corruption (exit=${exitCode}): ${trimmed.slice(0, 240)}`
        };
      }
      if (exitCode === 0 && (lower === "ok" || /\b0\s+errors?\b/i.test(trimmed) || trimmed.length === 0)) {
        return { ok: true, inconclusive: false, signature: "ok", detail: "bbolt check ok" };
      }
      return {
        ok: false,
        inconclusive: true,
        signature: "integrity_probe_inconclusive",
        detail: `bbolt check inconclusive (exit=${exitCode}): ${trimmed.slice(0, 160)}`
      };
    }
  }
}
function checkStorageIntegrity(engine, rawOutput, exitCode = 0, sdk, assertionId = "storage_integrity") {
  const result = parseStorageIntegrity(engine, rawOutput, exitCode);
  if (!result.inconclusive) {
    sdk?.always(assertionId, result.ok, result.detail, {
      signature: result.ok ? undefined : result.signature
    });
  }
  return result;
}
export {
  workloadOpWeights,
  workloadOpSequence,
  workloadEngine,
  wipeRestart,
  txRecord,
  swarmProfile,
  swarmFeatures,
  sometimesLte,
  sometimesGte,
  sometimesAll,
  sometimes,
  setupComplete,
  runWorkload,
  reportSwarmFeatures,
  readWorkloadOpWeights,
  readWorkloadOpSequence,
  reachable,
  randomU32,
  randomInt,
  randomChoice,
  prepareWorkload,
  parseStorageIntegrity,
  op,
  noKeepAliveRetryHeaders,
  minimize,
  maximize,
  kvOp,
  kvInvoke,
  kvComplete,
  isScopedTransientError,
  isActive,
  hostConfig,
  flush,
  faultState,
  fault,
  explore,
  eventuallyWithin,
  drawWeighted,
  drawString,
  drawKeyPath,
  drawInt,
  drawFloat,
  drawChoice,
  drawBoundaryInt,
  drawBool,
  drawArray,
  drawAmount,
  createSdk,
  createOpGuide,
  createElleListAppendHistory,
  cov,
  close,
  checkStorageIntegrity,
  checkQueueHistory,
  checkLockHistory,
  checkConvergence,
  canonicalJson,
  buggify,
  applyOpWeights,
  alwaysSome,
  alwaysLte,
  alwaysGte,
  always,
  afterHealInvariant,
  TailWindowTracker,
  QueueOracle,
  LockOracle,
  LifecycleTracker,
  ElleListAppendHistory
};
