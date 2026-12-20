import * as sdk from "@jakubsokolowski/savescum";

const NODES = (
  process.env.IGGY_NODES ??
  "http://10.89.0.11:3000,http://10.89.0.12:3000,http://10.89.0.13:3000"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const STREAM_NAME = "abyss_stream";
const EPHEM_STREAM = "ephem_stream";
const TOPIC_WAL = "t_wal"; // durability=persisted, high flush threshold (1024 msgs / 1 MiB)
const TOPIC_SEGDEL = "t_segdel"; // durability=persisted, 1 MiB segments, explicit DELETE segments + writes!
const TOPIC_AUTOCOMMIT = "t_autocommit"; // durability=persisted + consumer_offset_durability=persisted, auto_commit=true & DELETE consumer-offsets!

interface ApiResp {
  transportOk: boolean;
  status: number;
  text: string;
  json: unknown;
  view?: bigint;
  appliedOp?: bigint;
  location?: string;
}

function parseDecimalBigInt(raw: string | null): bigint | undefined {
  if (raw === null) return undefined;
  const trimmed = raw.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  try {
    return BigInt(trimmed);
  } catch {
    return undefined;
  }
}

function fnv1a32(input: string): string {
  let hash = 0x811c9dc5;
  for (let i = 0; i < input.length; i++) {
    hash ^= input.charCodeAt(i);
    hash = Math.imul(hash, 0x01000193) >>> 0;
  }
  return hash.toString(16).padStart(8, "0");
}

function encodeU32LEBase64(val: number): string {
  const buf = Buffer.alloc(4);
  buf.writeUInt32LE(val >>> 0, 0);
  return buf.toString("base64");
}

let accessToken = "";
let dumpedDiagCount = 0;

async function apiReq(
  node: string,
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 1200,
  useAuth = true,
  check500 = true,
  redirect: RequestRedirect = "follow"
): Promise<ApiResp> {
  try {
    const headers: Record<string, string> = {};
    if (body !== undefined) {
      headers["content-type"] = "application/json";
    }
    if (useAuth && accessToken) {
      headers["authorization"] = `Bearer ${accessToken}`;
    }
    const res = await fetch(`${node}${path}`, {
      method,
      headers,
      body: body !== undefined ? JSON.stringify(body) : undefined,
      redirect,
      signal: AbortSignal.timeout(timeoutMs),
    });
    const text = await res.text();
    let json: unknown = null;
    if (text.length > 0) {
      try {
        json = JSON.parse(text);
      } catch {
        json = null;
      }
    }
    if (check500 && res.status >= 500 && res.status !== 503 && res.status !== 502 && res.status !== 504) {
      console.error(`driver: BUG no_http_500 node=${node} ${method} ${path} status=${res.status} body=${text.slice(0, 200)}`);
      sdk.always("no_http_500", false, {
        node,
        method,
        path: path.slice(0, 120),
        status: res.status,
        body: text.slice(0, 180),
      });
      await sdk.flush();
    } else if (check500 && res.status >= 200 && res.status < 300) {
      sdk.always("no_http_500", true);
    }
    const view = parseDecimalBigInt(res.headers.get("iggy-view"));
    const appliedOp = parseDecimalBigInt(res.headers.get("iggy-applied-op"));
    const location = res.headers.get("location") ?? undefined;
    return { transportOk: true, status: res.status, text, json, view, appliedOp, location };
  } catch (err) {
    return { transportOk: false, status: 0, text: String(err).slice(0, 120), json: null };
  }
}

async function loginAny(): Promise<boolean> {
  for (const node of NODES) {
    const res = await apiReq(
      node,
      "POST",
      "/users/login",
      { username: "iggy", password: "iggy" },
      1200,
      false,
      false
    );
    if (res.transportOk && res.status === 200 && res.json && typeof res.json === "object") {
      const obj = res.json as Record<string, unknown>;
      const at = obj.access_token as Record<string, unknown> | string | undefined;
      const tok =
        typeof at === "string"
          ? at
          : at && typeof at === "object" && typeof at.token === "string"
            ? at.token
            : null;
      if (tok) {
        accessToken = tok;
        return true;
      }
    }
  }
  return false;
}

async function waitForClusterReady(): Promise<void> {
  console.log(`driver: waiting for ${NODES.length} iggy nodes`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    let pingOk = 0;
    for (const node of NODES) {
      const p = await apiReq(node, "GET", "/ping", undefined, 400, false, false);
      if (p.transportOk && p.status >= 200 && p.status < 300) pingOk += 1;
    }
    if (pingOk === NODES.length && (await loginAny())) {
      const meta = await apiReq(NODES[0], "GET", "/cluster/metadata", undefined, 800, true, false);
      if (meta.transportOk && meta.status === 200) {
        console.log(`driver: 3-node iggy cluster ready attempt=${attempt}`);
        return;
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for 3-node iggy cluster");
}

async function createStreamChecked(name: string): Promise<void> {
  for (let attempt = 1; attempt <= 40; attempt++) {
    const s = await apiReq(NODES[0], "POST", "/streams", { name }, 2000, true, false);
    if (s.transportOk && (s.status === 200 || s.status === 201 || s.status === 409)) return;
    if (attempt === 40) throw new Error(`stream ${name} create failed: ${s.status} ${s.text.slice(0, 120)}`);
    await Bun.sleep(150);
  }
}

async function createTopicChecked(stream: string, spec: Record<string, unknown>): Promise<void> {
  for (let attempt = 1; attempt <= 40; attempt++) {
    const res = await apiReq(NODES[0], "POST", `/streams/${stream}/topics`, spec, 2000, true, false);
    if (res.transportOk && (res.status === 200 || res.status === 201 || res.status === 409)) {
      console.log(`driver: topic ${stream}/${String(spec.name)} created status=${res.status}`);
      return;
    }
    if (attempt === 40) {
      throw new Error(`topic ${stream}/${String(spec.name)} failed: ${res.status} ${res.text.slice(0, 180)}`);
    }
    await Bun.sleep(150);
  }
}

await waitForClusterReady();
await createStreamChecked(STREAM_NAME);
await createStreamChecked(EPHEM_STREAM);

await createTopicChecked(STREAM_NAME, {
  name: TOPIC_WAL,
  partitions_count: 1,
  options: {
    replication_factor: 3,
    durability: "persisted",
    consumer_offset_durability: "persisted",
    segment_size: "1 MiB",
    messages_required_to_save: 1024,
    size_of_messages_required_to_save: "1 MiB",
  },
});

await createTopicChecked(STREAM_NAME, {
  name: TOPIC_SEGDEL,
  partitions_count: 1,
  options: {
    replication_factor: 3,
    durability: "persisted",
    consumer_offset_durability: "persisted",
    segment_size: "1 MiB",
    messages_required_to_save: 2,
    size_of_messages_required_to_save: "16 KiB",
  },
});

await createTopicChecked(STREAM_NAME, {
  name: TOPIC_AUTOCOMMIT,
  partitions_count: 1,
  options: {
    replication_factor: 3,
    durability: "persisted",
    consumer_offset_durability: "persisted",
    segment_size: "1 MiB",
    messages_required_to_save: 4,
  },
});

await createTopicChecked(EPHEM_STREAM, {
  name: "t0",
  partitions_count: 1,
  options: {
    replication_factor: 3,
    durability: "persisted",
    consumer_offset_durability: "persisted",
    segment_size: "1 MiB",
    messages_required_to_save: 2,
  },
});

async function waitForPartitionAdmission(stream: string, topic: string): Promise<void> {
  for (let attempt = 1; attempt <= 60; attempt++) {
    let openCount = 0;
    for (const node of NODES) {
      const res = await apiReq(
        node,
        "GET",
        `/streams/${stream}/topics/${topic}/consumer-offsets?consumer_id=999&partition_id=0`,
        undefined,
        800,
        true,
        false
      );
      if (res.transportOk && (res.status === 200 || res.status === 404)) {
        openCount += 1;
      }
    }
    if (openCount === NODES.length) {
      console.log(`driver: partition admission open across ${NODES.length} nodes attempt=${attempt}`);
      return;
    }
    await Bun.sleep(250);
  }
  throw new Error(`timed out waiting for partition admission on ${stream}/${topic}`);
}

await waitForPartitionAdmission(STREAM_NAME, TOPIC_WAL);

const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting abyss persisted-only Iggy 0.10.0 ${prepared.engine} workload`);

interface MsgEnvelope {
  tag: string;
  topic: string;
  seq: number;
  padLen: number;
  crc: string;
}

let msgSeq = 0;

function buildMessage(topic: string, padLen: number): {
  tag: string;
  crc: string;
  wireMsg: Record<string, unknown>;
} {
  msgSeq += 1;
  const nonce = sdk.randomU32().toString(16).padStart(8, "0");
  const tag = `m_${topic}_${msgSeq}_${nonce}`;
  const ch = String.fromCharCode(65 + (msgSeq % 26));
  const pad = ch.repeat(padLen);
  // Hash header + first/last 64 chars of pad + padLen (fast even for 64 KiB payloads, still detects truncation/corruption!)
  const sample = padLen <= 128 ? pad : `${pad.slice(0, 64)}:${pad.slice(-64)}`;
  const crc = fnv1a32(`${tag}|${topic}|${msgSeq}|${padLen}|${sample}`);
  const env = { tag, topic, seq: msgSeq, padLen, pad, crc };
  const payloadB64 = Buffer.from(JSON.stringify(env), "utf8").toString("base64");
  return {
    tag,
    crc,
    wireMsg: {
      id: 0,
      payload: payloadB64,
      user_headers: [
        {
          key: { kind: "string", value: Buffer.from("crc", "utf8").toString("base64") },
          value: { kind: "string", value: Buffer.from(`h_${crc}`, "utf8").toString("base64") },
        },
      ],
    },
  };
}

interface PolledMessage {
  header?: { offset?: number; id?: number };
  offset?: number;
  payload?: string;
  user_headers?: Array<{
    key?: { kind?: string; value?: string };
    value?: { kind?: string; value?: string };
  }>;
}

function extractOffset(m: PolledMessage): number {
  if (m.header && typeof m.header.offset === "number") return m.header.offset;
  if (typeof m.offset === "number") return m.offset;
  return -1;
}

async function dumpDiag(reason: string, stream: string, topic: string): Promise<void> {
  if (dumpedDiagCount >= 4) return;
  dumpedDiagCount += 1;
  for (const n of NODES) {
    const meta = await apiReq(n, "GET", "/cluster/metadata", undefined, 400, true, false);
    const topicInfo = await apiReq(n, "GET", `/streams/${stream}/topics/${topic}`, undefined, 400, true, false);
    const tail = await apiReq(
      n,
      "GET",
      `/streams/${stream}/topics/${topic}/messages?consumer_id=999&partition_id=0&kind=last&value=0&count=2&auto_commit=false`,
      undefined,
      400,
      true,
      false
    );
    console.error(`DIAG_META[${reason}] ${n} s=${meta.status} ${meta.text.slice(0, 140)}`);
    console.error(`DIAG_TOPIC[${reason}] ${n} s=${topicInfo.status} ${topicInfo.text.slice(0, 140)}`);
    console.error(`DIAG_TAIL[${reason}] ${n} s=${tail.status} ${tail.text.slice(0, 140)}`);
  }
}

// 1. Persisted WAL durability & immutability (TOPIC_WAL & TOPIC_AUTOCOMMIT)
const walAcked = new Map<string, string>(); // tag -> sentOnNode
const walObsTagByOff = new Map<number, string>();
const walObsOffByTag = new Map<string, number>();

const acAcked = new Map<string, string>(); // TOPIC_AUTOCOMMIT
const acObsTagByOff = new Map<number, string>();
const acObsOffByTag = new Map<string, number>();

// 2. Segment deletion tracker (TOPIC_SEGDEL)
let segDelBusy = false;
let segDelSentBytes = 0;
let segDelCount = 0;
let segDelObservedTagByOff = new Map<number, string>();
// Messages acked AFTER the most recent segment deletion (must NEVER vanish unless deleted by a later segdel!)
let segDelPostTags = new Set<string>();
// Upper bound on total messages potentially committed since the last confirmed/uncertain delete
// (includes ambiguous/timed-out sends that may still commit and push earlier messages out of kind=last&count=12).
let segDelMaxSinceDelete = 0;

// 3. Auto-commit consumer offset tracker (TOPIC_AUTOCOMMIT)
// Poll auto_commit is asynchronous by contract (docs/server/durability.mdx): a 200 OK poll
// does not confirm quorum commit or persistence, even with consumer_offset_durability=persisted,
// and an uncommitted queued auto-commit may be discarded on view change. We still exercise the
// path under faults and verify any observed stored_offset stays within valid bounds.
let autoCommitBusy = false;
const AUTO_COMMIT_CID = 500;
let autoCommitNextReadOff = 0;
let autoCommitMaxPolled = -1;
let autoCommitAttemptedMax = -1;

// 4. Delete consumer offset resurrection tracker (TOPIC_WAL)
let delOffBusy = false;
let delOffNextCid = 600;
let delOffCurrentCid = 0;
let delOffState: "none" | "stored" | "delete_uncertain" = "none";
let delOffExpectedVal = -1;
const deletedOffsetCids = new Set<number>(); // CIDs whose DELETE /consumer-offsets returned 2xx -> must stay 404!

// 5. Ephemeral stream delete & recreate tracker
let ephemBusy = false;
const ephemStaleTags = new Set<string>();
const ephemCurrentTags = new Set<string>();

// 6. Users lifecycle tracker (create -> verify -> delete -> no resurrect on confirmed leader)
let userBusy = false;
let userSeq = 0;
interface TrackedUser {
  id: number;
  username: string;
  password: string;
  createdAt?: number;
  createFloor?: bigint;
  deleteFloor?: bigint;
}
const activeUsers = new Map<string, TrackedUser>();
const pendingDeletes = new Map<string, TrackedUser>();
const deletedUsers = new Map<string, TrackedUser>();

// 7. /metadata/changes immutability tracker
const seenMetaOps = new Map<number, string>(); // op -> canonical JSON fingerprint

async function opSendWalOrAc(): Promise<void> {
  const isWal = sdk.randomInt(2) === 0;
  const topic = isWal ? TOPIC_WAL : TOPIC_AUTOCOMMIT;
  const batchSize = 1 + sdk.randomInt(2);
  const built = [];
  for (let i = 0; i < batchSize; i++) {
    built.push(buildMessage(topic, 128 + sdk.randomInt(256)));
  }
  const node = sdk.randomChoice(NODES);
  const res = await apiReq(
    node,
    "POST",
    `/streams/${STREAM_NAME}/topics/${topic}/messages`,
    {
      partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
      messages: built.map((b) => b.wireMsg),
    },
    1200
  );
  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }
  if (res.transportOk && res.status >= 200 && res.status < 300) {
    const map = isWal ? walAcked : acAcked;
    for (const b of built) map.set(b.tag, node);
    sdk.reachable(`send_ok_${topic}`);
    sdk.explore(`acked_${topic}`, String(Math.min(25, Math.floor(map.size / 2))));
  }
}

async function auditSimpleTopic(workerId: number, topic: string): Promise<void> {
  const expectedMap = new Map((topic === TOPIC_WAL ? walAcked : acAcked).entries());
  const offToTag = topic === TOPIC_WAL ? walObsTagByOff : acObsTagByOff;
  const tagToOff = topic === TOPIC_WAL ? walObsOffByTag : acObsOffByTag;
  const node = sdk.randomChoice(NODES);

  const pageSize = 200;
  const maxPages = Math.max(200, Math.ceil((expectedMap.size + 1000) / pageSize) + 10);
  let nextOffset = 0;
  let reachedEnd = false;
  const seenTags = new Map<string, number>();
  let curOff = -1;
  for (let page = 0; page < maxPages; page++) {
    // Use zero-wait deferred poll so transient local segment read EIO surfaces as 503
    // TransientNotAccepted rather than an empty 200 OK (intentional immediate-poll behavior).
    const res = await apiReq(
      node,
      "GET",
      `/streams/${STREAM_NAME}/topics/${topic}/messages/deferred?consumer_id=900&partition_id=0&kind=offset&value=${nextOffset}&count=${pageSize}&auto_commit=false&wait_us=0`,
      undefined,
      1200
    );
    if (res.transportOk && res.status === 401) {
      await loginAny();
      return;
    }
    if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") return;
    const body = res.json as { current_offset?: number; messages?: PolledMessage[] };
    const msgs = Array.isArray(body.messages) ? body.messages : [];
    if (typeof body.current_offset === "number") curOff = body.current_offset;
    if (msgs.length === 0) {
      reachedEnd = true;
      break;
    }

    for (const m of msgs) {
      const off = extractOffset(m);
      if (off !== nextOffset) {
        console.error(`driver[w${workerId}]: BUG persisted_offset_contiguous node=${node} topic=${topic} exp=${nextOffset} got=${off}`);
        await dumpDiag(`off_${topic}`, STREAM_NAME, topic);
        sdk.always("persisted_offset_contiguous", false, { node, topic, expectedOff: nextOffset, gotOff: off });
        await sdk.flush();
        return;
      }
      nextOffset += 1;

      let env: (MsgEnvelope & { pad: string }) | null = null;
      let errMsg: string | null = null;
      try {
        env = JSON.parse(Buffer.from(String(m.payload ?? ""), "base64").toString("utf8"));
        const sample = env!.padLen <= 128 ? env!.pad : `${env!.pad.slice(0, 64)}:${env!.pad.slice(-64)}`;
        const expCrc = fnv1a32(`${env!.tag}|${env!.topic}|${env!.seq}|${env!.padLen}|${sample}`);
        if (env!.crc !== expCrc || env!.pad.length !== env!.padLen || env!.topic !== topic) {
          errMsg = `crc_or_len_mismatch`;
        }
      } catch (e) {
        errMsg = `decode_${String(e).slice(0, 40)}`;
      }
      if (errMsg) {
        console.error(`driver[w${workerId}]: BUG payload_integrity node=${node} topic=${topic} off=${off} err=${errMsg}`);
        await dumpDiag(`crc_${topic}`, STREAM_NAME, topic);
        sdk.always("payload_integrity", false, { node, topic, off, err: errMsg });
        await sdk.flush();
        return;
      }
      sdk.always("payload_integrity", true);

      const tag = env!.tag;
      if (seenTags.has(tag)) {
        sdk.always("no_duplicate_msgs", false, { node, topic, tag, off1: seenTags.get(tag), off2: off });
        await sdk.flush();
        return;
      }
      seenTags.set(tag, off);

      const prevOff = tagToOff.get(tag);
      const prevTag = offToTag.get(off);
      if ((prevOff !== undefined && prevOff !== off) || (prevTag !== undefined && prevTag !== tag)) {
        console.error(`driver[w${workerId}]: BUG persisted_log_immutable node=${node} topic=${topic} off=${off} tag=${tag} prevTag=${prevTag}`);
        await dumpDiag(`immut_${topic}`, STREAM_NAME, topic);
        sdk.always("persisted_log_immutable", false, { node, topic, off, tag, prevOff: prevOff ?? -1, prevTag: prevTag ?? "" });
        await sdk.flush();
        return;
      }
      tagToOff.set(tag, off);
      offToTag.set(off, tag);
    }
    if ((curOff >= 0 && nextOffset > curOff) || (curOff < 0 && msgs.length < pageSize)) {
      reachedEnd = true;
      break;
    }
  }

  if (seenTags.size > 0) {
    sdk.always("persisted_offset_contiguous", true);
    sdk.always("no_duplicate_msgs", true);
    sdk.always("persisted_log_immutable", true);
  }

  if (reachedEnd && expectedMap.size > 0) {
    const missing: string[] = [];
    for (const t of expectedMap.keys()) {
      if (!seenTags.has(t)) {
        missing.push(t);
        if (missing.length >= 3) break;
      }
    }
    if (missing.length > 0) {
      console.error(`driver[w${workerId}]: BUG persisted_messages_durable node=${node} topic=${topic} missing=${missing.join(",")} exp=${expectedMap.size} seen=${seenTags.size} curOff=${curOff}`);
      await dumpDiag(`lost_${topic}`, STREAM_NAME, topic);
      sdk.always("persisted_messages_durable", false, {
        node,
        topic,
        missing: missing.join(","),
        expected: expectedMap.size,
        seen: seenTags.size,
        curOff,
        sentOn: expectedMap.get(missing[0]) ?? "?",
      });
      await sdk.flush();
    } else {
      sdk.always("persisted_messages_durable", true);
    }
  }
}

async function opSegDelCycle(workerId: number): Promise<void> {
  if (segDelBusy) return;
  segDelBusy = true;
  try {
    const node = sdk.randomChoice(NODES);
    const pick = sdk.randomInt(5);
    if (pick <= 2) {
      // Send 4 * 64 KiB = ~256 KiB -> rotates a 1 MiB segment every ~4 sends!
      const built = [];
      for (let i = 0; i < 4; i++) built.push(buildMessage(TOPIC_SEGDEL, 65536));
      const res = await apiReq(
        node,
        "POST",
        `/streams/${STREAM_NAME}/topics/${TOPIC_SEGDEL}/messages`,
        {
          partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
          messages: built.map((b) => b.wireMsg),
        },
        1500
      );
      if (res.transportOk && res.status >= 200 && res.status < 300) {
        segDelSentBytes += 4 * 65536;
        segDelMaxSinceDelete += built.length;
        for (const b of built) segDelPostTags.add(b.tag);
        sdk.reachable("segdel_send_ok");
      } else if (!(res.transportOk && res.status === 503 && iggyErrorId(res) === 58)) {
        // Ambiguous send outcome (timeout/reset/502/504): may still commit and count toward tail size.
        segDelSentBytes += 4 * 65536;
        segDelMaxSinceDelete += built.length;
      }
    } else if (pick === 3 && segDelSentBytes >= 1_200_000) {
      // Delete 1 oldest sealed segment via DELETE /streams/{s}/topics/{t}/partitions/0?segments_count=1
      const res = await apiReq(
        node,
        "DELETE",
        `/streams/${STREAM_NAME}/topics/${TOPIC_SEGDEL}/partitions/0?segments_count=1`,
        undefined,
        1500
      );
      if (res.transportOk && res.status >= 200 && res.status < 300) {
        segDelCount += 1;
        segDelSentBytes = Math.max(0, segDelSentBytes - 1_000_000);
        // Any message written BEFORE this delete might have been in the deleted segment; clear post-delete expectation
        segDelPostTags.clear();
        segDelMaxSinceDelete = 0;
        sdk.reachable("segdel_deleted_ok");
        sdk.explore("segdel_count", String(Math.min(10, segDelCount)));
      } else if (!(res.transportOk && res.status === 503 && iggyErrorId(res) === 58)) {
        // Ambiguous delete outcome: may still commit on the server.
        segDelPostTags.clear();
        segDelMaxSinceDelete = 0;
      }
    } else {
      // Audit tail of TOPIC_SEGDEL using zero-wait deferred kind=last so transient disk EIO returns 503.
      const res = await apiReq(
        node,
        "GET",
        `/streams/${STREAM_NAME}/topics/${TOPIC_SEGDEL}/messages/deferred?consumer_id=910&partition_id=0&kind=last&value=0&count=12&auto_commit=false&wait_us=0`,
        undefined,
        1500
      );
      if (res.transportOk && res.status === 200 && res.json && typeof res.json === "object") {
        const msgs = Array.isArray((res.json as Record<string, unknown>).messages)
          ? ((res.json as Record<string, unknown>).messages as PolledMessage[])
          : [];
        let prevOff = -1;
        const seenTags = new Set<string>();
        for (const m of msgs) {
          const off = extractOffset(m);
          if (prevOff >= 0 && off !== prevOff + 1) {
            console.error(`driver[w${workerId}]: BUG segdel_tail_contiguous node=${node} prevOff=${prevOff} got=${off}`);
            await dumpDiag("segdel_off", STREAM_NAME, TOPIC_SEGDEL);
            sdk.always("segdel_tail_contiguous", false, { node, prevOff, got: off });
            await sdk.flush();
            return;
          }
          prevOff = off;
          try {
            const env = JSON.parse(Buffer.from(String(m.payload ?? ""), "base64").toString("utf8")) as MsgEnvelope & { pad: string };
            const sample = `${env.pad.slice(0, 64)}:${env.pad.slice(-64)}`;
            const expCrc = fnv1a32(`${env.tag}|${env.topic}|${env.seq}|${env.padLen}|${sample}`);
            if (env.crc !== expCrc || env.pad.length !== env.padLen) {
              sdk.always("payload_integrity", false, { node, topic: TOPIC_SEGDEL, off, err: "segdel_crc" });
              await sdk.flush();
              return;
            }
            seenTags.add(env.tag);
            const prevTag = segDelObservedTagByOff.get(off);
            if (prevTag !== undefined && prevTag !== env.tag) {
              console.error(`driver[w${workerId}]: BUG segdel_log_immutable node=${node} off=${off} tag=${env.tag} prevTag=${prevTag}`);
              await dumpDiag("segdel_immut", STREAM_NAME, TOPIC_SEGDEL);
              sdk.always("segdel_log_immutable", false, { node, off, tag: env.tag, prevTag });
              await sdk.flush();
              return;
            }
            segDelObservedTagByOff.set(off, env.tag);
          } catch (e) {
            sdk.always("payload_integrity", false, { node, topic: TOPIC_SEGDEL, off, err: String(e).slice(0, 60) });
            await sdk.flush();
            return;
          }
        }
        if (msgs.length > 0) {
          sdk.always("segdel_tail_contiguous", true);
          sdk.always("segdel_log_immutable", true);
        }
        // If at most 12 messages (acked OR ambiguous) could have committed since the
        // last delete, ALL acked post-delete tags must be present in the last 12!
        if (segDelPostTags.size > 0 && segDelMaxSinceDelete <= 12) {
          for (const t of segDelPostTags) {
            if (!seenTags.has(t)) {
              console.error(`driver[w${workerId}]: BUG segdel_tail_durable node=${node} missing=${t} postCount=${segDelPostTags.size} tailCount=${msgs.length}`);
              await dumpDiag("segdel_lost", STREAM_NAME, TOPIC_SEGDEL);
              sdk.always("segdel_tail_durable", false, { node, missing: t, postCount: segDelPostTags.size, tailCount: msgs.length });
              await sdk.flush();
              return;
            }
          }
          sdk.always("segdel_tail_durable", true);
        }
      }
    }
  } finally {
    segDelBusy = false;
  }
}

async function opAutoCommitCycle(workerId: number): Promise<void> {
  if (autoCommitBusy) return;
  autoCommitBusy = true;
  try {
    const node = sdk.randomChoice(NODES);
    if (sdk.randomInt(2) === 0 && acAcked.size > autoCommitNextReadOff) {
      // Committing polls require POST .../messages/deferred (GET with auto_commit=true is rejected).
      // Record the highest offset this request could auto-commit BEFORE sending so timed-out
      // requests that still execute on the server remain within autoCommitAttemptedMax.
      const readOff = autoCommitNextReadOff;
      if (readOff + 1 > autoCommitAttemptedMax) {
        autoCommitAttemptedMax = readOff + 1;
      }
      const res = await apiReq(
        node,
        "POST",
        `/streams/${STREAM_NAME}/topics/${TOPIC_AUTOCOMMIT}/messages/deferred?consumer_id=${AUTO_COMMIT_CID}&partition_id=0&kind=offset&value=${readOff}&count=2&auto_commit=true&wait_us=0`,
        undefined,
        1200
      );
      if (res.transportOk && res.status === 200 && res.json && typeof res.json === "object") {
        const msgs = Array.isArray((res.json as Record<string, unknown>).messages)
          ? ((res.json as Record<string, unknown>).messages as PolledMessage[])
          : [];
        if (msgs.length > 0) {
          const maxOff = extractOffset(msgs[msgs.length - 1]);
          if (maxOff > autoCommitAttemptedMax) {
            autoCommitAttemptedMax = maxOff;
          }
          if (maxOff >= autoCommitNextReadOff) {
            autoCommitNextReadOff = maxOff + 1;
            if (maxOff > autoCommitMaxPolled) {
              autoCommitMaxPolled = maxOff;
              sdk.reachable("auto_commit_ok");
              sdk.explore("auto_commit_off", String(Math.min(20, autoCommitMaxPolled)));
            }
          }
        }
      }
    } else if (autoCommitAttemptedMax >= 0) {
      // Poll auto_commit is asynchronous: 404 (not yet committed) or a stored_offset lower than
      // autoCommitMaxPolled (in-memory queued auto-commit discarded on failover) is valid by
      // contract. Assert only that any returned stored_offset is non-negative and never exceeds
      // either the partition's current_offset or what this consumer ever attempted to auto-commit.
      const res = await apiReq(
        node,
        "GET",
        `/streams/${STREAM_NAME}/topics/${TOPIC_AUTOCOMMIT}/consumer-offsets?consumer_id=${AUTO_COMMIT_CID}&partition_id=0`,
        undefined,
        1000
      );
      if (!res.transportOk) return;
      if (res.status === 200 && res.json && typeof res.json === "object") {
        const body = res.json as Record<string, unknown>;
        const stored = Number(body.stored_offset ?? -1);
        const current = Number(body.current_offset ?? Number.NaN);
        const valid =
          Number.isFinite(stored) &&
          Number.isInteger(stored) &&
          stored >= 0 &&
          stored <= autoCommitAttemptedMax &&
          (!Number.isFinite(current) || stored <= current);
        if (!valid) {
          console.error(
            `driver[w${workerId}]: BUG auto_commit_offset_valid node=${node} stored=${stored} current=${current} maxAttempted=${autoCommitAttemptedMax}`
          );
          await dumpDiag("ac_oob", STREAM_NAME, TOPIC_AUTOCOMMIT);
          sdk.always("auto_commit_offset_valid", false, {
            node,
            stored,
            current: Number.isFinite(current) ? current : -1,
            maxAttempted: autoCommitAttemptedMax,
          });
          await sdk.flush();
        } else {
          sdk.reachable("auto_commit_observed");
          sdk.always("auto_commit_offset_valid", true);
        }
      }
    }
  } finally {
    autoCommitBusy = false;
  }
}

async function opDeleteConsumerOffsetCycle(workerId: number): Promise<void> {
  if (delOffBusy) return;
  delOffBusy = true;
  try {
    const node = sdk.randomChoice(NODES);
    if (delOffState === "none") {
      const cid = delOffNextCid++;
      const val = 10 + sdk.randomInt(50);
      const res = await apiReq(
        node,
        "PUT",
        `/streams/${STREAM_NAME}/topics/${TOPIC_WAL}/consumer-offsets`,
        { consumer_id: cid, partition_id: 0, offset: val },
        1000
      );
      if (res.transportOk && res.status >= 200 && res.status < 300) {
        delOffCurrentCid = cid;
        delOffExpectedVal = val;
        delOffState = "stored";
        sdk.reachable("deloff_stored");
      }
    } else if (delOffState === "stored") {
      if (sdk.randomInt(2) === 0) {
        // Verify stored offset first
        const res = await apiReq(
          node,
          "GET",
          `/streams/${STREAM_NAME}/topics/${TOPIC_WAL}/consumer-offsets?consumer_id=${delOffCurrentCid}&partition_id=0`,
          undefined,
          1000
        );
        if (res.transportOk && res.status === 404) {
          console.error(`driver[w${workerId}]: BUG persisted_offset_durable node=${node} cid=${delOffCurrentCid} exp=${delOffExpectedVal} got=404`);
          sdk.always("persisted_offset_durable", false, { node, cid: delOffCurrentCid, expected: delOffExpectedVal, got: -1 });
          await sdk.flush();
        } else if (res.transportOk && res.status === 200 && res.json && typeof res.json === "object") {
          const got = Number((res.json as Record<string, unknown>).stored_offset ?? -1);
          if (got !== delOffExpectedVal) {
            sdk.always("persisted_offset_durable", false, { node, cid: delOffCurrentCid, expected: delOffExpectedVal, got });
            await sdk.flush();
          } else {
            sdk.always("persisted_offset_durable", true);
          }
        }
      } else {
        // Delete the consumer offset! Mark uncertain BEFORE sending so a dropped 204
        // (e.g. under asymmetric_partition mute) never causes a false persisted_offset_durable failure.
        delOffState = "delete_uncertain";
        const res = await apiReq(
          node,
          "DELETE",
          `/streams/${STREAM_NAME}/topics/${TOPIC_WAL}/consumer-offsets/${delOffCurrentCid}?partition_id=0`,
          undefined,
          1000
        );
        if (res.transportOk && res.status >= 200 && res.status < 300) {
          deletedOffsetCids.add(delOffCurrentCid);
          delOffState = "none";
          sdk.reachable("deloff_deleted");
        }
      }
    } else if (delOffState === "delete_uncertain") {
      // Reconcile an earlier ambiguous DELETE: either 2xx or 404 confirms deletion.
      const res = await apiReq(
        node,
        "DELETE",
        `/streams/${STREAM_NAME}/topics/${TOPIC_WAL}/consumer-offsets/${delOffCurrentCid}?partition_id=0`,
        undefined,
        1000
      );
      if (res.transportOk && res.status >= 200 && res.status < 300) {
        deletedOffsetCids.add(delOffCurrentCid);
        delOffState = "none";
        sdk.reachable("deloff_deleted");
      } else if (res.transportOk && res.status === 404) {
        deletedOffsetCids.add(delOffCurrentCid);
        delOffState = "none";
        sdk.reachable("deloff_delete_404_reconciled");
      }
    }

    // Periodically check a previously deleted consumer offset NEVER resurrects!
    if (deletedOffsetCids.size > 0 && sdk.randomInt(2) === 0) {
      const deadCid = sdk.randomChoice(Array.from(deletedOffsetCids));
      const chk = await apiReq(
        node,
        "GET",
        `/streams/${STREAM_NAME}/topics/${TOPIC_WAL}/consumer-offsets?consumer_id=${deadCid}&partition_id=0`,
        undefined,
        1000
      );
      if (chk.transportOk && chk.status === 200) {
        console.error(`driver[w${workerId}]: BUG deleted_offset_no_resurrect node=${node} cid=${deadCid} body=${chk.text.slice(0, 120)}`);
        sdk.always("deleted_offset_no_resurrect", false, { node, cid: deadCid, body: chk.text.slice(0, 120) });
        await sdk.flush();
      } else if (chk.transportOk && chk.status === 404) {
        sdk.always("deleted_offset_no_resurrect", true);
      }
    }
  } finally {
    delOffBusy = false;
  }
}

async function opEphemStreamCycle(workerId: number): Promise<void> {
  if (ephemBusy) return;
  ephemBusy = true;
  try {
    const node = sdk.randomChoice(NODES);
    const pick = sdk.randomInt(4);
    if (pick <= 1) {
      const b = buildMessage("ephem", 512);
      const res = await apiReq(
        node,
        "POST",
        `/streams/${EPHEM_STREAM}/topics/t0/messages`,
        {
          partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
          messages: [b.wireMsg],
        },
        1200
      );
      if (res.transportOk && res.status >= 200 && res.status < 300) {
        ephemCurrentTags.add(b.tag);
        sdk.reachable("ephem_send_ok");
      }
    } else if (pick === 2) {
      const del = await apiReq(node, "DELETE", `/streams/${EPHEM_STREAM}`, undefined, 1500);
      if (del.transportOk && (del.status === 200 || del.status === 204 || del.status === 404)) {
        for (const t of ephemCurrentTags) ephemStaleTags.add(t);
        ephemCurrentTags.clear();
        const cr = await apiReq(node, "POST", "/streams", { name: EPHEM_STREAM }, 1500);
        if (cr.transportOk && (cr.status === 200 || cr.status === 201 || cr.status === 409)) {
          const ct = await apiReq(
            node,
            "POST",
            `/streams/${EPHEM_STREAM}/topics`,
            {
              name: "t0",
              partitions_count: 1,
              options: {
                replication_factor: 3,
                durability: "persisted",
                consumer_offset_durability: "persisted",
                segment_size: "1 MiB",
                messages_required_to_save: 2,
              },
            },
            1500
          );
          if (ct.transportOk && (ct.status === 200 || ct.status === 201)) {
            sdk.reachable("ephem_stream_recreated");
          }
        }
      }
    } else {
      const poll = await apiReq(
        node,
        "GET",
        `/streams/${EPHEM_STREAM}/topics/t0/messages?consumer_id=955&partition_id=0&kind=offset&value=0&count=30&auto_commit=false`,
        undefined,
        1200
      );
      if (poll.transportOk && poll.status === 200 && poll.json && typeof poll.json === "object") {
        const msgs = Array.isArray((poll.json as Record<string, unknown>).messages)
          ? ((poll.json as Record<string, unknown>).messages as PolledMessage[])
          : [];
        for (const m of msgs) {
          try {
            const env = JSON.parse(Buffer.from(String(m.payload ?? ""), "base64").toString("utf8")) as MsgEnvelope;
            if (ephemStaleTags.has(env.tag)) {
              console.error(`driver[w${workerId}]: BUG stream_recreate_isolation node=${node} leakedTag=${env.tag}`);
              await dumpDiag("stream_leak", EPHEM_STREAM, "t0");
              sdk.always("stream_recreate_isolation", false, { node, leakedTag: env.tag });
              await sdk.flush();
              return;
            }
          } catch {
            // ignore
          }
        }
        sdk.always("stream_recreate_isolation", true);
      }
    }
  } finally {
    ephemBusy = false;
  }
}

interface ConfirmedLeader {
  url: string;
  replicaId: number;
  view?: bigint;
}

async function discoverConfirmedLeader(seedNode: string): Promise<ConfirmedLeader | null> {
  const meta = await apiReq(seedNode, "GET", "/cluster/metadata", undefined, 800);
  if (!meta.transportOk || meta.status !== 200 || !meta.json || typeof meta.json !== "object") {
    return null;
  }
  const nodesArr = (meta.json as Record<string, unknown>).nodes;
  if (!Array.isArray(nodesArr)) return null;
  const ldr = (nodesArr as Array<Record<string, unknown>>).find((x) => x.role === "leader");
  if (!ldr || typeof ldr.ip !== "string" || typeof ldr.replica_id !== "number") return null;
  const candidateUrl = `http://${ldr.ip}:3000`;
  if (!NODES.includes(candidateUrl)) return null;

  // Confirm the candidate itself agrees it is leader for that same replica_id.
  const selfMeta =
    candidateUrl === seedNode
      ? meta
      : await apiReq(candidateUrl, "GET", "/cluster/metadata", undefined, 800);
  if (!selfMeta.transportOk || selfMeta.status !== 200 || !selfMeta.json || typeof selfMeta.json !== "object") {
    return null;
  }
  const selfNodes = (selfMeta.json as Record<string, unknown>).nodes;
  if (!Array.isArray(selfNodes)) return null;
  const selfLdr = (selfNodes as Array<Record<string, unknown>>).find(
    (x) => x.role === "leader" && x.replica_id === ldr.replica_id && x.ip === ldr.ip
  );
  if (!selfLdr) return null;
  return { url: candidateUrl, replicaId: ldr.replica_id, view: selfMeta.view };
}

async function confirmMetadataBarrier(
  leaderUrl: string
): Promise<{ view: bigint; appliedOp: bigint } | null> {
  const res = await apiReq(
    leaderUrl,
    "PUT",
    `/streams/${STREAM_NAME}`,
    { name: STREAM_NAME },
    2000
  );
  if (!res.transportOk || (res.status !== 200 && res.status !== 204)) return null;
  if (res.view === undefined || res.appliedOp === undefined) return null;
  return { view: res.view, appliedOp: res.appliedOp };
}

function iggyErrorId(resp: ApiResp): number | undefined {
  if (!resp.json || typeof resp.json !== "object") return undefined;
  const id = (resp.json as Record<string, unknown>).id;
  return typeof id === "number" ? id : undefined;
}

type CommittedDeleteLookup =
  | { kind: "deleted"; op?: bigint }
  | { kind: "not_deleted" }
  | { kind: "unknown" };

async function findCommittedUserDeletion(
  seedNode: string,
  u: TrackedUser
): Promise<CommittedDeleteLookup> {
  // Prefer the confirmed leader so `/metadata/changes` is not lagging behind
  // a just-committed DELETE.
  const leader = await discoverConfirmedLeader(seedNode);
  const queryNode = leader ? leader.url : seedNode;
  let url = "/metadata/changes?from=earliest&limit=200";
  let sawAnyRecord = false;
  for (let page = 0; page < 25; page++) {
    const res = await apiReq(queryNode, "GET", url, undefined, 1200);
    if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") {
      return { kind: "unknown" };
    }
    const obj = res.json as Record<string, unknown>;
    const records = Array.isArray(obj.records)
      ? (obj.records as Array<Record<string, unknown>>)
      : [];
    if (page === 0 && records.length > 0 && u.createFloor !== undefined) {
      const firstOp = typeof records[0].op === "number" ? BigInt(records[0].op) : undefined;
      if (firstOp !== undefined && firstOp > u.createFloor) {
        // Retention window moved past the user's creation op; absence here cannot
        // prove the user was never deleted.
        return { kind: "unknown" };
      }
    }
    for (const rec of records) {
      sawAnyRecord = true;
      if (rec.group !== "users" || rec.kind !== "user_deleted") continue;
      if (rec.username !== u.username) continue;
      if (typeof rec.user_id === "number" && rec.user_id !== u.id) continue;
      if (
        u.createdAt !== undefined &&
        typeof rec.user_created_at === "number" &&
        rec.user_created_at !== u.createdAt
      ) {
        continue;
      }
      return {
        kind: "deleted",
        op: typeof rec.op === "number" ? BigInt(rec.op) : undefined,
      };
    }
    if (obj.has_more !== true || typeof obj.next !== "string" || obj.next.length === 0) {
      return sawAnyRecord ? { kind: "not_deleted" } : { kind: "unknown" };
    }
    url = `/metadata/changes?after=${encodeURIComponent(obj.next)}&limit=200`;
  }
  return { kind: "unknown" };
}

async function reconcilePendingDeletes(seedNode: string): Promise<void> {
  if (pendingDeletes.size === 0) return;
  let url = "/metadata/changes?from=earliest&limit=200";
  for (let page = 0; page < 25; page++) {
    const res = await apiReq(seedNode, "GET", url, undefined, 1200);
    if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") return;
    const obj = res.json as Record<string, unknown>;
    const records = Array.isArray(obj.records)
      ? (obj.records as Array<Record<string, unknown>>)
      : [];
    for (const rec of records) {
      if (rec.group !== "users" || rec.kind !== "user_deleted") continue;
      const username = typeof rec.username === "string" ? rec.username : "";
      const pending = pendingDeletes.get(username);
      if (!pending) continue;
      if (typeof rec.user_id === "number" && rec.user_id !== pending.id) continue;
      if (
        pending.createdAt !== undefined &&
        typeof rec.user_created_at === "number" &&
        rec.user_created_at !== pending.createdAt
      ) {
        continue;
      }
      pendingDeletes.delete(username);
      pending.deleteFloor = typeof rec.op === "number" ? BigInt(rec.op) : undefined;
      deletedUsers.set(username, pending);
      sdk.reachable("user_delete_reconciled");
    }
    if (pendingDeletes.size === 0) return;
    if (obj.has_more !== true || typeof obj.next !== "string" || obj.next.length === 0) return;
    url = `/metadata/changes?after=${encodeURIComponent(obj.next)}&limit=200`;
  }
}

function userMatchesRecord(u: TrackedUser, rec: Record<string, unknown>): boolean {
  if (rec.username !== u.username) return false;
  if (typeof rec.id === "number" && rec.id !== u.id) return false;
  if (u.createdAt !== undefined && typeof rec.created_at === "number" && rec.created_at !== u.createdAt) {
    return false;
  }
  return true;
}

async function probeLinearizableUserVisibility(
  workerId: number,
  u: TrackedUser,
  expected: "active" | "deleted"
): Promise<void> {
  for (const n of NODES) {
    const res = await apiReq(
      n,
      "GET",
      "/users?consistency=linearizable",
      undefined,
      1000,
      true,
      true,
      "manual"
    );
    if (!res.transportOk) continue;
    if (res.status === 307) {
      sdk.reachable("linearizable_user_probe_307");
      if (res.location && res.location.startsWith(`${n}/`)) {
        console.error(
          `driver[w${workerId}]: BUG linearizable_no_self_redirect node=${n} location=${res.location} view=${res.view ?? -1n}`
        );
        sdk.always("linearizable_no_self_redirect", false, {
          node: n,
          location: res.location.slice(0, 140),
          view: (res.view ?? -1n).toString(),
        });
        await sdk.flush();
      } else {
        sdk.always("linearizable_no_self_redirect", true);
      }
      continue;
    }
    if (res.status === 503) {
      sdk.reachable("linearizable_user_probe_503");
      continue;
    }
    if (res.status !== 200 || !Array.isArray(res.json)) continue;

    sdk.reachable("linearizable_user_probe_200");
    const found = (res.json as Array<Record<string, unknown>>).some((x) => userMatchesRecord(u, x));
    const ok = expected === "active" ? found : !found;
    if (!ok) {
      const floor = expected === "active" ? u.createFloor : u.deleteFloor;
      console.error(
        `driver[w${workerId}]: BUG linearizable_user_visibility expected=${expected} node=${n} view=${res.view ?? -1n} applied=${res.appliedOp ?? -1n} floor=${floor ?? -1n} user=${u.username} id=${u.id}`
      );
      sdk.always("linearizable_user_visibility", false, {
        expected,
        node: n,
        username: u.username,
        id: u.id,
        view: (res.view ?? -1n).toString(),
        appliedOp: (res.appliedOp ?? -1n).toString(),
        floor: (floor ?? -1n).toString(),
      });
      await sdk.flush();
      return;
    }
    sdk.always("linearizable_user_visibility", true);
  }
}

async function checkUserDurable(workerId: number, u: TrackedUser, seedNode: string): Promise<void> {
  const leader = await discoverConfirmedLeader(seedNode);
  if (!leader) return;
  const list = await apiReq(leader.url, "GET", "/users?consistency=linearizable", undefined, 1000);
  if (!list.transportOk || list.status !== 200 || !Array.isArray(list.json)) return;
  const found = (list.json as Array<Record<string, unknown>>).some((x) => userMatchesRecord(u, x));
  if (found) {
    sdk.always("user_durable", true);
    return;
  }

  // Suspected durability loss: bracket a fresh linearizable read on `leader`
  // with quorum-committed metadata barriers in a single unbroken view so a
  // partitioned/deposed primary cannot cause a false positive.
  const b1 = await confirmMetadataBarrier(leader.url);
  if (!b1) return;
  const selfLeader = await discoverConfirmedLeader(leader.url);
  if (!selfLeader || selfLeader.url !== leader.url || selfLeader.view !== b1.view) return;
  const list2 = await apiReq(leader.url, "GET", "/users?consistency=linearizable", undefined, 1500);
  const b2 = await confirmMetadataBarrier(leader.url);
  if (!b2 || b2.view !== b1.view) return;
  if (!list2.transportOk || list2.status !== 200 || !Array.isArray(list2.json)) return;
  if (list2.view !== undefined && list2.view !== b1.view) return;
  if (list2.appliedOp !== undefined && list2.appliedOp < b1.appliedOp) return;

  const found2 = (list2.json as Array<Record<string, unknown>>).some((x) => userMatchesRecord(u, x));
  if (!found2) {
    console.error(
      `driver[w${workerId}]: BUG user_durable node=${leader.url} view=${b1.view} applied=${list2.appliedOp ?? -1n} missingUser=${u.username} id=${u.id}`
    );
    sdk.always("user_durable", false, {
      node: leader.url,
      username: u.username,
      id: u.id,
      view: b1.view.toString(),
      appliedOp: (list2.appliedOp ?? -1n).toString(),
    });
    await sdk.flush();
    return;
  }
  sdk.always("user_durable", true);
}

async function checkDeletedUserNotResurrected(
  workerId: number,
  u: TrackedUser,
  seedNode: string
): Promise<void> {
  const leader = await discoverConfirmedLeader(seedNode);
  if (!leader) return;
  const login = await apiReq(
    leader.url,
    "POST",
    "/users/login",
    { username: u.username, password: u.password },
    1000,
    false
  );
  if (!login.transportOk) return;
  if (login.status === 400 && iggyErrorId(login) === 42) {
    if (
      u.deleteFloor === undefined ||
      login.appliedOp === undefined ||
      login.appliedOp >= u.deleteFloor
    ) {
      sdk.always("deleted_user_resurrected_on_leader", true);
    }
    return;
  }
  if (login.status !== 200) return;

  // Suspected resurrection: confirm `leader` is the quorum-backed primary in
  // one unbroken view using metadata barriers before and after a fresh probe.
  const b1 = await confirmMetadataBarrier(leader.url);
  if (!b1) return;
  const selfLeader = await discoverConfirmedLeader(leader.url);
  if (!selfLeader || selfLeader.url !== leader.url || selfLeader.view !== b1.view) return;
  const login2 = await apiReq(
    leader.url,
    "POST",
    "/users/login",
    { username: u.username, password: u.password },
    1500,
    false
  );
  const b2 = await confirmMetadataBarrier(leader.url);
  if (!b2 || b2.view !== b1.view) return;
  if (!login2.transportOk) return;
  if (login2.view !== undefined && login2.view !== b1.view) return;
  if (login2.appliedOp !== undefined && login2.appliedOp < b1.appliedOp) return;

  if (login2.status === 200) {
    console.error(
      `driver[w${workerId}]: BUG deleted_user_resurrected_on_leader node=${leader.url} view=${b1.view} applied=${login2.appliedOp ?? -1n} user=${u.username} id=${u.id}`
    );
    sdk.always("deleted_user_resurrected_on_leader", false, {
      node: leader.url,
      username: u.username,
      id: u.id,
      view: b1.view.toString(),
      appliedOp: (login2.appliedOp ?? -1n).toString(),
    });
    await sdk.flush();
  } else if (login2.status === 400 && iggyErrorId(login2) === 42) {
    sdk.always("deleted_user_resurrected_on_leader", true);
  }
}

async function auditUsers(workerId: number): Promise<void> {
  if (userBusy) return;
  userBusy = true;
  try {
    const seedNode = sdk.randomChoice(NODES);
    await reconcilePendingDeletes(seedNode);
    for (const u of activeUsers.values()) {
      await checkUserDurable(workerId, u, seedNode);
    }
    for (const u of deletedUsers.values()) {
      await checkDeletedUserNotResurrected(workerId, u, seedNode);
    }
  } finally {
    userBusy = false;
  }
}

async function opUserLifecycle(workerId: number): Promise<void> {
  if (userBusy) return;
  userBusy = true;
  try {
    const node = sdk.randomChoice(NODES);
    if (pendingDeletes.size > 0) {
      await reconcilePendingDeletes(node);
    }
    const pick = sdk.randomInt(4);
    if (pick === 0 && activeUsers.size < 4) {
      userSeq += 1;
      const username = `u_${userSeq}_${sdk.randomU32().toString(16).slice(0, 4)}`;
      const password = `pw_${userSeq}_secret`;
      const res = await apiReq(
        node,
        "POST",
        "/users",
        { username, password, status: "active", permissions: null },
        1200
      );
      if (res.transportOk && (res.status === 200 || res.status === 201) && res.json && typeof res.json === "object") {
        const obj = res.json as Record<string, unknown>;
        const id = Number(obj.id ?? -1);
        const createdAt = typeof obj.created_at === "number" ? obj.created_at : undefined;
        if (id > 0) {
          const created: TrackedUser = {
            id,
            username,
            password,
            createdAt,
            createFloor: res.appliedOp,
          };
          activeUsers.set(username, created);
          sdk.reachable("user_created");
          await probeLinearizableUserVisibility(workerId, created, "active");
        }
      }
    } else if (pick === 1 && activeUsers.size > 0) {
      const u = sdk.randomChoice(Array.from(activeUsers.values()));
      await probeLinearizableUserVisibility(workerId, u, "active");
      await checkUserDurable(workerId, u, node);
    } else if (pick === 2 && activeUsers.size > 0) {
      const u = sdk.randomChoice(Array.from(activeUsers.values()));
      // Delete by unique username (never numeric ID, which slab allocation reuses).
      const del = await apiReq(
        node,
        "DELETE",
        `/users/${encodeURIComponent(u.username)}`,
        undefined,
        1200
      );
      if (del.transportOk && (del.status === 200 || del.status === 204)) {
        activeUsers.delete(u.username);
        pendingDeletes.delete(u.username);
        u.deleteFloor = del.appliedOp;
        deletedUsers.set(u.username, u);
        sdk.reachable("user_deleted");
        await probeLinearizableUserVisibility(workerId, u, "deleted");
      } else if (del.transportOk && del.status === 503 && iggyErrorId(del) === 58) {
        // Proven transient rejection before consensus admission: user remains active.
      } else if (del.transportOk && del.status === 404) {
        // HTTP/1.1 clients (including Bun's fetch on keep-alive TCP RST) may
        // transparently retry an idempotent DELETE after the first attempt
        // already committed (204 lost to RST), returning 404 on the retry.
        // Reconcile against /metadata/changes before treating 404 as loss.
        const lookup = await findCommittedUserDeletion(node, u);
        if (lookup.kind === "deleted") {
          activeUsers.delete(u.username);
          pendingDeletes.delete(u.username);
          u.deleteFloor = lookup.op;
          deletedUsers.set(u.username, u);
          sdk.reachable("user_delete_404_reconciled");
          await probeLinearizableUserVisibility(workerId, u, "deleted");
        } else if (lookup.kind === "unknown") {
          activeUsers.delete(u.username);
          pendingDeletes.set(u.username, u);
          sdk.reachable("user_delete_ambiguous");
        } else {
          // Proven no committed user_deleted record: real durability loss candidate.
          await checkUserDurable(workerId, u, node);
        }
      } else {
        // Transport drop/reset/timeout or 502/504: detached DELETE may still
        // commit on the server. Move out of activeUsers into pendingDeletes so
        // it cannot false-positive `user_durable`, and reconcile via metadata log.
        activeUsers.delete(u.username);
        pendingDeletes.set(u.username, u);
        sdk.reachable("user_delete_ambiguous");
      }
    } else if (deletedUsers.size > 0) {
      const u = sdk.randomChoice(Array.from(deletedUsers.values()));
      await probeLinearizableUserVisibility(workerId, u, "deleted");
      await checkDeletedUserNotResurrected(workerId, u, node);
    }
  } finally {
    userBusy = false;
  }
}

async function opAuditMetadataChanges(workerId: number): Promise<void> {
  const node = sdk.randomChoice(NODES);
  const res = await apiReq(node, "GET", "/metadata/changes?from=earliest&limit=100", undefined, 1200);
  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }
  if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") return;
  const obj = res.json as Record<string, unknown>;
  const items = Array.isArray(obj.changes)
    ? (obj.changes as Array<Record<string, unknown>>)
    : Array.isArray(obj.records)
      ? (obj.records as Array<Record<string, unknown>>)
      : Array.isArray(obj.items)
        ? (obj.items as Array<Record<string, unknown>>)
        : [];
  if (items.length === 0) return;
  sdk.reachable("metadata_changes_nonempty");

  let prevOp = -1;
  for (const it of items) {
    const op = Number(it.op ?? it.metadata_op ?? it.sequence ?? -1);
    if (!Number.isFinite(op) || op < 0) continue;
    if (prevOp >= 0 && op <= prevOp) {
      console.error(`driver[w${workerId}]: BUG metadata_changes_monotonic node=${node} prevOp=${prevOp} got=${op}`);
      sdk.always("metadata_changes_monotonic", false, { node, prevOp, got: op });
      await sdk.flush();
      return;
    }
    prevOp = op;
    // Canonical fingerprint of the operation (excluding any volatile timestamps if present)
    const fp = JSON.stringify({
      op,
      kind: it.kind ?? it.type ?? it.operation ?? null,
      group: it.group ?? null,
      entity: it.entity ?? it.payload ?? it.data ?? null,
    });
    const prevFp = seenMetaOps.get(op);
    if (prevFp !== undefined && prevFp !== fp) {
      console.error(`driver[w${workerId}]: BUG metadata_changes_immutable node=${node} op=${op} prev=${prevFp.slice(0, 100)} got=${fp.slice(0, 100)}`);
      sdk.always("metadata_changes_immutable", false, { node, op, prev: prevFp.slice(0, 100), got: fp.slice(0, 100) });
      await sdk.flush();
      return;
    }
    seenMetaOps.set(op, fp);
  }
  sdk.always("metadata_changes_monotonic", true);
  sdk.always("metadata_changes_immutable", true);
}

type Action = () => Promise<void>;

const WORKLOAD_FEATURES = [
  "send_wal_ac",
  "seg_del",
  "auto_commit",
  "delete_offset",
  "ephem_stream",
  "user_lifecycle",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  if (workerId > 1) await Bun.sleep(workerId * 15);
  const opGuide = sdk.createOpGuide();
  while (true) {
    const weighted: Array<readonly [number, string]> = [];
    const handlers: Record<string, Action> = {};
    const addOp = (name: string, weight: number, fn: Action) => {
      weighted.push([weight, name]);
      handlers[name] = fn;
    };
    if (enabled.send_wal_ac) addOp("send_wal_ac", 2, () => opSendWalOrAc());
    if (enabled.seg_del) addOp("seg_del", 2, () => opSegDelCycle(workerId));
    if (enabled.auto_commit) addOp("auto_commit", 1, () => opAutoCommitCycle(workerId));
    if (enabled.delete_offset) addOp("delete_offset", 1, () => opDeleteConsumerOffsetCycle(workerId));
    if (enabled.ephem_stream) addOp("ephem_stream", 1, () => opEphemStreamCycle(workerId));
    if (enabled.user_lifecycle) addOp("user_lifecycle", 1, () => opUserLifecycle(workerId));
    addOp("audit_metadata_changes", 1, () => opAuditMetadataChanges(workerId));
    addOp("audit_wal", 1, () => auditSimpleTopic(workerId, TOPIC_WAL));
    addOp("audit_autocommit", 1, () => auditSimpleTopic(workerId, TOPIC_AUTOCOMMIT));

    const guided = opGuide.nextOp(Object.keys(handlers));
    const opName = guided ?? sdk.drawWeighted(sdk.applyOpWeights(weighted));
    sdk.op(opName);
    await handlers[opName]();
    await Bun.sleep(6);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn = Object.fromEntries(
    WORKLOAD_FEATURES.map((f) => [f, true])
  ) as Record<WorkloadFeature, boolean>;
  await Promise.all([workerLoop(1, allOn), workerLoop(2, allOn), workerLoop(3, allOn)]);
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
  });
  await Promise.all([workerLoop(1, features), workerLoop(2, features), workerLoop(3, features)]);
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      send_wal_ac: {
        weight: 2,
        apply: async (_ctx, s) => {
          await opSendWalOrAc();
          s.step += 1;
        },
      },
      seg_del: {
        weight: 2,
        apply: async (ctx, s) => {
          await opSegDelCycle(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      auto_commit: {
        weight: 1,
        apply: async (ctx, s) => {
          await opAutoCommitCycle(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      delete_offset: {
        weight: 1,
        apply: async (ctx, s) => {
          await opDeleteConsumerOffsetCycle(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      ephem_stream: {
        weight: 1,
        apply: async (ctx, s) => {
          await opEphemStreamCycle(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      user_lifecycle: {
        weight: 1,
        apply: async (ctx, s) => {
          await opUserLifecycle(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
    },
    invariants: {
      audit: {
        pauseFaults: true,
        check: async (ctx) => {
          const w = ctx.drawInt(1, 3);
          await opAuditMetadataChanges(w);
          await auditSimpleTopic(w, TOPIC_WAL);
          await auditSimpleTopic(w, TOPIC_AUTOCOMMIT);
          await auditUsers(w);
        },
      },
    },
  });
}
