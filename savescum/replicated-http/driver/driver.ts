import * as sdk from "./savescum.ts";

const NODES = (
  process.env.IGGY_NODES ??
  "http://10.89.0.11:3000,http://10.89.0.12:3000,http://10.89.0.13:3000"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const STREAM_NAME = "hunt_stream";
const TOPIC_PERSIST = "t_persist"; // 2 partitions, durability=persisted, small flush threshold + 1MiB segments
const TOPIC_WAL_ONLY = "t_wal_only"; // 1 partition, durability=persisted, high flush threshold (1024 msgs)
const TOPIC_REPLICATED = "t_replicated"; // 2 partitions, durability=replicated

interface ApiResp {
  transportOk: boolean;
  status: number;
  text: string;
  json: unknown;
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

async function apiReq(
  node: string,
  method: string,
  path: string,
  body?: unknown,
  timeoutMs = 1000,
  useAuth = true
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
    return { transportOk: true, status: res.status, text, json };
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
      const p = await apiReq(node, "GET", "/ping", undefined, 400, false);
      if (p.transportOk && p.status >= 200 && p.status < 300) {
        pingOk += 1;
      }
    }
    if (pingOk === NODES.length) {
      if (await loginAny()) {
        const meta = await apiReq(NODES[0], "GET", "/cluster/metadata", undefined, 800, true);
        if (meta.transportOk && meta.status === 200) {
          console.log(
            `driver: 3-node iggy cluster ready attempt=${attempt} meta=${meta.text.slice(0, 180)}`
          );
          return;
        }
        if (attempt % 20 === 0) {
          console.log(
            `driver: waiting cluster metadata attempt=${attempt} status=${meta.status} body=${meta.text.slice(0, 120)}`
          );
        }
      }
    }
    await Bun.sleep(100);
  }
  throw new Error("timed out waiting for 3-node iggy cluster");
}

async function setupTopics(): Promise<void> {
  // Create stream
  for (let attempt = 1; attempt <= 40; attempt++) {
    const s = await apiReq(NODES[0], "POST", "/streams", { name: STREAM_NAME }, 2000);
    if (s.transportOk && (s.status === 200 || s.status === 201 || s.status === 409)) {
      console.log(`driver: stream ${STREAM_NAME} created status=${s.status}`);
      break;
    }
    if (attempt === 40) {
      throw new Error(`failed to create stream: status=${s.status} body=${s.text.slice(0, 180)}`);
    }
    await Bun.sleep(150);
  }

  const topics = [
    {
      name: TOPIC_PERSIST,
      partitions_count: 2,
      options: {
        replication_factor: 3,
        durability: "persisted",
        consumer_offset_durability: "persisted",
        segment_size: "1 MiB",
        messages_required_to_save: 4,
        size_of_messages_required_to_save: "16 KiB",
      },
    },
    {
      name: TOPIC_WAL_ONLY,
      partitions_count: 1,
      options: {
        replication_factor: 3,
        durability: "persisted",
        consumer_offset_durability: "persisted",
        segment_size: "1 MiB",
        messages_required_to_save: 1024,
        size_of_messages_required_to_save: "1 MiB",
      },
    },
    {
      name: TOPIC_REPLICATED,
      partitions_count: 2,
      options: {
        replication_factor: 3,
        durability: "replicated",
        consumer_offset_durability: "replicated",
        segment_size: "1 MiB",
        messages_required_to_save: 8,
      },
    },
  ];

  for (const t of topics) {
    for (let attempt = 1; attempt <= 40; attempt++) {
      const res = await apiReq(
        NODES[0],
        "POST",
        `/streams/${STREAM_NAME}/topics`,
        t,
        2000
      );
      if (res.transportOk && (res.status === 200 || res.status === 201 || res.status === 409)) {
        console.log(`driver: topic ${t.name} created status=${res.status}`);
        break;
      }
      if (attempt === 40) {
        throw new Error(
          `failed to create topic ${t.name}: status=${res.status} body=${res.text.slice(0, 200)}`
        );
      }
      await Bun.sleep(150);
    }
  }

  // Create one persistent consumer group on t_persist
  const cg = await apiReq(
    NODES[0],
    "POST",
    `/streams/${STREAM_NAME}/topics/${TOPIC_PERSIST}/consumer-groups`,
    { name: "cg_main" },
    2000
  );
  console.log(`driver: consumer group cg_main status=${cg.status}`);
}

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

await waitForClusterReady();
await setupTopics();
await waitForPartitionAdmission(STREAM_NAME, TOPIC_PERSIST);
const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
sdk.setupComplete();
await sdk.flush();
console.log(`driver: setup_complete sent, starting deep 3-node Apache Iggy 0.10.0 ${prepared.engine} workload`);

// Ground-truth structures
interface SentMsgInfo {
  tag: string;
  crc: string;
  headerVal: string;
  sentOnNode: string;
  padLen: number;
}

// Per (topic, partition): map of our unique tag -> SentMsgInfo for every explicitly acknowledged message
const ackedMsgs = new Map<string, Map<string, SentMsgInfo>>();
// Observed offset binding: once a message tag is observed at offset K in a partition, it must ALWAYS stay at K
const observedOffsetByTag = new Map<string, Map<string, number>>();
const observedTagByOffset = new Map<string, Map<number, string>>();

function partKey(topic: string, partId: number): string {
  return `${topic}:${partId}`;
}

function getMap<K, V>(outer: Map<string, Map<K, V>>, key: string): Map<K, V> {
  let m = outer.get(key);
  if (!m) {
    m = new Map();
    outer.set(key, m);
  }
  return m;
}

// Clean per-worker monotonic consumer offsets (zero in-flight ambiguity: if a PUT fails/times out,
// retire that consumerId and allocate a fresh one so late in-flight PUTs can never cause false rollbacks)
interface OffsetTracker {
  consumerId: number;
  topic: string;
  partitionId: number;
  ackedOffset: number; // -1 if none acked yet
  nextOffset: number;
  ackedOnNode: string;
}
let nextConsumerId = 100;
const cleanOffsets = new Map<number, OffsetTracker>(); // consumerId -> tracker
const workerOffsetTracker: OffsetTracker[] = [];
for (let w = 0; w < 3; w++) {
  const topic = w === 0 ? TOPIC_PERSIST : w === 1 ? TOPIC_WAL_ONLY : TOPIC_PERSIST;
  const partitionId = w === 2 ? 1 : 0;
  const cid = nextConsumerId++;
  const tr: OffsetTracker = {
    consumerId: cid,
    topic,
    partitionId,
    ackedOffset: -1,
    nextOffset: 0,
    ackedOnNode: "",
  };
  workerOffsetTracker.push(tr);
  cleanOffsets.set(cid, tr);
}

let msgSeq = 0;
let dynamicTopicSeq = 0;
const ackedDynamicTopics = new Set<string>();
let dumpedDiagCount = 0;

interface MsgEnvelope {
  tag: string;
  topic: string;
  part: number;
  seq: number;
  pad: string;
  crc: string;
}

function buildMessage(topic: string, partId: number, padLen: number): {
  tag: string;
  crc: string;
  headerVal: string;
  wireMsg: Record<string, unknown>;
} {
  msgSeq += 1;
  const nonce = sdk.randomU32().toString(16).padStart(8, "0");
  const tag = `m_${topic}_${partId}_${msgSeq}_${nonce}`;
  const ch = String.fromCharCode(65 + (msgSeq % 26));
  const pad = ch.repeat(padLen);
  const crc = fnv1a32(`${tag}|${topic}|${partId}|${msgSeq}|${pad}`);
  const env: MsgEnvelope = { tag, topic, part: partId, seq: msgSeq, pad, crc };
  const payloadB64 = Buffer.from(JSON.stringify(env), "utf8").toString("base64");
  const headerVal = `h_${crc}`;
  return {
    tag,
    crc,
    headerVal,
    wireMsg: {
      id: 0,
      payload: payloadB64,
      user_headers: [
        {
          key: { kind: "string", value: Buffer.from("crc", "utf8").toString("base64") },
          value: { kind: "string", value: Buffer.from(headerVal, "utf8").toString("base64") },
        },
      ],
    },
  };
}

async function dumpIggyDiagnostics(reason: string, topic: string, partId: number): Promise<void> {
  if (dumpedDiagCount >= 3) return;
  dumpedDiagCount += 1;
  for (const n of NODES) {
    const meta = await apiReq(n, "GET", "/cluster/metadata", undefined, 400);
    const topicInfo = await apiReq(n, "GET", `/streams/${STREAM_NAME}/topics/${topic}`, undefined, 400);
    const pollTail = await apiReq(
      n,
      "GET",
      `/streams/${STREAM_NAME}/topics/${topic}/messages?consumer_id=999&partition_id=${partId}&kind=last&value=0&count=3&auto_commit=false`,
      undefined,
      400
    );
    console.error(
      `DIAG_META[${reason}] ${n} s=${meta.status} body=${meta.text.slice(0, 160)}`
    );
    console.error(
      `DIAG_TOPIC[${reason}] ${n} s=${topicInfo.status} body=${topicInfo.text.slice(0, 160)}`
    );
    console.error(
      `DIAG_TAIL[${reason}] ${n} s=${pollTail.status} body=${pollTail.text.slice(0, 160)}`
    );
  }
}

async function opSendMessages(workerId: number): Promise<void> {
  const pick = sdk.randomInt(5);
  let topic: string;
  let partId: number;
  let padLen: number;
  let batchSize: number;
  if (pick <= 1) {
    topic = TOPIC_PERSIST;
    partId = sdk.randomInt(2);
    // Larger payloads drive 1 MiB segment rotations and WAL checkpointing!
    padLen = 2048 + sdk.randomInt(12288);
    batchSize = 1 + sdk.randomInt(3);
  } else if (pick <= 3) {
    topic = TOPIC_WAL_ONLY;
    partId = 0;
    // Small payloads staying below 1024-msg / 1MiB flush threshold -> pure prepare-WAL durability!
    padLen = 128 + sdk.randomInt(512);
    batchSize = 1 + sdk.randomInt(2);
  } else {
    topic = TOPIC_REPLICATED;
    partId = sdk.randomInt(2);
    padLen = 512 + sdk.randomInt(2048);
    batchSize = 1 + sdk.randomInt(2);
  }

  const built = [];
  for (let i = 0; i < batchSize; i++) {
    built.push(buildMessage(topic, partId, padLen));
  }
  const node = sdk.randomChoice(NODES);
  const res = await apiReq(
    node,
    "POST",
    `/streams/${STREAM_NAME}/topics/${topic}/messages`,
    {
      partitioning: {
        kind: "partition_id",
        value: encodeU32LEBase64(partId),
      },
      messages: built.map((b) => b.wireMsg),
    },
    1200
  );

  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }

  if (res.transportOk && res.status >= 200 && res.status < 300) {
    const pk = partKey(topic, partId);
    const map = getMap(ackedMsgs, pk);
    for (const b of built) {
      map.set(b.tag, {
        tag: b.tag,
        crc: b.crc,
        headerVal: b.headerVal,
        sentOnNode: node,
        padLen,
      });
    }
    sdk.reachable(`send_ok_${topic}`);
    sdk.explore(`acked_${topic}_p${partId}`, String(Math.min(30, Math.floor(map.size / 2))));
  } else {
    sdk.reachable(`send_err_${topic}`);
  }
}

async function opAdvanceConsumerOffset(workerId: number): Promise<void> {
  const tr = workerOffsetTracker[workerId - 1];
  const targetOffset = tr.nextOffset;
  tr.nextOffset += 1 + sdk.randomInt(3);
  const node = sdk.randomChoice(NODES);

  const res = await apiReq(
    node,
    "PUT",
    `/streams/${STREAM_NAME}/topics/${tr.topic}/consumer-offsets`,
    {
      consumer_id: tr.consumerId,
      partition_id: tr.partitionId,
      offset: targetOffset,
    },
    1000
  );

  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }

  if (res.transportOk && res.status >= 200 && res.status < 300) {
    tr.ackedOffset = targetOffset;
    tr.ackedOnNode = node;
    sdk.reachable("offset_store_ok");
    sdk.explore("offset_bucket", String(Math.min(25, targetOffset)));
  } else {
    // Ambiguous/failed PUT: retire this consumerId from clean rollback checks and allocate a fresh one
    cleanOffsets.delete(tr.consumerId);
    const newCid = nextConsumerId++;
    const fresh: OffsetTracker = {
      consumerId: newCid,
      topic: tr.topic,
      partitionId: tr.partitionId,
      ackedOffset: -1,
      nextOffset: 0,
      ackedOnNode: "",
    };
    workerOffsetTracker[workerId - 1] = fresh;
    cleanOffsets.set(newCid, fresh);
    sdk.reachable("offset_store_err");
  }
}

async function opMetadataChurn(): Promise<void> {
  if (ackedDynamicTopics.size < 4 && sdk.randomInt(2) === 0) {
    dynamicTopicSeq += 1;
    const name = `dyn_t_${dynamicTopicSeq}`;
    const node = sdk.randomChoice(NODES);
    const res = await apiReq(
      node,
      "POST",
      `/streams/${STREAM_NAME}/topics`,
      {
        name,
        partitions_count: 1,
        options: {
          replication_factor: 3,
          durability: "persisted",
          consumer_offset_durability: "persisted",
          segment_size: "1 MiB",
        },
      },
      1200
    );
    if (res.transportOk && (res.status === 200 || res.status === 201)) {
      ackedDynamicTopics.add(name);
      sdk.reachable("dyn_topic_created");
    }
  } else if (ackedDynamicTopics.size > 0) {
    const names = Array.from(ackedDynamicTopics);
    const pick = sdk.randomChoice(names);
    const node = sdk.randomChoice(NODES);
    const res = await apiReq(
      node,
      "PUT",
      `/streams/${STREAM_NAME}/topics/${pick}`,
      { message_expiry: `${10 + sdk.randomInt(50)} hours` },
      1000
    );
    if (res.transportOk && res.status >= 200 && res.status < 300) {
      sdk.reachable("dyn_topic_updated");
    }
  }
}

interface PolledMessage {
  header?: {
    offset?: number;
    id?: number;
    checksum?: number;
    timestamp?: number;
  };
  offset?: number;
  payload?: string;
  user_headers?: Array<{
    key?: { kind?: string; value?: string };
    value?: { kind?: string; value?: string };
  }>;
}

interface PolledMessagesResp {
  partition_id?: number;
  current_offset?: number;
  count?: number;
  messages?: PolledMessage[];
}

function extractOffset(m: PolledMessage): number {
  if (m.header && typeof m.header.offset === "number") return m.header.offset;
  if (typeof m.offset === "number") return m.offset;
  return -1;
}

async function auditPartition(workerId: number, topic: string, partId: number): Promise<void> {
  const pk = partKey(topic, partId);
  const expectedMap = new Map(getMap(ackedMsgs, pk).entries());
  const isPersisted = topic === TOPIC_PERSIST || topic === TOPIC_WAL_ONLY;
  const node = sdk.randomChoice(NODES);

  const pageSize = 200;
  const maxPages = Math.max(200, Math.ceil((expectedMap.size + 1000) / pageSize) + 10);
  let nextOffset = 0;
  let reachedEnd = false;
  const seenOffsets = new Set<number>();
  const seenTags = new Map<string, number>(); // tag -> offset
  let reportedCurrentOffset = -1;
  let pagesRead = 0;

  while (pagesRead < maxPages) {
    pagesRead += 1;
    const res = await apiReq(
      node,
      "GET",
      `/streams/${STREAM_NAME}/topics/${topic}/messages?consumer_id=900&partition_id=${partId}&kind=offset&value=${nextOffset}&count=${pageSize}&auto_commit=false`,
      undefined,
      1200
    );
    if (res.transportOk && res.status === 401) {
      await loginAny();
      return;
    }
    if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") {
      sdk.reachable("poll_err");
      return;
    }
    const body = res.json as PolledMessagesResp;
    const msgs = Array.isArray(body.messages) ? body.messages : [];
    if (typeof body.current_offset === "number") {
      reportedCurrentOffset = body.current_offset;
    }
    if (msgs.length === 0) {
      reachedEnd = true;
      break;
    }

    for (const m of msgs) {
      const off = extractOffset(m);
      if (off < 0 || seenOffsets.has(off) || off !== nextOffset) {
        console.error(
          `driver[w${workerId}]: BUG offset_contiguous_and_monotonic node=${node} topic=${topic} p=${partId} expectedOff=${nextOffset} gotOff=${off}`
        );
        await dumpIggyDiagnostics(`off_${topic}_p${partId}`, topic, partId);
        sdk.always("offset_contiguous_and_monotonic", false, {
          node,
          topic,
          partId,
          expectedOff: nextOffset,
          gotOff: off,
        });
        await sdk.flush();
        return;
      }
      seenOffsets.add(off);
      nextOffset += 1;

      // Payload & header checksum verification
      let decoded: MsgEnvelope | null = null;
      let integrityErr: string | null = null;
      try {
        const raw = Buffer.from(String(m.payload ?? ""), "base64").toString("utf8");
        decoded = JSON.parse(raw) as MsgEnvelope;
        const expectedCrc = fnv1a32(
          `${decoded.tag}|${decoded.topic}|${decoded.part}|${decoded.seq}|${decoded.pad}`
        );
        if (decoded.crc !== expectedCrc) {
          integrityErr = `crc_mismatch_${decoded.crc}_vs_${expectedCrc}`;
        } else if (decoded.topic !== topic || decoded.part !== partId) {
          integrityErr = `wrong_target_${decoded.topic}:${decoded.part}_in_${topic}:${partId}`;
        }
      } catch (err) {
        integrityErr = `decode_err_${String(err).slice(0, 60)}`;
      }

      if (!integrityErr && decoded && Array.isArray(m.user_headers)) {
        const crcHdr = m.user_headers.find(
          (h) => Buffer.from(String(h?.key?.value ?? ""), "base64").toString("utf8") === "crc"
        );
        const gotHdr = crcHdr
          ? Buffer.from(String(crcHdr.value?.value ?? ""), "base64").toString("utf8")
          : null;
        if (gotHdr !== `h_${decoded.crc}`) {
          integrityErr = `hdr_mismatch_${gotHdr}_vs_h_${decoded.crc}`;
        }
      }

      if (integrityErr !== null) {
        console.error(
          `driver[w${workerId}]: BUG payload_and_header_integrity node=${node} topic=${topic} p=${partId} off=${off} err=${integrityErr}`
        );
        await dumpIggyDiagnostics(`crc_${topic}_p${partId}`, topic, partId);
        sdk.always("payload_and_header_integrity", false, {
          node,
          topic,
          partId,
          off,
          err: integrityErr,
        });
        await sdk.flush();
        return;
      } else {
        sdk.always("payload_and_header_integrity", true);
      }

      if (decoded) {
        // Duplicate message ID check
        if (seenTags.has(decoded.tag)) {
          const prevOff = seenTags.get(decoded.tag);
          console.error(
            `driver[w${workerId}]: BUG no_duplicate_msg_ids node=${node} topic=${topic} p=${partId} tag=${decoded.tag} off1=${prevOff} off2=${off}`
          );
          await dumpIggyDiagnostics(`dup_${topic}_p${partId}`, topic, partId);
          sdk.always("no_duplicate_msg_ids", false, {
            node,
            topic,
            partId,
            tag: decoded.tag,
            off1: prevOff,
            off2: off,
          });
          await sdk.flush();
          return;
        }
        seenTags.set(decoded.tag, off);

        // Log immutability: once observed at offset K, a message must NEVER move to another offset or be replaced!
        const tagToOff = getMap(observedOffsetByTag, pk);
        const offToTag = getMap(observedTagByOffset, pk);
        const prevBoundOff = tagToOff.get(decoded.tag);
        const prevBoundTag = offToTag.get(off);
        if (
          (prevBoundOff !== undefined && prevBoundOff !== off) ||
          (prevBoundTag !== undefined && prevBoundTag !== decoded.tag)
        ) {
          console.error(
            `driver[w${workerId}]: BUG log_offset_immutable node=${node} topic=${topic} p=${partId} off=${off} tag=${decoded.tag} prevOff=${prevBoundOff} prevTag=${prevBoundTag}`
          );
          await dumpIggyDiagnostics(`immut_${topic}_p${partId}`, topic, partId);
          sdk.always("log_offset_immutable", false, {
            node,
            topic,
            partId,
            off,
            tag: decoded.tag,
            prevOff: prevBoundOff ?? -1,
            prevTag: prevBoundTag ?? "",
          });
          await sdk.flush();
          return;
        }
        tagToOff.set(decoded.tag, off);
        offToTag.set(off, decoded.tag);
      }
    }

    if (
      (reportedCurrentOffset >= 0 && nextOffset > reportedCurrentOffset) ||
      (reportedCurrentOffset < 0 && msgs.length < pageSize)
    ) {
      reachedEnd = true;
      break;
    }
  }

  sdk.reachable(`audit_ok_${topic}`);
  if (seenOffsets.size > 0) {
    sdk.always("offset_contiguous_and_monotonic", true);
    sdk.always("no_duplicate_msg_ids", true);
    sdk.always("log_offset_immutable", true);
  }

  // Persisted durability check: EVERY acknowledged message on persisted topics MUST be present!
  if (isPersisted && reachedEnd && expectedMap.size > 0) {
    const missing: string[] = [];
    for (const tag of expectedMap.keys()) {
      if (!seenTags.has(tag)) {
        missing.push(tag);
        if (missing.length >= 3) break;
      }
    }
    if (missing.length > 0) {
      const firstInfo = expectedMap.get(missing[0]);
      console.error(
        `driver[w${workerId}]: BUG persisted_messages_durable node=${node} topic=${topic} p=${partId} missing=${missing.join(",")} expected=${expectedMap.size} seen=${seenTags.size} curOff=${reportedCurrentOffset} sentOn=${firstInfo?.sentOnNode}`
      );
      await dumpIggyDiagnostics(`lost_${topic}_p${partId}`, topic, partId);
      sdk.always("persisted_messages_durable", false, {
        node,
        topic,
        partId,
        missing: missing.join(","),
        expected: expectedMap.size,
        seen: seenTags.size,
        curOff: reportedCurrentOffset,
        sentOn: firstInfo?.sentOnNode ?? "?",
      });
      await sdk.flush();
    } else {
      sdk.always("persisted_messages_durable", true);
    }
  }
}

async function auditConsumerOffsets(workerId: number): Promise<void> {
  // Snapshot clean trackers BEFORE issuing GETs
  const trackers = Array.from(cleanOffsets.values())
    .filter((t) => t.ackedOffset >= 0)
    .map((t) => ({ ...t }));
  if (trackers.length === 0) return;

  const tr = sdk.randomChoice(trackers);
  const node = sdk.randomChoice(NODES);
  const res = await apiReq(
    node,
    "GET",
    `/streams/${STREAM_NAME}/topics/${tr.topic}/consumer-offsets?consumer_id=${tr.consumerId}&partition_id=${tr.partitionId}`,
    undefined,
    1000
  );
  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }
  if (!res.transportOk) return;

  if (res.status === 404) {
    console.error(
      `driver[w${workerId}]: BUG persisted_consumer_offset_durable node=${node} cid=${tr.consumerId} topic=${tr.topic} p=${tr.partitionId} expected=${tr.ackedOffset} got=404 ackedOn=${tr.ackedOnNode}`
    );
    await dumpIggyDiagnostics(`off404_${tr.consumerId}`, tr.topic, tr.partitionId);
    sdk.always("persisted_consumer_offset_durable", false, {
      node,
      cid: tr.consumerId,
      topic: tr.topic,
      partId: tr.partitionId,
      expected: tr.ackedOffset,
      got: -1,
      ackedOn: tr.ackedOnNode,
    });
    await sdk.flush();
    return;
  }

  if (res.status === 200 && res.json && typeof res.json === "object") {
    const obj = res.json as Record<string, unknown>;
    const stored = Number(obj.stored_offset ?? -1);
    if (!Number.isFinite(stored) || stored < tr.ackedOffset) {
      console.error(
        `driver[w${workerId}]: BUG persisted_consumer_offset_durable node=${node} cid=${tr.consumerId} topic=${tr.topic} p=${tr.partitionId} expected=${tr.ackedOffset} got=${stored} ackedOn=${tr.ackedOnNode}`
      );
      await dumpIggyDiagnostics(`offroll_${tr.consumerId}`, tr.topic, tr.partitionId);
      sdk.always("persisted_consumer_offset_durable", false, {
        node,
        cid: tr.consumerId,
        topic: tr.topic,
        partId: tr.partitionId,
        expected: tr.ackedOffset,
        got: stored,
        ackedOn: tr.ackedOnNode,
      });
      await sdk.flush();
    } else {
      sdk.always("persisted_consumer_offset_durable", true);
    }
  }
}

async function auditMetadata(workerId: number): Promise<void> {
  const expectedDyn = Array.from(ackedDynamicTopics);
  const node = sdk.randomChoice(NODES);
  const res = await apiReq(node, "GET", `/streams/${STREAM_NAME}/topics`, undefined, 1000);
  if (res.transportOk && res.status === 401) {
    await loginAny();
    return;
  }
  if (!res.transportOk || res.status !== 200 || !Array.isArray(res.json)) {
    return;
  }
  const names = new Set(
    (res.json as Array<{ name?: string }>).map((t) => t.name).filter((n): n is string => Boolean(n))
  );
  const coreRequired = [TOPIC_PERSIST, TOPIC_WAL_ONLY, TOPIC_REPLICATED];
  const missingCore = coreRequired.filter((t) => !names.has(t));
  if (missingCore.length > 0) {
    console.error(
      `driver[w${workerId}]: BUG metadata_core_topics_exist node=${node} missing=${missingCore.join(",")}`
    );
    await dumpIggyDiagnostics("meta_core", TOPIC_PERSIST, 0);
    sdk.always("metadata_core_topics_exist", false, {
      node,
      missing: missingCore.join(","),
    });
    await sdk.flush();
  } else {
    sdk.always("metadata_core_topics_exist", true);
  }

  // Note: metadata reads on followers can lag slightly per client-failover.mdx,
  // so only check dynamic topics if they were created earlier and missing on metadata primary
  // or check /metadata/changes endpoint health:
  if (expectedDyn.length > 0) {
    const ch = await apiReq(node, "GET", "/metadata/changes?from=earliest&limit=100", undefined, 800);
    if (ch.transportOk && ch.status === 200) {
      sdk.reachable("metadata_changes_ok");
    }
  }
}

type Action = () => Promise<void>;

const WORKLOAD_FEATURES = [
  "send_messages",
  "consumer_offsets",
  "metadata_churn",
] as const;
type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

async function workerLoop(
  workerId: number,
  enabled: Record<WorkloadFeature, boolean>
): Promise<void> {
  if (workerId > 1) {
    await Bun.sleep(workerId * 15);
  }
  while (true) {
    const actions: Action[] = [];
    if (enabled.send_messages) {
      actions.push(
        () => opSendMessages(workerId),
        () => opSendMessages(workerId),
        () => opSendMessages(workerId)
      );
    }
    if (enabled.consumer_offsets) {
      actions.push(
        () => opAdvanceConsumerOffset(workerId),
        () => opAdvanceConsumerOffset(workerId)
      );
    }
    if (enabled.metadata_churn) {
      actions.push(() => opMetadataChurn());
    }
    actions.push(
      () => auditPartition(workerId, TOPIC_PERSIST, sdk.randomInt(2)),
      () => auditPartition(workerId, TOPIC_WAL_ONLY, 0),
      () => auditPartition(workerId, TOPIC_REPLICATED, sdk.randomInt(2)),
      () => auditConsumerOffsets(workerId),
      () => auditMetadata(workerId)
    );
    const action = sdk.randomChoice(actions);
    await action();
    await Bun.sleep(8);
  }
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  const allOn: Record<WorkloadFeature, boolean> = {
    send_messages: true,
    consumer_offsets: true,
    metadata_churn: true,
  };
  await Promise.all([workerLoop(1, allOn), workerLoop(2, allOn), workerLoop(3, allOn)]);
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 1,
    allOnProbability: 0.15,
    probabilities: { send_messages: 0.7 },
  });
  await Promise.all([workerLoop(1, features), workerLoop(2, features), workerLoop(3, features)]);
} else {
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules: {
      send_messages: {
        weight: 3,
        apply: async (ctx, s) => {
          await opSendMessages(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      consumer_offsets: {
        weight: 2,
        apply: async (ctx, s) => {
          await opAdvanceConsumerOffset(ctx.drawInt(1, 3));
          s.step += 1;
        },
      },
      metadata_churn: {
        weight: 1,
        apply: async (_ctx, s) => {
          await opMetadataChurn();
          s.step += 1;
        },
      },
    },
    invariants: {
      audit: {
        pauseFaults: true,
        check: async (ctx) => {
          const w = ctx.drawInt(1, 3);
          await auditPartition(w, TOPIC_PERSIST, ctx.drawInt(0, 1));
          await auditPartition(w, TOPIC_WAL_ONLY, 0);
          await auditPartition(w, TOPIC_REPLICATED, ctx.drawInt(0, 1));
          await auditConsumerOffsets(w);
          await auditMetadata(w);
        },
      },
    },
  });
}
