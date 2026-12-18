import {
  Checkpoint,
  Client,
  CompressionAlgorithm,
  DeserializeError,
  Durability,
  HeaderKeyFactory,
  HeaderValue,
  LaneBlockedError,
  OperationUncertainError,
  PartitionResizePolicy,
  Partitioning,
  PollingStrategy,
  ProtocolFrameError,
  ResponseError,
} from "apache-iggy";
import * as sdk from "./savescum.ts";

const HTTP_NODES = (
  process.env.IGGY_HTTP_NODES ??
  "http://10.89.0.11:3000,http://10.89.0.12:3000,http://10.89.0.13:3000"
)
  .split(",")
  .map((s) => s.trim().replace(/\/+$/, ""))
  .filter(Boolean);

const TCP_SEEDS = (
  process.env.IGGY_TCP_SEEDS ??
  "10.89.0.11:8090,10.89.0.12:8090,10.89.0.13:8090"
)
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const STREAM = "s_nightmare";
const SECRET_STREAM = "s_secret";
const EPHEM_STREAM = "s_ephem";

const T_CG = "t_cg";
const T_SCALE = "t_scale";
const T_MIXED = "t_mixed";
const T_WAL = "t_wal";
const T_XFER = "t_xfer";
const T_META = "t_meta";
const T_REPL = "t_repl";

const CG_PRIMARY = "cg_primary";
const CG_FENCE = "cg_fence";
const CG_AUTO = "cg_auto";

// --- Fast deterministic CRC32 for payload integrity ---
const CRC_TABLE = new Uint32Array(256);
for (let i = 0; i < 256; i++) {
  let c = i;
  for (let j = 0; j < 8; j++) {
    c = (c & 1) !== 0 ? 0xedb88320 ^ (c >>> 1) : c >>> 1;
  }
  CRC_TABLE[i] = c >>> 0;
}
function crc32Hex(str: string): string {
  let c = 0xffffffff;
  for (let i = 0; i < str.length; i++) {
    c = CRC_TABLE[(c ^ str.charCodeAt(i)) & 0xff] ^ (c >>> 8);
  }
  return ((c ^ 0xffffffff) >>> 0).toString(16).padStart(8, "0");
}

function encodeU32LEBase64(val: number): string {
  const buf = Buffer.alloc(4);
  buf.writeUInt32LE(val >>> 0, 0);
  return buf.toString("base64");
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

// --- Payload codec (shared across TCP & HTTP) ---
interface DecodedPayload {
  tag: string;
  topic: string;
  seq: number;
  proto: string;
  epoch: number;
  padLen: number;
  crc: string;
}

let msgSeq = 1;
let msgIdCounter = 1000n;

function buildPayload(
  topic: string,
  proto: "tcp" | "http",
  epoch: number,
  padLen: number
): { tag: string; seq: number; id: bigint; crc: string; payloadStr: string; payloadB64: string } {
  const seq = msgSeq++;
  const id = msgIdCounter++;
  const nonce = sdk.randomU32().toString(16).padStart(8, "0");
  const tag = `m_${topic}_${epoch}_${seq}_${nonce}`;
  const ch = String.fromCharCode(65 + (seq % 26));
  const pad = padLen > 0 ? ch.repeat(padLen) : "";
  const sample = padLen <= 128 ? pad : `${pad.slice(0, 64)}:${pad.slice(-64)}`;
  const crc = crc32Hex(`${tag}|${topic}|${proto}|${epoch}|${seq}|${padLen}|${sample}`);
  const payloadStr = JSON.stringify({ tag, topic, proto, epoch, seq, padLen, pad, crc });
  const payloadB64 = Buffer.from(payloadStr, "utf8").toString("base64");
  return { tag, seq, id, crc, payloadStr, payloadB64 };
}

function decodePayload(raw: string | Buffer): { ok: true; data: DecodedPayload } | { ok: false; reason: string } {
  try {
    const str = typeof raw === "string" ? raw : raw.toString("utf8");
    const obj = JSON.parse(str) as Record<string, unknown>;
    if (
      typeof obj.tag !== "string" ||
      typeof obj.topic !== "string" ||
      typeof obj.proto !== "string" ||
      typeof obj.epoch !== "number" ||
      typeof obj.seq !== "number" ||
      typeof obj.padLen !== "number" ||
      typeof obj.pad !== "string" ||
      typeof obj.crc !== "string"
    ) {
      return { ok: false, reason: "missing_fields" };
    }
    if (obj.pad.length !== obj.padLen) {
      return { ok: false, reason: `pad_len_${obj.pad.length}_vs_${obj.padLen}` };
    }
    const sample = obj.padLen <= 128 ? obj.pad : `${obj.pad.slice(0, 64)}:${obj.pad.slice(-64)}`;
    const expCrc = crc32Hex(`${obj.tag}|${obj.topic}|${obj.proto}|${obj.epoch}|${obj.seq}|${obj.padLen}|${sample}`);
    if (obj.crc !== expCrc) {
      return { ok: false, reason: `crc_${obj.crc}_vs_${expCrc}` };
    }
    return {
      ok: true,
      data: {
        tag: obj.tag,
        topic: obj.topic,
        seq: obj.seq,
        proto: obj.proto,
        epoch: obj.epoch,
        padLen: obj.padLen,
        crc: obj.crc,
      },
    };
  } catch (e) {
    return { ok: false, reason: `json_${String(e).slice(0, 50)}` };
  }
}

// --- HTTP client with global no_http_500 invariant ---
interface ApiResp {
  transportOk: boolean;
  status: number;
  text: string;
  json: unknown;
}

let rootAccessToken = "";

async function apiReq(
  node: string,
  method: string,
  path: string,
  body?: unknown,
  opts?: { timeoutMs?: number; token?: string | null; check500?: boolean }
): Promise<ApiResp> {
  const timeoutMs = opts?.timeoutMs ?? 1200;
  const token = opts?.token === undefined ? rootAccessToken : opts.token;
  const check500 = opts?.check500 ?? true;
  try {
    const headers: Record<string, string> = {};
    if (body !== undefined) headers["content-type"] = "application/json";
    if (token) headers["authorization"] = `Bearer ${token}`;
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
    if (check500 && res.status >= 500 && res.status !== 502 && res.status !== 503 && res.status !== 504) {
      console.error(`[nightmare] BUG no_http_500 node=${node} ${method} ${path} status=${res.status} body=${text.slice(0, 200)}`);
      sdk.always("no_http_500", false, {
        node,
        method,
        path: path.slice(0, 100),
        status: res.status,
        body: text.slice(0, 180),
      });
      await sdk.flush();
    } else if (check500 && res.status >= 200 && res.status < 300) {
      sdk.always("no_http_500", true);
    }
    return { transportOk: true, status: res.status, text, json };
  } catch (err) {
    return { transportOk: false, status: 0, text: String(err).slice(0, 120), json: null };
  }
}

function extractJwt(json: unknown): string | null {
  if (!json || typeof json !== "object") return null;
  const obj = json as Record<string, unknown>;
  const at = obj.access_token as Record<string, unknown> | string | undefined;
  if (typeof at === "string" && at.length > 0) return at;
  if (at && typeof at === "object" && typeof at.token === "string" && at.token.length > 0) return at.token;
  return null;
}

async function loginHttp(node: string, username: string, password: string, check500 = true): Promise<{ resp: ApiResp; token: string | null }> {
  const resp = await apiReq(
    node,
    "POST",
    "/users/login",
    { username, password },
    { timeoutMs: 1200, token: null, check500 }
  );
  const token = resp.transportOk && resp.status === 200 ? extractJwt(resp.json) : null;
  return { resp, token };
}

async function loginRootAny(): Promise<boolean> {
  for (const node of HTTP_NODES) {
    const { token } = await loginHttp(node, "iggy", "iggy", false);
    if (token) {
      rootAccessToken = token;
      return true;
    }
  }
  return false;
}

async function resolveMetadataLeader(): Promise<string | null> {
  const probe = sdk.drawChoice(HTTP_NODES);
  const meta = await apiReq(probe, "GET", "/cluster/metadata", undefined, { timeoutMs: 800 });
  if (meta.transportOk && meta.status === 401) {
    await loginRootAny();
    return null;
  }
  if (!meta.transportOk || meta.status !== 200 || !meta.json || typeof meta.json !== "object") {
    return null;
  }
  const nodesArr = (meta.json as Record<string, unknown>).nodes;
  if (!Array.isArray(nodesArr)) return null;
  const ldr = (nodesArr as Array<Record<string, unknown>>).find((n) => n.role === "leader");
  if (!ldr || typeof ldr.ip !== "string") return null;
  const port =
    ldr.ports && typeof ldr.ports === "object" && typeof (ldr.ports as Record<string, unknown>).http === "number"
      ? (ldr.ports as Record<string, unknown>).http
      : 3000;
  return `http://${ldr.ip}:${String(port)}`;
}

// --- TCP client factory & protocol error check ---
function makeTcpClient(seedIdx: number, username = "iggy", password = "iggy"): Client {
  const [host, portStr] = TCP_SEEDS[seedIdx % TCP_SEEDS.length].split(":");
  return new Client({
    transport: "TCP",
    options: { host, port: Number(portStr) },
    credentials: { username, password },
    reconnect: { enabled: true, interval: 150, maxRetries: 12 },
    heartbeatInterval: 800,
    maxPendingOperations: 64,
  });
}

async function checkTcpProto(where: string, err: unknown): Promise<void> {
  if (err instanceof DeserializeError || err instanceof ProtocolFrameError) {
    console.error(`[nightmare] BUG no_tcp_protocol_corruption where=${where} name=${err.name} msg=${err.message}`);
    sdk.always("no_tcp_protocol_corruption", false, {
      where,
      name: err.name,
      msg: err.message.slice(0, 200),
    });
    await sdk.flush();
  }
}

async function handleTcpErr(client: Client, where: string, err: unknown): Promise<boolean> {
  await checkTcpProto(where, err);
  if (err instanceof OperationUncertainError && err.operationId !== undefined) {
    sdk.reachable("tcp_op_uncertain");
    try {
      await client.resolveOperation(err.operationId, { deadline: Date.now() + 2000 });
      sdk.reachable("tcp_op_resolved");
      return true;
    } catch {
      await client.abandonOperation(err.operationId).catch(() => {});
      return false;
    }
  }
  if (err instanceof LaneBlockedError) {
    await client.abandonOperation(err.operationId).catch(() => {});
  }
  return false;
}

interface HttpPolledMessage {
  header?: { offset?: number; id?: number };
  offset?: number;
  payload?: string;
  user_headers?: Array<{
    key?: { kind?: string; value?: string };
    value?: { kind?: string; value?: string };
  }>;
}

function extractHttpOffset(m: HttpPolledMessage): number {
  if (m.header && typeof m.header.offset === "number") return m.header.offset;
  if (typeof m.offset === "number") return m.offset;
  return -1;
}

// ============================================================================
// Shared clients & setup state
// ============================================================================
const tcpAdmin = makeTcpClient(0);
const tcpWriterA = makeTcpClient(1);
const tcpWriterB = makeTcpClient(2);
const tcpAuditor = makeTcpClient(0);
const cgMembers: Client[] = [makeTcpClient(0), makeTcpClient(1), makeTcpClient(2)];
const cgMonoClient = makeTcpClient(1);
const cgAutoClient = makeTcpClient(2);
const cgFenceA = makeTcpClient(0);
const cgFenceB = makeTcpClient(1);

let nightmareStreamId = 0;
let secretStreamId = 0;
let ephemStreamId = 0;
let cgPrimaryId = 0;
let cgFenceId = 0;
let cgMonoId = 0;
let cgAutoId = 0;
let cgMonoSeq = 1;
let roUserId = 0;
let dynRbacUserId = 0;
let ephemRbacUserId = 0;

const RO_USER = "u_ro_fixed";
const RO_PASS = "ro_secret_pass_1";
const DYN_RBAC_USER = "u_dyn_rbac";
const DYN_RBAC_PASS = "dyn_rbac_pass_1";
const EPHEM_RBAC_USER = "u_ephem_rbac";
const EPHEM_RBAC_PASS = "ephem_rbac_pass_1";

async function waitForClusterReady(): Promise<void> {
  console.log(`[nightmare] waiting for ${HTTP_NODES.length} iggy nodes`);
  for (let attempt = 1; attempt <= 300; attempt++) {
    let pingOk = 0;
    for (const node of HTTP_NODES) {
      const p = await apiReq(node, "GET", "/ping", undefined, { timeoutMs: 400, token: null, check500: false });
      if (p.transportOk && p.status >= 200 && p.status < 300) pingOk += 1;
    }
    if (pingOk === HTTP_NODES.length && (await loginRootAny())) {
      const meta = await apiReq(HTTP_NODES[0], "GET", "/cluster/metadata", undefined, { timeoutMs: 800, check500: false });
      if (meta.transportOk && meta.status === 200) {
        try {
          const tcpMeta = await tcpAdmin.cluster.getClusterMetadata();
          if (tcpMeta?.nodes?.length === HTTP_NODES.length) {
            await tcpAdmin.stream.list();
            console.log(`[nightmare] 3-node cluster ready (HTTP+TCP) attempt=${attempt}`);
            return;
          }
        } catch (err) {
          if (attempt === 1 || attempt % 20 === 0) {
            console.error(`[nightmare] tcp readiness check failed attempt=${attempt}: ${String(err)}`);
          }
        }
      }
    }
    await sleep(150);
  }
  throw new Error("timed out waiting for 3-node iggy cluster");
}

function makeNoGlobalPerms() {
  return {
    manage_servers: false,
    read_servers: false,
    manage_users: false,
    read_users: false,
    manage_streams: false,
    read_streams: false,
    manage_topics: false,
    read_topics: false,
    poll_messages: false,
    send_messages: false,
  };
}

function makeStreamReadOnlyPerms(streamId: number) {
  return {
    global: makeNoGlobalPerms(),
    streams: {
      [String(streamId)]: {
        manage_stream: false,
        read_stream: false,
        manage_topics: false,
        read_topics: true,
        poll_messages: true,
        send_messages: false,
      },
    },
  };
}

async function createUserHttp(username: string, password: string, permissions: unknown): Promise<number> {
  for (let attempt = 1; attempt <= 30; attempt++) {
    const res = await apiReq(
      HTTP_NODES[0],
      "POST",
      "/users",
      { username, password, status: "active", permissions },
      { timeoutMs: 2000, check500: false }
    );
    if (res.transportOk && (res.status === 200 || res.status === 201) && res.json && typeof res.json === "object") {
      const id = Number((res.json as Record<string, unknown>).id ?? 0);
      if (id > 0) return id;
    }
    await sleep(150);
  }
  throw new Error(`failed to create user ${username}`);
}

async function retrySetup<T>(label: string, fn: () => Promise<T>, maxAttempts = 3): Promise<T> {
  let lastErr: unknown;
  for (let attempt = 1; attempt <= maxAttempts; attempt++) {
    try {
      return await fn();
    } catch (err) {
      lastErr = err;
      console.warn(`[nightmare] setup retry ${label} attempt=${attempt}/${maxAttempts}: ${String(err).slice(0, 200)}`);
      await sleep(250);
    }
  }
  throw lastErr;
}

async function setupAll(): Promise<void> {
  await waitForClusterReady();

  const sMain = await tcpAdmin.stream.create({ name: STREAM });
  nightmareStreamId = sMain.id;
  const sSec = await tcpAdmin.stream.create({ name: SECRET_STREAM });
  secretStreamId = sSec.id;
  const sEph = await tcpAdmin.stream.create({ name: EPHEM_STREAM });
  ephemStreamId = sEph.id;

  // Topics on s_nightmare
  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_CG,
    partitionCount: 4,
    replicationFactor: 3,
    compressionAlgorithm: CompressionAlgorithm.Gzip,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_SCALE,
    partitionCount: 3,
    replicationFactor: 3,
    partitionResizePolicy: PartitionResizePolicy.Mutable,
    compressionAlgorithm: CompressionAlgorithm.None,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_MIXED,
    partitionCount: 2,
    replicationFactor: 3,
    compressionAlgorithm: CompressionAlgorithm.Gzip,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_WAL,
    partitionCount: 1,
    replicationFactor: 3,
    compressionAlgorithm: CompressionAlgorithm.None,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 1024,
    sizeOfMessagesRequiredToSave: 1024n * 1024n,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_XFER,
    partitionCount: 1,
    replicationFactor: 3,
    compressionAlgorithm: CompressionAlgorithm.None,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
    preallocateSegments: true,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_META,
    partitionCount: 1,
    replicationFactor: 3,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
  });

  await tcpAdmin.topic.create({
    streamId: STREAM,
    name: T_REPL,
    partitionCount: 2,
    replicationFactor: 3,
    durability: Durability.Replicated,
    consumerOffsetDurability: Durability.Replicated,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 8,
  });

  // Secret stream topic + seed secret message
  await tcpAdmin.topic.create({
    streamId: SECRET_STREAM,
    name: "t_secret",
    partitionCount: 1,
    replicationFactor: 3,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 1,
  });
  console.log("[nightmare] setup: topics created, seeding t_secret");
  const secMsg = buildPayload("t_secret", "tcp", 0, 64);
  try {
    await retrySetup(
      "seed_secret",
      () =>
        tcpAdmin.message.send({
          streamId: SECRET_STREAM,
          topicId: "t_secret",
          partition: Partitioning.PartitionId(0),
          messages: [{ id: secMsg.id, payload: secMsg.payloadStr }],
        }),
      1
    );
  } catch (err) {
    const httpResults: string[] = [];
    for (const node of HTTP_NODES) {
      const r = await apiReq(
        node,
        "POST",
        `/streams/${SECRET_STREAM}/topics/t_secret/messages`,
        {
          partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
          messages: [{ id: Number(secMsg.id), payload: secMsg.payloadB64 }],
        },
        { timeoutMs: 4000, check500: false }
      );
      httpResults.push(`${node.slice(-11)}=${r.status}:${r.text.slice(0, 80)}`);
    }
    const meta = await apiReq(HTTP_NODES[0], "GET", "/cluster/metadata", undefined, { timeoutMs: 2000, check500: false });
    const topicInfo = await apiReq(HTTP_NODES[0], "GET", `/streams/${SECRET_STREAM}/topics/t_secret`, undefined, { timeoutMs: 2000, check500: false });
    const diag = `seed_secret_diag tcpErr=${String(err).slice(0, 120)} http=[${httpResults.join("; ")}] topic=${topicInfo.status}:${topicInfo.text.slice(0, 180)} meta=${meta.status}:${meta.text.slice(0, 180)}`;
    console.error(`[nightmare] ${diag}`);
    throw new Error(diag);
  }
  console.log("[nightmare] setup: seed_secret ok");

  // Ephemeral stream initial topic
  await tcpAdmin.topic.create({
    streamId: EPHEM_STREAM,
    name: "t0",
    partitionCount: 1,
    replicationFactor: 3,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 1,
  });

  // Consumer groups on T_CG
  const g1 = await tcpAdmin.group.create({ streamId: STREAM, topicId: T_CG, name: CG_PRIMARY });
  cgPrimaryId = g1.id;
  const g2 = await tcpAdmin.group.create({ streamId: STREAM, topicId: T_CG, name: CG_FENCE });
  cgFenceId = g2.id;
  const g3 = await tcpAdmin.group.create({ streamId: STREAM, topicId: T_CG, name: `cg_mono_${cgMonoSeq}` });
  cgMonoId = g3.id;
  const g4 = await tcpAdmin.group.create({ streamId: STREAM, topicId: T_CG, name: CG_AUTO });
  cgAutoId = g4.id;

  // Join initial members so rebalancing, mono offset, and autocommit work immediately
  await retrySetup("join_cg0", () => cgMembers[0].group.join({ streamId: STREAM, topicId: T_CG, groupId: cgPrimaryId }));
  await retrySetup("join_cg1", () => cgMembers[1].group.join({ streamId: STREAM, topicId: T_CG, groupId: cgPrimaryId }));
  await retrySetup("join_mono", () => cgMonoClient.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgMonoId }));
  await retrySetup("join_auto", () => cgAutoClient.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgAutoId }));

  // RBAC test users
  roUserId = await createUserHttp(RO_USER, RO_PASS, makeStreamReadOnlyPerms(nightmareStreamId));
  dynRbacUserId = await createUserHttp(DYN_RBAC_USER, DYN_RBAC_PASS, makeStreamReadOnlyPerms(nightmareStreamId));
  ephemRbacUserId = await createUserHttp(EPHEM_RBAC_USER, EPHEM_RBAC_PASS, makeStreamReadOnlyPerms(ephemStreamId));

  // Seed initial messages in T_CG, T_SCALE (p0 + p2), T_MIXED, T_WAL, T_XFER, T_REPL
  for (let p = 0; p < 4; p++) {
    const b1 = buildPayload(T_CG, "tcp", 0, 256);
    const b2 = buildPayload(T_CG, "tcp", 0, 256);
    await retrySetup(`seed_cg_p${p}`, () =>
      tcpWriterA.message.send({
        streamId: STREAM,
        topicId: T_CG,
        partition: Partitioning.PartitionId(p),
        messages: [
          { id: b1.id, payload: b1.payloadStr },
          { id: b2.id, payload: b2.payloadStr },
        ],
      })
    );
  }
  await sendScaleP0(2);
  // Seed partition 2 of T_SCALE and capture its initial checkpoint so partition_stale_checkpoint_fenced triggers fast
  const p2Seed = buildPayload(T_SCALE, "tcp", scaleEpoch, 256);
  await retrySetup("seed_scale_p2", () =>
    tcpWriterB.message.send({
      streamId: STREAM,
      topicId: T_SCALE,
      partition: Partitioning.PartitionId(2),
      messages: [{ id: p2Seed.id, payload: p2Seed.payloadStr }],
    })
  );
  scaleActivePartTags.set(2, new Set([p2Seed.tag]));
  const p2Poll = await retrySetup("poll_scale_p2", () =>
    tcpAuditor.message.poll({
      streamId: STREAM,
      topicId: T_SCALE,
      consumer: { kind: 1, id: 702 },
      partitionId: 2,
      strategy: PollingStrategy.First,
      options: { count: 4, maxWait: 0 },
    })
  );
  const p2Cp = p2Poll.checkpoint();
  if (p2Cp) scaleActivePartCp.set(2, p2Cp);

  await sendMixedTcp(0, 2);
  await sendMixedTcp(1, 2);
  await sendWal(2);
  await sendXferBurst(2);

  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
  console.log(
    `[nightmare] setup complete engine=${prepared.engine} streamId=${nightmareStreamId} secretId=${secretStreamId} ephemId=${ephemStreamId} cgIds=${cgPrimaryId},${cgFenceId},${cgMonoId},${cgAutoId} users=${roUserId},${dynRbacUserId},${ephemRbacUserId}`
  );
  sdk.setupComplete();
  await sdk.flush();
  return prepared;
}

// ============================================================================
// Track 0: Multi-Member Consumer Groups, Rebalancing & Stale Checkpoint Fencing
// ============================================================================
const cgJoined = [true, true, false];
let cgBusy = false;
let cgMonoBusy = false;
let cgMonoAcked = -1n;
let cgMonoNext = 0n;
let cgAutoBusy = false;
let offDelBusy = false;
let offDelSeq = 0;
let offDelActiveCid: number | null = null;
const deletedOffsetCids: number[] = [];

let cgFenceBusy = false;
let cgFenceAJoined = false;
let cgFenceBJoined = false;
let cgFenceStage: "init" | "captured" | "left" | "handover" = "init";
let cgFenceCheckpoint: Checkpoint | null = null;

let cgEphemBusy = false;
let cgEphemSeq = 0;
let cgEphemName = "";
let cgEphemId = 0;
let cgEphemStage: "none" | "created" | "offset_stored" | "deleted" = "none";

async function trackConsumerGroups(): Promise<void> {
  const action = sdk.drawWeighted([
    [22, "produce_and_poll"],
    [20, "rebalance_and_audit"],
    [18, "mono_offset"],
    [15, "auto_commit"],
    [15, "fence_cycle"],
    [10, "ephem_group"],
  ] as const);

  if (action === "produce_and_poll") {
    const mode = sdk.drawInt(0, 3);
    const p = sdk.drawInt(0, 3);
    const padLen = sdk.drawInt(128, 2048);
    const b = buildPayload(T_CG, mode === 3 ? "http" : "tcp", 0, padLen);
    if (mode === 3) {
      const node = sdk.drawChoice(HTTP_NODES);
      const res = await apiReq(node, "POST", `/streams/${STREAM}/topics/${T_CG}/messages`, {
        partitioning: { kind: "partition_id", value: encodeU32LEBase64(p) },
        messages: [{ id: 0, payload: b.payloadB64 }],
      });
      if (res.transportOk && res.status === 401) await loginRootAny();
      if (res.transportOk && res.status >= 200 && res.status < 300) sdk.reachable("cg_http_produce_ok");
    } else {
      const partitioning =
        mode === 0
          ? Partitioning.PartitionId(p)
          : mode === 1
            ? Partitioning.MessageKey(`k_${sdk.drawInt(0, 15)}`)
            : Partitioning.Balanced;
      try {
        await tcpWriterA.message.send({
          streamId: STREAM,
          topicId: T_CG,
          partition: partitioning,
          messages: [{ id: b.id, payload: b.payloadStr }],
        });
        sdk.reachable("cg_tcp_produce_ok");
      } catch (err) {
        await handleTcpErr(tcpWriterA, "cg_send", err);
      }
    }

    // Have a joined member poll using consumer group auto-assigned partition + autocommit
    const memberIdx = sdk.drawInt(0, 2);
    if (cgJoined[memberIdx]) {
      const member = cgMembers[memberIdx];
      try {
        const polled = await member.message.poll({
          streamId: STREAM,
          topicId: T_CG,
          consumer: { kind: 2, id: cgPrimaryId },
          partitionId: null,
          pollingStrategy: sdk.drawBool(0.6) ? PollingStrategy.Next : PollingStrategy.Last,
          count: 4,
          autocommit: sdk.drawBool(0.5),
        });
        for (const m of polled.messages) {
          const dec = decodePayload(m.payload);
          if (!dec.ok || dec.data.topic !== T_CG) {
            sdk.always("cg_msg_integrity", false, {
              member: memberIdx,
              part: polled.partitionId,
              off: m.headers.offset.toString(),
              reason: dec.ok ? `topic_${dec.data.topic}` : dec.reason,
            });
            await sdk.flush();
            return;
          }
        }
        if (polled.messages.length > 0) {
          sdk.always("cg_msg_integrity", true);
          sdk.reachable("cg_poll_ok");
        }
      } catch (err) {
        await handleTcpErr(member, "cg_poll", err);
      }
    }
    return;
  }

  if (action === "rebalance_and_audit") {
    if (cgBusy) return;
    cgBusy = true;
    try {
      const idx = sdk.drawInt(0, 2);
      const member = cgMembers[idx];
      if (sdk.drawBool(0.5)) {
        if (cgJoined[idx]) {
          try {
            await member.group.leave({ streamId: STREAM, topicId: T_CG, groupId: cgPrimaryId });
            cgJoined[idx] = false;
            sdk.reachable("cg_member_left");
          } catch (err) {
            await handleTcpErr(member, "cg_leave", err);
          }
        } else {
          try {
            await member.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgPrimaryId });
            cgJoined[idx] = true;
            sdk.reachable("cg_member_joined");
          } catch (err) {
            await handleTcpErr(member, "cg_join", err);
          }
        }
      }

      // Audit group durability & non-overlapping partition assignment on metadata leader
      const leader = await resolveMetadataLeader();
      if (!leader) return;
      const gRes = await apiReq(leader, "GET", `/streams/${STREAM}/topics/${T_CG}/consumer-groups/${CG_PRIMARY}`);
      if (gRes.transportOk && gRes.status === 401) {
        await loginRootAny();
        return;
      }
      if (!gRes.transportOk) return;
      if (gRes.status === 404) {
        console.error(`[nightmare] BUG cg_group_durable leader=${leader} group=${CG_PRIMARY} got=404`);
        sdk.always("cg_group_durable", false, { leader, group: CG_PRIMARY, status: 404 });
        await sdk.flush();
        return;
      }
      if (gRes.status === 200 && gRes.json && typeof gRes.json === "object") {
        sdk.always("cg_group_durable", true);
        const obj = gRes.json as {
          partitions_count?: number;
          members_count?: number;
          members?: Array<{ id?: number; partitions_count?: number; partitions?: number[] }>;
        };
        const members = Array.isArray(obj.members) ? obj.members : [];
        const seenPartOwner = new Map<number, number>();
        for (const m of members) {
          const parts = Array.isArray(m.partitions) ? m.partitions : [];
          if (typeof m.partitions_count === "number" && m.partitions_count !== parts.length) {
            sdk.always("cg_partition_no_split_ownership", false, {
              leader,
              reason: "member_count_mismatch",
              memberId: m.id,
              declared: m.partitions_count,
              actual: parts.length,
            });
            await sdk.flush();
            return;
          }
          for (const pid of parts) {
            if (pid < 0 || pid >= 4) {
              sdk.always("cg_partition_no_split_ownership", false, {
                leader,
                reason: "pid_out_of_range",
                memberId: m.id,
                pid,
              });
              await sdk.flush();
              return;
            }
            const prevOwner = seenPartOwner.get(pid);
            if (prevOwner !== undefined) {
              console.error(`[nightmare] BUG cg_partition_no_split_ownership pid=${pid} owners=${prevOwner},${m.id}`);
              sdk.always("cg_partition_no_split_ownership", false, {
                leader,
                reason: "duplicate_owner",
                pid,
                owner1: prevOwner,
                owner2: m.id,
              });
              await sdk.flush();
              return;
            }
            seenPartOwner.set(pid, m.id ?? -1);
          }
        }
        sdk.always("cg_partition_no_split_ownership", true);
        sdk.explore("cg_members", String(members.length));
      }
    } finally {
      cgBusy = false;
    }
    return;
  }

  if (action === "mono_offset") {
    if (cgMonoBusy) return;
    cgMonoBusy = true;
    try {
      if (sdk.drawBool(0.55) || cgMonoAcked < 0n) {
        const target = cgMonoNext;
        cgMonoNext += BigInt(1 + sdk.drawInt(0, 3));
        try {
          const ok = await cgMonoClient.offset.store({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgMonoId },
            partitionId: 0,
            offset: target,
          });
          if (ok) {
            cgMonoAcked = target;
            sdk.reachable("cg_mono_store_ok");
            sdk.maximize("cg_mono_offset", Number(target));
          }
        } catch (err) {
          await handleTcpErr(cgMonoClient, "cg_mono_store", err);
          // Re-join or allocate a fresh monotonic group so a late commit never causes a false rollback
          if (err instanceof ResponseError && (err.errorCode === 5006 || err.errorCode === 5009)) {
            await cgMonoClient.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgMonoId }).catch(() => {});
          } else {
            cgMonoSeq += 1;
            try {
              const fresh = await tcpAdmin.group.create({
                streamId: STREAM,
                topicId: T_CG,
                name: `cg_mono_${cgMonoSeq}`,
              });
              await cgMonoClient.group.join({ streamId: STREAM, topicId: T_CG, groupId: fresh.id });
              cgMonoId = fresh.id;
              cgMonoAcked = -1n;
              cgMonoNext = 0n;
            } catch {
              // retry next tick
            }
          }
        }
      } else {
        try {
          const got = await cgMonoClient.offset.get({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgMonoId },
            partitionId: 0,
          });
          if (got === null || got.storedOffset < cgMonoAcked) {
            console.error(
              `[nightmare] BUG cg_offset_monotonic_and_durable cg=${cgMonoId} exp>=${cgMonoAcked} got=${got ? got.storedOffset : "null"}`
            );
            sdk.always("cg_offset_monotonic_and_durable", false, {
              cgId: cgMonoId,
              expectedMin: cgMonoAcked.toString(),
              got: got ? got.storedOffset.toString() : "null",
            });
            await sdk.flush();
          } else {
            sdk.always("cg_offset_monotonic_and_durable", true);
            sdk.reachable("cg_mono_get_ok");
          }
        } catch (err) {
          await handleTcpErr(cgMonoClient, "cg_mono_get", err);
        }
      }
    } finally {
      cgMonoBusy = false;
    }
    return;
  }

  if (action === "auto_commit") {
    // 1. Exercise async auto-commit path (admit/merge/discard_queued_auto_commits) under faults
    //    (Iggy docs explicitly state auto_commit does not wait for quorum commit before replying.)
    if (!cgAutoBusy) {
      cgAutoBusy = true;
      try {
        const polled = await cgAutoClient.message.poll({
          streamId: STREAM,
          topicId: T_CG,
          consumer: { kind: 2, id: cgAutoId },
          partitionId: null,
          pollingStrategy: PollingStrategy.Next,
          count: 2,
          autocommit: true,
        });
        if (polled.messages.length > 0) {
          sdk.reachable("cg_auto_commit_ok");
        }
      } catch (err) {
        if (err instanceof ResponseError && (err.errorCode === 5006 || err.errorCode === 5009)) {
          await cgAutoClient.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgAutoId }).catch(() => {});
        } else {
          await handleTcpErr(cgAutoClient, "cg_auto_poll", err);
        }
      } finally {
        cgAutoBusy = false;
      }
    }

    // 2. Sync consumer-offset delete non-resurrection under power_loss/view changes
    if (offDelBusy) return;
    offDelBusy = true;
    try {
      if (offDelActiveCid === null) {
        const cid = 750 + ++offDelSeq;
        try {
          await tcpAdmin.offset.store({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 1, id: cid },
            partitionId: 0,
            offset: BigInt(offDelSeq),
          });
          offDelActiveCid = cid;
          sdk.reachable("offset_del_stored");
        } catch (err) {
          await handleTcpErr(tcpAdmin, "offset_del_store", err);
        }
      } else {
        const cid = offDelActiveCid;
        // Clear BEFORE deleting so an uncertain delete never re-stores to this consumer ID
        offDelActiveCid = null;
        try {
          await tcpAdmin.offset.delete({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 1, id: cid },
            partitionId: 0,
          });
          deletedOffsetCids.push(cid);
          if (deletedOffsetCids.length > 8) deletedOffsetCids.shift();
          sdk.reachable("offset_deleted");
        } catch (err) {
          await handleTcpErr(tcpAdmin, "offset_del_delete", err);
        }
      }

      if (deletedOffsetCids.length > 0) {
        const deadCid = sdk.drawChoice(deletedOffsetCids);
        try {
          const got = await tcpAuditor.offset.get({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 1, id: deadCid },
            partitionId: 0,
          });
          if (got !== null) {
            console.error(
              `[nightmare] BUG offset_delete_no_resurrect cid=${deadCid} leakedOff=${got.storedOffset}`
            );
            sdk.always("offset_delete_no_resurrect", false, {
              cid: deadCid,
              leakedOff: got.storedOffset.toString(),
            });
            await sdk.flush();
          } else {
            sdk.always("offset_delete_no_resurrect", true);
          }
        } catch (err) {
          await handleTcpErr(tcpAuditor, "offset_del_audit", err);
        }
      }
    } finally {
      offDelBusy = false;
    }
    return;
  }

  if (action === "fence_cycle") {
    if (cgFenceBusy) return;
    cgFenceBusy = true;
    try {
      if (cgFenceStage === "init") {
        try {
          if (!cgFenceAJoined) {
            await cgFenceA.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgFenceId });
            cgFenceAJoined = true;
          }
          // PollPartition overload requires an explicit partitionId (sole member cgFenceA owns all partitions including 0)
          const polled = await cgFenceA.message.poll({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgFenceId },
            partitionId: 0,
            strategy: PollingStrategy.First,
            options: { count: 2, maxWait: 0 },
          });
          const cp = polled.checkpoint();
          if (cp) {
            // Also exercise explicit storePosition with a valid checkpoint before leaving
            await cgFenceA.offset
              .storePosition({
                streamId: STREAM,
                topicId: T_CG,
                consumer: { kind: 2, id: cgFenceId },
                checkpoint: cp,
              })
              .then(() => sdk.reachable("cg_store_position_ok"))
              .catch(() => {});
            cgFenceCheckpoint = cp;
            cgFenceStage = "captured";
            sdk.reachable("cg_fence_captured");
          }
        } catch (err) {
          if (err instanceof ResponseError && (err.errorCode === 5006 || err.errorCode === 5009)) {
            cgFenceAJoined = false;
          }
          await handleTcpErr(cgFenceA, "cg_fence_init", err);
        }
      } else if (cgFenceStage === "captured") {
        try {
          await cgFenceA.group.leave({ streamId: STREAM, topicId: T_CG, groupId: cgFenceId });
          cgFenceAJoined = false;
          cgFenceStage = "left";
          sdk.reachable("cg_fence_left");
        } catch (err) {
          await handleTcpErr(cgFenceA, "cg_fence_leave", err);
        }
      } else if (cgFenceStage === "left") {
        // Wait for cgFenceB to join and actually poll partition 0, proving CompleteConsumerGroupRevocation finished
        // and cgFenceB now owns partition 0 at a strictly higher owner_generation.
        try {
          if (!cgFenceBJoined) {
            await cgFenceB.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgFenceId });
            cgFenceBJoined = true;
          }
          const bPolled = await cgFenceB.message.poll({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgFenceId },
            partitionId: 0,
            strategy: PollingStrategy.First,
            options: { count: 1, maxWait: 0 },
          });
          if (bPolled.messages.length > 0) {
            cgFenceStage = "handover";
            sdk.reachable("cg_fence_handover_ok");
          }
        } catch (err) {
          if (err instanceof ResponseError && (err.errorCode === 5006 || err.errorCode === 5009)) {
            cgFenceBJoined = false;
          }
          await handleTcpErr(cgFenceB, "cg_fence_handover", err);
        }
      } else if (cgFenceStage === "handover" && cgFenceCheckpoint) {
        const staleCp = cgFenceCheckpoint;
        try {
          await cgFenceA.offset.storePosition({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgFenceId },
            checkpoint: staleCp,
          });
          console.error(
            `[nightmare] BUG cg_stale_checkpoint_fenced cg=${cgFenceId} part=${staleCp.partitionId} off=${staleCp.offset}`
          );
          sdk.always("cg_stale_checkpoint_fenced", false, {
            cgId: cgFenceId,
            part: staleCp.partitionId,
            off: staleCp.offset.toString(),
          });
          await sdk.flush();
          cgFenceCheckpoint = null;
          cgFenceStage = "init";
        } catch (err) {
          if (err instanceof ResponseError) {
            sdk.always("cg_stale_checkpoint_fenced", true);
            sdk.reachable("cg_fence_rejected");
            cgFenceCheckpoint = null;
            cgFenceStage = "init";
            await cgFenceB.group.leave({ streamId: STREAM, topicId: T_CG, groupId: cgFenceId }).catch(() => {});
            cgFenceBJoined = false;
          } else {
            await handleTcpErr(cgFenceA, "cg_fence_store", err);
          }
        }
      }
    } finally {
      cgFenceBusy = false;
    }
    return;
  }

  if (action === "ephem_group") {
    if (cgEphemBusy) return;
    cgEphemBusy = true;
    try {
      if (cgEphemStage === "none") {
        cgEphemSeq += 1;
        cgEphemName = `cg_ephem_${cgEphemSeq % 3}`;
        try {
          const g = await tcpAdmin.group.create({ streamId: STREAM, topicId: T_CG, name: cgEphemName });
          cgEphemId = g.id;
          cgEphemStage = "created";
          sdk.reachable("cg_ephem_created");
        } catch (err) {
          await handleTcpErr(tcpAdmin, "cg_ephem_create", err);
        }
      } else if (cgEphemStage === "created") {
        try {
          // Verify freshly recreated group does NOT inherit offsets from a previous deleted incarnation
          const prev = await tcpAdmin.offset.get({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgEphemId },
            partitionId: 0,
          });
          if (prev !== null) {
            console.error(
              `[nightmare] BUG cg_recreate_offset_isolated name=${cgEphemName} id=${cgEphemId} leakedOff=${prev.storedOffset}`
            );
            sdk.always("cg_recreate_offset_isolated", false, {
              name: cgEphemName,
              id: cgEphemId,
              leakedOff: prev.storedOffset.toString(),
            });
            await sdk.flush();
          } else {
            sdk.always("cg_recreate_offset_isolated", true);
          }
          await tcpAdmin.group.join({ streamId: STREAM, topicId: T_CG, groupId: cgEphemId });
          await tcpAdmin.offset.store({
            streamId: STREAM,
            topicId: T_CG,
            consumer: { kind: 2, id: cgEphemId },
            partitionId: 0,
            offset: 11n,
          });
          await tcpAdmin.group.leave({ streamId: STREAM, topicId: T_CG, groupId: cgEphemId }).catch(() => {});
          cgEphemStage = "offset_stored";
        } catch (err) {
          await handleTcpErr(tcpAdmin, "cg_ephem_store", err);
        }
      } else if (cgEphemStage === "offset_stored") {
        try {
          await tcpAdmin.group.delete({ streamId: STREAM, topicId: T_CG, groupId: cgEphemName });
          cgEphemStage = "deleted";
          sdk.reachable("cg_ephem_deleted");
        } catch (err) {
          await handleTcpErr(tcpAdmin, "cg_ephem_delete", err);
        }
      } else if (cgEphemStage === "deleted") {
        const leader = await resolveMetadataLeader();
        if (!leader) return;
        const chk = await apiReq(leader, "GET", `/streams/${STREAM}/topics/${T_CG}/consumer-groups/${cgEphemName}`);
        if (chk.transportOk && chk.status === 200) {
          console.error(`[nightmare] BUG cg_delete_no_resurrect leader=${leader} name=${cgEphemName}`);
          sdk.always("cg_delete_no_resurrect", false, { leader, name: cgEphemName });
          await sdk.flush();
        } else if (chk.transportOk && chk.status === 404) {
          sdk.always("cg_delete_no_resurrect", true);
          cgEphemStage = "none";
        }
      }
    } finally {
      cgEphemBusy = false;
    }
  }
}

// ============================================================================
// Track 1: Dynamic Partition Scaling & Partition Incarnation Fencing
// ============================================================================
let scaleBusy = false;
let scalePartCount = 3;
let scaleEpoch = 1;
const scaleP0Acked = new Map<string, bigint>(); // tag -> confirmed offset
const scaleP0ObsTagByOff = new Map<bigint, string>();
const scaleDeletedPartTags = new Map<number, Set<string>>(); // pid -> tags from deleted incarnations
const scaleActivePartTags = new Map<number, Set<string>>(); // pid -> tags written in current incarnation
const scaleActivePartCp = new Map<number, Checkpoint>(); // pid -> checkpoint from current incarnation
const scaleStalePartCp = new Map<number, Checkpoint>(); // pid -> checkpoint from deleted incarnation

async function sendScaleP0(count: number): Promise<void> {
  const items = Array.from({ length: count }, () => buildPayload(T_SCALE, "tcp", 0, 256 + sdk.drawInt(0, 512)));
  try {
    const res = await tcpWriterA.message.send({
      streamId: STREAM,
      topicId: T_SCALE,
      partition: Partitioning.PartitionId(0),
      messages: items.map((it) => ({ id: it.id, payload: it.payloadStr })),
    });
    if (res.confirmations.length > 0) {
      const base = res.confirmations[0].baseOffset;
      for (let i = 0; i < items.length; i++) {
        const off = base + BigInt(i);
        const prev = scaleP0ObsTagByOff.get(off);
        if (prev !== undefined && prev !== items[i].tag) {
          sdk.always("scale_p0_immutable", false, { where: "send", off: off.toString(), prev, got: items[i].tag });
          await sdk.flush();
        }
        scaleP0ObsTagByOff.set(off, items[i].tag);
        scaleP0Acked.set(items[i].tag, off);
      }
      sdk.reachable("scale_p0_send_ok");
    }
  } catch (err) {
    await handleTcpErr(tcpWriterA, "scale_p0_send", err);
  }
}

async function trackPartitionScaling(): Promise<void> {
  if (scaleBusy) return;
  scaleBusy = true;
  try {
    const action = sdk.drawWeighted([
      [25, "send_p0"],
      [25, "audit_p0"],
      [20, "write_hi"],
      [15, "scale_down"],
      [15, "scale_up_and_verify"],
    ] as const);

    if (action === "send_p0") {
      await sendScaleP0(1 + sdk.drawInt(0, 2));
      return;
    }

    if (action === "audit_p0") {
      const expected = new Map(scaleP0Acked.entries());
      const pageSize = 200;
      const maxPages = Math.max(200, Math.ceil((expected.size + 1000) / pageSize) + 10);
      let nextOff = 0n;
      let reachedEnd = false;
      const seenTags = new Set<string>();
      for (let page = 0; page < maxPages; page++) {
        let polled;
        try {
          polled = await tcpAuditor.message.poll({
            streamId: STREAM,
            topicId: T_SCALE,
            consumer: { kind: 1, id: 701 },
            partitionId: 0,
            pollingStrategy: PollingStrategy.Offset(nextOff),
            count: pageSize,
            autocommit: false,
          });
        } catch (err) {
          await handleTcpErr(tcpAuditor, "scale_p0_poll", err);
          return;
        }
        if (polled.messages.length === 0) {
          reachedEnd = true;
          break;
        }
        for (const m of polled.messages) {
          const off = m.headers.offset;
          if (off !== nextOff) {
            sdk.always("scale_p0_contiguous", false, { exp: nextOff.toString(), got: off.toString() });
            await sdk.flush();
            return;
          }
          nextOff += 1n;
          const dec = decodePayload(m.payload);
          if (!dec.ok || dec.data.topic !== T_SCALE) {
            sdk.always("scale_payload_integrity", false, { pid: 0, off: off.toString(), reason: dec.ok ? "topic" : dec.reason });
            await sdk.flush();
            return;
          }
          const prev = scaleP0ObsTagByOff.get(off);
          if (prev !== undefined && prev !== dec.data.tag) {
            sdk.always("scale_p0_immutable", false, { where: "poll", off: off.toString(), prev, got: dec.data.tag });
            await sdk.flush();
            return;
          }
          scaleP0ObsTagByOff.set(off, dec.data.tag);
          seenTags.add(dec.data.tag);
        }
        if (nextOff > polled.currentOffset) {
          reachedEnd = true;
          break;
        }
      }
      if (seenTags.size > 0) {
        sdk.always("scale_p0_contiguous", true);
        sdk.always("scale_p0_immutable", true);
        sdk.always("scale_payload_integrity", true);
      }
      if (reachedEnd && expected.size > 0) {
        for (const [tag, expOff] of expected.entries()) {
          if (!seenTags.has(tag)) {
            console.error(`[nightmare] BUG scale_p0_durable missing=${tag} expOff=${expOff} seen=${seenTags.size}`);
            sdk.always("scale_p0_durable", false, { missing: tag, expOff: expOff.toString(), expected: expected.size, seen: seenTags.size });
            await sdk.flush();
            return;
          }
        }
        sdk.always("scale_p0_durable", true);
      }
      return;
    }

    if (action === "write_hi" && scalePartCount >= 2) {
      const hiPid = scalePartCount - 1;
      const b = buildPayload(T_SCALE, "tcp", scaleEpoch, 256);
      try {
        await tcpWriterB.message.send({
          streamId: STREAM,
          topicId: T_SCALE,
          partition: Partitioning.PartitionId(hiPid),
          messages: [{ id: b.id, payload: b.payloadStr }],
        });
        let set = scaleActivePartTags.get(hiPid);
        if (!set) {
          set = new Set();
          scaleActivePartTags.set(hiPid, set);
        }
        set.add(b.tag);
        sdk.reachable("scale_hi_write_ok");

        const polled = await tcpAuditor.message.poll({
          streamId: STREAM,
          topicId: T_SCALE,
          consumer: { kind: 1, id: 702 },
          partitionId: hiPid,
          strategy: PollingStrategy.First,
          options: { count: 16, maxWait: 0 },
        });
        const deadSet = scaleDeletedPartTags.get(hiPid);
        for (const m of polled.messages) {
          const dec = decodePayload(m.payload);
          if (!dec.ok || dec.data.topic !== T_SCALE) {
            sdk.always("scale_payload_integrity", false, { pid: hiPid, off: m.headers.offset.toString(), reason: dec.ok ? "topic" : dec.reason });
            await sdk.flush();
            return;
          }
          if (deadSet && deadSet.has(dec.data.tag)) {
            console.error(`[nightmare] BUG partition_recreate_no_resurrection pid=${hiPid} tag=${dec.data.tag}`);
            sdk.always("partition_recreate_no_resurrection", false, { pid: hiPid, leakedTag: dec.data.tag, epoch: scaleEpoch });
            await sdk.flush();
            return;
          }
        }
        if (deadSet && deadSet.size > 0) {
          sdk.always("partition_recreate_no_resurrection", true);
        }
        const cp = polled.checkpoint();
        if (cp) scaleActivePartCp.set(hiPid, cp);
      } catch (err) {
        await handleTcpErr(tcpWriterB, "scale_hi_rw", err);
      }
      return;
    }

    if (action === "scale_down" && scalePartCount >= 3) {
      // Strictly verify current partition count on the metadata leader so we NEVER delete partition 0!
      const leader = await resolveMetadataLeader();
      if (!leader) return;
      const tInfo = await apiReq(leader, "GET", `/streams/${STREAM}/topics/${T_SCALE}`);
      if (!tInfo.transportOk || tInfo.status !== 200 || !tInfo.json || typeof tInfo.json !== "object") return;
      const leaderParts = Number((tInfo.json as Record<string, unknown>).partitions_count ?? 0);
      if (!Number.isFinite(leaderParts) || leaderParts < 3) {
        if (leaderParts >= 1) scalePartCount = leaderParts;
        return;
      }
      scalePartCount = leaderParts;
      const hiPid = scalePartCount - 1;
      const recordDeleted = () => {
        const active = scaleActivePartTags.get(hiPid);
        if (active && active.size > 0) {
          let dead = scaleDeletedPartTags.get(hiPid);
          if (!dead) {
            dead = new Set();
            scaleDeletedPartTags.set(hiPid, dead);
          }
          for (const t of active) dead.add(t);
          active.clear();
        }
        const cp = scaleActivePartCp.get(hiPid);
        if (cp) {
          scaleStalePartCp.set(hiPid, cp);
          scaleActivePartCp.delete(hiPid);
        }
      };
      try {
        await tcpAdmin.partition.delete({ streamId: STREAM, topicId: T_SCALE, partitionCount: 1 });
        scalePartCount -= 1;
        recordDeleted();
        sdk.reachable("partition_deleted");
        sdk.explore("scale_parts", String(scalePartCount));
      } catch (err) {
        await handleTcpErr(tcpAdmin, "partition_delete", err);
        // Only mark tags/checkpoint stale if metadata leader confirms hiPid was actually deleted!
        const checkLeader = await resolveMetadataLeader();
        let confirmedDeleted = false;
        if (checkLeader) {
          const recheck = await apiReq(checkLeader, "GET", `/streams/${STREAM}/topics/${T_SCALE}`);
          if (recheck.transportOk && recheck.status === 200 && recheck.json && typeof recheck.json === "object") {
            const curCnt = Number((recheck.json as Record<string, unknown>).partitions_count ?? 0);
            if (Number.isFinite(curCnt) && curCnt >= 1) {
              scalePartCount = curCnt;
              if (curCnt <= hiPid) confirmedDeleted = true;
            }
          }
        }
        if (confirmedDeleted) {
          recordDeleted();
          sdk.reachable("partition_deleted");
        } else {
          // Uncertain outcome: drop active tracking without claiming it was deleted, and guard scalePartCount
          scalePartCount = Math.max(2, Math.min(scalePartCount, hiPid));
          scaleActivePartTags.delete(hiPid);
          scaleActivePartCp.delete(hiPid);
        }
      }
      return;
    }

    if (action === "scale_up_and_verify") {
      if (scalePartCount < 4) {
        try {
          await tcpAdmin.partition.create({ streamId: STREAM, topicId: T_SCALE, partitionCount: 1 });
          scalePartCount += 1;
          scaleEpoch += 1;
          sdk.reachable("partition_created");
          sdk.explore("scale_parts", String(scalePartCount));
        } catch (err) {
          await handleTcpErr(tcpAdmin, "partition_create", err);
          const leader = await resolveMetadataLeader();
          if (leader) {
            const tInfo = await apiReq(leader, "GET", `/streams/${STREAM}/topics/${T_SCALE}`);
            if (tInfo.transportOk && tInfo.status === 200 && tInfo.json && typeof tInfo.json === "object") {
              const cnt = Number((tInfo.json as Record<string, unknown>).partitions_count ?? 0);
              if (cnt >= 1) scalePartCount = cnt;
            }
          }
          return;
        }
      }
      // If we have a stale checkpoint for any currently-live recreated partition, verify it is fenced!
      for (const [pid, staleCp] of scaleStalePartCp.entries()) {
        if (pid < scalePartCount) {
          try {
            await tcpAuditor.offset.storePosition({
              streamId: STREAM,
              topicId: T_SCALE,
              consumer: { kind: 1, id: 703 },
              checkpoint: staleCp,
            });
            console.error(`[nightmare] BUG partition_stale_checkpoint_fenced pid=${pid} off=${staleCp.offset}`);
            sdk.always("partition_stale_checkpoint_fenced", false, { pid, off: staleCp.offset.toString(), epoch: scaleEpoch });
            await sdk.flush();
            scaleStalePartCp.delete(pid);
          } catch (err) {
            if (err instanceof ResponseError) {
              sdk.always("partition_stale_checkpoint_fenced", true);
              sdk.reachable("partition_stale_cp_rejected");
              scaleStalePartCp.delete(pid);
            } else {
              await handleTcpErr(tcpAuditor, "partition_stale_cp", err);
            }
          }
          break;
        }
      }
    }
  } finally {
    scaleBusy = false;
  }
}

// ============================================================================
// Track 2: Mixed TCP + HTTP Writes, resolveOperation, & Cross-Node RYOW
// ============================================================================
const mixedAcked: Array<Map<string, string>> = [new Map(), new Map()]; // tag -> origin ("tcp:iggy1" | "http:...")
const mixedObsTagByOff: Array<Map<number, string>> = [new Map(), new Map()];
const mixedObsOffByTag: Array<Map<string, number>> = [new Map(), new Map()];

async function sendMixedTcp(pid: number, count: number): Promise<void> {
  const writer = pid === 0 ? tcpWriterA : tcpWriterB;
  const items = Array.from({ length: count }, () => buildPayload(T_MIXED, "tcp", 0, 256 + sdk.drawInt(0, 1536)));
  try {
    const res = await writer.message.send({
      streamId: STREAM,
      topicId: T_MIXED,
      partition: Partitioning.PartitionId(pid),
      messages: items.map((it) => ({
        id: it.id,
        payload: it.payloadStr,
        headers: [
          { key: HeaderKeyFactory.String("crc"), value: HeaderValue.String(`h_${it.crc}`) },
          { key: HeaderKeyFactory.String("proto"), value: HeaderValue.String("tcp") },
        ],
      })),
    });
    if (res.confirmations.length > 0) {
      const base = Number(res.confirmations[0].baseOffset);
      for (let i = 0; i < items.length; i++) {
        const off = base + i;
        const prevTag = mixedObsTagByOff[pid].get(off);
        if (prevTag !== undefined && prevTag !== items[i].tag) {
          sdk.always("mixed_offset_immutable", false, { where: "tcp_send", pid, off, prevTag, got: items[i].tag });
          await sdk.flush();
        }
        mixedObsTagByOff[pid].set(off, items[i].tag);
        mixedObsOffByTag[pid].set(items[i].tag, off);
        mixedAcked[pid].set(items[i].tag, `tcp:${pid}`);
      }
      sdk.reachable("mixed_tcp_send_ok");
    }
  } catch (err) {
    const resolved = await handleTcpErr(writer, "mixed_tcp_send", err);
    if (resolved) {
      for (const it of items) mixedAcked[pid].set(it.tag, `tcp_resolved:${pid}`);
    }
  }
}

async function sendMixedHttp(pid: number, count: number): Promise<void> {
  const items = Array.from({ length: count }, () => buildPayload(T_MIXED, "http", 0, 256 + sdk.drawInt(0, 1536)));
  const node = sdk.drawChoice(HTTP_NODES);
  const res = await apiReq(node, "POST", `/streams/${STREAM}/topics/${T_MIXED}/messages`, {
    partitioning: { kind: "partition_id", value: encodeU32LEBase64(pid) },
    messages: items.map((it) => ({
      id: 0,
      payload: it.payloadB64,
      user_headers: [
        {
          key: { kind: "string", value: Buffer.from("crc", "utf8").toString("base64") },
          value: { kind: "string", value: Buffer.from(`h_${it.crc}`, "utf8").toString("base64") },
        },
        {
          key: { kind: "string", value: Buffer.from("proto", "utf8").toString("base64") },
          value: { kind: "string", value: Buffer.from("http", "utf8").toString("base64") },
        },
      ],
    })),
  });
  if (res.transportOk && res.status === 401) {
    await loginRootAny();
    return;
  }
  if (res.transportOk && res.status >= 200 && res.status < 300) {
    for (const it of items) mixedAcked[pid].set(it.tag, `http:${node}`);
    sdk.reachable("mixed_http_send_ok");
  }
}

async function auditMixed(pid: number, viaHttp: boolean): Promise<void> {
  const expected = new Map(mixedAcked[pid].entries());
  const obsTagByOff = mixedObsTagByOff[pid];
  const obsOffByTag = mixedObsOffByTag[pid];
  const pageSize = 200;
  const maxPages = Math.max(200, Math.ceil((expected.size + 1000) / pageSize) + 10);
  const seenTags = new Map<string, number>();
  let nextOff = 0;
  let reachedEnd = false;

  if (viaHttp) {
    const node = sdk.drawChoice(HTTP_NODES);
    for (let page = 0; page < maxPages; page++) {
      const res = await apiReq(
        node,
        "GET",
        `/streams/${STREAM}/topics/${T_MIXED}/messages?consumer_id=920&partition_id=${pid}&kind=offset&value=${nextOff}&count=${pageSize}&auto_commit=false`
      );
      if (res.transportOk && res.status === 401) {
        await loginRootAny();
        return;
      }
      if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") return;
      const body = res.json as { current_offset?: number; messages?: HttpPolledMessage[] };
      const msgs = Array.isArray(body.messages) ? body.messages : [];
      if (msgs.length === 0) {
        reachedEnd = true;
        break;
      }
      const curOff =
        typeof body.current_offset === "number" && Number.isFinite(body.current_offset)
          ? body.current_offset
          : null;
      for (const m of msgs) {
        const off = extractHttpOffset(m);
        if (off !== nextOff) {
          sdk.always("mixed_offset_contiguous", false, { via: "http", node, pid, exp: nextOff, got: off });
          await sdk.flush();
          return;
        }
        nextOff += 1;
        const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
        if (!dec.ok || dec.data.topic !== T_MIXED) {
          sdk.always("mixed_payload_and_headers_intact", false, {
            via: "http",
            node,
            pid,
            off,
            reason: dec.ok ? "topic" : dec.reason,
          });
          await sdk.flush();
          return;
        }
        if (Array.isArray(m.user_headers)) {
          const crcHdr = m.user_headers.find(
            (h) => Buffer.from(String(h?.key?.value ?? ""), "base64").toString("utf8") === "crc"
          );
          const gotHdr = crcHdr ? Buffer.from(String(crcHdr.value?.value ?? ""), "base64").toString("utf8") : null;
          if (gotHdr !== `h_${dec.data.crc}`) {
            sdk.always("mixed_payload_and_headers_intact", false, {
              via: "http",
              node,
              pid,
              off,
              reason: `hdr_${gotHdr}_vs_h_${dec.data.crc}`,
            });
            await sdk.flush();
            return;
          }
        }
        const tag = dec.data.tag;
        if (seenTags.has(tag)) {
          sdk.always("mixed_no_duplicates", false, { via: "http", node, pid, tag, off1: seenTags.get(tag), off2: off });
          await sdk.flush();
          return;
        }
        seenTags.set(tag, off);
        const prevTag = obsTagByOff.get(off);
        const prevOff = obsOffByTag.get(tag);
        if ((prevTag !== undefined && prevTag !== tag) || (prevOff !== undefined && prevOff !== off)) {
          sdk.always("mixed_offset_immutable", false, { via: "http", node, pid, off, tag, prevTag, prevOff });
          await sdk.flush();
          return;
        }
        obsTagByOff.set(off, tag);
        obsOffByTag.set(tag, off);
      }
      if ((curOff !== null && nextOff > curOff) || (curOff === null && msgs.length < pageSize)) {
        reachedEnd = true;
        break;
      }
    }
  } else {
    for (let page = 0; page < maxPages; page++) {
      let polled;
      try {
        polled = await tcpAuditor.message.poll({
          streamId: STREAM,
          topicId: T_MIXED,
          consumer: { kind: 1, id: 921 },
          partitionId: pid,
          pollingStrategy: PollingStrategy.Offset(BigInt(nextOff)),
          count: pageSize,
          autocommit: false,
        });
      } catch (err) {
        await handleTcpErr(tcpAuditor, "mixed_tcp_poll", err);
        return;
      }
      if (polled.messages.length === 0) {
        reachedEnd = true;
        break;
      }
      for (const m of polled.messages) {
        const off = Number(m.headers.offset);
        if (off !== nextOff) {
          sdk.always("mixed_offset_contiguous", false, { via: "tcp", pid, exp: nextOff, got: off });
          await sdk.flush();
          return;
        }
        nextOff += 1;
        const dec = decodePayload(m.payload);
        if (!dec.ok || dec.data.topic !== T_MIXED) {
          sdk.always("mixed_payload_and_headers_intact", false, {
            via: "tcp",
            pid,
            off,
            reason: dec.ok ? "topic" : dec.reason,
          });
          await sdk.flush();
          return;
        }
        const tag = dec.data.tag;
        if (seenTags.has(tag)) {
          sdk.always("mixed_no_duplicates", false, { via: "tcp", pid, tag, off1: seenTags.get(tag), off2: off });
          await sdk.flush();
          return;
        }
        seenTags.set(tag, off);
        const prevTag = obsTagByOff.get(off);
        const prevOff = obsOffByTag.get(tag);
        if ((prevTag !== undefined && prevTag !== tag) || (prevOff !== undefined && prevOff !== off)) {
          sdk.always("mixed_offset_immutable", false, { via: "tcp", pid, off, tag, prevTag, prevOff });
          await sdk.flush();
          return;
        }
        obsTagByOff.set(off, tag);
        obsOffByTag.set(tag, off);
      }
      if (BigInt(nextOff) > polled.currentOffset) {
        reachedEnd = true;
        break;
      }
    }
  }

  if (seenTags.size > 0) {
    sdk.always("mixed_offset_contiguous", true);
    sdk.always("mixed_payload_and_headers_intact", true);
    sdk.always("mixed_no_duplicates", true);
    sdk.always("mixed_offset_immutable", true);
    sdk.reachable(viaHttp ? "mixed_http_audit_ok" : "mixed_tcp_audit_ok");
  }
  if (reachedEnd && expected.size > 0) {
    for (const [tag, origin] of expected.entries()) {
      if (!seenTags.has(tag)) {
        console.error(`[nightmare] BUG mixed_acked_durable via=${viaHttp ? "http" : "tcp"} pid=${pid} missing=${tag} origin=${origin}`);
        sdk.always("mixed_acked_durable", false, {
          via: viaHttp ? "http" : "tcp",
          pid,
          missing: tag,
          origin,
          expected: expected.size,
          seen: seenTags.size,
        });
        await sdk.flush();
        return;
      }
    }
    sdk.always("mixed_acked_durable", true);
  }
}

async function trackMixedProtocol(): Promise<void> {
  const pid = sdk.drawInt(0, 1);
  const action = sdk.drawWeighted([
    [30, "tcp_write"],
    [25, "http_write"],
    [20, "http_audit"],
    [15, "tcp_audit"],
    [10, "cross_node_and_ts"],
  ] as const);

  if (action === "tcp_write") {
    await sendMixedTcp(pid, 1 + sdk.drawInt(0, 2));
  } else if (action === "http_write") {
    await sendMixedHttp(pid, 1 + sdk.drawInt(0, 2));
  } else if (action === "http_audit") {
    await auditMixed(pid, true);
  } else if (action === "tcp_audit") {
    await auditMixed(pid, false);
  } else {
    // Cross-node tail agreement + Timestamp polling under clock jumps
    const n1 = HTTP_NODES[0];
    const n2 = HTTP_NODES[1 + sdk.drawInt(0, 1)];
    const [r1, r2] = await Promise.all([
      apiReq(n1, "GET", `/streams/${STREAM}/topics/${T_MIXED}/messages?consumer_id=922&partition_id=${pid}&kind=last&value=0&count=8&auto_commit=false`),
      apiReq(n2, "GET", `/streams/${STREAM}/topics/${T_MIXED}/messages?consumer_id=923&partition_id=${pid}&kind=last&value=0&count=8&auto_commit=false`),
    ]);
    if (r1.transportOk && r1.status === 200 && r2.transportOk && r2.status === 200) {
      const m1 = Array.isArray((r1.json as Record<string, unknown>)?.messages)
        ? ((r1.json as Record<string, unknown>).messages as HttpPolledMessage[])
        : [];
      const m2 = Array.isArray((r2.json as Record<string, unknown>)?.messages)
        ? ((r2.json as Record<string, unknown>).messages as HttpPolledMessage[])
        : [];
      const map1 = new Map<number, string>();
      for (const m of m1) {
        const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
        if (dec.ok) map1.set(extractHttpOffset(m), dec.data.tag);
      }
      for (const m of m2) {
        const off = extractHttpOffset(m);
        const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
        if (dec.ok && map1.has(off) && map1.get(off) !== dec.data.tag) {
          sdk.always("cross_node_agreement", false, { pid, off, n1, tag1: map1.get(off), n2, tag2: dec.data.tag });
          await sdk.flush();
          return;
        }
      }
      if (map1.size > 0 && m2.length > 0) {
        sdk.always("cross_node_agreement", true);
        sdk.reachable("cross_node_agreed");
      }
    }
    // Exercise Timestamp polling strategy under clock jumps (no count assumption, only integrity & no protocol error)
    try {
      const tsPolled = await tcpAuditor.message.poll({
        streamId: STREAM,
        topicId: T_MIXED,
        consumer: { kind: 1, id: 924 },
        partitionId: pid,
        pollingStrategy: PollingStrategy.Timestamp(BigInt(Date.now() - 60_000) * 1000n),
        count: 8,
        autocommit: false,
      });
      for (const m of tsPolled.messages) {
        const dec = decodePayload(m.payload);
        if (!dec.ok || dec.data.topic !== T_MIXED) {
          sdk.always("mixed_payload_and_headers_intact", false, { via: "ts_poll", pid, off: m.headers.offset.toString(), reason: dec.ok ? "topic" : dec.reason });
          await sdk.flush();
          return;
        }
      }
      sdk.reachable("timestamp_poll_ok");
    } catch (err) {
      await handleTcpErr(tcpAuditor, "timestamp_poll", err);
    }
    // Exercise HTTP & TCP deferred polling under concurrent writes + clock jumps + faults
    if (sdk.drawBool(0.5)) {
      const defNode = sdk.drawChoice(HTTP_NODES);
      const defRes = await apiReq(
        defNode,
        "GET",
        `/streams/${STREAM}/topics/${T_MIXED}/messages/deferred?consumer_id=925&partition_id=${pid}&kind=last&value=0&count=4&auto_commit=false&wait_us=150000&min_count=1&request_timeout_us=2000000`
      );
      if (defRes.transportOk && defRes.status === 200 && defRes.json && typeof defRes.json === "object") {
        const msgs = Array.isArray((defRes.json as Record<string, unknown>).messages)
          ? ((defRes.json as Record<string, unknown>).messages as HttpPolledMessage[])
          : [];
        for (const m of msgs) {
          const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
          if (!dec.ok || dec.data.topic !== T_MIXED) {
            sdk.always("mixed_payload_and_headers_intact", false, {
              via: "http_deferred",
              node: defNode,
              pid,
              off: extractHttpOffset(m),
              reason: dec.ok ? "topic" : dec.reason,
            });
            await sdk.flush();
            return;
          }
        }
        sdk.reachable("deferred_http_poll_ok");
      }
    } else {
      try {
        const defPolled = await tcpAuditor.message.poll({
          streamId: STREAM,
          topicId: T_MIXED,
          consumer: { kind: 1, id: 926 },
          partitionId: pid,
          strategy: PollingStrategy.Last,
          options: { count: 4, maxWait: 150, minCount: 1 },
        });
        for (const m of defPolled.messages) {
          const dec = decodePayload(m.payload);
          if (!dec.ok || dec.data.topic !== T_MIXED) {
            sdk.always("mixed_payload_and_headers_intact", false, {
              via: "tcp_deferred",
              pid,
              off: m.headers.offset.toString(),
              reason: dec.ok ? "topic" : dec.reason,
            });
            await sdk.flush();
            return;
          }
        }
        sdk.reachable("deferred_tcp_poll_ok");
      } catch (err) {
        await handleTcpErr(tcpAuditor, "deferred_tcp_poll", err);
      }
    }
  }
}

// ============================================================================
// Track 3: Unflushed Prepare-WAL + State-Transfer & Segment Deletion
// ============================================================================
const walAcked = new Map<string, bigint>();
const walObsTagByOff = new Map<bigint, string>();
let xferBusy = false;
let xferMaxConf: bigint | null = null;
const xferConf = new Map<bigint, string>();
const xferObsTagByOff = new Map<bigint, string>();
let xferBatches = 0;

async function sendWal(count: number): Promise<void> {
  const items = Array.from({ length: count }, () => buildPayload(T_WAL, "tcp", 0, 128 + sdk.drawInt(0, 256)));
  try {
    const res = await tcpWriterA.message.send({
      streamId: STREAM,
      topicId: T_WAL,
      partition: Partitioning.PartitionId(0),
      messages: items.map((it) => ({ id: it.id, payload: it.payloadStr })),
    });
    if (res.confirmations.length > 0) {
      const base = res.confirmations[0].baseOffset;
      for (let i = 0; i < items.length; i++) {
        const off = base + BigInt(i);
        walAcked.set(items[i].tag, off);
        walObsTagByOff.set(off, items[i].tag);
      }
      sdk.reachable("wal_send_ok");
    }
  } catch (err) {
    await handleTcpErr(tcpWriterA, "wal_send", err);
  }
}

const replObsTagByOff: Array<Map<number, string>> = [new Map(), new Map()];

async function sendXferBurst(batches: number): Promise<void> {
  for (let b = 0; b < batches; b++) {
    const items = [buildPayload(T_XFER, "tcp", 0, 65536), buildPayload(T_XFER, "tcp", 0, 65536)];
    try {
      const res = await tcpWriterB.message.send({
        streamId: STREAM,
        topicId: T_XFER,
        partition: Partitioning.PartitionId(0),
        messages: items.map((it) => ({ id: it.id, payload: it.payloadStr })),
      });
      if (res.confirmations.length > 0) {
        const base = res.confirmations[0].baseOffset;
        for (let i = 0; i < items.length; i++) {
          const off = base + BigInt(i);
          const prev = xferObsTagByOff.get(off);
          if (prev !== undefined && prev !== items[i].tag) {
            sdk.always("xfer_log_immutable", false, { where: "send", off: off.toString(), prev, got: items[i].tag });
            await sdk.flush();
          }
          xferObsTagByOff.set(off, items[i].tag);
          xferConf.set(off, items[i].tag);
          if (xferMaxConf === null || off > xferMaxConf) {
            xferMaxConf = off;
            sdk.maximize("xfer_max_off", Number(off));
          }
        }
        xferBatches += 1;
        sdk.reachable("xfer_send_ok");
      }
    } catch (err) {
      await handleTcpErr(tcpWriterB, "xfer_send", err);
      break;
    }
  }
}

async function trackWalAndXfer(): Promise<void> {
  const action = sdk.drawWeighted([
    [22, "wal_send"],
    [20, "wal_audit"],
    [22, "xfer_burst"],
    [14, "xfer_audit"],
    [12, "xfer_seg_del"],
    [10, "repl_rw_audit"],
  ] as const);

  if (action === "wal_send") {
    await sendWal(1 + sdk.drawInt(0, 2));
    return;
  }

  if (action === "wal_audit") {
    const expected = new Map(walAcked.entries());
    const pageSize = 200;
    const maxPages = Math.max(200, Math.ceil((expected.size + 1000) / pageSize) + 10);
    let nextOff = 0n;
    let reachedEnd = false;
    const seen = new Set<string>();
    for (let page = 0; page < maxPages; page++) {
      let polled;
      try {
        polled = await tcpAuditor.message.poll({
          streamId: STREAM,
          topicId: T_WAL,
          consumer: { kind: 1, id: 930 },
          partitionId: 0,
          pollingStrategy: PollingStrategy.Offset(nextOff),
          count: pageSize,
          autocommit: false,
        });
      } catch (err) {
        await handleTcpErr(tcpAuditor, "wal_poll", err);
        return;
      }
      if (polled.messages.length === 0) {
        reachedEnd = true;
        break;
      }
      for (const m of polled.messages) {
        const off = m.headers.offset;
        if (off !== nextOff) {
          sdk.always("wal_offset_contiguous", false, { exp: nextOff.toString(), got: off.toString() });
          await sdk.flush();
          return;
        }
        nextOff += 1n;
        const dec = decodePayload(m.payload);
        if (!dec.ok || dec.data.topic !== T_WAL) {
          sdk.always("wal_payload_integrity", false, { off: off.toString(), reason: dec.ok ? "topic" : dec.reason });
          await sdk.flush();
          return;
        }
        const prev = walObsTagByOff.get(off);
        if (prev !== undefined && prev !== dec.data.tag) {
          sdk.always("wal_log_immutable", false, { off: off.toString(), prev, got: dec.data.tag });
          await sdk.flush();
          return;
        }
        walObsTagByOff.set(off, dec.data.tag);
        seen.add(dec.data.tag);
      }
      if (nextOff > polled.currentOffset) {
        reachedEnd = true;
        break;
      }
    }
    if (seen.size > 0) {
      sdk.always("wal_offset_contiguous", true);
      sdk.always("wal_payload_integrity", true);
      sdk.always("wal_log_immutable", true);
    }
    if (reachedEnd && expected.size > 0) {
      for (const [tag, expOff] of expected.entries()) {
        if (!seen.has(tag)) {
          console.error(`[nightmare] BUG wal_unflushed_durable missing=${tag} expOff=${expOff}`);
          sdk.always("wal_unflushed_durable", false, { missing: tag, expOff: expOff.toString(), expected: expected.size, seen: seen.size });
          await sdk.flush();
          return;
        }
      }
      sdk.always("wal_unflushed_durable", true);
    }
    return;
  }

  if (action === "xfer_burst") {
    if (xferBusy) return;
    xferBusy = true;
    try {
      await sendXferBurst(3);
    } finally {
      xferBusy = false;
    }
    return;
  }

  if (action === "xfer_seg_del") {
    if (xferBusy) return;
    xferBusy = true;
    try {
      const t = await tcpAdmin.topic.get({ streamId: STREAM, topicId: T_XFER });
      const p0 = t?.partitions.find((p) => p.id === 0);
      if (p0 && p0.segmentsCount >= 2) {
        // Reset xferMaxConf BEFORE deleting a sealed segment (the active segment may be empty, so the
        // old xferMaxConf can legally live in the sealed segment we are about to delete).
        xferMaxConf = null;
        await tcpAdmin.segment.delete({ streamId: STREAM, topicId: T_XFER, partitionId: 0, segmentsCount: 1 });
        sdk.reachable("xfer_seg_deleted");
        // Write a fresh post-delete message into the active segment so xfer_tail_durable checks only active-segment tail.
        await sendXferBurst(1);
      }
    } catch (err) {
      await handleTcpErr(tcpAdmin, "xfer_seg_del", err);
    } finally {
      xferBusy = false;
    }
    return;
  }

  if (action === "repl_rw_audit") {
    const pid = sdk.drawInt(0, 1);
    const node = sdk.drawChoice(HTTP_NODES);
    if (sdk.drawBool(0.55)) {
      const b = buildPayload(T_REPL, "http", 0, 512 + sdk.drawInt(0, 1536));
      const res = await apiReq(node, "POST", `/streams/${STREAM}/topics/${T_REPL}/messages`, {
        partitioning: { kind: "partition_id", value: encodeU32LEBase64(pid) },
        messages: [{ id: 0, payload: b.payloadB64 }],
      });
      if (res.transportOk && res.status === 401) await loginRootAny();
      if (res.transportOk && res.status >= 200 && res.status < 300) sdk.reachable("repl_send_ok");
    } else {
      const res = await apiReq(
        node,
        "GET",
        `/streams/${STREAM}/topics/${T_REPL}/messages?consumer_id=932&partition_id=${pid}&kind=offset&value=0&count=50&auto_commit=false`
      );
      if (!res.transportOk || res.status !== 200 || !res.json || typeof res.json !== "object") return;
      const msgs = Array.isArray((res.json as Record<string, unknown>).messages)
        ? ((res.json as Record<string, unknown>).messages as HttpPolledMessage[])
        : [];
      let expOff = 0;
      for (const m of msgs) {
        const off = extractHttpOffset(m);
        if (off !== expOff) {
          sdk.always("replicated_offset_contiguous", false, { node, pid, expOff, got: off });
          await sdk.flush();
          return;
        }
        expOff += 1;
        const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
        if (!dec.ok || dec.data.topic !== T_REPL) {
          sdk.always("replicated_payload_integrity", false, { node, pid, off, reason: dec.ok ? "topic" : dec.reason });
          await sdk.flush();
          return;
        }
        const prevTag = replObsTagByOff[pid].get(off);
        if (prevTag !== undefined && prevTag !== dec.data.tag) {
          console.error(`[nightmare] BUG replicated_log_immutable node=${node} pid=${pid} off=${off} prev=${prevTag} got=${dec.data.tag}`);
          sdk.always("replicated_log_immutable", false, { node, pid, off, prevTag, got: dec.data.tag });
          await sdk.flush();
          return;
        }
        replObsTagByOff[pid].set(off, dec.data.tag);
      }
      if (msgs.length > 0) {
        sdk.always("replicated_offset_contiguous", true);
        sdk.always("replicated_payload_integrity", true);
        sdk.always("replicated_log_immutable", true);
      }
    }
    return;
  }

  if (action === "xfer_audit" && xferMaxConf !== null) {
    if (xferBusy) return;
    xferBusy = true;
    const target = xferMaxConf;
    const expTag = xferConf.get(target);
    try {
      const polled = await tcpAuditor.message.poll({
        streamId: STREAM,
        topicId: T_XFER,
        consumer: { kind: 1, id: 931 },
        partitionId: 0,
        pollingStrategy: PollingStrategy.Offset(target),
        count: 8,
        autocommit: false,
      });
      if (polled.currentOffset < target || polled.messages.length === 0) {
        console.error(`[nightmare] BUG xfer_tail_durable target=${target} cur=${polled.currentOffset} len=${polled.messages.length}`);
        sdk.always("xfer_tail_durable", false, {
          target: target.toString(),
          curOff: polled.currentOffset.toString(),
          len: polled.messages.length,
        });
        await sdk.flush();
        return;
      }
      let expectOff = target;
      for (const m of polled.messages) {
        if (m.headers.offset !== expectOff) {
          sdk.always("xfer_tail_contiguous", false, { exp: expectOff.toString(), got: m.headers.offset.toString() });
          await sdk.flush();
          return;
        }
        expectOff += 1n;
        const dec = decodePayload(m.payload);
        if (!dec.ok || dec.data.topic !== T_XFER) {
          sdk.always("xfer_msg_integrity", false, { off: m.headers.offset.toString(), reason: dec.ok ? "topic" : dec.reason });
          await sdk.flush();
          return;
        }
        if (m.headers.offset === target && expTag && dec.data.tag !== expTag) {
          sdk.always("xfer_log_immutable", false, { where: "tail", off: target.toString(), prev: expTag, got: dec.data.tag });
          await sdk.flush();
          return;
        }
      }
      sdk.always("xfer_tail_durable", true);
      sdk.always("xfer_tail_contiguous", true);
      sdk.always("xfer_msg_integrity", true);
      sdk.always("xfer_log_immutable", true);
      sdk.reachable("xfer_tail_ok");
    } catch (err) {
      await handleTcpErr(tcpAuditor, "xfer_audit", err);
    } finally {
      xferBusy = false;
    }
  }
}

// ============================================================================
// Track 4: PAT Lifecycle, Password Rotation, Deactivation & RBAC Enforcement
// ============================================================================
let patBusy = false;
let patSeq = 0;
let activePat: { name: string; token: string } | null = null;
const revokedPats: Array<{ name: string; token: string }> = [];

let rotBusy = false;
let rotSeq = 0;
let rotUser: {
  id: number;
  username: string;
  oldPw: string;
  curPw: string;
  stage: "created" | "rotated" | "deactivating" | "inactive";
} | null = null;
const deletedRotUsers: Array<{ id: number; username: string; pw: string }> = [];

let rbacBusy = false;
let dynRevSeq = 0;
let dynRevCandidate: { id: number; username: string; pass: string } | null = null;
const permanentlyRevokedUsers: Array<{ id: number; username: string; pass: string }> = [];

async function trackAuthAndRbac(): Promise<void> {
  const action = sdk.drawWeighted([
    [28, "rbac_fixed_denied"],
    [22, "rbac_dynamic_revoke"],
    [25, "pat_lifecycle"],
    [25, "user_pw_and_status"],
  ] as const);

  if (action === "rbac_fixed_denied") {
    // u_ro_fixed NEVER had access to s_secret and NEVER had write access to s_nightmare!
    const node = sdk.drawChoice(HTTP_NODES);
    const { token } = await loginHttp(node, RO_USER, RO_PASS);
    if (!token) return;
    // 1. Attempt read on s_secret -> MUST be denied (401/403)!
    const secPoll = await apiReq(
      node,
      "GET",
      `/streams/${SECRET_STREAM}/topics/t_secret/messages?consumer_id=880&partition_id=0&kind=first&value=0&count=1&auto_commit=false`,
      undefined,
      { token }
    );
    if (secPoll.transportOk) {
      if (secPoll.status >= 200 && secPoll.status < 300) {
        console.error(`[nightmare] BUG rbac_secret_stream_denied node=${node} status=${secPoll.status}`);
        sdk.always("rbac_secret_stream_denied", false, { node, status: secPoll.status, body: secPoll.text.slice(0, 120) });
        await sdk.flush();
      } else if (secPoll.status === 401 || secPoll.status === 403) {
        sdk.always("rbac_secret_stream_denied", true);
        sdk.reachable("rbac_secret_denied_ok");
      }
    }
    // 2. Attempt write on s_nightmare/t_mixed -> MUST be denied (401/403)!
    const badMsg = buildPayload(T_MIXED, "http", 999, 32);
    const badWrite = await apiReq(
      node,
      "POST",
      `/streams/${STREAM}/topics/${T_MIXED}/messages`,
      {
        partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
        messages: [{ id: 0, payload: badMsg.payloadB64 }],
      },
      { token }
    );
    if (badWrite.transportOk) {
      if (badWrite.status >= 200 && badWrite.status < 300) {
        console.error(`[nightmare] BUG rbac_write_denied node=${node} status=${badWrite.status}`);
        sdk.always("rbac_write_denied", false, { node, status: badWrite.status });
        await sdk.flush();
      } else if (badWrite.status === 401 || badWrite.status === 403) {
        sdk.always("rbac_write_denied", true);
        sdk.reachable("rbac_write_denied_ok");
      }
    }
    return;
  }

  if (action === "rbac_dynamic_revoke") {
    if (rbacBusy) return;
    rbacBusy = true;
    try {
      const leader = await resolveMetadataLeader();
      if (!leader) return;
      if (!dynRevCandidate) {
        // Mint a fresh user with read-only access to s_nightmare (will be PERMANENTLY revoked, never re-granted)
        const seq = ++dynRevSeq;
        const username = `u_rev_${seq}_${sdk.randomU32().toString(16).slice(0, 4)}`;
        const pass = `rev_${seq}_pass`;
        const cr = await apiReq(leader, "POST", "/users", {
          username,
          password: pass,
          status: "active",
          permissions: makeStreamReadOnlyPerms(nightmareStreamId),
        });
        if (cr.transportOk && cr.status === 401) {
          await loginRootAny();
          return;
        }
        if (cr.transportOk && (cr.status === 200 || cr.status === 201) && cr.json && typeof cr.json === "object") {
          const id = Number((cr.json as Record<string, unknown>).id ?? 0);
          if (id > 0) {
            dynRevCandidate = { id, username, pass };
            sdk.reachable("rbac_candidate_created");
          }
        }
      } else {
        const cand = dynRevCandidate;
        // Revoke permissions permanently (never re-granted!)
        const rev = await apiReq(leader, "PUT", `/users/${cand.id}/permissions`, { permissions: null });
        if (rev.transportOk && rev.status === 401) {
          await loginRootAny();
          return;
        }
        if (rev.transportOk && (rev.status === 200 || rev.status === 204)) {
          dynRevCandidate = null;
          permanentlyRevokedUsers.push(cand);
          if (permanentlyRevokedUsers.length > 6) {
            const oldest = permanentlyRevokedUsers.shift()!;
            await apiReq(leader, "DELETE", `/users/${oldest.id}`).catch(() => {});
          }
          sdk.reachable("rbac_revoked");
          // Immediately verify on leader that a fresh login cannot poll s_nightmare!
          const { token } = await loginHttp(leader, cand.username, cand.pass);
          if (token) {
            const poll = await apiReq(
              leader,
              "GET",
              `/streams/${STREAM}/topics/${T_MIXED}/messages?consumer_id=881&partition_id=0&kind=first&value=0&count=1&auto_commit=false`,
              undefined,
              { token }
            );
            if (poll.transportOk && poll.status >= 200 && poll.status < 300) {
              console.error(`[nightmare] BUG rbac_revocation_enforced leader=${leader} user=${cand.username} status=${poll.status}`);
              sdk.always("rbac_revocation_enforced", false, {
                node: leader,
                user: cand.username,
                id: cand.id,
                status: poll.status,
                phase: "immediate",
              });
              await sdk.flush();
            } else if (poll.transportOk && (poll.status === 401 || poll.status === 403)) {
              sdk.always("rbac_revocation_enforced", true);
            }
          }
        }
      }

      // Periodically re-check a permanently-revoked user across ANY node after faults!
      // (Default HTTP consistency awaits the metadata floor, so revocation MUST hold on every node.)
      if (permanentlyRevokedUsers.length > 0) {
        const targetUser = sdk.drawChoice(permanentlyRevokedUsers);
        const checkNode = sdk.drawBool(0.5) ? leader : sdk.drawChoice(HTTP_NODES);
        const { token } = await loginHttp(checkNode, targetUser.username, targetUser.pass);
        if (token) {
          const poll = await apiReq(
            checkNode,
            "GET",
            `/streams/${STREAM}/topics/${T_MIXED}/messages?consumer_id=881&partition_id=0&kind=first&value=0&count=1&auto_commit=false`,
            undefined,
            { token }
          );
          if (poll.transportOk && poll.status >= 200 && poll.status < 300) {
            console.error(
              `[nightmare] BUG rbac_revocation_enforced node=${checkNode} user=${targetUser.username} phase=after_faults status=${poll.status}`
            );
            sdk.always("rbac_revocation_enforced", false, {
              node: checkNode,
              user: targetUser.username,
              id: targetUser.id,
              status: poll.status,
              phase: "after_faults",
            });
            await sdk.flush();
          } else if (poll.transportOk && (poll.status === 401 || poll.status === 403)) {
            sdk.always("rbac_revocation_enforced", true);
          }
        }
      }
    } finally {
      rbacBusy = false;
    }
    return;
  }

  if (action === "pat_lifecycle") {
    if (patBusy) return;
    patBusy = true;
    try {
      const leader = await resolveMetadataLeader();
      if (!leader) return;

      // Occasionally create a short-TTL PAT (3s = 3_000_000 us) to exercise personal_access_token_cleaner under clock jumps
      if (sdk.drawBool(0.25)) {
        const ttlName = `pat_ttl_${++patSeq}`;
        await apiReq(leader, "POST", "/personal-access-tokens", { name: ttlName, expiry: 3_000_000 });
      }

      if (!activePat) {
        const name = `pat_perm_${++patSeq}`;
        // 1 hour in microseconds (IggyExpiry JSON expects u64 microseconds)
        const cr = await apiReq(leader, "POST", "/personal-access-tokens", { name, expiry: 3_600_000_000 });
        if (cr.transportOk && cr.status === 401) {
          await loginRootAny();
          return;
        }
        if (cr.transportOk && (cr.status === 200 || cr.status === 201) && cr.json && typeof cr.json === "object") {
          const raw = String((cr.json as Record<string, unknown>).token ?? "");
          if (raw.length > 0) {
            activePat = { name, token: raw };
            sdk.reachable("pat_created");
          }
        }
      } else if (sdk.drawBool(0.55)) {
        // Verify active long-lived PAT still authenticates on leader
        const pat = activePat;
        const login = await apiReq(
          leader,
          "POST",
          "/personal-access-tokens/login",
          { token: pat.token },
          { token: null }
        );
        if (login.transportOk) {
          if (login.status === 401 || login.status === 404) {
            console.error(`[nightmare] BUG pat_durable leader=${leader} name=${pat.name} status=${login.status}`);
            sdk.always("pat_durable", false, { leader, name: pat.name, status: login.status });
            await sdk.flush();
          } else if (login.status === 200) {
            sdk.always("pat_durable", true);
            sdk.reachable("pat_login_ok");
          }
        }
      } else {
        // Clear activePat BEFORE deleting so an uncertain delete can never cause a pat_durable false positive
        const pat = activePat;
        activePat = null;
        const del = await apiReq(leader, "DELETE", `/personal-access-tokens/${pat.name}`);
        if (del.transportOk && (del.status === 200 || del.status === 204)) {
          revokedPats.push(pat);
          if (revokedPats.length > 8) revokedPats.shift();
          sdk.reachable("pat_deleted");
        }
      }

      // Check a previously revoked PAT NEVER authenticates on leader!
      if (revokedPats.length > 0) {
        const dead = sdk.drawChoice(revokedPats);
        const chk = await apiReq(
          leader,
          "POST",
          "/personal-access-tokens/login",
          { token: dead.token },
          { token: null }
        );
        if (chk.transportOk) {
          if (chk.status === 200) {
            console.error(`[nightmare] BUG revoked_pat_rejected leader=${leader} name=${dead.name}`);
            sdk.always("revoked_pat_rejected", false, { leader, name: dead.name });
            await sdk.flush();
          } else if (chk.status === 401 || chk.status === 404 || chk.status === 400) {
            sdk.always("revoked_pat_rejected", true);
          }
        }
      }
    } finally {
      patBusy = false;
    }
    return;
  }

  if (action === "user_pw_and_status") {
    if (rotBusy) return;
    rotBusy = true;
    try {
      const leader = await resolveMetadataLeader();
      if (!leader) return;
      if (!rotUser) {
        rotSeq += 1;
        const username = `u_rot_${rotSeq}_${sdk.randomU32().toString(16).slice(0, 4)}`;
        const pw1 = `pw1_${rotSeq}_secret`;
        const cr = await apiReq(leader, "POST", "/users", { username, password: pw1, status: "active", permissions: null });
        if (cr.transportOk && cr.status === 401) {
          await loginRootAny();
          return;
        }
        if (cr.transportOk && (cr.status === 200 || cr.status === 201) && cr.json && typeof cr.json === "object") {
          const id = Number((cr.json as Record<string, unknown>).id ?? 0);
          if (id > 0) {
            rotUser = { id, username, oldPw: pw1, curPw: pw1, stage: "created" };
            sdk.reachable("rot_user_created");
          }
        }
      } else if (rotUser.stage === "created") {
        // Rotate password
        const pw2 = `pw2_${rotSeq}_rotated`;
        const ch = await apiReq(leader, "PUT", `/users/${rotUser.id}/password`, {
          current_password: rotUser.curPw,
          new_password: pw2,
        });
        if (ch.transportOk && (ch.status === 200 || ch.status === 204)) {
          rotUser.curPw = pw2;
          rotUser.stage = "rotated";
          sdk.reachable("rot_pw_changed");
        }
      } else if (rotUser.stage === "rotated") {
        // Verify old password rejected AND new password accepted on leader
        const oldTry = await loginHttp(leader, rotUser.username, rotUser.oldPw);
        if (oldTry.resp.transportOk) {
          if (oldTry.resp.status === 200) {
            console.error(`[nightmare] BUG old_password_rejected leader=${leader} user=${rotUser.username}`);
            sdk.always("old_password_rejected", false, { leader, user: rotUser.username, id: rotUser.id });
            await sdk.flush();
          } else if (oldTry.resp.status === 401 || oldTry.resp.status === 400) {
            sdk.always("old_password_rejected", true);
          }
        }
        const newTry = await loginHttp(leader, rotUser.username, rotUser.curPw);
        if (newTry.resp.transportOk) {
          if (newTry.resp.status === 401 || newTry.resp.status === 404) {
            console.error(`[nightmare] BUG new_password_durable leader=${leader} user=${rotUser.username} status=${newTry.resp.status}`);
            sdk.always("new_password_durable", false, { leader, user: rotUser.username, id: rotUser.id, status: newTry.resp.status });
            await sdk.flush();
          } else if (newTry.resp.status === 200) {
            sdk.always("new_password_durable", true);
          }
        }
        // Transition BEFORE sending deactivation so an uncertain deactivation can never cause a new_password_durable false positive
        rotUser.stage = "deactivating";
        const deact = await apiReq(leader, "PUT", `/users/${rotUser.id}`, { status: "inactive" });
        if (deact.transportOk && (deact.status === 200 || deact.status === 204)) {
          rotUser.stage = "inactive";
          sdk.reachable("rot_user_deactivated");
        }
      } else if (rotUser.stage === "deactivating") {
        // Uncertain deactivation earlier: delete and move on to a fresh user
        const del = await apiReq(leader, "DELETE", `/users/${rotUser.id}`);
        if (del.transportOk && (del.status === 200 || del.status === 204 || del.status === 404)) {
          deletedRotUsers.push({ id: rotUser.id, username: rotUser.username, pw: rotUser.curPw });
          if (deletedRotUsers.length > 6) deletedRotUsers.shift();
          rotUser = null;
          sdk.reachable("rot_user_deleted");
        }
      } else if (rotUser.stage === "inactive") {
        // Verify inactive user cannot log in on leader!
        const tryInact = await loginHttp(leader, rotUser.username, rotUser.curPw);
        if (tryInact.resp.transportOk) {
          if (tryInact.resp.status === 200) {
            console.error(`[nightmare] BUG inactive_user_rejected leader=${leader} user=${rotUser.username}`);
            sdk.always("inactive_user_rejected", false, { leader, user: rotUser.username, id: rotUser.id });
            await sdk.flush();
          } else if (tryInact.resp.status === 401 || tryInact.resp.status === 403 || tryInact.resp.status === 400) {
            sdk.always("inactive_user_rejected", true);
          }
        }
        // Delete user
        const del = await apiReq(leader, "DELETE", `/users/${rotUser.id}`);
        if (del.transportOk && (del.status === 200 || del.status === 204)) {
          deletedRotUsers.push({ id: rotUser.id, username: rotUser.username, pw: rotUser.curPw });
          if (deletedRotUsers.length > 6) deletedRotUsers.shift();
          rotUser = null;
          sdk.reachable("rot_user_deleted");
        }
      }

      if (deletedRotUsers.length > 0 && sdk.drawBool(0.5)) {
        const dead = sdk.drawChoice(deletedRotUsers);
        const chk = await loginHttp(leader, dead.username, dead.pw);
        if (chk.resp.transportOk) {
          if (chk.resp.status === 200) {
            sdk.always("deleted_user_no_resurrect", false, { leader, user: dead.username, id: dead.id });
            await sdk.flush();
          } else if (chk.resp.status === 401 || chk.resp.status === 404 || chk.resp.status === 400) {
            sdk.always("deleted_user_no_resurrect", true);
          }
        }
      }
    } finally {
      rotBusy = false;
    }
  }
}

// ============================================================================
// Track 5: Ephemeral Stream Recreate + Deleted-Stream RBAC Grant Stripping + Metadata Changes
// ============================================================================
let ephemBusy = false;
let ephemEpoch = 1;
let ephemGrantActive = true; // u_ephem_rbac has grant on current s_ephem incarnation
const ephemCurrentTags = new Set<string>();
const ephemStaleTags = new Set<string>();
const seenMetaOps = new Map<string, string>();

async function trackMetaAndEphem(): Promise<void> {
  const action = sdk.drawWeighted([
    [35, "ephem_cycle"],
    [25, "topic_update"],
    [40, "audit_metadata_changes"],
  ] as const);

  if (action === "ephem_cycle") {
    if (ephemBusy) return;
    ephemBusy = true;
    try {
      const leader = await resolveMetadataLeader();
      if (!leader) return;
      const step = sdk.drawInt(0, 2);
      if (step === 0) {
        // Send a message to current s_ephem
        const b = buildPayload("t0", "http", ephemEpoch, 256);
        const res = await apiReq(leader, "POST", `/streams/${EPHEM_STREAM}/topics/t0/messages`, {
          partitioning: { kind: "partition_id", value: encodeU32LEBase64(0) },
          messages: [{ id: 0, payload: b.payloadB64 }],
        });
        if (res.transportOk && res.status >= 200 && res.status < 300) {
          ephemCurrentTags.add(b.tag);
          sdk.reachable("ephem_send_ok");
        }
      } else if (step === 1) {
        // Delete s_ephem -> recreate s_ephem WITHOUT re-granting u_ephem_rbac!
        const del = await apiReq(leader, "DELETE", `/streams/${EPHEM_STREAM}`);
        if (del.transportOk && (del.status === 200 || del.status === 204 || del.status === 404)) {
          for (const t of ephemCurrentTags) ephemStaleTags.add(t);
          ephemCurrentTags.clear();
          ephemGrantActive = false;
          ephemEpoch += 1;
          const cr = await apiReq(leader, "POST", "/streams", { name: EPHEM_STREAM });
          if (cr.transportOk && (cr.status === 200 || cr.status === 201) && cr.json && typeof cr.json === "object") {
            ephemStreamId = Number((cr.json as Record<string, unknown>).id ?? ephemStreamId);
            const ct = await apiReq(leader, "POST", `/streams/${EPHEM_STREAM}/topics`, {
              name: "t0",
              partitions_count: 1,
              options: {
                replication_factor: 3,
                durability: "persisted",
                consumer_offset_durability: "persisted",
                segment_size: "1 MiB",
                messages_required_to_save: 1,
              },
            });
            if (ct.transportOk && (ct.status === 200 || ct.status === 201)) {
              sdk.reachable("ephem_stream_recreated");
            }
          }
        }
      } else {
        // Audit 1: root poll s_ephem/t0 -> zero stale tags from deleted incarnation!
        const poll = await apiReq(
          leader,
          "GET",
          `/streams/${EPHEM_STREAM}/topics/t0/messages?consumer_id=955&partition_id=0&kind=offset&value=0&count=30&auto_commit=false`
        );
        if (poll.transportOk && poll.status === 200 && poll.json && typeof poll.json === "object") {
          const msgs = Array.isArray((poll.json as Record<string, unknown>).messages)
            ? ((poll.json as Record<string, unknown>).messages as HttpPolledMessage[])
            : [];
          for (const m of msgs) {
            const dec = decodePayload(Buffer.from(String(m.payload ?? ""), "base64"));
            if (dec.ok && ephemStaleTags.has(dec.data.tag)) {
              console.error(`[nightmare] BUG ephem_stream_isolated leader=${leader} leaked=${dec.data.tag}`);
              sdk.always("ephem_stream_isolated", false, { leader, leakedTag: dec.data.tag, epoch: ephemEpoch });
              await sdk.flush();
              return;
            }
          }
          if (ephemStaleTags.size > 0) sdk.always("ephem_stream_isolated", true);
        }

        // Audit 2: if s_ephem was recreated without re-granting u_ephem_rbac, u_ephem_rbac MUST be denied!
        if (!ephemGrantActive && ephemStreamId > 0) {
          const { token } = await loginHttp(leader, EPHEM_RBAC_USER, EPHEM_RBAC_PASS);
          if (token) {
            const badPoll = await apiReq(
              leader,
              "GET",
              `/streams/${EPHEM_STREAM}/topics/t0/messages?consumer_id=956&partition_id=0&kind=first&value=0&count=5&auto_commit=false`,
              undefined,
              { token }
            );
            if (badPoll.transportOk) {
              if (badPoll.status >= 200 && badPoll.status < 300) {
                console.error(`[nightmare] BUG rbac_deleted_stream_grant_stripped leader=${leader} streamId=${ephemStreamId}`);
                sdk.always("rbac_deleted_stream_grant_stripped", false, {
                  leader,
                  streamId: ephemStreamId,
                  epoch: ephemEpoch,
                  status: badPoll.status,
                });
                await sdk.flush();
              } else if (badPoll.status === 401 || badPoll.status === 403) {
                sdk.always("rbac_deleted_stream_grant_stripped", true);
                sdk.reachable("ephem_grant_stripped_ok");
                // Set ephemGrantActive BEFORE sending re-grant so an uncertain re-grant never causes a false positive!
                ephemGrantActive = true;
                await apiReq(leader, "PUT", `/users/${ephemRbacUserId}/permissions`, {
                  permissions: makeStreamReadOnlyPerms(ephemStreamId),
                });
              }
            }
          }
        }
      }
    } finally {
      ephemBusy = false;
    }
    return;
  }

  if (action === "topic_update") {
    const node = sdk.drawChoice(HTTP_NODES);
    const hrs = 1 + sdk.drawInt(0, 48);
    const res = await apiReq(node, "PUT", `/streams/${STREAM}/topics/${T_META}`, {
      message_expiry: `${hrs} hours`,
    });
    if (res.transportOk && res.status === 401) await loginRootAny();
    if (res.transportOk && res.status >= 200 && res.status < 300) {
      sdk.reachable("meta_topic_updated");
    }
    return;
  }

  if (action === "audit_metadata_changes") {
    const node = sdk.drawChoice(HTTP_NODES);
    const res = await apiReq(node, "GET", "/metadata/changes?from=earliest&limit=150");
    if (res.transportOk && res.status === 401) {
      await loginRootAny();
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
    let prevOrd = -1;
    for (const it of items) {
      const op = Number(it.op ?? it.metadata_op ?? -1);
      const ord = Number(it.ordinal ?? 0);
      if (!Number.isFinite(op) || op < 0) continue;
      if (prevOp >= 0 && (op < prevOp || (op === prevOp && ord <= prevOrd))) {
        sdk.always("metadata_changes_monotonic", false, { node, prevOp, prevOrd, gotOp: op, gotOrd: ord });
        await sdk.flush();
        return;
      }
      prevOp = op;
      prevOrd = ord;
      const key = `${op}:${ord}`;
      const fp = JSON.stringify({
        op,
        ord,
        checksum: it.checksum ?? null,
        actor: it.actor_user_id ?? null,
        change: it.change ?? it.kind ?? it.entity ?? null,
      });
      const prevFp = seenMetaOps.get(key);
      if (prevFp !== undefined && prevFp !== fp) {
        sdk.always("metadata_changes_immutable", false, {
          node,
          op,
          ord,
          prev: prevFp.slice(0, 120),
          got: fp.slice(0, 120),
        });
        await sdk.flush();
        return;
      }
      seenMetaOps.set(key, fp);
    }
    sdk.always("metadata_changes_monotonic", true);
    sdk.always("metadata_changes_immutable", true);
  }
}

// ============================================================================
// Main Swarm-Guided Concurrent Driver Loop
// ============================================================================
const TRACKS: Array<{ name: string; run: () => Promise<void> }> = [
  { name: "cg", run: trackConsumerGroups },
  { name: "scale", run: trackPartitionScaling },
  { name: "mixed", run: trackMixedProtocol },
  { name: "wal_xfer", run: trackWalAndXfer },
  { name: "auth_rbac", run: trackAuthAndRbac },
  { name: "meta_ephem", run: trackMetaAndEphem },
];

const prepared = await setupAll();

const WORKLOAD_FEATURES = [
  "cg",
  "scale",
  "mixed",
  "wal_xfer",
  "auth_rbac",
  "meta_ephem",
] as const;

async function runConcurrentTracks(
  activeTracks: ReadonlyArray<{ name: string; run: () => Promise<void> }>
): Promise<void> {
  const workerLoop = async (workerId: number): Promise<void> => {
    if (workerId > 0) await sleep(workerId * 8);
    while (true) {
      const track = sdk.drawChoice(activeTracks);
      try {
        await track.run();
      } catch (err) {
        await checkTcpProto(`track_${track.name}`, err);
      }
      await sleep(4);
    }
  };
  await Promise.all([workerLoop(0), workerLoop(1), workerLoop(2), workerLoop(3)]);
}

if (prepared.engine === "legacy") {
  sdk.explore("workload_engine", "legacy");
  await runConcurrentTracks(TRACKS);
} else if (prepared.engine === "swarm") {
  sdk.explore("workload_engine", "swarm");
  const mask = sdk.swarmFeatures(WORKLOAD_FEATURES, {
    minActive: 2,
    allOnProbability: 0.15,
  });
  const activeTracks = TRACKS.filter((t) => mask[t.name as (typeof WORKLOAD_FEATURES)[number]]);
  console.log(`[nightmare] swarm profile: ${activeTracks.map((t) => t.name).join("+")}`);
  await runConcurrentTracks(activeTracks);
} else {
  const rules: Record<string, { apply: (_ctx: sdk.WorkloadRuleContext, s: { step: number }) => Promise<void> }> = {};
  for (const track of TRACKS) {
    rules[track.name] = {
      apply: async (_ctx, s) => {
        try {
          await track.run();
        } catch (err) {
          await checkTcpProto(`track_${track.name}`, err);
        }
        s.step += 1;
      },
    };
  }
  await sdk.runWorkload({
    prepared,
    stepCount: 1000,
    initialState: () => ({ step: 0 }),
    rules,
  });
}
