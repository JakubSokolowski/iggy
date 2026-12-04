import {
  Client,
  CompressionAlgorithm,
  DeserializeError,
  Durability,
  HeaderKeyFactory,
  HeaderValue,
  LaneBlockedError,
  OperationUncertainError,
  Partitioning,
  PollingStrategy,
  ProtocolFrameError,
} from "apache-iggy";
import * as sdk from "./savescum";

const SEEDS = (process.env.IGGY_TCP_SEEDS ?? "10.89.0.11:8090,10.89.0.12:8090,10.89.0.13:8090")
  .split(",")
  .map((s) => s.trim())
  .filter(Boolean);

const STREAM = "s_xfer";
const T_XFER = "t_xfer";
const T_NO_DEL = "t_nodel";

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

function makePayload(topic: string, seq: number, padLen: number): string {
  const pad = padLen > 0 ? "Q".repeat(padLen) : "";
  const body = `v3:${topic}:${seq}:${pad}`;
  return `${crc32Hex(body)}|${body}`;
}

function parsePayload(raw: Buffer): { ok: true; topic: string; seq: number } | { ok: false; reason: string } {
  const s = raw.toString("utf8");
  if (s.indexOf("|") !== 8) return { ok: false, reason: "bad_prefix" };
  const got = s.slice(0, 8);
  const body = s.slice(9);
  if (got !== crc32Hex(body)) return { ok: false, reason: "crc_mismatch" };
  const parts = body.split(":");
  if (parts.length < 4 || parts[0] !== "v3") return { ok: false, reason: "bad_format" };
  const seq = Number(parts[2]);
  if (!Number.isInteger(seq) || seq < 0) return { ok: false, reason: "bad_seq" };
  return { ok: true, topic: parts[1], seq };
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function makeClient(seedIdx: number): Client {
  const [host, portStr] = SEEDS[seedIdx % SEEDS.length].split(":");
  return new Client({
    transport: "TCP",
    options: { host, port: Number(portStr) },
    credentials: { username: "iggy", password: "iggy" },
    reconnect: { enabled: true, interval: 150, maxRetries: 10 },
    heartbeatInterval: 1000,
    maxPendingOperations: 64,
  });
}

function checkProto(where: string, err: unknown): void {
  if (err instanceof DeserializeError || err instanceof ProtocolFrameError) {
    sdk.always("xfer_no_protocol_corruption", false, { where, name: err.name, msg: err.message.slice(0, 200) });
  }
}

type Entry = { id: bigint; seq: number };
const confirmed = new Map<string, Map<bigint, Entry>>();
const observed = new Map<string, Map<bigint, Entry>>();
const maxConfirmed = new Map<string, bigint>();

function getMap(m: Map<string, Map<bigint, Entry>>, k: string): Map<bigint, Entry> {
  let inner = m.get(k);
  if (!inner) {
    inner = new Map();
    m.set(k, inner);
  }
  return inner;
}

let globalSeq = 1;
let globalId = 500n;
let xferBatchesWritten = 0;

async function writeBigBatch(client: Client, topic: string, count: number, padLen: number): Promise<boolean> {
  const items = Array.from({ length: count }, () => {
    const seq = globalSeq++;
    const id = globalId++;
    return { id, seq, payload: makePayload(topic, seq, padLen) };
  });
  try {
    const res = await client.message.send({
      streamId: STREAM,
      topicId: topic,
      partition: Partitioning.PartitionId(0),
      messages: items.map((it) => ({
        id: it.id,
        payload: it.payload,
        headers: [
          { key: HeaderKeyFactory.String("seq"), value: HeaderValue.Uint64(BigInt(it.seq)) },
          { key: HeaderKeyFactory.String("topic"), value: HeaderValue.String(topic) },
        ],
      })),
    });
    if (res.confirmations.length === 0) return false;
    const base = res.confirmations[0].baseOffset;
    const cmap = getMap(confirmed, topic);
    const omap = getMap(observed, topic);
    for (let i = 0; i < items.length; i++) {
      const off = base + BigInt(i);
      const it = items[i];
      const prev = cmap.get(off);
      if (prev && (prev.seq !== it.seq || prev.id !== it.id)) {
        sdk.always("xfer_offset_immutable", false, {
          where: "send_collision",
          topic,
          off: off.toString(),
          prevSeq: prev.seq,
          newSeq: it.seq,
        });
      }
      cmap.set(off, { id: it.id, seq: it.seq });
      if (!omap.has(off)) omap.set(off, { id: it.id, seq: it.seq });
      const prevMax = maxConfirmed.get(topic);
      if (prevMax === undefined || off > prevMax) {
        maxConfirmed.set(topic, off);
        sdk.maximize(`max_off_${topic}`, Number(off));
      }
    }
    if (topic === T_XFER) xferBatchesWritten += 1;
    sdk.reachable(`write_ok_${topic}`);
    return true;
  } catch (err) {
    checkProto(`send:${topic}`, err);
    if (err instanceof OperationUncertainError && err.operationId !== undefined) {
      sdk.reachable("xfer_op_uncertain");
      try {
        await client.resolveOperation(err.operationId, { deadline: Date.now() + 2500 });
        sdk.reachable("xfer_op_resolved");
      } catch {
        await client.abandonOperation(err.operationId).catch(() => {});
      }
    } else if (err instanceof LaneBlockedError) {
      await client.abandonOperation(err.operationId).catch(() => {});
    }
    return false;
  }
}

async function auditTailAndContiguity(client: Client, topic: string, canDeleteSegments: boolean): Promise<void> {
  const maxConf = maxConfirmed.get(topic);
  const cmap = confirmed.get(topic);
  const omap = getMap(observed, topic);

  // 1. Check tail durability directly at maxConfirmed
  if (maxConf !== undefined && cmap) {
    const exp = cmap.get(maxConf);
    try {
      const tail = await client.message.poll({
        streamId: STREAM,
        topicId: topic,
        consumer: { kind: 1, id: 90 },
        partitionId: 0,
        pollingStrategy: PollingStrategy.Offset(maxConf),
        count: 8,
        autocommit: false,
      });
      if (tail.currentOffset < maxConf || tail.messages.length === 0) {
        sdk.always("xfer_tail_durable", false, {
          topic,
          maxConf: maxConf.toString(),
          reportedCur: tail.currentOffset.toString(),
          gotCount: tail.messages.length,
        });
        return;
      }
      const first = tail.messages[0];
      const parsed = parsePayload(first.payload);
      if (!parsed.ok || parsed.topic !== topic) {
        sdk.always("xfer_msg_integrity", false, {
          topic,
          off: first.headers.offset.toString(),
          reason: parsed.ok ? "topic" : parsed.reason,
        });
        return;
      }
      if (exp && (first.headers.offset !== maxConf || parsed.seq !== exp.seq || first.headers.id !== exp.id)) {
        sdk.always("xfer_offset_immutable", false, {
          where: "tail_check",
          topic,
          maxConf: maxConf.toString(),
          gotOff: first.headers.offset.toString(),
          expSeq: exp.seq,
          gotSeq: parsed.seq,
        });
        return;
      }
      sdk.always("xfer_tail_durable", true);
      sdk.always("xfer_msg_integrity", true);
      sdk.always("xfer_offset_immutable", true);
      sdk.reachable(`tail_audit_ok_${topic}`);
    } catch (err) {
      checkProto(`tail_poll:${topic}`, err);
      return;
    }
  }

  // 2. Check contiguity from First (and full durability if segments are never deleted)
  try {
    const firstBatch = await client.message.poll({
      streamId: STREAM,
      topicId: topic,
      consumer: { kind: 1, id: 91 },
      partitionId: 0,
      pollingStrategy: PollingStrategy.First,
      count: 64,
      autocommit: false,
    });
    if (firstBatch.messages.length === 0) return;
    let expectOff = firstBatch.messages[0].headers.offset;
    if (!canDeleteSegments && expectOff !== 0n) {
      sdk.always("xfer_nodel_starts_at_zero", false, { topic, firstOff: expectOff.toString() });
      return;
    }
    for (const m of firstBatch.messages) {
      const off = m.headers.offset;
      if (off !== expectOff) {
        sdk.always("xfer_contiguity_from_first", false, {
          topic,
          expected: expectOff.toString(),
          got: off.toString(),
        });
        return;
      }
      const parsed = parsePayload(m.payload);
      if (!parsed.ok || parsed.topic !== topic) {
        sdk.always("xfer_msg_integrity", false, {
          topic,
          off: off.toString(),
          reason: parsed.ok ? "topic" : parsed.reason,
        });
        return;
      }
      const prev = omap.get(off);
      if (prev && (prev.seq !== parsed.seq || prev.id !== m.headers.id)) {
        sdk.always("xfer_offset_immutable", false, {
          where: "first_scan",
          topic,
          off: off.toString(),
          prevSeq: prev.seq,
          gotSeq: parsed.seq,
        });
        return;
      }
      omap.set(off, { id: m.headers.id, seq: parsed.seq });
      expectOff = off + 1n;
    }
    sdk.always("xfer_contiguity_from_first", true);
  } catch (err) {
    checkProto(`first_poll:${topic}`, err);
  }
}

// c1: monotonic persisted consumer offset (never deleted)
const C1 = { kind: 1 as const, id: 101 };
let ackedC1: bigint | null = null;

// c2: alternating store & delete to trigger emptied_at markers across state transfers!
const C2 = { kind: 1 as const, id: 102 };
type C2State = "unknown" | "stored" | "deleted";
let c2State: C2State = "unknown";
let c2LastStored: bigint = 0n;

async function exerciseOffsets(client: Client): Promise<void> {
  const maxOff = maxConfirmed.get(T_NO_DEL);
  if (maxOff === undefined) return;

  // Advance C1 monotonically
  const target = ackedC1 === null ? maxOff : maxOff > ackedC1 ? maxOff : ackedC1;
  try {
    const ok = await client.offset.store({
      streamId: STREAM,
      topicId: T_NO_DEL,
      consumer: C1,
      partitionId: 0,
      offset: target,
    });
    if (ok && (ackedC1 === null || target > ackedC1)) {
      ackedC1 = target;
      sdk.reachable("c1_store_ok");
    }
  } catch (err) {
    checkProto("c1_store", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }

  if (ackedC1 !== null) {
    try {
      const got = await client.offset.get({
        streamId: STREAM,
        topicId: T_NO_DEL,
        consumer: C1,
        partitionId: 0,
      });
      if (got === null || got.storedOffset < ackedC1) {
        sdk.always("xfer_c1_offset_durable", false, {
          ackedC1: ackedC1.toString(),
          got: got ? got.storedOffset.toString() : "null",
        });
      } else {
        sdk.always("xfer_c1_offset_durable", true);
        sdk.reachable("c1_get_ok");
      }
    } catch (err) {
      checkProto("c1_get", err);
    }
  }

  // Toggle C2 on T_XFER (triggers emptied_at marker when C2 is the ONLY consumer offset on T_XFER!)
  const maxXfer = maxConfirmed.get(T_XFER);
  if (maxXfer === undefined) return;
  try {
    if (c2State === "stored") {
      // Mark unknown BEFORE calling delete so a timeout never false-positives!
      c2State = "unknown";
      await client.offset.delete({
        streamId: STREAM,
        topicId: T_XFER,
        consumer: C2,
        partitionId: 0,
      });
      c2State = "deleted";
      sdk.reachable("c2_deleted");
    } else {
      c2State = "unknown";
      const ok = await client.offset.store({
        streamId: STREAM,
        topicId: T_XFER,
        consumer: C2,
        partitionId: 0,
        offset: maxXfer,
      });
      if (ok) {
        c2State = "stored";
        c2LastStored = maxXfer;
        sdk.reachable("c2_stored");
      }
    }

    if (c2State === "deleted") {
      const got = await client.offset.get({
        streamId: STREAM,
        topicId: T_XFER,
        consumer: C2,
        partitionId: 0,
      });
      if (got !== null) {
        sdk.always("xfer_c2_delete_no_resurrect", false, {
          gotOffset: got.storedOffset.toString(),
          lastStored: c2LastStored.toString(),
        });
      } else {
        sdk.always("xfer_c2_delete_no_resurrect", true);
      }
    } else if (c2State === "stored") {
      const got = await client.offset.get({
        streamId: STREAM,
        topicId: T_XFER,
        consumer: C2,
        partitionId: 0,
      });
      if (got === null || got.storedOffset !== c2LastStored) {
        sdk.always("xfer_c2_store_visible", false, {
          expected: c2LastStored.toString(),
          got: got ? got.storedOffset.toString() : "null",
        });
      } else {
        sdk.always("xfer_c2_store_visible", true);
      }
    }
  } catch (err) {
    checkProto("c2_toggle", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }
}

async function maybeDeleteSegment(client: Client): Promise<void> {
  try {
    const t = await client.topic.get({ streamId: STREAM, topicId: T_XFER });
    const p = t?.partitions.find((x) => x.id === 0);
    if (p && p.segmentsCount >= 2) {
      await client.segment.delete({
        streamId: STREAM,
        topicId: T_XFER,
        partitionId: 0,
        segmentsCount: 1,
      });
      sdk.reachable("segment_deleted");
    }
  } catch (err) {
    checkProto("segment_delete", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }
}

async function waitForCluster(client: Client): Promise<void> {
  for (let i = 0; i < 180; i++) {
    try {
      const meta = await client.cluster.getClusterMetadata();
      if (meta?.nodes?.length === 3) {
        await client.stream.list();
        return;
      }
    } catch {
      // retry
    }
    await sleep(250);
  }
  throw new Error("cluster not ready");
}

async function main() {
  const writer = makeClient(0);
  const auditor = makeClient(1);
  const admin = makeClient(2);

  await waitForCluster(admin);
  await admin.stream.create({ name: STREAM });
  await admin.topic.create({
    streamId: STREAM,
    name: T_XFER,
    partitionCount: 1,
    compressionAlgorithm: CompressionAlgorithm.None,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
  });
  await admin.topic.create({
    streamId: STREAM,
    name: T_NO_DEL,
    partitionCount: 1,
    compressionAlgorithm: CompressionAlgorithm.Gzip,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 16384n,
    preallocateSegments: true,
  });

  await writeBigBatch(writer, T_XFER, 2, 16384);
  await writeBigBatch(writer, T_NO_DEL, 2, 16384);
  await exerciseOffsets(auditor);
  await auditTailAndContiguity(auditor, T_XFER, true);
  await auditTailAndContiguity(auditor, T_NO_DEL, false);

  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
  console.log(`[driver] xfer setup complete (engine=${prepared.engine})`);
  sdk.setupComplete();
  await sdk.flush();

  const WORKLOAD_FEATURES = ["xfer_burst", "no_del_burst", "offsets"] as const;
  type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

  const runXferBurst = async (): Promise<void> => {
    for (let b = 0; b < 8; b++) {
      const ok = await writeBigBatch(writer, T_XFER, 2, 16384);
      if (!ok) break;
    }
    if (xferBatchesWritten >= 32) {
      await maybeDeleteSegment(admin);
    }
  };

  const runNoDelBurst = async (): Promise<void> => {
    for (let b = 0; b < 6; b++) {
      const ok = await writeBigBatch(writer, T_NO_DEL, 2, 16384);
      if (!ok) break;
    }
  };

  const runAudit = async (): Promise<void> => {
    await auditTailAndContiguity(auditor, T_XFER, true);
    await auditTailAndContiguity(auditor, T_NO_DEL, false);
  };

  const runLoop = async (enabled: Record<WorkloadFeature, boolean>): Promise<void> => {
    for (let tick = 1; ; tick++) {
      const weighted: Array<readonly [number, () => Promise<void>]> = [];
      if (enabled.xfer_burst) weighted.push([45, runXferBurst]);
      if (enabled.no_del_burst) weighted.push([27, runNoDelBurst]);
      if (enabled.offsets) weighted.push([14, () => exerciseOffsets(auditor)]);
      weighted.push([14, runAudit]);
      const action = sdk.drawWeighted(weighted);
      await action();
      await sleep(10);
    }
  };

  if (prepared.engine === "legacy") {
    sdk.explore("workload_engine", "legacy");
    await runLoop({ xfer_burst: true, no_del_burst: true, offsets: true });
  } else if (prepared.engine === "swarm") {
    sdk.explore("workload_engine", "swarm");
    const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
      minActive: 1,
      allOnProbability: 0.15,
    });
    await runLoop(features);
  } else {
    await sdk.runWorkload({
      prepared,
      stepCount: 1000,
      initialState: () => ({ step: 0 }),
      rules: {
        xfer_burst: {
          weight: 4,
          apply: async (_ctx, s) => {
            await runXferBurst();
            s.step += 1;
          },
        },
        no_del_burst: {
          weight: 3,
          apply: async (_ctx, s) => {
            await runNoDelBurst();
            s.step += 1;
          },
        },
        offsets: {
          weight: 2,
          apply: async (_ctx, s) => {
            await exerciseOffsets(auditor);
            s.step += 1;
          },
        },
      },
      invariants: {
        audit_tail: {
          pauseFaults: true,
          check: async () => {
            await runAudit();
          },
        },
      },
    });
  }
}

main().catch((err) => {
  console.error("[driver] fatal:", err);
  process.exit(1);
});
