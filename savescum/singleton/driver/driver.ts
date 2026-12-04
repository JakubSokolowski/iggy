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
  ResponseError,
  type Checkpoint,
  type Message,
} from "apache-iggy";
import * as sdk from "./savescum";

const HOST = process.env.IGGY_TCP_HOST ?? "10.89.0.11";
const PORT = Number(process.env.IGGY_TCP_PORT ?? "8090");

const STREAM = "s_single";
const T_DUR = "t_durable";
const T_RECREATE = "t_recreate";
const T_TTL = "t_ttl";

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

function makePayload(topic: string, epoch: number, seq: number, padLen: number): string {
  const pad = padLen > 0 ? "Z".repeat(padLen) : "";
  const body = `v2:${topic}:${epoch}:${seq}:${pad}`;
  return `${crc32Hex(body)}|${body}`;
}

function parsePayload(raw: Buffer): { ok: true; topic: string; epoch: number; seq: number } | { ok: false; reason: string } {
  const s = raw.toString("utf8");
  if (s.indexOf("|") !== 8) return { ok: false, reason: "bad_prefix" };
  const got = s.slice(0, 8);
  const body = s.slice(9);
  if (got !== crc32Hex(body)) return { ok: false, reason: "crc_mismatch" };
  const parts = body.split(":");
  if (parts.length < 5 || parts[0] !== "v2") return { ok: false, reason: "bad_format" };
  const epoch = Number(parts[2]);
  const seq = Number(parts[3]);
  if (!Number.isInteger(epoch) || !Number.isInteger(seq)) return { ok: false, reason: "bad_nums" };
  return { ok: true, topic: parts[1], epoch, seq };
}

function sleep(ms: number): Promise<void> {
  return new Promise((r) => setTimeout(r, ms));
}

function makeClient(): Client {
  return new Client({
    transport: "TCP",
    options: { host: HOST, port: PORT },
    credentials: { username: "iggy", password: "iggy" },
    reconnect: { enabled: true, interval: 150, maxRetries: 10 },
    heartbeatInterval: 1000,
    maxPendingOperations: 64,
  });
}

function checkProto(where: string, err: unknown): void {
  if (err instanceof DeserializeError || err instanceof ProtocolFrameError) {
    sdk.always("no_protocol_corruption", false, { where, name: err.name, msg: err.message.slice(0, 200) });
  }
}

type Entry = { id: bigint; seq: number; epoch: number };
const confirmedDur = new Map<number, Map<bigint, Entry>>();
const maxConfirmedDur = new Map<number, bigint>();
const observedDur = new Map<number, Map<bigint, Entry>>();

let globalSeq = 1;
let globalId = 100n;
let recreateEpoch = 1;
let staleCheckpoint: Checkpoint | null = null;

async function sendDurable(client: Client, pid: number, count: number, padLen: number): Promise<void> {
  const items = Array.from({ length: count }, () => {
    const seq = globalSeq++;
    const id = globalId++;
    return { id, seq, payload: makePayload(T_DUR, 1, seq, padLen) };
  });
  try {
    const res = await client.message.send({
      streamId: STREAM,
      topicId: T_DUR,
      partition: Partitioning.PartitionId(pid),
      messages: items.map((it) => ({
        id: it.id,
        payload: it.payload,
        headers: [
          { key: HeaderKeyFactory.String("seq"), value: HeaderValue.Uint64(BigInt(it.seq)) },
          { key: HeaderKeyFactory.String("topic"), value: HeaderValue.String(T_DUR) },
        ],
      })),
    });
    if (res.confirmations.length === 0) return;
    const base = res.confirmations[0].baseOffset;
    let cmap = confirmedDur.get(pid);
    if (!cmap) { cmap = new Map(); confirmedDur.set(pid, cmap); }
    let omap = observedDur.get(pid);
    if (!omap) { omap = new Map(); observedDur.set(pid, omap); }
    for (let i = 0; i < items.length; i++) {
      const off = base + BigInt(i);
      const it = items[i];
      const prev = cmap.get(off);
      if (prev && (prev.seq !== it.seq || prev.id !== it.id)) {
        sdk.always("singleton_offset_collision", false, { pid, off: off.toString(), prevSeq: prev.seq, newSeq: it.seq });
      } else {
        sdk.always("singleton_offset_collision", true);
      }
      cmap.set(off, { id: it.id, seq: it.seq, epoch: 1 });
      if (!omap.has(off)) omap.set(off, { id: it.id, seq: it.seq, epoch: 1 });
      const prevMax = maxConfirmedDur.get(pid);
      if (prevMax === undefined || off > prevMax) maxConfirmedDur.set(pid, off);
    }
    sdk.reachable("send_durable_ok");
  } catch (err) {
    checkProto("send_durable", err);
    if (err instanceof OperationUncertainError && err.operationId !== undefined) {
      try {
        await client.resolveOperation(err.operationId, { deadline: Date.now() + 3000 });
        sdk.reachable("op_resolved");
      } catch {
        await client.abandonOperation(err.operationId).catch(() => {});
      }
    } else if (err instanceof LaneBlockedError) {
      await client.abandonOperation(err.operationId).catch(() => {});
    }
  }
}

async function auditDurable(client: Client, pid: number): Promise<void> {
  let nextOff = 0n;
  const seen = new Set<bigint>();
  let reachedTail = false;
  let lastCur: bigint | null = null;
  const omap = observedDur.get(pid) ?? new Map<bigint, Entry>();
  observedDur.set(pid, omap);

  for (let page = 0; page < 30; page++) {
    let polled;
    try {
      polled = await client.message.poll({
        streamId: STREAM,
        topicId: T_DUR,
        consumer: { kind: 1, id: 10 },
        partitionId: pid,
        pollingStrategy: PollingStrategy.Offset(nextOff),
        count: 64,
        autocommit: false,
      });
    } catch (err) {
      checkProto("audit_durable", err);
      return;
    }
    lastCur = polled.currentOffset;
    if (polled.messages.length === 0) {
      reachedTail = true;
      break;
    }
    for (const m of polled.messages) {
      const off = m.headers.offset;
      if (off !== nextOff) {
        sdk.always("singleton_no_offset_gaps", false, { pid, expected: nextOff.toString(), got: off.toString() });
        return;
      }
      sdk.always("singleton_no_offset_gaps", true);
      const parsed = parsePayload(m.payload);
      if (!parsed.ok || parsed.topic !== T_DUR) {
        sdk.always("singleton_msg_integrity", false, { pid, off: off.toString(), reason: parsed.ok ? "topic" : parsed.reason });
        return;
      }
      sdk.always("singleton_msg_integrity", true);
      const prev = omap.get(off);
      if (prev && (prev.seq !== parsed.seq || prev.id !== m.headers.id)) {
        sdk.always("singleton_offset_immutable", false, {
          pid, off: off.toString(), prevSeq: prev.seq, gotSeq: parsed.seq,
        });
        return;
      }
      omap.set(off, { id: m.headers.id, seq: parsed.seq, epoch: parsed.epoch });
      sdk.always("singleton_offset_immutable", true);
      seen.add(off);
      nextOff = off + 1n;
    }
    if (nextOff > polled.currentOffset) {
      reachedTail = true;
      break;
    }
  }

  const maxConf = maxConfirmedDur.get(pid);
  const cmap = confirmedDur.get(pid);
  if (reachedTail && maxConf !== undefined && cmap) {
    if (lastCur !== null && lastCur < maxConf) {
      sdk.always("singleton_no_committed_loss", false, {
        pid, maxConf: maxConf.toString(), lastCur: lastCur.toString(), seen: seen.size,
      });
      return;
    }
    for (const [off, exp] of cmap.entries()) {
      if (!seen.has(off)) {
        sdk.always("singleton_no_committed_loss", false, {
          pid, missingOff: off.toString(), expSeq: exp.seq, maxConf: maxConf.toString(),
        });
        return;
      }
    }
    sdk.always("singleton_no_committed_loss", true);
    sdk.reachable("audit_durable_ok");
  }
}

const ackedOffsets = new Map<number, bigint>();
const singleCons = { kind: 1 as const, id: 55 };

async function exerciseOffsets(client: Client, pid: number): Promise<void> {
  const maxConf = maxConfirmedDur.get(pid);
  if (maxConf === undefined) return;
  const prev = ackedOffsets.get(pid);
  const target = prev === undefined ? maxConf : maxConf > prev ? maxConf : prev;
  try {
    const ok = await client.offset.store({
      streamId: STREAM,
      topicId: T_DUR,
      consumer: singleCons,
      partitionId: pid,
      offset: target,
    });
    if (ok) {
      if (prev === undefined || target > prev) ackedOffsets.set(pid, target);
      sdk.reachable("offset_store_ok");
    }
  } catch (err) {
    checkProto("offset_store", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }
  const expMin = ackedOffsets.get(pid);
  if (expMin === undefined) return;
  try {
    const got = await client.offset.get({
      streamId: STREAM,
      topicId: T_DUR,
      consumer: singleCons,
      partitionId: pid,
    });
    if (got === null || got.storedOffset < expMin) {
      sdk.always("singleton_offset_durable", false, {
        pid, expMin: expMin.toString(), got: got ? got.storedOffset.toString() : "null",
      });
    } else {
      sdk.always("singleton_offset_durable", true);
      sdk.reachable("offset_get_ok");
    }
  } catch (err) {
    checkProto("offset_get", err);
  }
}

async function exerciseRecreateAndFence(client: Client): Promise<void> {
  // First write to current recreateEpoch & capture a checkpoint
  const seq = globalSeq++;
  const id = globalId++;
  try {
    await client.message.send({
      streamId: STREAM,
      topicId: T_RECREATE,
      partition: Partitioning.PartitionId(0),
      messages: [{ id, payload: makePayload(T_RECREATE, recreateEpoch, seq, 64) }],
    });
    const batch = await client.message.poll({
      streamId: STREAM,
      topicId: T_RECREATE,
      partitionId: 0,
      consumer: { kind: 1, id: 88 },
      strategy: PollingStrategy.First,
      options: { count: 16, maxWait: 0 },
    });
    for (const m of batch.messages) {
      const parsed = parsePayload(m.payload);
      if (!parsed.ok || parsed.topic !== T_RECREATE) {
        sdk.always("recreate_msg_integrity", false, { epoch: recreateEpoch, reason: parsed.ok ? "topic" : parsed.reason });
      } else if (parsed.epoch < recreateEpoch) {
        sdk.always("recreate_no_resurrection", false, {
          currentEpoch: recreateEpoch, resurrectedEpoch: parsed.epoch, offset: m.headers.offset.toString(),
        });
      } else {
        sdk.always("recreate_no_resurrection", true);
      }
    }
    const cp = batch.checkpoint();
    if (cp) staleCheckpoint = cp;
  } catch (err) {
    checkProto("recreate_rw", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }

  // Delete and recreate t_recreate, incrementing recreateEpoch ONLY once delete succeeds
  try {
    await client.topic.delete({ streamId: STREAM, topicId: T_RECREATE });
    recreateEpoch += 1;
    await client.topic.create({
      streamId: STREAM,
      name: T_RECREATE,
      partitionCount: 1,
      durability: Durability.Persisted,
      consumerOffsetDurability: Durability.Persisted,
      segmentSize: 1024n * 1024n,
      messagesRequiredToSave: 1,
    });
    sdk.reachable("topic_recreated");

    // Verify stale checkpoint from previous incarnation is refused!
    if (staleCheckpoint) {
      const cpToTest = staleCheckpoint;
      staleCheckpoint = null;
      try {
        await client.offset.storePosition({
          streamId: STREAM,
          topicId: T_RECREATE,
          consumer: { kind: 1, id: 88 },
          checkpoint: cpToTest,
        });
        sdk.always("stale_checkpoint_fenced", false, { epoch: recreateEpoch, off: cpToTest.offset.toString() });
      } catch (fenceErr) {
        if (fenceErr instanceof ResponseError) {
          sdk.always("stale_checkpoint_fenced", true);
          sdk.reachable("stale_checkpoint_rejected");
        } else {
          checkProto("stale_checkpoint", fenceErr);
        }
      }
    }
  } catch (err) {
    checkProto("recreate_cycle", err);
    // Ensure t_recreate exists if delete succeeded but create timed out
    try {
      const t = await client.topic.get({ streamId: STREAM, topicId: T_RECREATE });
      if (!t) {
        await client.topic.create({
          streamId: STREAM,
          name: T_RECREATE,
          partitionCount: 1,
          durability: Durability.Persisted,
          consumerOffsetDurability: Durability.Persisted,
          segmentSize: 1024n * 1024n,
          messagesRequiredToSave: 1,
        });
      }
    } catch {
      // retry next tick
    }
  }
}

async function exerciseTtlAndSegments(client: Client): Promise<void> {
  const seq = globalSeq++;
  const id = globalId++;
  try {
    await client.message.send({
      streamId: STREAM,
      topicId: T_TTL,
      partition: Partitioning.PartitionId(0),
      messages: [{ id, payload: makePayload(T_TTL, 1, seq, 4096) }],
    });
    const polled = await client.message.poll({
      streamId: STREAM,
      topicId: T_TTL,
      consumer: { kind: 1, id: 91 },
      partitionId: 0,
      pollingStrategy: PollingStrategy.First,
      count: 32,
      autocommit: false,
    });
    for (const m of polled.messages) {
      const parsed = parsePayload(m.payload);
      if (!parsed.ok || parsed.topic !== T_TTL) {
        sdk.always("ttl_msg_integrity", false, { off: m.headers.offset.toString(), reason: parsed.ok ? "topic" : parsed.reason });
      } else {
        sdk.always("ttl_msg_integrity", true);
      }
    }
    sdk.reachable("ttl_rw_ok");
  } catch (err) {
    checkProto("ttl_rw", err);
    if (err instanceof LaneBlockedError) await client.abandonOperation(err.operationId).catch(() => {});
  }
}

async function main() {
  const client = makeClient();
  for (let i = 0; i < 120; i++) {
    try {
      await client.stream.list();
      break;
    } catch {
      await sleep(200);
    }
  }

  await client.stream.create({ name: STREAM });
  await client.topic.create({
    streamId: STREAM,
    name: T_DUR,
    partitionCount: 2,
    compressionAlgorithm: CompressionAlgorithm.Gzip,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
    sizeOfMessagesRequiredToSave: 8192n,
    preallocateSegments: true,
  });
  await client.topic.create({
    streamId: STREAM,
    name: T_RECREATE,
    partitionCount: 1,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 1,
  });
  await client.topic.create({
    streamId: STREAM,
    name: T_TTL,
    partitionCount: 1,
    durability: Durability.Persisted,
    consumerOffsetDurability: Durability.Persisted,
    messageExpiry: 4_000_000n,
    segmentSize: 1024n * 1024n,
    messagesRequiredToSave: 2,
  });

  await sendDurable(client, 0, 4, 2048);
  await sendDurable(client, 1, 4, 2048);
  await exerciseOffsets(client, 0);
  await exerciseOffsets(client, 1);

  const prepared = await sdk.prepareWorkload({ defaultEngine: "swarm" });
  console.log(`[driver] singleton setup complete (engine=${prepared.engine})`);
  sdk.setupComplete();
  await sdk.flush();

  const WORKLOAD_FEATURES = [
    "send_durable",
    "offsets",
    "ttl_segments",
    "recreate_fence",
  ] as const;
  type WorkloadFeature = (typeof WORKLOAD_FEATURES)[number];

  const runLoop = async (enabled: Record<WorkloadFeature, boolean>): Promise<void> => {
    for (let tick = 1; ; tick++) {
      const weighted: Array<readonly [number, () => Promise<void>]> = [];
      if (enabled.send_durable) {
        weighted.push([
          45,
          () => sendDurable(client, sdk.randomInt(2), 1 + sdk.randomInt(4), 1024 + sdk.randomInt(4096)),
        ]);
      }
      if (enabled.offsets) weighted.push([12, () => exerciseOffsets(client, sdk.randomInt(2))]);
      if (enabled.ttl_segments) weighted.push([12, () => exerciseTtlAndSegments(client)]);
      if (enabled.recreate_fence) weighted.push([8, () => exerciseRecreateAndFence(client)]);
      weighted.push([23, () => auditDurable(client, sdk.randomInt(2))]);
      const action = sdk.drawWeighted(weighted);
      await action();
      await sleep(30);
    }
  };

  if (prepared.engine === "legacy") {
    sdk.explore("workload_engine", "legacy");
    await runLoop({
      send_durable: true,
      offsets: true,
      ttl_segments: true,
      recreate_fence: true,
    });
  } else if (prepared.engine === "swarm") {
    sdk.explore("workload_engine", "swarm");
    const features = sdk.swarmFeatures(WORKLOAD_FEATURES, {
      minActive: 2,
      allOnProbability: 0.15,
      probabilities: { send_durable: 0.7 },
    });
    await runLoop(features);
  } else {
    await sdk.runWorkload({
      prepared,
      stepCount: 1000,
      initialState: () => ({ step: 0 }),
      rules: {
        send_durable: {
          weight: 4,
          apply: async (ctx, s) => {
            await sendDurable(client, ctx.drawInt(0, 1), ctx.drawInt(1, 4), ctx.drawInt(1024, 5119));
            s.step += 1;
          },
        },
        offsets: {
          weight: 2,
          apply: async (ctx, s) => {
            await exerciseOffsets(client, ctx.drawInt(0, 1));
            s.step += 1;
          },
        },
        ttl_segments: {
          weight: 2,
          apply: async (_ctx, s) => {
            await exerciseTtlAndSegments(client);
            s.step += 1;
          },
        },
        recreate_fence: {
          weight: 1,
          apply: async (_ctx, s) => {
            await exerciseRecreateAndFence(client);
            s.step += 1;
          },
        },
      },
      invariants: {
        audit_durable: {
          pauseFaults: true,
          check: async (ctx) => {
            await auditDurable(client, ctx.drawInt(0, 1));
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
