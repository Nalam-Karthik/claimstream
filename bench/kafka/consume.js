// Consumer-group scaling benchmark with xk6-kafka.
//
// The topic is created and preloaded with TOTAL messages beforehand (preload.js, via
// bench/run_kafka_matrix.sh). Then VUS consumers in one fresh group drain it. Throughput is
// messages / (last message received - first poll started). Timing from the first poll, not the
// first message, matters: librdkafka prefetches up to 64 MB in the background, so the first
// consume() can return with much of the work already done. The group join is included (it's real
// startup cost); the idle tail after the topic is empty is not.
//
// Effective throughput is TOTAL / drain time. With several consumers, members join a moment
// apart and each join moves partitions; a moved partition resumes from its last committed offset,
// so some messages are delivered twice. The report shows that as "redelivered": it's the
// at-least-once behaviour that the claimstream workers handle with manual commits + dedupe. Sweep VUS against a fixed partition count to see
// throughput scale until consumers outnumber partitions and the extra ones sit idle.

import { sleep } from "k6";
import { Counter, Gauge } from "k6/metrics";
import { Consumer } from "k6/x/kafka";
import { brokers, env, summaryFile } from "./lib.js";

const VUS = parseInt(env("VUS", "3"));
const PARTITIONS = parseInt(env("PARTITIONS", "12"));
const TOTAL = parseInt(env("TOTAL", "300000"));
const TOPIC = env("TOPIC", "");
const RUN = env("RUN", `consumers${VUS}-partitions${PARTITIONS}`);

export const options = {
  vus: VUS,
  duration: env("DURATION", "40s"),
  thresholds: { bench_consume_errors: ["count < 10"] },
};

const firstPollAt = new Gauge("bench_first_poll_at");
const lastMessageAt = new Gauge("bench_last_message_at");
const consumeErrors = new Counter("bench_consume_errors");
const consumed = new Counter("bench_messages");

// Created on each VU's first iteration, not in the init context: k6 also runs the init context
// for the setup/teardown/summary instance, and a consumer created there joins the group, gets
// assigned partitions and never polls them.
let consumer = null;

function makeConsumer() {
  return new Consumer({
    brokers,
    // One group for all VUs. (Date.now() here would run once per VU and give each its own group.)
    groupId: env("GROUP", `bench-${RUN}`),
    groupTopics: [TOPIC],
    maxWait: "500ms",
    // Commit progress so a partition that moves during a rebalance resumes instead of being
    // re-read from the start (a Go duration, so nanoseconds).
    commitInterval: 200e6,
  });
}
export default function () {
  if (consumer === null) {
    firstPollAt.add(Date.now());
    consumer = makeConsumer();
  }
  try {
    const messages = consumer.consume({ maxMessages: 1000, expectTimeout: true });
    if (messages.length === 0) return;
    consumed.add(messages.length);
    lastMessageAt.add(Date.now());
  } catch (error) {
    consumeErrors.add(1);
    sleep(0.5);
  }
}

export function handleSummary(data) {
  const m = data.metrics;
  const drainMs = m.bench_last_message_at.values.max - m.bench_first_poll_at.values.min;
  data.bench = { run: RUN, consumers: VUS, partitions: PARTITIONS, total: TOTAL, drain_ms: drainMs };
  return { [summaryFile(`consume-${RUN}`)]: JSON.stringify(data), stdout: `\n${RUN}: done\n` };
}
