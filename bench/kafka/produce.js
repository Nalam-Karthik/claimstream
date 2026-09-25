// Producer throughput/latency benchmark with xk6-kafka.
//
// One run = one producer configuration. bench/run_kafka_matrix.sh sweeps acks, batching
// (linger + batch size), compression and message size and writes one summary JSON per run.
//
//   ACKS          0 | 1 | -1 (all)                         default -1
//   LINGER_MS     batch timeout, i.e. librdkafka linger.ms   default 5
//   BATCH         messages per produce() call               default 100
//   COMPRESSION   none | lz4 | zstd | snappy | gzip        default none
//   MSG_BYTES     approximate payload size                  default 512
//   PARTITIONS    partitions of the benchmark topic         default 12
//   VUS, DURATION                                            default 8, 30s
//   RUN           label used for the output file

import { sleep } from "k6";
import { AdminClient, Producer } from "k6/x/kafka";
import { claimPayload, brokers, env, summaryFile } from "./lib.js";

const ACKS = parseInt(env("ACKS", "-1"));
const LINGER_MS = parseInt(env("LINGER_MS", "5"));
const BATCH = parseInt(env("BATCH", "100"));
const COMPRESSION = env("COMPRESSION", "none");
const MSG_BYTES = parseInt(env("MSG_BYTES", "512"));
const PARTITIONS = parseInt(env("PARTITIONS", "12"));
const RUN = env("RUN", `acks${ACKS}-linger${LINGER_MS}-batch${BATCH}-${COMPRESSION}-${MSG_BYTES}b`);
const TOPIC = env("TOPIC", `bench.produce.${RUN}`);

export const options = {
  vus: parseInt(env("VUS", "8")),
  duration: env("DURATION", "30s"),
  thresholds: { kafka_writer_error_count: ["count == 0"] },
  summaryTrendStats: ["avg", "med", "p(95)", "p(99)", "max"],
};

const producerConfig = {
  brokers,
  topic: TOPIC,
  requiredAcks: ACKS,
  // A Go time.Duration on the extension side, i.e. nanoseconds; it becomes librdkafka linger.ms.
  batchTimeout: LINGER_MS * 1e6,
  batchSize: BATCH,
};
if (COMPRESSION !== "none") producerConfig.compression = COMPRESSION;
const producer = new Producer(producerConfig);

export function setup() {
  const admin = new AdminClient({ brokers });
  if (!admin.listTopics().some((t) => t.topic === TOPIC)) {
    admin.createTopic({
      topic: TOPIC,
      numPartitions: PARTITIONS,
      replicationFactor: 3,
      configEntries: [{ configName: "min.insync.replicas", configValue: "2" }],
    });
    sleep(2);
  }
  admin.close();
}

export default function () {
  const messages = [];
  for (let i = 0; i < BATCH; i++) {
    // Keyed by member id like the real topic, so writes spread over all partitions.
    const member = `M${String(Math.floor(Math.random() * 10000)).padStart(6, "0")}`;
    messages.push({ key: member, value: claimPayload(member, MSG_BYTES) });
  }
  producer.produce({ messages });
}

export function teardown() {
  producer.close();
  const admin = new AdminClient({ brokers });
  admin.deleteTopic(TOPIC);
  admin.close();
}

export function handleSummary(data) {
  data.bench = { run: RUN, acks: ACKS, linger_ms: LINGER_MS, batch: BATCH, compression: COMPRESSION, msg_bytes: MSG_BYTES, partitions: PARTITIONS };
  return { [summaryFile(`produce-${RUN}`)]: JSON.stringify(data), stdout: `\n${RUN}: done\n` };
}
