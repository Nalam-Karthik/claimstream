// Fills TOPIC (created beforehand by bench/run_kafka_matrix.sh) with TOTAL claim events, for
// consume.js to drain.
import { Producer } from "k6/x/kafka";
import { brokers, claimPayload, env } from "./lib.js";

const TOTAL = parseInt(env("TOTAL", "300000"));
const MSG_BYTES = parseInt(env("MSG_BYTES", "512"));
const BATCH = 1000;

export const options = {
  scenarios: { preload: { executor: "shared-iterations", vus: 4, iterations: Math.ceil(TOTAL / BATCH), maxDuration: "5m" } },
  thresholds: { kafka_writer_error_count: ["count == 0"] },
};

const producer = new Producer({ brokers, topic: env("TOPIC", ""), requiredAcks: 1, batchTimeout: 10e6, batchSize: BATCH, compression: "lz4" });

export default function () {
  const messages = [];
  for (let i = 0; i < BATCH; i++) {
    const member = `M${String(Math.floor(Math.random() * 10000)).padStart(6, "0")}`;
    messages.push({ key: member, value: claimPayload(member, MSG_BYTES) });
  }
  producer.produce({ messages });
}

export function teardown() {
  producer.close();
}
