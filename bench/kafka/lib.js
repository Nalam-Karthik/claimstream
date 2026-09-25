export function env(name, fallback) {
  return __ENV[name] !== undefined && __ENV[name] !== "" ? __ENV[name] : fallback;
}

// Inside the compose network the brokers are kafka-N:9092 (see bench/run_kafka_matrix.sh).
export const brokers = env("BROKERS", "kafka-1:9092,kafka-2:9092,kafka-3:9092").split(",");

export function summaryFile(name) {
  return `${env("RESULTS_DIR", "/bench/results")}/${name}.json`;
}

const PADDING = "x".repeat(64 * 1024);

// A realistic claim event, padded to roughly `bytes` so message size can be swept.
export function claimPayload(member, bytes) {
  const body = {
    claim_id: `${Date.now()}-${Math.random().toString(36).slice(2)}`,
    member_id: member,
    provider_id: "P1",
    external_claim_id: `EXT-${Math.floor(Math.random() * 1e9)}`,
    procedure_code: "99213",
    billed_cents: 15000,
    service_date: "2026-03-01",
    submitted_at: new Date().toISOString(),
    notes: "",
  };
  const base = JSON.stringify(body).length;
  body.notes = PADDING.slice(0, Math.max(0, bytes - base));
  return JSON.stringify(body);
}
