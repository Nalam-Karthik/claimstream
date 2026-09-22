from prometheus_client import Counter, Histogram

LATENCY_BUCKETS = (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60)

claims_ingested = Counter("claimstream_claims_ingested_total", "Claims accepted by the API", ["outcome"])
ingest_ack_seconds = Histogram(
    "claimstream_ingest_ack_seconds", "Time from produce() to broker ack in the API", buckets=LATENCY_BUCKETS
)
claims_processed = Counter(
    "claimstream_claims_processed_total", "Claims processed by adjudicators", ["source", "outcome"]
)
batch_size = Histogram(
    "claimstream_batch_messages", "Messages per consumer batch", buckets=(1, 10, 50, 100, 250, 500, 1000)
)
batch_seconds = Histogram(
    "claimstream_batch_seconds", "Wall time to process one batch", ["source"], buckets=LATENCY_BUCKETS
)
end_to_end_seconds = Histogram(
    "claimstream_end_to_end_seconds", "submitted_at -> decision committed", buckets=LATENCY_BUCKETS
)
