-- trace_id travels from API through outbox to Kafka headers and worker logs.
ALTER TABLE outbox ADD COLUMN trace_id text NOT NULL DEFAULT '-';
