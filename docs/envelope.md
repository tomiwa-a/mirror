# Event envelope

Every event is JSON with a stable `id` and a versioned shape.

```json
{
  "id": "0f3c9b1e-6a4d-4c1e-9f2a-7d5e8c1b3a90",
  "version": 1,
  "source": "postgres",
  "table": "public.mirror_outbox",
  "op": "insert",
  "key": "loan:8f2a1c",
  "aggregate": "loan",
  "aggregate_id": "8f2a1c",
  "type": "loan.approved",
  "payload": { "amount_cents": 250000, "currency": "NGN" },
  "occurred_at": "2026-11-29T10:12:03.412Z",
  "lsn": "0/16B3748",
  "txid": 48213
}
```

| Field | Meaning |
|---|---|
| `id` | Dedupe key. Stable across retries and replays. |
| `version` | Envelope schema version. Currently `1`. |
| `op` | `insert`, `update`, or `delete`. Always `insert` in outbox mode. |
| `key` | `aggregate:aggregate_id`. Ordering key and NATS message key. |
| `occurred_at` | The outbox row's `created_at`, not the publish time. |

## Webhook headers

```
X-Mirror-Event-Id:    <id>
X-Mirror-Event-Type:  <type>
X-Mirror-Timestamp:   <unix seconds>
X-Mirror-Signature:   v1=<hex hmac_sha256(secret, timestamp + "." + raw_body)>
```

Receivers should reject timestamps older than five minutes and dedupe on `X-Mirror-Event-Id`.
