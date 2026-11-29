# webhook

Sends each event as a signed HTTP POST.

```yaml
sinks:
  customer_hooks:
    type: webhook
    url: "${HOOK_URL}"
    secret: "${HOOK_SECRET}"
    timeout: 10s                    # default
    max_attempts: 8                 # default; backoff 1s to 1m
    concurrency: 4                  # default, per sink
```

## Request

```
X-Mirror-Event-Id:    <id>
X-Mirror-Event-Type:  <type>
X-Mirror-Timestamp:   <unix seconds>
X-Mirror-Signature:   v1=<hex hmac_sha256(secret, timestamp + "." + raw_body)>
```

Receivers should verify the signature, reject timestamps older than five minutes, and dedupe on `X-Mirror-Event-Id`.

## Semantics

| Response | Result |
|---|---|
| 2xx | delivered |
| 408, 425, 429, 5xx, timeout, connection error | retried with backoff |
| any other status, including 3xx | permanent: dead-lettered |

Redirects are never followed, and response bodies are read up to 64 KiB.

## Gotchas

- There is no connectivity check, because the only way to test a webhook is to call it. Use `mirror sink test <name> --send`.
- `concurrency` is per sink, so one slow customer cannot occupy every worker.
