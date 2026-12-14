# Pre-AI Decision Gate

**Which monitoring checks actually need a second look?**

A local Python router for recurring service checks. Rules handle routine observations, flag exceptions and keep each alert pending until it is acknowledged. Your application decides whether a person or an AI assistant reviews it.

## Replay a sample

Clone this repository and use Python 3.10 or newer. No API keys or external packages are required.

```sh
python gate.py demo
```

```json
{"samples": 12, "reviews": 3, "quiet": 9}
```

The [synthetic fixture](example.jsonl) has twelve observations from a fictional service. The first check establishes a baseline, one exceeds the latency threshold and one reports an unhealthy service. The other nine finish locally. Replay simulates immediate acknowledgement at observation time, so it cannot measure transport delays, real model cost or missed incidents.

## Connect a monitor

Supply a single JSON object per check. Use Unix time in seconds and a unique observation ID within the stream. Generate a current example with Python, then run the CLI.

```sh
python -c "import json,time,pathlib; pathlib.Path('sample.json').write_text(json.dumps(dict(id='s1',stream='shop',observed=int(time.time()),healthy=True,latency_ms=80)), encoding='utf-8')"
python gate.py check sample.json
```

The first check intentionally exits with code 2. Inspect the pending review, then acknowledge it after review.

```sh
python gate.py pending shop
python gate.py ack shop s1
python gate.py replay example.jsonl
python -m unittest discover -v
```

Use `python gate.py --db path/to/gate.sqlite check sample.json` to choose the state file. Reuse that path on every invocation. The default is `gate.sqlite` in the working directory. Demo and replay use memory only.

| Check exit | Meaning | Caller action |
| --- | --- | --- |
| 0 | Quiet | End the check locally |
| 2 | Review required | Route the pending list to your reviewer |
| 1 | Invalid input or storage error | Report a collection or gate failure |

Treat unexpected process failures as errors. A successful `pending` or `ack` command returns the outstanding list, which may still contain other reviews.

## Decision rules

- Require review on a stream's first observation, unhealthy status, latency of at least 1,000 ms, a sample older than five minutes or 24 hours since the latest acknowledgement.
- Keep unresolved alerts visible across restarts and subsequent healthy observations. Acknowledging one ID leaves the others pending.
- Require strictly increasing timestamps per stream. Reject future observations, conflicting IDs, expired retries and malformed data. Exact retries within the freshness window return the current queue with `duplicate: true`. They do not establish fresh health.
- IDs and streams use 1–64 lowercase ASCII letters, digits, hyphens or underscores, starting with a letter or digit. `healthy` is a JSON boolean. `observed` and `latency_ms` are nonnegative integers.

## Embed the gate

```python
import time
from gate import Gate

gate = Gate("gate.sqlite", limit_ms=800, max_age=120, interval=21600)
receipt = gate.check({
    "id": "sample_001",
    "stream": "checkout",
    "observed": int(time.time()),
    "healthy": True,
    "latency_ms": 95,
})
print(receipt)
```

Use one trusted caller with a consistent policy per database. The gate stores the five sample fields and review state locally. Restrict database access and decide how long to retain it. Your scheduler supplies observations, handles missing runs, deduplicates delivery and authenticates reviewers. Periodic review runs on the next check, so a stopped scheduler needs separate monitoring.

[MIT license](LICENSE) · [Tommy Tang](https://github.com/tommytang2414)
