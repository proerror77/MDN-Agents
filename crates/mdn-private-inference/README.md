# Private CPU classifier

An internal Agent Stack subprocess for a single approved org, app and model
release. The trusted launcher must verify the signed release, authorize the
caller and task, set org/app from that identity and own the stdin pipe. Scope
fields are consistency checks. They do not authenticate an untrusted caller.
Use a read-only bundle directory. Replace or stop the process when a release
changes or its authorization expires. The host must enforce OS isolation and
egress policy. This executable does not open sockets or call providers.

```sh
cargo test --locked --offline -p mdn-private-inference
cargo build --locked --offline -p mdn-private-inference
target/debug/mdn-private-inference "$BUNDLE_DIR" "$RELEASE_SHA256"
```

Pin the exact executable after building. A change in target, profile or
dependency features can change the executable digest. Apollo supplies the
trusted lowercase SHA-256 of the exact manifest bytes. The process verifies the
engine, base, tokenizer and every adapter before accepting requests. Missing,
incompatible and altered files fail startup. There is no fallback.

## Internal bundle v1

- `manifest.json` contains `version` 1, `orgId`, `appId`, `baseDigest`,
  `tokenizerDigest`, `engineDigest`, `quantization` set to `f32`, and
  `adapters`. Each binding carries `task`, `file`, `digest`, `baseDigest`,
  `datasetDigest`, `evaluationDigest`, and `authorizationId`. Foundry
  verifies lineage and rights. Digests refer to raw bytes.
- `base.json` holds `weights` with one row per class. Each feature corresponds
  to one literal, case-sensitive substring in `tokens` from `tokenizer.json`.
- Each adapter JSON contains the matching `task`, `baseDigest`, ordered
  `labels`, rank-by-feature `a` and class-by-rank `b`. With binary presence
  features x the classifier computes W x + B(A x) in f32. Ties use the first
  maximum. This is a small linear classifier with low-rank updates. It does
  not run generative language models, train adapters or require GPUs.
- Limits are 32 MiB total model files, 4096 features, 1024 classes, rank 256
  and 256 loaded adapters. These are input bounds, not performance claims.

## Protocol

Send one UTF-8 JSON object per line with string fields `id`, `orgId`,
`appId`, `task`, `text` and `adapterDigest`. Use unique IDs up to 256
bytes. A frame including newline may be at most 64 KiB. Read stdout while
writing. Four workers can return results out of order. Match by ID and
validate task and digests against the approved binding before accepting a
result. Success returns `id`, `ok` true, `releaseDigest`, `baseDigest`,
`adapterDigest`, `task`, `label` and ordered `logits`. Errors return
`ok` false, `error` and `id` (null for malformed or oversized frames).
Treat missing or uncorrelated responses as failures. Use launcher timeouts
and never retry against another provider.
