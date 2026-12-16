# Post-Quantum Cryptography (PQC) TLS

SPT supports post-quantum TLS handshakes on the Netty HTTPS path, allowing you to benchmark storage targets with PQC-capable key exchange. This is useful for measuring potential overhead from PQC negotiation/decode paths on storage infrastructure.

PQC support covers the Netty HTTPS drivers: `s3`, `s3-rdma`, `s3-tables`, `atmos` and `swift`. The `s3-aws` (AWS SDK) driver does not read these settings.

> **No new CLI flags required.** `pqcMode` defaults to `prefer`: the driver offers hybrid post-quantum key exchange groups and falls back to classical TLS when the target does not accept them. Which TLS stack carries the handshake depends on the JDK; see [TLS stack and cost](#tls-stack-and-cost).

---

## How It Works

When SSL is enabled (HTTPS endpoints), the Netty driver:

1. Chooses the TLS stack from `pqcMode` and `jsseProvider`. The stack is either the JDK's own TLS (`SunJSSE`) or Bouncy Castle TLS (`BCJSSE`), which is loaded per TLS context, with no JVM-global provider mutation.
2. Offers the configured named groups during the TLS 1.3 handshake. By default these are `X25519MLKEM768` (post-quantum hybrid), `x25519` and `secp256r1` (classical).
3. Logs the TLS stack once per step, and the negotiated TLS protocol, cipher, key-exchange group and stack once per driver, from its first handshake.

The behavior is controlled by `pqcMode`:

| Mode | Behavior |
|------|----------|
| `prefer` (default) | Offers the configured groups and falls back to a classical group when the target does not accept PQC. The fallback is silent: check the logged group. |
| `require` | Offers only the post-quantum groups, over TLS 1.3 only. A target that does not accept one refuses the handshake, and the operation fails. |
| `off` | Classical TLS. Offers no post-quantum group on any JDK, and uses the JDK's own TLS stack. |

### `prefer`

With the default `jsseProvider` (`auto`), the stack is the JDK's own TLS when the JDK's ClientHello offers one of the configured post-quantum groups, when no post-quantum group is configured, or when `protocols` lacks `TLSv1.3` (no TLS stack offers a post-quantum group over TLS 1.2). Otherwise it is `BCJSSE`. On the JDK 25 image the JDK offers `X25519MLKEM768`, so `prefer` runs on `SunJSSE`. On Temurin 21, `SunJSSE` does not offer it, so `prefer` runs on `BCJSSE`.

### `require`

`require` offers only the post-quantum groups in `namedGroups`, over TLS 1.3 only, so a target with classical key exchange or TLS 1.2 refuses the handshake.

- The driver stops at start, before any operation, when:
  - `protocols` does not contain `TLSv1.3`;
  - `namedGroups` has no post-quantum group;
  - the TLS stack's ClientHello would not offer a post-quantum group (for example `jsseProvider=SunJSSE` on JDK 21).
- A refused handshake fails its operation. Each step logs one ERROR that names `pqcMode=require` and the offered groups.
- Exit codes:
  - a single-node `s3` run exits 1, because bucket provisioning fails;
  - `atmos`, or a multi-node run whose first node offers PQC and another node does not, exits 0 with the failures counted;
  - a multi-node run whose first node is classical exits 1, because bucket provisioning uses that node.

### `off`

`off` offers no post-quantum group on any JDK, and always uses the JDK's own TLS stack. `jsseProvider` does not change it.

- With an empty `namedGroups`, `off` offers `x25519, secp256r1, secp384r1`.
- Post-quantum groups are removed from a list that also has classical groups.
- A list with only post-quantum groups is refused at start.
- Before 5.17.2, `off` negotiated `X25519MLKEM768` on the 5.17.0 and 5.17.1 images, because the JDK offered it. On Temurin 21 it was classical. Results from those releases with `off` may include PQC; compare them only with runs of the same release, mode and stack.

---

## Engine Configuration

PQC settings live under `storage.net.ssl` in the Netty extension config schema. These are engine-level settings with sensible defaults; most users do not need to change them.

| Key | Type | Default | Description |
|-----|------|---------|-------------|
| `storage-net-ssl-pqcMode` | string | `prefer` | PQC TLS mode: `off`, `prefer` or `require`. Any other value is refused at start, including on replay. |
| `storage-net-ssl-jsseProvider` | string | `auto` | TLS stack for `prefer` and `require`: `auto` (see [TLS stack and cost](#tls-stack-and-cost)), `BCJSSE` (Bouncy Castle TLS), or another JSSE provider name, used as given. A blank value means `auto`. Not used by `off`. |
| `storage-net-ssl-namedGroups` | list | `X25519MLKEM768, x25519, secp256r1` | TLS named groups (key exchange curves) |
| `storage-net-ssl-provider` | string | `JDK` | SSL provider. Only `JDK` is supported: with TLS enabled, any other value (`OPENSSL`, `OPENSSL_REFCNT`) stops the engine at start, because the bundle does not ship netty-tcnative. |

These can be overridden via engine CLI flags using confuse's dash-separated path resolution. For example, to force `require` mode:

```
--storage-net-ssl-pqcMode=require
```

To force classical TLS, use `off`. From the `spt` CLI, pass it as an engine override:

```
--engine-override storage.net.ssl.pqcMode=off
```

The engine form is `--storage-net-ssl-pqcMode=off`.

The defaults also set `storage-net-ssl-protocols` to `TLSv1.3, TLSv1.2` (TLS 1.3 preferred, with 1.2 fallback).

---

## TLS stack and cost

### The TLS stack

- `auto` (default): the JDK's own TLS (`SunJSSE`) when its ClientHello offers a configured post-quantum group, when no post-quantum group is configured, or when `protocols` lacks `TLSv1.3`; otherwise Bouncy Castle TLS (`BCJSSE`), with the JDK's AES-GCM for records.
- `BCJSSE`: Bouncy Castle TLS, loaded by the engine itself. AES-GCM records are encrypted with the JDK's AES-GCM, not Bouncy Castle's own AES; handshakes and ChaCha20-Poly1305 records stay on Bouncy Castle.
- Another name, such as `SunJSSE`: used as given. On JDK 21, `SunJSSE` does not offer `X25519MLKEM768`, so `prefer` with `SunJSSE` negotiates `x25519`.

### Cost of `prefer`

Before 5.17.2, `prefer` (the default) encrypted HTTPS records with Bouncy Castle's pure-Java AES-GCM, which cost more client CPU than `off` for bulk data. The table below is a short local measurement, not a campaign: a shared host, loopback, `s3` PUT of 1 MiB objects, client CPU seconds per GiB.

| Run | JDK 25 | JDK 21 |
|-----|--------|--------|
| `prefer`, 5.9 to 5.17.1 | 17.9 s | 18.0 s |
| `prefer`, 5.17.2 (`auto`) | 5.5 s (`SunJSSE`) | 6.9 s (`BCJSSE`) |
| `off` | 5.3 to 5.4 s | 5.7 to 5.9 s |
| `prefer`, explicit `BCJSSE`, 5.17.2 | 6.1 s | 6.5 s |

The direction is what matters, not the exact ratio. From 5.17.2, `prefer` is cheaper than before. A lab comparison of 5.17.1 and 5.17.2 on the Java 25 image, against one S3 server, confirmed it: under `prefer`, 1 MiB objects took about a twelfth of the client CPU per operation, with 3.8 times (PUT) and 12.9 times (GET) the throughput, and 4 KiB objects about half the CPU per operation; `prefer` then cost the same as `off`. On JDK 21 it still runs `BCJSSE` and costs more client CPU than `off`. An explicit `BCJSSE` costs more than the default on JDK 25.

Record the `pqcMode`, the TLS stack (the `SSL/TLS stack:` line and the `stack=` field) and the JDK version with every result, and compare results only when these match.

---

## Verifying PQC Negotiation

SPT logs the TLS stack once per step:

```
SSL/TLS stack: SunJSSE
SSL/TLS stack: BCJSSE (Bouncy Castle TLS: handshakes and ChaCha20-Poly1305 records on Bouncy Castle, AES-GCM records on the JDK's AES-GCM; more client CPU than SunJSSE)
```

It logs the negotiated TLS protocol, cipher, key-exchange group and stack once per driver, from its first handshake:

```
negotiated TLS protocol=TLSv1.3, cipher=TLS_AES_128_GCM_SHA256, group=X25519MLKEM768, stack=BCJSSE
```

The `group=` field tells you what was negotiated:

- `X25519MLKEM768`: post-quantum;
- `x25519` or `secp256r1`: classical (TLS 1.3, or TLS 1.2 with ECDHE);
- `dhe`: TLS 1.2 with finite-field Diffie-Hellman;
- `none`: TLS 1.2 with RSA key exchange;
- `resumed-psk`: TLS 1.3 resumption, with no new key exchange;
- `unknown`: the group could not be read from the handshake.

Initialization logs at INFO level show the active configuration:

```
SSL/TLS protocols: TLSv1.3, TLSv1.2
SSL/TLS provider: JDK
SSL/TLS named groups: X25519MLKEM768, x25519, secp256r1
SSL/TLS JSSE provider: SunJSSE
SSL/TLS PQC mode: prefer
```

To check the group without the engine log:

1. Use the `group=` field of the `negotiated TLS` line first.
2. Otherwise, use the target's TLS log, or a packet capture of the ServerHello. In TLS 1.3 the ServerHello `key_share` extension is plaintext and names the selected group.
3. `-Djavax.net.debug=ssl:handshake` on the engine JVM prints the group only when `SunJSSE` is the stack. `BCJSSE` ignores it.

Under `BCJSSE`, the ClientHello may list `X25519MLKEM768` in `supported_groups` but send a key share only for `x25519`. A target that takes the first key share it supports then selects `x25519`, even though the hybrid group is listed. Check the logged group rather than the configuration. To make `BCJSSE` send the hybrid key share as well, set `SPT_JAVA_OPTS=-Dorg.bouncycastle.jsse.client.earlyKeyShares=X25519MLKEM768,x25519` in the environment of the SPT CLI. This applies to `prefer` on Java 21 and to an explicit `jsseProvider=BCJSSE`. On the Java 25 image, `prefer` and `require` use the JDK's TLS, which sends the hybrid key share.

---

## Driver Coverage

| Driver | PQC Support | Notes |
|--------|-------------|-------|
| `s3` | Yes | HTTPS over the Netty stack |
| `s3-rdma` | Yes | Shares the Netty control-plane TLS path |
| `s3-tables` | Yes | HTTPS over the Netty stack |
| `atmos` | Yes | HTTPS over the Netty stack |
| `swift` | Yes | HTTPS over the Netty stack |
| `s3-aws` | No | AWS SDK driver; these settings do not apply |

---

## Named Groups

The default named groups offer a hybrid-first negotiation strategy:

| Group | Type | Purpose |
|-------|------|---------|
| `X25519MLKEM768` | Post-quantum hybrid | X25519 + ML-KEM-768. Provides quantum-resistant key exchange with classical fallback in one round-trip. |
| `x25519` | Classical | Curve25519. Widely supported, strong classical security. |
| `secp256r1` | Classical | NIST P-256. Broadest compatibility fallback. |

The target selects the first group it supports from the client's offered list. If the target does not support `X25519MLKEM768`, the handshake proceeds with `x25519` or `secp256r1`. Under `require` only the post-quantum groups are offered; under `off` only the classical groups are.

---

## Troubleshooting

### `require` stops at start

The message names the setting that cannot offer PQC. For example:

- `pqcMode=require needs TLSv1.3 in storage.net.ssl.protocols`
- `pqcMode=require needs a post-quantum group in storage.net.ssl.namedGroups`
- `pqcMode=require: the TLS stack SunJSSE offers no post-quantum group of X25519MLKEM768` (use `jsseProvider=auto` or `BCJSSE`, or a JDK that offers the group)

### `require` handshake refused

A target without a post-quantum group, or one that negotiates only TLS 1.2, refuses the handshake. The operation fails, and each step logs one ERROR:

```
TLS handshake failed under pqcMode=require (offered groups: ...; TLSv1.3 only): ...
```

### Unknown `pqcMode`

A value other than `off`, `prefer` or `require`, such as `hybrid`, stops the engine at start and lists the valid values. This includes a replayed archive that records such a value.

### PQC provider unavailable

If you see `PQC TLS provider "BCJSSE" is unavailable`, the Bouncy Castle JARs are missing from the classpath:

- In `prefer` mode, TLS proceeds on the JDK's default TLS stack.
- With `jsseProvider=auto` and no Bouncy Castle JARs, the driver uses the JDK's TLS without a warning on JDK 25, which offers the PQC group, and logs the warning on JDK 21.
- In `require` mode, the driver stops at start with `is unavailable in require mode`.

Verify that the Bouncy Castle JARs (`bcprov-jdk18on`, `bctls-jdk18on`, `bcutil-jdk18on`) are present in the engine's runtime classpath. If using a custom Docker image, ensure the BC dependencies are included in the Netty extension.

### Named groups not applied

`failed to apply SSL named groups` is logged once per driver under `prefer` or `off`, when the TLS stack rejects the named-group setting. Unknown or unsupported group names do not raise it; check the logged `group=` field. Under `require` the error is raised instead of logged.

### TLS 1.2 negotiated instead of 1.3

The target may not support TLS 1.3. Check target-side TLS configuration. PQC key exchange requires TLS 1.3. If TLS 1.2 is negotiated, the handshake used classical key exchange regardless of the named groups configuration. Under `require` a TLS 1.2 handshake is refused.

### `provider` other than `JDK` stops at start

With TLS enabled, `storage.net.ssl.provider=OPENSSL` or `OPENSSL_REFCNT` stops the engine at start with:

```
storage.net.ssl.provider=OPENSSL is not supported because the bundle does not ship netty-tcnative; use storage.net.ssl.provider=JDK
```

Any other value stops it with `Unknown storage.net.ssl.provider "<value>"; valid value: JDK`. The value is trimmed and case-insensitive, so ` jdk ` means `JDK`; a blank value means `JDK`.

Use `storage.net.ssl.provider=JDK`, the default. With TLS disabled the setting is ignored.
