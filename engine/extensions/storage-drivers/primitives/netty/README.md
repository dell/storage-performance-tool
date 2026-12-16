# [Netty](https://netty.io/)-based Storage Driver

Netty uses its own I/O worker thread pool. The count of these threads is controlled by the `storage-driver-threads`
configuration option; without it, the default route uses `max(4, hardware threads / 24)` event loops (see
`EventLoopDefaults`, and [When to set it](../../../../../cli/docs/EVENT_LOOPS.md#when-to-set-it)), and each step reports the count in `event.loops.json`. However the connection pool allows to keep much more open connections at any moment of time. The
count of the open connections may be limited by `storage-driver-limit-concurrency` configuration option.

## 1. Configuration Reference

| Name                                           | Type         | Default Value    | Description                                      |
|:-----------------------------------------------|:-------------|:-----------------|:-------------------------------------------------|
| storage-net-node-addrs                         | List of strings | 127.0.0.1 | The list of the storage node IPs or hostnames to use for HTTP load. May include port numbers.
| storage-net-node-connAttemptsLimit             | Integer >= 0 | 0 | The limit for the subsequent connection attempts for each storage endpoint node. The node is excluded from the connection pool forever if the node has more subsequent connection failures. The default value (0) means no limit.
| storage-net-node-port                          | Integer > 0 | 7 | The common port number to access the storage nodes, may be overriden adding the port number to the storage-driver-addrs, for example: "127.0.0.1:9020,127.0.0.1:9022,..."
| storage-net-node-slice                         | Flag | false | Slice the storage node addresses between the spt nodes using the greatest common divisor or not
| storage-net-bindBacklogSize                    | Integer >= 0 | 0 |
| storage-net-interestOpQueued                   | Flag | false |
| storage-net-keepAlive                          | Flag | true |
| storage-net-linger                             | Integer >= 0 | 0 |
| storage-net-reuseAddr                          | Flag | true |
| storage-net-rcvBuf                             | Fixed size >= 0 | 0 | The network connection input buffer size. Estimated automatically if 0 (default)
| storage-net-sndBuf                             | Fixed size >= 0 | 0 | The network connection output buffer size. Estimated automatically if 0 (default)
| storage-net-selectInterval                     | Integer > 0 | 100 |
| storage-net-tcpNoDelay                         | Flag | true |
| storage-net-timeoutMilliSec                    | Integer >= 0 | 30000 | The socket/response idle timeout (milliseconds). This is an idle timeout, not a total-request cap, so it does not penalize large-but-progressing transfers: a request fails when its response stays silent this long after its last request byte left for the socket, or within twice this long when its upload stops making progress. Bytes already in the socket buffers do not count as progress. 0 sets it to the largest value, `Integer.MAX_VALUE` ms (about 24.8 days). List-heavy workloads against large buckets may need more idle headroom (slow delimiter seeding/pagination) -- see the Connection Timeout section below.
| storage-net-ioRatio                            | 0 < Integer < 100 | 80 | Internal [Netty's I/O ratio parameter](https://github.com/netty/netty/issues/1154#issuecomment-14870909). It's recommended to make it higher for large request/response payload (>1MB)
| storage-net-transport                          | Enum | epoll | The I/O transport to use (see the [details](http://netty.io/wiki/native-transports.html)). By default uses "epoll". "nio" is the most compatible. For Linux, "iouring" is an alternative; for MacOS/BSD use "kqueue" (requires rebuilding).
| storage-net-ssl-ciphers                        | List of strings | null | The list of ciphers to use if SSL is enabled. First cipher in the list that matches is applied. Make sure to match used ciphers and protocols. 
| storage-net-ssl-enabled                        | Flag | false | The flag to enable the load through SSL/TLS. Currently only HTTPS implementation is available. Have no effect if configured storage type is filesystem.
| storage-net-ssl-jsseProvider                   | String | auto | TLS stack for `pqcMode` `prefer` and `require`, not used by `off`: `auto` uses the JDK's TLS when it offers a configured PQC group (or none is configured, or `protocols` lacks TLSv1.3), otherwise `BCJSSE`; `BCJSSE` uses Bouncy Castle TLS with the JDK's AES-GCM for records; another name is used as given. A blank value means `auto`.
| storage-net-ssl-namedGroups                    | List of strings | X25519MLKEM768, x25519, secp256r1 | TLS named groups (key exchange curves) offered during the handshake. The first group supported by the target is selected.
| storage-net-ssl-pqcMode                        | String | prefer | Post-quantum TLS mode: `off` (classical groups only, on the JDK's TLS stack), `prefer` (attempt PQC with classical fallback), or `require` (PQC groups only, over TLS 1.3; refused at start when PQC cannot be offered). Any other value is refused at start.
| storage-net-ssl-protocols                      | List of strings | TLSv1.3, TLSv1.2 | The list of secure protocols to use if SSL is enabled 
| storage-net-ssl-provider                       | String | JDK | The SSL provider. Only "JDK" is supported: with TLS enabled, "OPENSSL" or "OPENSSL_REFCNT" stops the engine at start, because the bundle does not ship netty-tcnative
| storage-net-writeSpinCount                     | Integer | 1 | Maximum loop count for a write operation until WritableByteChannel.write(ByteBuffer) returns a non-zero value.

## 2. Node Balancing

Spt uses the round-robin way to distribute I/O tasks if multiple storage endpoints are used.
Spt will try to distribute the active connections equally among the endpoints if a connection fails.

## 3. SSL/TLS

```bash
java -jar spt-<VERSION>.jar \
    --storage-net-ssl-enabled \
    --storage-net-node-port=9021 \
    ...
```

### Post-Quantum TLS (PQC)

When SSL is enabled, the driver defaults to `pqcMode=prefer`. It offers hybrid post-quantum key exchange groups (`X25519MLKEM768`, `x25519`, `secp256r1`) during the TLS 1.3 handshake, and falls back to a classical group when the target does not accept PQC. With the default `jsseProvider=auto`, the JDK's own TLS stack carries the handshake when the JDK offers the PQC group (JDK 25), and Bouncy Castle TLS otherwise (JDK 21). See [`cli/docs/PQC_TLS.md`](../../../../../cli/docs/PQC_TLS.md) for the stacks and their cost.

To require PQC (PQC groups only, over TLS 1.3; a target that does not accept PQC fails the operation):

```bash
java -jar spt-<VERSION>.jar \
    --storage-net-ssl-enabled \
    --storage-net-ssl-pqcMode=require \
    ...
```

To force classical TLS (no post-quantum group on any JDK):

```bash
java -jar spt-<VERSION>.jar \
    --storage-net-ssl-enabled \
    --storage-net-ssl-pqcMode=off \
    ...
```

See [`cli/docs/PQC_TLS.md`](../../../../../cli/docs/PQC_TLS.md) for the full guide including verification, troubleshooting, and driver coverage.

## 4. Connection Timeout

Default is 30 seconds (see the Configuration Reference above). Raise it for workloads where
a channel can legitimately go idle for a while without being stuck -- LIST against large
buckets is the main example (slow delimiter seeding/pagination can look idle from the
client's perspective even though the server is still working); `engine/tools/listtest.local.sh`
already does this via its own `LIST_HTTP_TIMEOUT_MS` (defaults to 5 minutes for exactly that
reason):

```bash
java -jar spt-<VERSION>.jar \
    --storage-net-timeoutMilliSec=300000 \
    ...
```

The timer runs per connection and restarts on every read and every completed write, so a long
PUT, part or GET that keeps moving never times out, however long it takes. A request whose
response never comes fails this long after its last request byte was handed to the socket. An
upload the target stops reading fails within twice the timeout of its last progress: a large body
is one write, or a run of TLS records, whose progress the timer samples once per period. An idle
pooled connection with no request in flight is not failed and stays in the pool. A timeout of 0
sets the largest value, `Integer.MAX_VALUE` ms (about 24.8 days).

The timer sees the client's own outbound buffer, not the kernel's socket buffers. Once the last
request byte is handed to the socket, the response clock starts, even if the target is still
reading the body's tail from those buffers. With large socket buffers (`storage-net-sndBuf`, and
the target's receive buffer) and a target reading slowly, that tail can take longer than the
timeout and the request fails while the target is still reading. Raise the timeout if that
happens.

## 5. I/O Buffer Size

Spt automatically adopts the input and output buffer sizes depending on the step info. For
example, for *create* I/O type the input buffer size is set to the minimal value (4KB) and the
output buffer size is set to configured data item size (if any). If *read* I/O type is used the
behavior is right opposite - specific input buffer size and minimal output buffer size. This
improves the I/O performance significantly. But users may set the buffer sizes manually.

Example: setting the *input* buffer to 100KB:
```bash
java -jar spt-<VERSION>.jar \
    --storage-net-rcvBuf=100KB \
    ...
```

Example: setting the *output* buffer to 10MB:
```bash
java -jar spt-<VERSION>.jar \
    --storage-net-sndBuf=10MB \
    ...
```
