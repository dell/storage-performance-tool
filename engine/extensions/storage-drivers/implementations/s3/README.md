# S3 Storage Driver

Spt storage driver extention for testing of **S3 type storages**. The repo contains only the extension source code, the source code of the spt core and the full spt documentation is contained in the [`spt-base` repository](https://github.com/dell/storage-performance-tool).

# Content

1. [Features](#1-features)<br/>
2. [Deployment](#2-deployment)<br/>
        2.1. [Jar](#21-jar)<br/>
        2.2. [Docker](#22-docker)<br/>
3. [Configuration Reference](#3-configuration-reference)<br/>
        3.1. [S3 Specific Options](#31-s3-specific-options)<br/>
        3.2. [Other Options](#32-other-options)<br/>
4. [Usage](#4-usage)<br/>
    4.1. [Main functionality](#41-main-functionality)<br/>
    4.1. [HTTP functionality](#41-http-functionality)<br/>
    4.2. [Object Tagging](#42-object-tagging)<br/>
    4.3. [Versioning](#43-versioning)<br/>
    4.4. [Multipart Upload](#44-multipart-upload)<br/>
    4.5. [Standalone DELETE requests](#45-standalone-delete-requests)<br/>
5. [Minio S3 server](#5-minio-s3-server)<br/>

## 1. Features

* API version: 2006-03-01
* Authentification:
    * [v2](https://docs.aws.amazon.com/general/latest/gr/signature-version-2.html) (by default)
    * [v4](https://docs.aws.amazon.com/general/latest/gr/signature-version-4.html)
* SSL/TLS
* Item types:
    * `data` (--> "object")
    * `path` (--> "bucket")
* Automatic destination path creation on demand
* Path listing input (with XML response payload)
* Data item operation types:
    * `create`
        * [copy](https://github.com/dell/storage-performance-tool/tree/master/doc/usage/load/operations/types#12-copy-mode)
        * [Multipart Upload](https://github.com/dell/storage-performance-tool/tree/master/doc/usage/load/operations/composite)
    * `read`
        * full
        * random byte ranges
        * fixed byte ranges
        * content verification
        * [object tagging](https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectTagging.html)
    * `update`
        * full (overwrite)
        * random byte ranges
        * fixed byte ranges (with append mode)
        * [object tagging](https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html)
    * `delete`
        * full
        * [object tagging](https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjectTagging.html)
    * `noop`
* Path item operation types:
    * `create`
    * `read`
    * `delete`
    * `noop`

## 2. Deployment

## 2.1. Jar

Java 21+ is required to build/run.

1. Get the latest `spt-base` jar from the 
[maven repo](https://repo.maven.apache.org/maven2/io/github/dell/spt/spt-base/)
and put it to your working directory. Note the particular version, which is referred as *BASE_VERSION* below.

2. Get the latest `spt-storage-driver-coop` jar from the
[maven repo](https://repo.maven.apache.org/maven2/io/github/dell/spt/spt-storage-driver-coop/)
and put it in the `ext/` directory next to the base jar.

3. Get the latest `spt-storage-driver-netty` jar from the
[maven repo](https://repo.maven.apache.org/maven2/io/github/dell/spt/spt-storage-driver-netty/)
and put it in the `ext/` directory next to the base jar.

4. Get the latest `spt-storage-driver-http` jar from the
[maven repo](https://repo.maven.apache.org/maven2/io/github/dell/spt/spt-storage-driver-http/)
and put it in the `ext/` directory next to the base jar.

5. Get the latest `spt-storage-driver-s3` jar from the
[maven repo](https://repo.maven.apache.org/maven2/io/github/dell/spt/spt-storage-driver-s3/)
and put it in the `ext/` directory next to the base jar.

```bash
java -jar spt-base-<BASE_VERSION>.jar \
    --storage-driver-type=s3 \
    [<SPT CLI ARGS>]
```
## 2.2. Docker

[More deployment examples](https://github.com/dell/storage-performance-tool/tree/master/doc/deployment)

> NOTE: The base image doesn't contain any additonal load step types neither additional storage drivers. 

### 2.2.1. Standalone

Example:
```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    [<SPT CLI ARGS>]
```

### 2.2.2. Distributed

#### 2.2.2.1. Additional Node

Example:
```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --run-node
```

> NOTE: Spt uses `1099` port for RMI between spt nodes and `9999` for REST API. If you run several spt nodes on the same host (in different docker containers, for example) or if the ports are used by another service, then ports can be redefined:
> ```bash
> docker run \
>    --network host \
>    ghcr.io/dell/storage-performance-tool \
>    --run-node \
>    --load-step-node-port=<RMI PORT> \
>    --run-port=<REST PORT> 
> ```

#### 2.2.2.2. Entry Node

Example:
```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --load-step-node-addrs=<ADDR1,ADDR2,...> \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    [<SPT CLI ARGS>]
```

## 3. Configuration Reference

### AWS region

Set `storage.region` in engine YAML to select the region used for S3 signing:

```yaml
storage:
  region: us-west-2
```

The equivalent engine argument is `--storage-region=us-west-2`; the SPT CLI
exposes it as `spt run <workload> --region us-west-2`. The default is an empty
string: the driver then uses the region of a standard AWS endpoint
(`s3.amazonaws.com` is `us-east-1`, `s3.<region>.amazonaws.com` is `<region>`,
recognized when the step has one node address), else `us-east-1`. An explicit
region takes precedence over the endpoint's and logs one warning when they
differ. The `s3-rdma` and `s3-aws` drivers use the same order.

### Target-bucket provisioning

`storage.targetBucket.provision` (default `true`) controls whether the
controller engine may create a missing target bucket:

```yaml
storage:
  targetBucket:
    provision: false   # check target buckets, never create one
```

Before a step's configuration is sliced and before any slice or metrics context
starts, the controller engine resolves the step's static target buckets: the
bucket of `item.output.path` for a CREATE step, the bucket of `item.input.path`,
and the buckets an `item.input.file` names (an integrity manifest's `bucket`
column, or the first segment of absolute item names in an items CSV). It checks
each one with `HEAD /bucket`. A missing bucket is created only for the output
path of a CREATE step whose policy is true; every other bucket is checked only.
Only a 404 counts as missing. After a failed create the engine checks once more
and continues only if the bucket is now accessible. A failure ends the scenario
with a structured FAILED status before any slice starts.

Bucket requests reuse the step's endpoint and endpoint selection (logical
hostname, rotation, SNI and DNS server), TLS, signing credentials and version,
region, `storage.net.http.headers` and `storage.net.http.uri-args`, and per-path
credentials from `storage.auth.file`; a bucket is checked once per credential
that uses it, and contexts share a control client only when their effective
storage configuration is equal. An unreadable `storage.auth.file` or item input
file fails the step before it starts. They carry no object
metadata, tags, checksums or RDMA headers. A `storage.net.timeoutMilliSec` of
`0` is bounded to 30 seconds for these requests. A CreateBucket request to a
standard AWS endpoint outside `us-east-1` carries the region's location
constraint; any other endpoint gets an empty body. `s3-rdma` sends these
requests over plain HTTP, so the controller needs no RDMA device.

Per-operation expressions (`${...}`, `#{...}`) in the bucket segment of
`item.output.path` are rejected; dynamic prefixes after the bucket are
supported. An initialization expression (`%{...}`) in the bucket segment is
evaluated once by the controller and written into every slice's
configuration. Workers never create buckets; the Netty worker keeps its
existing bucket `HEAD` and versioning check. See the CLI guide
[Target Buckets](../../../../../cli/docs/TARGET_BUCKETS.md).

### Target bucket sets

`storage.targetBucket.count` (default `1`, at most `1000`) spreads a step's newly generated
objects over the buckets `<base>-0` to `<base>-<N-1>`, where `<base>` is the bucket of
`item.output.path`; the rest of the path is kept, so `/bench/prefix` gives `/bench-3/prefix`.
Each new object goes to member `floorMod(floorDiv(id, max(item.naming.shards, 1)), N)` of its
id. Existing objects keep the bucket their items file or manifest records, and
`item.input.path` is used as written. The controller engine checks and creates the members
like any target bucket. With `N > 1`, the engine rejects `storage.auth.file`, LIST, a CREATE
step with `item.input.path` or `item.input.file`, a pipeline CREATE sub-step after the first, a
mixed step with `item.input.path`, and expressions after the bucket in `item.output.path`; an initialization expression in the
bucket segment is evaluated once before the suffix is added.

`storage.targetBucket.names` (default empty, at most `1000`) names the members instead of
generating them, for buckets configured in advance. Member `i` is the `i`-th name, the bucket
segment of `item.output.path` is a placeholder, and placement, checks, creation and the rejections
above are the same. Names are used as written. Each must be unique and must not be empty or contain
`/`, `,`, `%`, `\`, `?`, `#`, `{`, `}`, whitespace or a control character. A list cannot be combined
with a count above `1`, and a list of one name is that single bucket.

```bash
java -jar spt-base-<VERSION>.jar \
    --storage-driver-type=s3 \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-output-path=/bench \
    --storage-targetBucket-count=4 \
    --load-op-limit-count=1000
```

### Endpoint selection

By default the driver pools connections to the configured node addresses. The
opt-in `storage.net.endpoint` settings instead choose the connect destination of
every request attempt:

```yaml
storage:
  net:
    node:
      addrs: [10.0.0.1, 10.0.0.2, 10.0.0.3]
      port: 9020
    endpoint:
      selection: round-robin        # default | round-robin | per-request-dns
      hostname: s3.example.com      # round robin only: Host, signing and TLS SNI
      connect:
        timeoutMilliSec: 30000      # TCP connect deadline in either mode
```

For `per-request-dns`, `storage.net.node.addrs` holds exactly one hostname, which
is resolved afresh for every request attempt:

```yaml
storage:
  net:
    node:
      addrs: [s3.example.com]
      port: 9021
    endpoint:
      selection: per-request-dns
      dns:
        server: 10.0.0.53           # optional IPv4[:port]; omitted = /etc/resolv.conf servers
        timeoutMilliSec: 5000       # total deadline of one lookup
```

The engine rejects:
- settings that do not apply to the selected mode;
- duplicate or non-IPv4 round-robin addresses;
- IPv6;
- `storage.net.node.slice`;
- every storage driver other than this one (`s3`).

Behavior, limits and log output are described in the CLI's
[Endpoint Selection](../../../../../cli/docs/ENDPOINT_SELECTION.md) guide.

### 3.1. S3 Specific Options

| Name                                           | Type         | Default Value    | Description                                      |
|:-----------------------------------------------|:-------------|:-----------------|:-------------------------------------------------|
| storage-auth-version                           | Int  | 2     | Specifies which auth version to use. Valid values: 2, 4.
| storage-object-fsAccess                        | Flag | false | Specifies whether filesystem access is enabled or not
| storage-object-tagging-enabled                 | Flag | false | Work (PUT/GET/DELETE) with object tagging or not (default)
| storage-object-tagging-tags                    | Map  | {}    | Map of name-value tags, effective only for the `UPDATE` operation when tagging is enabled. In a YAML or JSON defaults document, a number or boolean value is sent as its text (`7`, `true`, `1000.0`); a list or map value fails the step with a message that names the tag
| storage-object-versioning                      | Flag | false | Specifies whether the versioning storage feature is used or not. When on, the driver reads each bucket's versioning state at first use and enables versioning only on a bucket that has never had it; it leaves a suspended bucket alone and sends nothing when it can't read the state, with a warning, and reports what it found or changed. See [4.3.4](#434-mongoose-versioning-flag)
| storage-net-http-versioning                    | Flag | false | The Mongoose 3.x name for `storage-object-versioning`. Set to true, it turns `storage-object-versioning` on; set to false, it leaves it as it is. See [4.3.4](#434-mongoose-versioning-flag)
| storage-checksum-enabled                       | Flag | false | Compute and send a checksum header on write requests. Applies to both simple PUTs and individual multipart upload parts.
| storage-checksum-algorithm                     | String | md5 | S3 checksum algorithm: [md5, crc32, crc32c, sha1, sha256]. When multipart upload is active, the selected algorithm is applied per part.

**Default auth version.** Until a later release, a run that passes no `storage-auth-version` may not get the
default shown above. Each installed S3 driver extension (`s3`, `s3-aws`, `s3-rdma`, `s3-tables`) sets its own default,
2 or 4, and the one the engine loads last wins. The engine loads its extensions in the order in which the host lists
its `ext/` directory, so the same command can sign with V2 on one host and V4 on another (`s3-aws` itself does not use the
setting). Pass
`--storage-auth-version=4`, or `--storage-auth-version=2` for a legacy target that rejects SigV4, on every direct
engine run (`java -jar`, `run.sh` or the image). `spt run` always passes a version and is not affected.

### 3.2. Other Options

* A **bucket** may be specified with either `item-input-path` or `item-output-path` configuration option
* Multipart upload is configured via the `item-data-ranges-threshold` option (exposed by the CLI as `--part-size`). See [Multipart Upload](#44-multipart-upload) below for details.
* The default storage port is set to 9020 for the docker image

## 4. Usage

### 4.1. Main functionality

[Examples of spt core usage](https://github.com/dell/storage-performance-tool/tree/master/doc/getstarted)

### 4.1. HTTP functionality

> NOTE: Spt S3 SD depends on Spt HTTP SD, and the S3 bundle includes all the features of HTTP SD, so all http-specific parameters can be also used with this S3 driver.

[Examples of HTTP headers usage](https://github.com/dell/storage-performance-tool)

### 4.2. Object Tagging

https://docs.aws.amazon.com/AmazonS3/latest/dev/object-tagging.html

#### 4.2.1. Put Object Tags

https://docs.aws.amazon.com/AmazonS3/latest/API/API_PutObjectTagging.html

Put (create or replace) the tags on the existing objects. The `update` load operation should be used for this. 
The objects should be specified by an 
[item input](https://github.com/dell/storage-performance-tool/tree/master/doc/usage/item/input#items-input) 
(the bucket listing or the items input CSV file). 

Scenario example:
```javascript
var updateTaggingConfig = {
    "storage" : {
        "object" : {
            "tagging" : {
                "enabled" : true,
                "tags" : {
                    "tag0" : "value_0",
                    "tag1" : "value_1",
                    // ...
                    "tagN" : "value_N"
                }
            }
        }
    }
};

UpdateLoad
    .config(updateTaggingConfig)
    .run();
```

Command line example:
```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \ 
    --storage-auth-secret=**************************************** \
    --item-input-file=objects_to_update_tagging.csv \
    --item-output-path=/bucket1 \
    --storage-net-transport=nio \
    --run-scenario=tagging.js
```

***Note***:
> It's not possible to use the command line to specify the tag set, a user should use the scenario file for this

##### 4.2.1.1. Tags Expressions

Both tag names and values support the 
[expression language](https://github.com/dell/storage-performance-tool/blob/master/src/main/java/com/dell/spt/base/config/el/README.md):

Example:
```javascript
var updateTaggingConfig = {
    "storage" : {
        "object" : {
            "tagging" : {
                "enabled" : true,
                "tags" : {
                    "foo${rnd.nextInt()}" : "bar${time:millisSinceEpoch()}",
                    "key1" : "${date:formatNowIso8601()}",
                    "${e}" : "${pi}"
                }
            }
        }
    }
};

UpdateLoad
    .config(updateTaggingConfig)
    .run();
```

#### 4.2.2. Get Object Tags

https://docs.aws.amazon.com/AmazonS3/latest/API/API_GetObjectTagging.html

Example:
```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --read \
    --item-input-path=/bucket1 \
    --storage-object-tagging-enabled \
    [<SPT CLI ARGS>]
```

#### 4.2.3. Delete Object Tags

https://docs.aws.amazon.com/AmazonS3/latest/API/API_DeleteObjectTagging.html

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --delete \
    --item-input-file=objects_to_delete_tagging.csv \
    --storage-object-tagging-enabled \
    [<SPT CLI ARGS>]
```

### 4.3. Versioning

[What versioning is?](https://docs.aws.amazon.com/AmazonS3/latest/userguide/Versioning.html)

Create request is the only versioning operation that doesn't require version-id by default. It just creates a new
version for the same object. We can only retrieve the version-ids by specifying `item-input-file`. To create such file 
make sure to enable `--storage-object-versioning` flag and specify `item-output-file` path. 
Commands written for Mongoose 3.x can keep `--storage-net-http-versioning` instead, see
[4.3.4](#434-mongoose-versioning-flag).

With versioning on, the `s3` and `s3-rdma` drivers read the version from a `key~versionId` item name:

* READ (a `GET`, or a `HEAD` with `--storage-net-http-read-metadata-only`), STAT (a `HEAD`) and DELETE select that
  version with the `versionId` query parameter, for example `GET /bucket/key?versionId=<versionId>`.
* UPDATE sends the version in an `x-amz-version-id` request header. S3 has no in-place update of a version: a `PUT`
  always makes a new one.
* A successful operation whose response has an `x-amz-version-id` header renames the item `key~<versionId>` with
  that version, so the output items file records the version that was read, written or deleted. Without the header
  the item keeps its name: for a READ, STAT or DELETE that is the version it selected, but for a CREATE or UPDATE it
  is the previous version, not the one the `PUT` made.
* A failed operation keeps its `key~versionId` name, so with `--load-op-retry=true` the retry selects the same
  version. A READ or STAT naming a version that no longer exists fails with 404.
* Under V2 signing (`--storage-auth-version=2`, the default for the `s3` driver; `s3-rdma` and `s3-tables`
  default to 4, and `spt run` passes 4) the `versionId` value is signed decoded, as V2 requires; the URI
  carries it percent-encoded.
* A driver extension that overrides `dataUriPath` builds the versioned paths too: the driver passes it the whole
  `key~versionId` item and takes the `~versionId` suffix off the end of the path it returns. If the returned path
  doesn't end with that suffix, nothing is sent: the operation fails at once with `FAIL_UNKNOWN`, its concurrency
  permit is released, its connection is closed as for any failed operation (the next one opens a new connection),
  and `errors.log` records "Send HTTP request failure" (at ERROR the first
  time, then at DEBUG). It does not wait for `storage-net-timeoutMilliSec`, and it doesn't hang with that set to 0.
* A copy (a CREATE with `--item-input-path`) and an item above the multipart threshold (`item-data-ranges-threshold`,
  see [4.4](#44-multipart-upload)) don't select a version: they act on the current version, or on an object literally
  named `key~versionId`.
* Only the last `~` in the name's last path segment starts the version: a `~` with a `/` after it belongs to a
  path. A retried or recycled operation, or a copy, names its item by its whole path, so under
  `--item-output-path=/bucket/run~1` the retry of item `key` sends `/bucket/run~1/key`, and a response with a
  version renames it `/bucket/run~1/key~<versionId>`. A version ID that contains a `/` is not read from the name,
  so in recycle mode ([4.3.1.1](#4311-recycle-mode)) each cycle addresses `key~<versionId>` as a key and appends
  another suffix to it.
* A `~` in the key's own last segment, such as a naming prefix `run~1-` or a key `a~b` with no version, is
  ambiguous under this convention: the driver reads the text after it as a version ID. Avoid `~` in key names
  when versioning is on.

#### 4.3.1. PUT versions

There are two approaches to do load testing with versioning. But first stage is common:

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \ 
    --storage-auth-secret=**************************************** \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-output-file=itemsInitialList.csv \
    --storage-object-versioning=true \
    --item-output-path=/bucket \
    --load-op-limit-count=<N>
```

We create an `itemsInitialList.csv` that has objects that we are going to version. Next step is different for the 
two approaches.

#### 4.3.1.1. Recycle mode

First approach is to use the recycle mode, `--load-op-recycle-mode=true`. We pass the list of objects to version and specify the
`limit-count=<N*M>` where `N` - is the length of the intial list and `M` is the amount of versions per object. Be aware
that `recycle-mode` doesn't guarantee the exact amount of versions per object. But the average amount will be `M`.

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \
    --storage-auth-secret=**************************************** \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-input-file=itemsInitialList.csv \
    --storage-object-versioning=true \
    --load-op-recycle-mode=true \
    --load-op-limit-count=<N*M>
```

There is a constraint. You need to have a large enough input-file so that Spt always has work to do in order to get
max throughput. Because it can't send a new request on the same item until it's acked. And if we consider let's say 100ms
latency for a small object then Spt should have enough objects to process during those 100ms to not stay idle. 

To determine that amount check your latency and throughput when doing regular s3 PUTs. If you do 50000 op/s and your 
latency is 100ms then the initial list must be 5000 objects.

As a side-note: if you want to get a list of items for this test (e.g. to pass it to read test) make sure to 
enable `load-op-output-duplicates` flag as by default spt doesn't print the duplicates created by recycle mode.

#### 4.3.1.2. Long input file

Another approach requires using command line tools after the common step but guarantees the exact amount of versions per 
object. Instead of recycling object we can provide Spt a list of objects which would already have copies of the 
same object. This can be achieved for example via: 

```bash
for i in {1..1000}; do cat itemsInitialList.csv; done > itemsWithVersionsList.csv
```

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \ 
    --storage-auth-secret=**************************************** \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-input-file=itemsWithVersionsList.csv \
    --storage-object-versioning=true 
```


#### 4.3.2. GET versions

Unlike PUT operations, GETs are simple. You need to have an `input-file` with versions like this generated by 
PUT load:

```
/bucket/97bdgavrlkp0~161458,10cf8e8ba060d304,100,0/0
/bucket/gx8zqoy6fvtd~161494,1ee9b7ffddbddcd1,100,0/0
/bucket/vs71f8k3cnx9~161504,3a0e47edc025f71d,100,0/0
/bucket/hg9ai03dthjm~161516,1fe09f7b49e09712,100,0/0
/bucket/m3stkc24nmdp~161517,2860e144acfb5d0d,100,0/0
```

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \ 
    --load-op-type=read \
    --storage-auth-secret=**************************************** \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-input-file=itemsWithVersionsList.csv \
    --storage-object-versioning=true
```

#### 4.3.3. DELETE versions

DELETEs are also simple. An `input-file` is again required.

```bash
docker run \
    --network host \
    ghcr.io/dell/storage-performance-tool \
    --storage-auth-uid=user1 \ 
    --load-op-type=delete \
    --storage-auth-secret=**************************************** \
    --storage-net-node-addrs=<NODE_IP_ADDRS> \
    --item-input-file=itemsWithVersionsList.csv \
    --storage-object-versioning=true
```

#### 4.3.4. Mongoose versioning flag

Mongoose 3.x turns on S3 versioning with `--storage-net-http-versioning=true`. The engine accepts that flag as a
synonym with the S3 driver types `s3`, `s3-rdma`, `s3-tables` and `s3-aws`, from the command line, a scenario's
`.config()` or `.append()`, and posted defaults (`spt run --engine-override storage.net.http.versioning=true`). It sets
`storage-object-versioning` to true before the step starts, on the step configuration or on the `.append()` context
that sets the synonym, so the drivers and every worker in a distributed run get the setting. When the synonym is set
for the whole step, the step's `config.yaml` shows both keys true. Each engine logs this notice once:

```
The argument "storage-net-http-versioning" is the Mongoose name for S3 versioning, use "storage-object-versioning" instead
```

Either flag set to true turns versioning on. The synonym set to false, or not set, changes nothing: it never turns
`storage-object-versioning` off. So a scenario step's `.config()` can't turn off a synonym given on the command line
or in posted defaults by setting it to false: set both keys to false in that `.config()`. What versioning then does
depends on the driver:

* `s3` and `s3-rdma` read each bucket's versioning state (`GET ?versioning`) at first use, once per bucket per
  driver, and act on its `Status`:
  * `Enabled`: nothing is sent; the notice says versioning is already enabled.
  * No `Status`, so the bucket has never been versioned: `PUT ?versioning` enables it, signed with the bucket's
    credential and carrying the configured headers, as the check is. Versioning stays on after the run. A warning
    says it was enabled by this run, or that it could not be enabled, with the status or the timeout.
  * `Suspended`, with or without MFA delete: an administrator chose it, so nothing is sent, and a warning says the
    bucket was left alone.
  * Any other status: SPT doesn't recognize it and leaves it alone, so nothing is sent, and a warning quotes it.
  * The check fails (an error status, a timeout or a connection failure), or its body is not a
    `VersioningConfiguration` SPT can read: nothing is sent, and a warning names the bucket and the cause.

  The body is read by element name, whatever namespace prefix, declarations or attributes it carries. After a warning
  the run goes on un-versioned, unless the warning says this run enabled versioning. The notice that versioning is
  already enabled goes to the step's `messages.log`, and every warning to `errors.log`.
  On a distributed run the entry engine copies each worker's notices into its own two logs, prefixed with the node,
  when the step stops and before it publishes the total metrics. Each read of the workers' notices, when the step
  starts, stops and closes, waits at most 10 seconds, and a worker that doesn't answer in time is left out with a
  warning. A later read skips, at once and with a warning, a worker whose earlier read hasn't returned, and every
  worker once 32 such reads are outstanding in the engine. Each engine also writes them to
  `log/<step id>/bucket.versioning.log`, which only carries them to the entry engine; it is not a result file. The
  engine's log API lists and serves it as `BucketVersioning`, but the CLI doesn't fetch it. Written
  items are named `key~versionId` when the target returns a version ID.
* `s3-aws` only splits `key~versionId` input names into the key and the version. It sends no bucket versioning
  request, and written items keep plain names.
* `s3-tables` manages its own paths, so the setting has no effect.

With `--storage-driver-type=swift` the flag keeps its Swift meaning and doesn't set `storage-object-versioning`.

The synonym is qualified on a SeaweedFS target for the bucket check, the versioned names and the configuration
record, and not yet on ECS or ObjectScale. The versioned requests it turns on are the ones
`storage-object-versioning` already sends.

### 4.4. Multipart Upload

S3 [Multipart Upload](https://docs.aws.amazon.com/AmazonS3/latest/dev/mpuoverview.html) allows large objects to be uploaded in parallel parts. SPT supports a complete MPU lifecycle including automatic abort and per-part retry.

#### 4.4.1. Enabling MPU

Set `item-data-ranges-threshold` to the desired part size. Any object whose size exceeds this threshold is automatically split into parts and uploaded via the MPU API. A read of such an object is split the same way: each part is read with a range GET, in parallel, with no initiate or complete request. The CLI exposes this as `--part-size`.

**Scheduling note:** cooperative storage drivers derive MPU object and part scheduling limits from the configured concurrency and the observed multipart geometry. They also apply bounded child-operation backpressure, so direct JAR users do not need `load-batch-size=1` for MPU correctness. Setting `load-batch-size=1` remains a conservative troubleshooting option for unusually constrained test environments.

#### 4.4.2. Lifecycle

Each multipart upload proceeds through four phases:

1. **Initiate** -- `POST /<bucket>/<key>?uploads` returns an upload ID.
2. **Upload Parts** -- each part is uploaded in parallel via `PUT /<bucket>/<key>?partNumber=N&uploadId=ID`. Parts share the concurrency pool configured by `storage-driver-limit-concurrency`.
3. **Complete** -- `POST /<bucket>/<key>?uploadId=ID` with an XML body listing all part numbers and ETags.
4. **Abort** (on failure) -- `DELETE /<bucket>/<key>?uploadId=ID` cleans up incomplete uploads when part retries are exhausted.

#### 4.4.3. Concurrency Limits

The maximum concurrency of multipart uploads and split reads can be restricted at the storage driver level via the `storage-driver-limit-multipart` configuration:
- `storage-driver-limit-multipart-objects`: Restricts how many multipart uploads can be active, or split reads being started, simultaneously (0 = derived from the concurrency limit).
- `storage-driver-limit-multipart-parts`: Restricts how many parts or ranges of a *single* object can be in flight simultaneously, creating a sliding window of parts (0 = derived from the concurrency limit).

With both at 0 and a non-zero concurrency limit, the window is derived from it: for uploads, from the first object's part count; for each split read, from its own range count. With the concurrency limit at 0 (unlimited), uploads derive it from the I/O worker count. Split reads then have no limit on how many are started unless `storage-driver-limit-multipart-objects` is set, in which case they take object permits. Each read's ranges in flight are limited by `storage-driver-limit-multipart-parts` if it is set; otherwise, with an object limit, by a part window derived from the I/O worker count, and without one, not at all.

These limits operate *within* the global `storage-driver-limit-concurrency` pool and are useful for preventing connection pool exhaustion when testing with high concurrency.

#### 4.4.4. Part-Level Retry

Individual parts are retried up to 3 times on failure. Only after all retries for a part are exhausted does the engine abort the entire multipart upload. This prevents a single transient network error from wasting all successfully uploaded parts.

#### 4.4.5. Per-Part Checksums

When `storage-checksum-enabled=true`, the selected checksum algorithm is applied to **each individual part upload**. The checksum is computed over the part's data slice and sent in the appropriate S3 header (`Content-MD5` for MD5, or `x-amz-checksum-<algorithm>` for CRC32/CRC32C/SHA1/SHA256).

#### 4.4.6. Reporting

Multipart uploads are logged to `parts.upload.csv` (in the step's log directory) with the header `Phase,ItemPath,UploadId,PartNumber,StartTs,Duration[us],Latency[us],Bytes`: one `INIT` row per initiation, one `PART` row per part (written with the upload's `COMPLETE` row), one `COMPLETE` row per completion answer and one `ABORT` row per abort answer. `spt run` fetches it as `<stepID>.multipart.csv` for a single-engine step.

#### 4.4.7. Example: Scenario File (JAR users)

Users running the engine JAR directly can configure MPU in a JavaScript scenario file:

```javascript
Load
    .config({
        "item": {
            "data": {
                "size": "1GB",
                "ranges": {
                    "threshold": "64MB"
                }
            },
            "output": {
                "path": "/my-bucket"
            }
        },
        "load": {
            "batch": {
                "size": 1
            },
            "op": {
                "limit": {
                    "count": 100
                }
            }
        },
        "storage": {
            "auth": {
                "uid": "accessKey",
                "secret": "secretKey"
            },
            "net": {
                "node": {
                    "addrs": ["s3.example.com"]
                }
            }
        }
    })
    .run();
```

To also enable per-part checksums, add:

```javascript
        "storage": {
            "checksum-enabled": true,
            "checksum-algorithm": "crc32c",
            // ... auth and net config ...
        }
```

Or via command-line flags:

```bash
java -jar spt-base-<VERSION>.jar \
    --storage-driver-type=s3 \
    --storage-net-node-addrs=s3.example.com \
    --storage-auth-uid=accessKey \
    --storage-auth-secret=secretKey \
    --item-data-size=1GB \
    --item-data-ranges-threshold=64MB \
    --item-output-path=/my-bucket \
    --load-batch-size=1 \
    --load-op-limit-count=100 \
    --storage-checksum-enabled \
    --storage-checksum-algorithm=crc32c
```

### 4.5. Standalone DELETE requests

The engine's standalone DELETE request type is handled explicitly before the legacy
single-object, versioning, and object-tagging branches:

* One target produces one signed `DELETE /<bucket>/<key>` (`DeleteObject`) request.
* Two through 1,000 same-bucket targets produce one signed, non-quiet
  `POST /<bucket>?delete` (`DeleteObjects`) request. The XML body retains every key and
  optional requested version and includes the required `Content-MD5` header.
* A target without a version ID uses current-key semantics. A target with a version ID
  uses the standard `versionId` selector for a single request or the `VersionId` XML
  element in a batch request. Exact-version targets are never downgraded silently.
* `storage-object-tagging-enabled` does not transform a standalone object DELETE into a
  tagging request. Existing cleanup and mixed-workload DELETE operations keep their
  established single-object behavior; legacy exact-version DELETE also uses the standard
  `versionId` query selector.

Non-quiet batch responses are reconciled by requested key and version identity. A full
response accepts every target; a valid mixture of `Deleted` and `Error` entries produces
a partial request result. Missing, duplicate, malformed, oversized, or unexpected
identities fail the logical request conservatively and fail every target as a protocol defect. Transport
or service failure likewise fails every target operationally. The adapter does not emit
new per-request logs or include request bodies, credentials, object keys, or version IDs
in protocol-failure log messages.

## 5. Minio S3 server

For tests, a [`minio/minio`](https://github.com/minio/minio) S3 server is used. 
It can be deployed to test the spt commands and S3-specific scenarios if there is no access to real S3 storage.

Example:
```
docker run -d --name s3_server \
        -p 9000:9000 \
        --env MINIO_ACCESS_KEY=user1 \
        --env MINIO_SECRET_KEY=secretKey1  \
        minio/minio:latest \
        server /data
```

Spt run:
```
docker run --network host \
        ghcr.io/dell/storage-performance-tool  \
        --storage-net-node-port=9000 \
        --storage-auth-uid=user1 \
        --storage-auth-secret=secretKey1 \
        --storage-net-node-addrs=localhost 
```
