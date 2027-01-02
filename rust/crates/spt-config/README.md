# Native engine configuration

`Config::load()` reads the embedded schema and defaults. Clone the result for each
independent step. Call `apply_args(&[String])` for engine flags and
`merge(&serde_json::Value)` for each scenario configuration object, in order.
Each successful call replaces the affected leaves. A rejected call changes
nothing. Both methods return `Result<(), String>`. The caller assigns the exit
code, normally 2 for an invalid argument and 1 for a scenario failure.

Use `values()` for engine getters, `schema()` for discovery and `redacted()` for
reports. Only the first contains live credentials. The report masks nonempty
auth UID, secret and token fields, credential headers and common signing query
parameters. Keep credentials in their designated fields. Arbitrary strings
such as comments and file paths are not scanned for secrets. The resolver never
opens a configured file. The runtime must restrict file access at the point
of use.

## Expression environment

Use `Config::load()` for requests and node startup. This is the default and
rejects all `env:get` calls. For a trusted local invocation,
`Config::load_local()` captures the following process variables once.

```text
CONCURRENCY_LEVEL COUNT_LIMIT ITEM_DATA_SIZE ITEM_INPUT_PATH ITEM_OUTPUT_PATH
LOAD_STEP_ID PART_SIZE S3_BUCKET S3_PORT S3_REGION S3_SSL_ENABLED SIZE_LIMIT
STEP_LIMIT_COUNT
```

Clones retain the same snapshot. A missing allowed variable supplies empty
text. Other names, including credential variables, fail without disclosing
the name or value. Values can appear in paths, headers and artifacts. Keep
the allowed variables free of credentials. Expressions cannot mutate the
environment or evaluate the returned text as code.

Headers and URI arguments with `${...}` or `#{...}` are evaluated where the
requests are made. Their expressions, and those in names of headers and arguments,
read the same variables of that process, also on a worker.

## Private worker settings

The [linear planner](../spt-cluster/README.md#item-inventories) resolves
expressions on the Entry Node. Use `encode_participant` after separating
file transfers from the settings. The serialized bytes can contain live
credentials and must stay inside the authenticated channel. The private
payload is limited to 1 MiB. It excludes the local alias table.

`decode_participant` checks the typed tree against the embedded schema,
requires the shipped fields and restores local aliases. It treats every
string as data. A script, host filename, recursive node list or unresolved
naming seed fails validation. Driver, workload and resource checks still
belong to admission.

## Resolution rules

* The snapshot contains 221 leaves from 12 schema/default pairs and the 47
  shipped alias entries. All profiles expose the same tree. The feature
  `s3-aws` stands for a linked driver, which `spt-bin` enables. Feature checks
  apply to selection of a driver. A setting for an unselected driver can
  still be parsed. Selecting Atmos or Swift fails as retired. Accepting a
  driver name here does not establish that the runtime implements it.
* Two settings exist only in the native engine, `storage.rdma.poolBudget`
  (a size, empty for half of memory) and `storage.rdma.hugePages` (empty,
  `2MiB` or `1GiB`). They are not part of the snapshot.
* Extension resources merge in lexical source path order, then the base
  merges last. Java's directory order can change which S3 extension sets
  the signing version last. This order gives direct runs the S3 default
  of 2. Generated Go S3 defaults explicitly select 4.
* Split flags at the first equals sign. Like Java, a bare flag supplies
  the text `true`. The last occurrence of a name wins before conversion.
  If different aliases set the same option, native flags use command line
  order. Java uses hash map iteration order. Deprecated aliases still
  resolve, without logging warnings from the library. Aliases with no
  target or with a branch as target fail. The alias table is read-only.
* Scenario scalars follow Java's text conversion. List overrides split on
  commas and contain strings, including for quantiles. Scenario lists cannot
  contain empty strings or commas. A scenario's empty list maps to one empty
  element. Shipped lists keep their YAML types. A map takes an arbitrary
  key after its final path separator, including dashes. Header names must
  be HTTP tokens. Nested or null map entries fail before reporting.
* Loading evaluates only initialization expressions. Naming seeds take an
  integer or a single integer expression. Local steps keep an explicitly
  resolved seed. The [distributed planner](../spt-cluster/README.md)
  re-evaluates explicit RANDOM expressions per generator using the original
  environment snapshot. Participant copies retain neither that snapshot nor
  the seed expression. Naming prefixes, output paths,
  HTTP header values and URI arguments accept composite `%{...}` strings.
  Headers and arguments with `${...}` or `#{...}` stay as they were given. A
  driver makes a `Template` of each, which gives the text for one request after
  the other.
  An output path stays as it was given until `Config::settle_output` evaluates
  its `%{...}` for one step, whose loads share the result. That path and a naming
  prefix can have the others too, for which the step makes a `Template` as well.
  The shipped HTTP Date resolves its initial value once. Refreshing Date
  remains the transport's responsibility.
* The [Java registry](../../../engine/core/spt-base/src/main/java/com/dell/spt/base/config/el/Language.java)
  defines 44 functions and five built-in values. Native constant expressions
  support each function name, subject to the environment policy above.
  Arithmetic accepts decimal exponents, `div` and `mod`. The built-in values
  are `e`, `pi`, `lineSep`, `pathSep` and `rnd`. Random methods include
  `nextInt` and `nextLong` with or without a positive bound and `nextDouble`.
* Date patterns use UTC and accept `G y M L d D E u H K k h a m s S z Z X`,
  repeated fields, punctuation and quoted literals. String formats support
  `%%`, `%n`, `%s`, `%S`, `%d`, `%o`, `%x`, `%X` and `%f`. Fields accept
  argument positions, widths, left alignment or numeric zero padding.
  Strings and fixed-point numbers also take precision. Other Java patterns,
  the full JUEL language and arbitrary Java method calls are unsupported.
  Numeric edge cases and random streams can differ from the JVM.
* Input and output are limited to 16 KiB per expression-bearing value,
  nesting to 24 levels and argument lists to 64 elements. Outside of headers,
  arguments, output paths and naming prefixes, dynamic `${...}` and `#{...}` expressions and self-reference
  fail explicitly. In a script, a later `config()` may still
  replace a dynamic one. Evaluation starts no threads and runs no JavaScript.
  Only steps with a `Template` evaluate anything for an operation.

## Verification

From the Rust workspace, run the following in a full source checkout.

```sh
cargo test --locked -p spt-config --no-default-features
cargo test --locked -p spt-config --all-features
```

The [expression tests](tests/expressions.rs) check the Java registry,
deterministic results, clock and random value shapes, and environment
isolation in a subprocess. The [resource test](tests/resources.rs) compares [config.json](config.json)
with the live engine YAML. After a deliberate schema or defaults change,
regenerate the snapshot with the following command and review its diff.

```sh
cargo test --locked -p spt-config --test resources refresh_snapshot -- --ignored
```

The snapshot lets a Rust-only source archive build without Java or YAML
resources. The [shared fixture checks](../../../test-fixtures/native-config/README.md)
also exercise the Go generator and Java engine configuration classes.
