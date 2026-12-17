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

## Resolution rules

* The snapshot contains 221 leaves from 12 schema/default pairs and the 47
  shipped alias entries. All profiles expose the same tree. The default
  features are `s3-aws` and `s3-tables`, with `rdma` opt-in. Feature checks
  apply to selection of a driver. A setting for an unselected driver can
  still be parsed. Selecting Atmos or Swift fails as retired. Accepting a
  driver name here does not establish that the runtime implements it.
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
* Only initialization expressions are evaluated. Naming seeds take an
  integer or a single integer expression. Naming prefixes, output paths,
  HTTP header values and URI arguments accept composite `%{...}` strings.
  The shipped HTTP Date resolves its initial value once. Refreshing Date
  remains the transport's responsibility.
* Supported expressions include numeric arithmetic, quoted strings, the
  Java `int64`, `math` and `time` functions, UTC date helpers, random paths,
  `string:join`, `string:format`, `e`, `pi`, `lineSep`, `pathSep` and
  `rnd.nextInt`, `nextLong` and `nextDouble`. Date patterns accept
  `yyyy yy MM dd HH mm ss SSS`, punctuation and quoted literals.
  String formats support `%%`, `%s`, `%d`, `%x` and simple field widths.
  Numeric formatting and random streams can differ from the JVM.
  Input and output are limited to 16 KiB per expression-bearing value,
  nesting to 24 levels and argument lists to 64 elements.
* Dynamic `${...}` and `#{...}`, self-reference, `env:get` and other
  unsupported JUEL constructs fail explicitly in expression fields.
  This library does not expose the process environment, start threads,
  evaluate JavaScript, or execute per-operation expressions.

## Verification

From the Rust workspace, run the following in a full source checkout.

```sh
cargo test --locked -p spt-config --no-default-features
cargo test --locked -p spt-config --all-features
```

The [resource test](tests/resources.rs) compares [config.json](config.json)
with the live engine YAML. After a deliberate schema or defaults change,
regenerate the snapshot with the following command and review its diff.

```sh
cargo test --locked -p spt-config --test resources refresh_snapshot -- --ignored
```

The snapshot lets a Rust-only source archive build without Java or YAML
resources. The [shared fixture checks](../../../test-fixtures/native-config/README.md)
also exercise the Go generator and Java engine configuration classes.
