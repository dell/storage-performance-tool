# spt-integrity

Files and object metadata for `write-verify` and `read-verify`. Go, Java and
native SPT read each other's files, so every byte is a compatibility contract.
The cases under `testdata/integrity` are shared by all three.

- **Manifests** list objects as `bucket,key,size,version_id`. Rows are ordered
  by the bytes of bucket, key and version, and appear once. The CSV quoting
  follows Commons CSV. `validate` refuses any other spelling of the same rows.
  `sort` accepts any number of records. It holds 65,536 in memory and merges
  up to 64 temporary files at a time. A bucket cannot contain a slash, since
  the record would then name an object in another bucket.
- **Completion records** (`*.complete.json`) commit a manifest. They name the
  run and the step that produced it and repeat the manifest's length and
  SHA-256. As in v5, a step writes version 2, which counts the delete markers
  of a listing, and a supplied manifest gets version 1. Both are read. A
  manifest without a valid record is not evidence. The record describes what
  SPT wrote, hashed on its way to the file, so it does not commit a later
  change.
- **Publishing** writes to a private file in the same directory, syncs it,
  renames it and syncs the directory. The file system must honor `fsync` and
  atomic renames. Windows cannot sync a directory.
- **Metadata** is four `x-amz-meta-spt-integrity-*` headers with the version,
  algorithm, digest and size of the object. `Observer` hashes a response body
  as it arrives. Finish it only after a complete response. A broken transfer
  is a storage failure and never corruption.
- **Tables** are `integrity.failures.csv` and `integrity.performance.csv`.
  The readers check each row as v5 does before a run relies on it.

Errors name record numbers. Only `Error::ConflictingSizes` contains an object
name.
