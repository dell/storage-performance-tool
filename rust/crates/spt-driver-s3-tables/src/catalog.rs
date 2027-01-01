//! The requests to the service of the tables.
use crate::{Error, Lane, settings::Settings};
use serde_json::{Map, Value, json};
use spt_driver_s3::service::{self, Call, Reply};

/// As it is in a signature.
const SERVICE: &str = "s3tables";
/// Of an answer with one page of a list, which has the most.
const MOST: usize = 16 << 20;
const MIB: u64 = 1 << 20;

/// What the service knows about a table.
pub struct Place {
    /// Allows the next change.
    pub token: String,
    /// The URI of its metadata, if it has any.
    pub metadata: String,
    /// The URI below which its files belong.
    pub warehouse: String,
}

/// The parts of a path, each of which can have any characters.
fn path(parts: &[&str]) -> String {
    let mut out = String::new();
    for part in parts {
        out.push('/');
        service::encode_part(part, &mut out);
    }
    out
}

fn query(arguments: &[(&str, &str)]) -> String {
    let mut out = String::new();
    for (name, value) in arguments.iter().filter(|(_, value)| !value.is_empty()) {
        if !out.is_empty() {
            out.push('&');
        }
        out.push_str(name);
        out.push('=');
        service::encode_part(value, &mut out);
    }
    out
}

/// An answer without an error, or with `accepted`.
fn checked(name: &'static str, reply: Reply, accepted: Option<u16>) -> Result<Reply, Error> {
    match reply.status {
        200..300 => Ok(reply),
        status if Some(status) == accepted => Ok(reply),
        status => Err(Error::status(name, status)),
    }
}

fn document(name: &'static str, reply: &Reply) -> Result<Map<String, Value>, Error> {
    let found = serde_json::from_slice(&reply.body);
    found.map_err(|_| Error::new(format!("{name}: the answer is no JSON object")))
}

fn text(document: &Map<String, Value>, name: &str) -> String {
    let value = document.get(name).and_then(Value::as_str);
    value.unwrap_or_default().to_owned()
}

/// Like [checked] for a new namespace or table with this name.
fn named(what: &'static str, reply: Reply, name: &str) -> Result<(), Error> {
    let status = reply.status;
    let made = checked(what, reply, CONFLICT).map(drop);
    let plain = |c: char| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_';
    if status == 400 && !name.chars().all(plain) {
        return Err(Error::new(format!(
            "{what}: HTTP 400. AWS allows only lowercase letters, digits and underscores in {name}"
        )));
    }
    made
}

/// Another request is not accepted now, or what it makes exists.
const CONFLICT: Option<u16> = Some(409);

impl Lane {
    async fn ask(
        &mut self,
        name: &'static str,
        (method, path, query): (&str, &str, &str),
        body: Option<Value>,
    ) -> Result<Reply, Error> {
        let body = body.map(|body| body.to_string()).unwrap_or_default();
        let call = Call {
            service: SERVICE,
            method,
            path,
            query,
            body: body.as_bytes(),
        };
        let reply = self.control.call(call, MOST).await;
        self.took = (self.control.latency_us(), self.control.ttfb_us());
        reply.map_err(|reason| Error::request(name, reason))
    }

    /// The ARN of the table bucket, which all lanes of a step look up once.
    pub async fn arn(&mut self) -> Result<String, Error> {
        let shared = self.shared.clone();
        let arn = shared.arn.get_or_try_init(|| self.find());
        arn.await.cloned()
    }

    async fn find(&mut self) -> Result<String, Error> {
        const NAME: &str = "ListTableBuckets";
        let shared = self.shared.clone();
        let wanted = &shared.settings.bucket;
        let mut token = String::new();
        loop {
            let query = query(&[("continuationToken", &token), ("prefix", wanted)]);
            let reply = self.ask(NAME, ("GET", "/buckets", &query), None).await?;
            let page = document(NAME, &checked(NAME, reply, None)?)?;
            let found = page.get("tableBuckets").and_then(Value::as_array);
            let found = found.into_iter().flatten();
            let mut found = found.filter(|one| one["name"] == wanted.as_str());
            if let Some(arn) = found.find_map(|one| one["arn"].as_str()) {
                return Ok(arn.to_owned());
            }
            let next = text(&page, "continuationToken");
            if next.is_empty() || next == token {
                return Err(Error::new(format!("there is no table bucket {wanted}")));
            }
            token = next;
        }
    }

    /// Have the table bucket, the namespace and the table.
    pub async fn provision(&mut self) -> Result<(), Error> {
        const NAME: &str = "CreateTableBucket";
        let shared = self.shared.clone();
        let Settings {
            bucket,
            namespace,
            table,
            ..
        } = &shared.settings;
        let body = json!({"name": bucket});
        let reply = self.ask(NAME, ("PUT", "/buckets", ""), Some(body)).await?;
        let reply = checked(NAME, reply, CONFLICT)?;
        if Some(reply.status) != CONFLICT {
            let arn = text(&document(NAME, &reply)?, "arn");
            if !arn.is_empty() {
                let _ = shared.arn.set(arn);
            }
        }
        self.make(namespace, table).await
    }

    /// Have the namespace and a table in it.
    async fn make(&mut self, namespace: &str, table: &str) -> Result<(), Error> {
        const SPACE: &str = "CreateNamespace";
        const TABLE: &str = "CreateTable";
        let arn = self.arn().await?;
        let (place, body) = (
            path(&["namespaces", &arn]),
            json!({"namespace": [namespace]}),
        );
        let reply = self.ask(SPACE, ("PUT", &place, ""), Some(body)).await?;
        named(SPACE, reply, namespace)?;
        let place = path(&["tables", &arn, namespace]);
        let body = json!({"name": table, "format": "ICEBERG"});
        let reply = self.ask(TABLE, ("PUT", &place, ""), Some(body)).await?;
        named(TABLE, reply, table)
    }

    /// Have the table with this number of those that the catalog is measured
    /// with. They all exist once there were as many numbers as tables.
    pub async fn seed(&mut self, number: u64) -> Result<(), Error> {
        let Settings {
            namespaces, tables, ..
        } = self.shared.settings;
        let number = number % (namespaces * tables);
        let (namespace, table) = (number / tables, number % tables);
        self.make(&format!("ns_{namespace}"), &format!("tbl_{table}"))
            .await
    }

    /// Ask the catalog for a table or for the tables of a namespace.
    pub async fn look(&mut self) -> Result<(), Error> {
        let Settings {
            namespaces, tables, ..
        } = self.shared.settings;
        let namespace = format!("ns_{}", fastrand::u64(..namespaces));
        let table = format!("tbl_{}", fastrand::u64(..tables));
        let arn = self.arn().await?;
        let (name, place, query) = if fastrand::bool() {
            let arguments = [
                ("name", &*table),
                ("namespace", &namespace),
                ("tableBucketARN", &arn),
            ];
            ("GetTable", "/get-table".to_owned(), query(&arguments))
        } else {
            let arguments = [("namespace", &*namespace)];
            ("ListTables", path(&["tables", &arn]), query(&arguments))
        };
        let reply = self.ask(name, ("GET", &place, &query), None).await?;
        checked(name, reply, None).map(drop)
    }

    async fn of_table(&mut self, last: &[&str]) -> Result<String, Error> {
        let arn = self.arn().await?;
        let settings = &self.shared.settings;
        let mut parts = vec!["tables", &*arn, &*settings.namespace, &*settings.table];
        parts.extend(last);
        Ok(path(&parts))
    }

    /// Where the metadata of the table is now.
    pub async fn place(&mut self) -> Result<Place, Error> {
        const NAME: &str = "GetTableMetadataLocation";
        let path = self.of_table(&["metadata-location"]).await?;
        let reply = self.ask(NAME, ("GET", &path, ""), None).await?;
        let about = document(NAME, &checked(NAME, reply, None)?)?;
        let (token, metadata) = (
            text(&about, "versionToken"),
            text(&about, "metadataLocation"),
        );
        let mut warehouse = text(&about, "warehouseLocation");
        if warehouse.is_empty() {
            let above = metadata.rsplit_once("/metadata/").map(|(above, _)| above);
            warehouse = above.unwrap_or_default().to_owned();
        }
        let warehouse = warehouse.trim_end_matches('/').to_owned();
        if warehouse.is_empty() {
            let what = "the answer does not say where the files of the table belong";
            return Err(Error::new(format!("{NAME}: {what}")));
        }
        Ok(Place {
            token,
            metadata,
            warehouse,
        })
    }

    /// Commit the metadata at a URI. `false` if the table is not the one with
    /// this token any more.
    pub async fn commit(&mut self, metadata: &str, token: &str) -> Result<bool, Error> {
        const NAME: &str = "UpdateTableMetadataLocation";
        let path = self.of_table(&["metadata-location"]).await?;
        let body = json!({"metadataLocation": metadata, "versionToken": token});
        let reply = self.ask(NAME, ("PUT", &path, ""), Some(body)).await?;
        let reply = checked(NAME, reply, CONFLICT)?;
        Ok(Some(reply.status) != CONFLICT)
    }

    /// Ask for files of the target size. Rounding it down could leave more of
    /// them than [Settings::goal] allows.
    pub async fn maintain(&mut self) -> Result<(), Error> {
        const NAME: &str = "PutTableMaintenanceConfiguration";
        let path = self.of_table(&["maintenance", "icebergCompaction"]).await?;
        let size = self.shared.settings.target.div_ceil(MIB);
        let settings = json!({"icebergCompaction": {"targetFileSizeMB": size}});
        let body = json!({"value": {"status": "enabled", "settings": settings}});
        let reply = self.ask(NAME, ("PUT", &path, ""), Some(body)).await?;
        checked(NAME, reply, None).map(drop)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn names_are_encoded_in_paths_and_queries() {
        let arn = "arn:aws:s3tables:us-east-1:1:bucket/a b";
        let encoded = "arn%3Aaws%3As3tables%3Aus-east-1%3A1%3Abucket%2Fa%20b";
        assert_eq!(path(&["tables", arn]), format!("/tables/{encoded}"));
        let all = [("a", ""), ("b", arn), ("c", "~")];
        assert_eq!(query(&all), format!("b={encoded}&c=~"));
    }
}
