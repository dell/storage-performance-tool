//! The data files of a table, with the columns of v5.
use bytes::Bytes;
use parquet::{
    basic::{Repetition, Type as Kind},
    data_type::{ByteArray, ByteArrayType, DoubleType, Int64Type},
    errors::ParquetError,
    file::{
        properties::{EnabledStatistics, WriterProperties},
        writer::{SerializedFileWriter, SerializedRowGroupWriter},
    },
    schema::types::{ColumnPath, Type},
};
use serde_json::{Value, json};
use std::sync::Arc;

/// The number, the name and the type of each column for Iceberg, and how
/// Parquet has it. All of them are required.
const COLUMNS: [(i32, &str, &str, Kind); 4] = [
    (1, "id", "long", Kind::INT64),
    (2, "timestamp", "long", Kind::INT64),
    (3, "value", "double", Kind::DOUBLE),
    (PAYLOAD_ID, "payload", "binary", Kind::BYTE_ARRAY),
];
const PAYLOAD_ID: i32 = 4;
/// The highest number of a column.
pub const LAST_COLUMN: i64 = PAYLOAD_ID as i64;
/// How long the payload of a row is.
const PAYLOAD: usize = 64;
/// What a row takes in a file: three numbers, and a payload after its length.
const ROW: u64 = 3 * 8 + 4 + PAYLOAD as u64;
/// What a file has beside its rows, without the headers of further pages.
const FRAME: u64 = 520;
/// How many rows a column gets at once.
const BATCH: usize = 8 << 10;

/// The columns in the metadata of a table.
pub fn fields() -> Value {
    let fields = COLUMNS
        .iter()
        .map(|(id, name, kind, _)| json!({"id": id, "name": name, "required": true, "type": kind}));
    fields.collect()
}

/// How many rows a file of about `size` bytes has.
pub fn count(size: u64) -> u64 {
    (size.saturating_sub(FRAME) / ROW).max(1)
}

/// A file of about `size` bytes, and its number of rows. They are numbered
/// from `first` on, and no two files have the same content.
pub fn file(size: u64, first: i64, now: i64) -> Result<(Vec<u8>, u64), ParquetError> {
    let count = count(size);
    let columns = COLUMNS.iter().map(|(id, name, _, kind)| {
        let column = Type::primitive_type_builder(name, *kind)
            .with_repetition(Repetition::REQUIRED)
            .with_id(Some(*id));
        column.build().map(Arc::new)
    });
    let columns = columns.collect::<Result<_, _>>()?;
    let schema = Type::group_type_builder("table").with_fields(columns);
    let payload = ColumnPath::from(COLUMNS[PAYLOAD_ID as usize - 1].1);
    let properties = WriterProperties::builder()
        .set_dictionary_enabled(false)
        .set_statistics_enabled(EnabledStatistics::Chunk)
        .set_column_statistics_enabled(payload, EnabledStatistics::None)
        .set_offset_index_disabled(true)
        .set_max_row_group_row_count(None);
    let out = Vec::with_capacity((size + size / 64) as usize + 4096);
    let schema = Arc::new(schema.build()?);
    let mut file = SerializedFileWriter::new(out, schema, Arc::new(properties.build()))?;
    let mut random = fastrand::Rng::new();
    let mut rows = file.next_row_group()?;
    long(&mut rows, count, |row| first.wrapping_add(row as i64))?;
    long(&mut rows, count, |_| now)?;
    if let Some(mut column) = rows.next_column()? {
        for batch in batches(count) {
            let values: Vec<f64> = batch.map(|_| random.f64()).collect();
            (column.typed::<DoubleType>()).write_batch(&values, None, None)?;
        }
        column.close()?;
    }
    if let Some(mut column) = rows.next_column()? {
        for batch in batches(count) {
            let mut bytes = vec![0; batch.count() * PAYLOAD];
            random.fill(&mut bytes);
            let bytes = Bytes::from(bytes);
            let values = (0..bytes.len()).step_by(PAYLOAD);
            let values = values.map(|at| ByteArray::from(bytes.slice(at..at + PAYLOAD)));
            let values: Vec<_> = values.collect();
            (column.typed::<ByteArrayType>()).write_batch(&values, None, None)?;
        }
        column.close()?;
    }
    rows.close()?;
    Ok((file.into_inner()?, count))
}

fn batches(count: u64) -> impl Iterator<Item = std::ops::Range<u64>> {
    let firsts = (0..count).step_by(BATCH);
    firsts.map(move |first| first..count.min(first + BATCH as u64))
}

fn long(
    rows: &mut SerializedRowGroupWriter<'_, Vec<u8>>,
    count: u64,
    value: impl Fn(u64) -> i64,
) -> Result<(), ParquetError> {
    if let Some(mut column) = rows.next_column()? {
        for batch in batches(count) {
            let values: Vec<i64> = batch.map(&value).collect();
            (column.typed::<Int64Type>()).write_batch(&values, None, None)?;
        }
        column.close()?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use parquet::{
        file::reader::{FileReader, SerializedFileReader},
        record::RowAccessor,
    };

    #[test]
    fn a_file_has_its_size_and_its_rows() {
        for size in [0, 1, 1000, 10_000, 100 << 10, 3 << 20] {
            let (data, count) = file(size, 70, 5).unwrap();
            if size >= 10_000 {
                let off = data.len().abs_diff(size as usize);
                assert!(off < 100 + size as usize / 1000, "{size}: {}", data.len());
            }
            assert!(size != 0 || count == 1);
            let reader = SerializedFileReader::new(Bytes::from(data)).unwrap();
            let schema = reader.metadata().file_metadata().schema_descr();
            let ids: Vec<_> = (schema.columns().iter())
                .map(|column| column.self_type().get_basic_info().id())
                .collect();
            assert_eq!(ids, [1, 2, 3, 4]);
            assert_eq!(reader.metadata().num_row_groups(), 1);
            let mut rows = 0;
            for (row, number) in reader.get_row_iter(None).unwrap().zip(70..) {
                let row = row.unwrap();
                assert_eq!(
                    (row.get_long(0).unwrap(), row.get_long(1).unwrap()),
                    (number, 5)
                );
                assert!((0.0..1.0).contains(&row.get_double(2).unwrap()));
                assert_eq!(row.get_bytes(3).unwrap().len(), PAYLOAD);
                rows += 1;
            }
            assert_eq!(rows, count);
        }
        let other = || file(1000, 0, 0).unwrap().0;
        assert_ne!(other(), other());
    }
}
