//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Projected segment reads with independent integer and zstd IPC buffers.
//!
//! A sorted segment stores its key columns as runs and writes a `Sorted`
//! record after the footer, naming the key and locating the run table. A
//! file without one, as every file was before segments sorted, reads as
//! unsorted. New sorted files can also append per-run integer bounds to
//! this record. Readers predating that extension reject the extra bytes.

use std::io::{BufWriter, Cursor, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;

use arrow_array::cast::AsArray;
use arrow_array::types::{Int32Type, Int64Type};
use arrow_array::{
    Array, ArrayRef, DictionaryArray, Int32Array, Int64Array, RecordBatch, RecordBatchOptions,
};
use arrow_buffer::{BooleanBuffer, NullBuffer};
use arrow_ipc::CompressionType;
use arrow_ipc::reader::FileReader;
use arrow_ipc::writer::{FileWriter, IpcWriteOptions};
use arrow_schema::{DataType, Field, Schema};
use basisdb_crypto::{ClusterKey, FileIdentity, FileKind, Reader, Writer};
use serde::{Deserialize, Serialize};

use crate::packing::{self, Encoding};
use crate::runs::{self, Run};
use crate::segment::column_name;
use crate::segment::{SEGMENT_ROWS, Segment};
use crate::store::{BATCH_ROWS, StoreError};

const MAGIC: &[u8; 8] = b"BDBCOL\0\0";

#[derive(Clone, Copy, Serialize, Deserialize)]
struct Extent {
    offset: u64,
    length: usize,
}

#[derive(Serialize, Deserialize)]
enum Kind {
    Int(Encoding),
    Dictionary(Encoding, Extent),
    Ipc(DataType),
    /// A sort column, each batch a postcard list of `runs::Run`.
    Runs(RunType),
}

#[derive(Clone, Copy, Serialize, Deserialize)]
enum RunType {
    /// String keys into the dictionary at this extent.
    Dictionary(Extent),
    Bool,
    Int,
}

#[derive(Serialize, Deserialize)]
struct Column {
    name: String,
    kind: Kind,
    batches: Vec<Extent>,
}

impl Column {
    fn field(&self) -> Field {
        let ty = match &self.kind {
            Kind::Int(_) | Kind::Runs(RunType::Int) => DataType::Int64,
            Kind::Dictionary(..) | Kind::Runs(RunType::Dictionary(_)) => {
                DataType::Dictionary(Box::new(DataType::Int32), Box::new(DataType::Utf8))
            }
            Kind::Ipc(ty) => ty.clone(),
            Kind::Runs(RunType::Bool) => DataType::Boolean,
        };
        Field::new(&self.name, ty, true)
    }
}

#[derive(Serialize, Deserialize)]
struct Footer {
    rows: usize,
    columns: Vec<Column>,
}

/// Follows the footer in the footer's bytes when the rows are sorted.
#[derive(Serialize, Deserialize)]
struct Sorted {
    /// The key's column names, most significant first. Each is stored as
    /// `Kind::Runs`.
    key: Vec<String>,
    /// The segment's run ends, a postcard list of `u32`.
    ends: Extent,
}

struct Output {
    writer: BufWriter<Writer>,
    offset: u64,
}

impl Output {
    fn append(&mut self, bytes: &[u8]) -> Result<Extent, StoreError> {
        let extent = Extent { offset: self.offset, length: bytes.len() };
        self.writer.write_all(bytes)?;
        self.offset += bytes.len() as u64;
        Ok(extent)
    }
}

pub(crate) fn write_segment(
    segment: &Segment,
    path: &Path,
    key: Option<&ClusterKey>,
) -> Result<(u64, Option<FileIdentity>), StoreError> {
    let writer = Writer::create(path, key.map(|key| (key, FileKind::ColumnarSegment)))?;
    let identity = writer.identity();
    let mut out = Output { writer: BufWriter::new(writer), offset: 0 };
    out.append(MAGIC)?;
    let mut columns = Vec::new();
    let order = segment.order();
    // Removing an earlier key invalidates the ordering of every later key.
    let sort_key: Vec<_> = order
        .key()
        .iter()
        .take_while(|(key, ty)| segment.column(key, *ty).is_some())
        .map(|(key, ty)| column_name(key, *ty))
        .collect();
    for column in segment.columns() {
        let array = &column.array;
        let name = column.name();
        let sort_column = sort_key.contains(&name);
        let (kind, values, width) = match array.data_type() {
            ty if sort_column => {
                let run_type = match ty {
                    DataType::Dictionary(..) => {
                        let values = array.as_dictionary::<Int32Type>().values();
                        RunType::Dictionary(out.append(&encode_ipc(values)?)?)
                    }
                    DataType::Boolean => RunType::Bool,
                    DataType::Int64 => RunType::Int,
                    _ => return Err(corrupt(path, "a sort column has a type runs cannot hold")),
                };
                (Kind::Runs(run_type), Vec::new(), 0)
            }
            DataType::Int64 => {
                let values: Vec<_> = array
                    .as_primitive::<Int64Type>()
                    .values()
                    .iter()
                    .map(|&value| u64::from_ne_bytes(value.to_ne_bytes()))
                    .collect();
                (Kind::Int(choose(&values, array, 8)), values, 8)
            }
            DataType::Dictionary(..) => {
                let dictionary = array.as_dictionary::<Int32Type>();
                let values: Vec<_> = dictionary
                    .keys()
                    .values()
                    .iter()
                    .map(|&value| u64::from(u32::from_ne_bytes(value.to_ne_bytes())))
                    .collect();
                let extent = out.append(&encode_ipc(dictionary.values())?)?;
                (Kind::Dictionary(choose(&values, array, 4), extent), values, 4)
            }
            ty => (Kind::Ipc(ty.clone()), Vec::new(), 0),
        };
        let mut batches = Vec::new();
        for start in (0..segment.rows().max(1)).step_by(BATCH_ROWS) {
            let rows = BATCH_ROWS.min(segment.rows() - start);
            let slice = array.slice(start, rows);
            let bytes = match kind {
                Kind::Int(encoding) | Kind::Dictionary(encoding, _) => {
                    let mut bytes = Vec::new();
                    bytes.push(u8::from(slice.null_count() > 0));
                    if slice.null_count() > 0 {
                        let mut bitmap = vec![0; rows.div_ceil(8)];
                        for row in 0..rows {
                            bitmap[row / 8] |= u8::from(slice.is_valid(row)) << (row % 8);
                        }
                        bytes.extend(bitmap);
                    }
                    let values = &values[start..start + rows];
                    let compact;
                    let values = if slice.null_count() > 0 {
                        compact = values
                            .iter()
                            .enumerate()
                            .filter_map(|(row, &value)| slice.is_valid(row).then_some(value))
                            .collect::<Vec<_>>();
                        &compact
                    } else {
                        values
                    };
                    bytes.extend(packing::encode(values, width, encoding));
                    bytes
                }
                Kind::Ipc(_) => encode_ipc(&slice)?,
                Kind::Runs(_) => {
                    let runs = runs::encode(&slice).ok_or_else(|| {
                        corrupt(path, "a sort column has a type runs cannot hold")
                    })?;
                    postcard::to_stdvec(&runs).map_err(|error| corrupt(path, error.to_string()))?
                }
            };
            batches.push(out.append(&bytes)?);
        }
        columns.push(Column { name, kind, batches });
    }
    let sorted = if sort_key.is_empty() {
        None
    } else {
        let ends =
            postcard::to_stdvec(order.ends()).map_err(|error| corrupt(path, error.to_string()))?;
        Some(Sorted { key: sort_key, ends: out.append(&ends)? })
    };
    let bounds = sorted.as_ref().map_or_else(Vec::new, |_| Bounds::build(segment, &columns));
    let mut footer = postcard::to_stdvec(&Footer { rows: segment.rows(), columns })
        .map_err(|error| corrupt(path, error.to_string()))?;
    if let Some(sorted) = sorted {
        footer.extend(
            postcard::to_stdvec(&sorted).map_err(|error| corrupt(path, error.to_string()))?,
        );
    }
    if !bounds.is_empty() {
        footer.extend(
            postcard::to_stdvec(&bounds).map_err(|error| corrupt(path, error.to_string()))?,
        );
    }
    out.append(&footer)?;
    out.append(&(footer.len() as u64).to_le_bytes())?;
    out.append(MAGIC)?;
    let file = out.writer.into_inner().map_err(std::io::IntoInnerError::into_error)?.finish()?;
    let bytes = if identity.is_some() { file.metadata()?.len() } else { out.offset };
    Ok((bytes, identity))
}

fn choose(values: &[u64], array: &ArrayRef, width: usize) -> Encoding {
    if array.null_count() == 0 {
        packing::choose(&values.chunks(BATCH_ROWS), width)
    } else {
        let batches: Vec<Vec<_>> = values
            .chunks(BATCH_ROWS)
            .enumerate()
            .map(|(batch, values)| {
                values
                    .iter()
                    .enumerate()
                    .filter_map(|(row, &value)| {
                        array.is_valid(batch * BATCH_ROWS + row).then_some(value)
                    })
                    .collect()
            })
            .collect();
        packing::choose(&batches.iter().map(Vec::as_slice), width)
    }
}

fn encode_ipc(array: &ArrayRef) -> Result<Vec<u8>, StoreError> {
    let schema = Arc::new(Schema::new(vec![Field::new("values", array.data_type().clone(), true)]));
    let batch = RecordBatch::try_new(Arc::clone(&schema), vec![Arc::clone(array)])?;
    let options = IpcWriteOptions::default().try_with_compression(Some(CompressionType::ZSTD))?;
    let mut bytes = Vec::new();
    let mut writer = FileWriter::try_new_with_options(&mut bytes, &schema, options)?;
    writer.write(&batch)?;
    writer.finish()?;
    drop(writer);
    Ok(bytes)
}

fn decode_ipc(bytes: Vec<u8>, path: &Path) -> Result<ArrayRef, StoreError> {
    let mut reader = FileReader::try_new(Cursor::new(bytes), None)?;
    let batch =
        reader.next().transpose()?.ok_or_else(|| corrupt(path, "an IPC buffer has no batch"))?;
    if batch.num_columns() != 1 || reader.next().is_some() {
        return Err(corrupt(path, "an IPC buffer must hold one column and batch"));
    }
    Ok(Arc::clone(batch.column(0)))
}

struct Projected {
    column: usize,
    dictionary: Option<ArrayRef>,
}

pub(crate) struct BatchReader {
    bounds: Vec<Bounds>,
    path: PathBuf,
    file: Reader,
    footer: Footer,
    end: u64,
    projection: Vec<Projected>,
    schema: Arc<Schema>,
    /// The sort key's column names and the run ends, empty when unsorted.
    key: Vec<String>,
    ends: Vec<u32>,
}

/// Optional statistics for a non-null integer column. Each batch has
/// one pair per intersecting composite run, in run order.
#[derive(Serialize, Deserialize)]
struct Bounds {
    column: usize,
    batches: Vec<Vec<(i64, i64)>>,
}

impl Bounds {
    fn build(segment: &Segment, columns: &[Column]) -> Vec<Self> {
        let order = segment.order();
        // Bound the footer cost on fragmented or unusually wide segments.
        if order.ends().len() > 4096 {
            return Vec::new();
        }
        columns
            .iter()
            .enumerate()
            .filter_map(|(column, c)| {
                let array = &segment.columns()[column].array;
                if !matches!(c.kind, Kind::Int(_)) || array.null_count() != 0 {
                    return None;
                }
                let values = array.as_primitive::<Int64Type>().values();
                let batches = (0..segment.rows())
                    .step_by(BATCH_ROWS)
                    .map(|start| {
                        let rows = start..segment.rows().min(start + BATCH_ROWS);
                        crate::sort::runs_within(order.ends(), &rows)
                            .map(|run| {
                                values[run].iter().fold((i64::MAX, i64::MIN), |(lo, hi), &v| {
                                    (lo.min(v), hi.max(v))
                                })
                            })
                            .collect()
                    })
                    .collect();
                Some(Self { column, batches })
            })
            .take(8)
            .collect()
    }
}

/// A normal scan expands the keys. A run scan reads compact keys first,
/// then reads the other columns only for batches with passing runs.
#[derive(Clone, Copy)]
pub(crate) enum Scan<'a> {
    Full,
    Keys(&'a [u32]),
    Payload,
}

impl BatchReader {
    pub(crate) fn open(
        path: &Path,
        mut choose: impl FnMut(&Field) -> bool,
        encryption: Option<(&ClusterKey, FileIdentity)>,
    ) -> Result<Self, StoreError> {
        if encryption.is_some_and(|(_, expected)| expected.kind != FileKind::ColumnarSegment) {
            return Err(std::io::Error::other(basisdb_crypto::Error::WrongIdentity).into());
        }
        let file = Reader::open(path, encryption)?;
        let length = file.len();
        let tail_at =
            length.checked_sub(16).ok_or_else(|| corrupt(path, "a segment is truncated"))?;
        let tail = read(&file, Extent { offset: tail_at, length: 16 }, length, path)?;
        if &tail[8..] != MAGIC
            || read(&file, Extent { offset: 0, length: 8 }, length, path)? != MAGIC
        {
            return Err(corrupt(path, "a segment has invalid magic"));
        }
        let mut size = [0; 8];
        size.copy_from_slice(&tail[..8]);
        let size = u64::from_le_bytes(size);
        let end = tail_at
            .checked_sub(size)
            .filter(|&end| end >= 8)
            .ok_or_else(|| corrupt(path, "a footer lies outside its segment"))?;
        let footer_bytes = read(
            &file,
            Extent {
                offset: end,
                length: usize::try_from(size).map_err(|error| corrupt(path, error.to_string()))?,
            },
            tail_at,
            path,
        )?;
        let (footer, rest): (Footer, _) = postcard::take_from_bytes(&footer_bytes)
            .map_err(|error| corrupt(path, error.to_string()))?;
        if footer.rows > SEGMENT_ROWS {
            return Err(corrupt(path, "a segment exceeds its row limit"));
        }
        let mut bounds: Vec<Bounds> = Vec::new();
        let (key, ends) = if rest.is_empty() {
            (Vec::new(), Vec::new())
        } else {
            let (sorted, rest): (Sorted, _) = postcard::take_from_bytes(rest)
                .map_err(|error| corrupt(path, error.to_string()))?;
            if !rest.is_empty() {
                let (stats, trailing) =
                    postcard::take_from_bytes(rest).map_err(|e| corrupt(path, e.to_string()))?;
                bounds = stats;
                if !trailing.is_empty() || bounds.is_empty() || bounds.len() > 8 {
                    return Err(corrupt(path, "invalid run bounds"));
                }
            }
            let stored = |name: &String| {
                footer
                    .columns
                    .iter()
                    .any(|column| column.name == *name && matches!(column.kind, Kind::Runs(_)))
            };
            if sorted.key.is_empty() || !sorted.key.iter().all(stored) {
                return Err(corrupt(path, "a sort key names a column not stored as runs"));
            }
            let ends: Vec<u32> = read_list(&file, sorted.ends, end, path, footer.rows, 5)?;
            let rising = ends.windows(2).all(|pair| pair[0] < pair[1]);
            if !rising
                || ends.first() == Some(&0)
                || ends.last().map(|&end| end as usize) != Some(footer.rows)
            {
                return Err(corrupt(path, "a run table does not rise to the row count"));
            }
            (sorted.key, ends)
        };
        let batches = footer.rows.div_ceil(BATCH_ROWS).max(1);
        for stats in &bounds {
            if !matches!(footer.columns.get(stats.column).map(|c| &c.kind), Some(Kind::Int(_)))
                || stats.batches.len() != batches
                || stats.batches.iter().enumerate().any(|(i, pairs)| {
                    let start = i * BATCH_ROWS;
                    pairs.len()
                        != crate::sort::runs_within(
                            &ends,
                            &(start..footer.rows.min(start + BATCH_ROWS)),
                        )
                        .count()
                        || pairs.iter().any(|(lo, hi)| lo > hi)
                })
            {
                return Err(corrupt(path, "run bounds disagree with the column or run table"));
            }
        }
        let mut projection = Vec::new();
        let mut fields = Vec::new();
        for (index, column) in footer.columns.iter().enumerate() {
            if column.batches.len() != batches {
                return Err(corrupt(path, "a column has the wrong batch count"));
            }
            let field = column.field();
            if choose(&field) {
                let dictionary = match column.kind {
                    Kind::Dictionary(_, extent) | Kind::Runs(RunType::Dictionary(extent)) => {
                        let array = decode_ipc(read(&file, extent, end, path)?, path)?;
                        if array.data_type() != &DataType::Utf8 {
                            return Err(corrupt(path, "a dictionary does not hold strings"));
                        }
                        Some(array)
                    }
                    _ => None,
                };
                fields.push(field);
                projection.push(Projected { column: index, dictionary });
            }
        }
        Ok(Self {
            bounds,
            path: path.to_owned(),
            file,
            footer,
            end,
            projection,
            schema: Arc::new(Schema::new(fields)),
            key,
            ends,
        })
    }

    pub(crate) fn bounds(&self, name: &str, batch: usize) -> Option<&[(i64, i64)]> {
        self.bounds
            .iter()
            .find(|s| self.footer.columns[s.column].name == name)?
            .batches
            .get(batch)
            .map(Vec::as_slice)
    }

    pub(crate) fn rows(&self) -> usize {
        self.footer.rows
    }

    /// The sort key's column names, most significant first, and the run
    /// ends; both empty when the rows are unsorted.
    pub(crate) fn order(&self) -> (&[String], &[u32]) {
        (&self.key, &self.ends)
    }

    pub(crate) fn batches(&self) -> usize {
        self.footer.rows.div_ceil(BATCH_ROWS).max(1)
    }

    pub(crate) fn read(&self, index: usize) -> Result<RecordBatch, StoreError> {
        if index >= self.batches() {
            return Err(corrupt(&self.path, "a batch index is out of range"));
        }
        let start = index * BATCH_ROWS;
        let rows = BATCH_ROWS.min(self.footer.rows - start);
        let arrays = self.read_columns(index, Scan::Full)?;
        Ok(RecordBatch::try_new_with_options(
            Arc::clone(&self.schema),
            arrays,
            &RecordBatchOptions::new().with_row_count(Some(rows)),
        )?)
    }

    pub(crate) fn read_columns(
        &self,
        index: usize,
        scan: Scan<'_>,
    ) -> Result<Vec<ArrayRef>, StoreError> {
        if index >= self.batches() {
            return Err(corrupt(&self.path, "a batch index is out of range"));
        }
        let start = index * BATCH_ROWS;
        let rows = BATCH_ROWS.min(self.footer.rows - start);
        let continues_run =
            index > 0 && self.ends.binary_search_by_key(&start, |&end| end as usize).is_err();
        let mut arrays: Vec<ArrayRef> = Vec::new();
        for projected in &self.projection {
            let column = &self.footer.columns[projected.column];
            let key = matches!(column.kind, Kind::Runs(_));
            if !matches!(scan, Scan::Full) {
                if key != self.key.contains(&column.name) {
                    return Err(corrupt(&self.path, "sort key and column encoding disagree"));
                }
                if key != matches!(scan, Scan::Keys(_)) {
                    continue;
                }
            }
            let extent = column.batches[index];
            let array: ArrayRef = match column.kind {
                Kind::Ipc(_) => {
                    decode_ipc(read(&self.file, extent, self.end, &self.path)?, &self.path)?
                }
                Kind::Runs(_) => {
                    // A run encodes a u32 end, an option tag, and at most one i64.
                    let mut runs: Vec<Run> =
                        read_list(&self.file, extent, self.end, &self.path, rows, 16)?;
                    if continues_run {
                        let previous: Vec<Run> = read_list(
                            &self.file,
                            column.batches[index - 1],
                            self.end,
                            &self.path,
                            BATCH_ROWS,
                            16,
                        )?;
                        if !matches!(
                            (previous.last(), runs.first()),
                            (Some(&(end, left)), Some(&(_, right)))
                                if end as usize == BATCH_ROWS && left == right
                        ) {
                            return Err(corrupt(
                                &self.path,
                                "a key column changes across batches inside a run",
                            ));
                        }
                    }
                    let ty = column.field().data_type().clone();
                    let dictionary = projected.dictionary.as_ref();
                    match scan {
                        Scan::Keys(ends) => runs::compact(&mut runs, ends, &ty, dictionary),
                        Scan::Full | Scan::Payload => {
                            runs::decode(&runs, rows, &ty, dictionary, &self.ends, start)
                        }
                    }
                    .map_err(|reason| corrupt(&self.path, reason))?
                }
                Kind::Int(encoding) | Kind::Dictionary(encoding, _) => {
                    let bytes = read(&self.file, extent, self.end, &self.path)?;
                    let (values, nulls) = decode_integers(
                        &bytes,
                        rows,
                        if projected.dictionary.is_some() { 4 } else { 8 },
                        encoding,
                    )
                    .map_err(|reason| corrupt(&self.path, reason))?;
                    if let Some(dictionary) = &projected.dictionary {
                        let keys = values
                            .into_iter()
                            .map(i32::try_from)
                            .collect::<Result<Vec<_>, _>>()
                            .map_err(|error| corrupt(&self.path, error.to_string()))?;
                        Arc::new(DictionaryArray::<Int32Type>::try_new(
                            Int32Array::new(keys.into(), nulls),
                            Arc::clone(dictionary),
                        )?)
                    } else {
                        let values: Vec<_> = values
                            .into_iter()
                            .map(|value| i64::from_ne_bytes(value.to_ne_bytes()))
                            .collect();
                        Arc::new(Int64Array::new(values.into(), nulls))
                    }
                }
            };
            let expected = match scan {
                Scan::Keys(ends) => ends.len(),
                Scan::Full | Scan::Payload => rows,
            };
            if array.len() != expected || array.data_type() != column.field().data_type() {
                return Err(corrupt(&self.path, "a decoded column has the wrong length or type"));
            }
            arrays.push(array);
        }
        Ok(arrays)
    }
}

fn decode_integers(
    bytes: &[u8],
    rows: usize,
    width: usize,
    encoding: Encoding,
) -> Result<(Vec<u64>, Option<NullBuffer>), String> {
    let (&tag, mut bytes) = bytes.split_first().ok_or("an integer buffer has no validity tag")?;
    let nulls = match tag {
        0 => None,
        1 => {
            let (bitmap, rest) =
                bytes.split_at_checked(rows.div_ceil(8)).ok_or("a validity bitmap is truncated")?;
            bytes = rest;
            Some(NullBuffer::new(BooleanBuffer::new(bitmap.to_vec().into(), 0, rows)))
        }
        _ => return Err("an integer buffer has an invalid validity tag".into()),
    };
    let count = nulls.as_ref().map_or(rows, |nulls| rows - nulls.null_count());
    let values = packing::decode(bytes, count, width, encoding)?;
    let values = if let Some(nulls) = &nulls {
        let mut compact = values.into_iter();
        (0..rows)
            .map(|row| if nulls.is_valid(row) { compact.next().unwrap_or(0) } else { 0 })
            .collect()
    } else {
        values
    };
    Ok((values, nulls))
}

/// Bounds a postcard list before allocating its extent or decoding its elements.
fn read_list<T: serde::de::DeserializeOwned>(
    file: &Reader,
    extent: Extent,
    end: u64,
    path: &Path,
    rows: usize,
    entry_bytes: usize,
) -> Result<Vec<T>, StoreError> {
    // Five bytes cover the length prefix for any supported segment row count.
    if extent.length > 5 + rows * entry_bytes {
        return Err(corrupt(path, "a run buffer exceeds its row bound"));
    }
    let bytes = read(file, extent, end, path)?;
    let (count, _): (usize, _) =
        postcard::take_from_bytes(&bytes).map_err(|error| corrupt(path, error.to_string()))?;
    if count > rows {
        return Err(corrupt(path, "a run list exceeds its row count"));
    }
    let (entries, rest) =
        postcard::take_from_bytes(&bytes).map_err(|error| corrupt(path, error.to_string()))?;
    if !rest.is_empty() {
        return Err(corrupt(path, "a run list has trailing bytes"));
    }
    Ok(entries)
}

fn read(file: &Reader, extent: Extent, end: u64, path: &Path) -> Result<Vec<u8>, StoreError> {
    if extent.offset.checked_add(extent.length as u64).is_none_or(|last| last > end) {
        return Err(corrupt(path, "a buffer lies outside its segment"));
    }
    let mut bytes = vec![0; extent.length];
    file.read_exact_at(&mut bytes, extent.offset)?;
    Ok(bytes)
}

fn corrupt(path: &Path, reason: impl Into<String>) -> StoreError {
    StoreError::Ipc { file: path.to_owned(), reason: reason.into() }
}

#[cfg(test)]
mod tests;
