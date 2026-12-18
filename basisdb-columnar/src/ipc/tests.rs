//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

#![allow(clippy::unwrap_used, reason = "a failed operation fails the test")]
use std::os::unix::fs::FileExt;

use super::*;
use crate::segment::{Column as SegmentColumn, ScalarType};
use crate::store::{
    Catalog, SegmentEntry, read_segment, read_segment_with_key, read_table, write_catalog,
};

#[test]
fn round_trips_empty_null_constant_and_extreme_columns() {
    for values in [
        vec![],
        vec![None; 129],
        vec![Some(i64::MIN); 129],
        vec![Some(i64::MIN), None, Some(i64::MAX), Some(-1), Some(0)],
    ] {
        let array: ArrayRef = Arc::new(Int64Array::from(values));
        let segment = Segment::from_columns(
            array.len(),
            vec![SegmentColumn {
                path: vec!["n".into()],
                ty: ScalarType::Int,
                array: Arc::clone(&array),
            }],
        );
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segment.bdb");
        write_segment(&segment, &path, None).unwrap();
        let read = read_segment(&path, None).unwrap();
        assert_eq!(read.columns()[0].array.to_data(), array.to_data());
    }
    for rows in [0, 13, BATCH_ROWS + 1] {
        let segment = Segment::from_columns(rows, vec![]);
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("segment.bdb");
        write_segment(&segment, &path, None).unwrap();
        assert_eq!(read_segment(&path, None).unwrap().rows(), rows);
    }
}

#[test]
fn projection_does_not_decode_unselected_buffers() {
    let lines = [r#"{"a":1,"b":2}"#, r#"{"a":3,"b":4}"#];
    let segment = Segment::build(&lines, 1, crate::segment::InvalidLines::Reject).unwrap().segment;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("segment.bdb");
    write_segment(&segment, &path, None).unwrap();
    let reader = BatchReader::open(&path, |_| true, None).unwrap();
    let extent = reader.footer.columns[1].batches[0];
    let file = fs_err::OpenOptions::new().write(true).open(&path).unwrap();
    file.file().write_all_at(&[255], extent.offset).unwrap();
    let projected = read_segment(&path, Some(&[vec!["a".into()]])).unwrap();
    assert_eq!(projected.columns().len(), 1);
    assert!(read_segment(&path, None).is_err());
}

fn sorted_segment(rows: usize) -> Segment {
    let lines: Vec<String> = (0..rows)
        .map(|row| {
            let flag = if row % 5 == 0 { "null".to_owned() } else { (row % 3 == 0).to_string() };
            format!(
                r#"{{"k":"{}","b":{flag},"t":{},"n":{row}}}"#,
                ["x", "y", "z"][row % 3],
                row % 4
            )
        })
        .collect();
    Segment::build(&lines, 1, crate::segment::InvalidLines::Reject).unwrap().segment
}

#[test]
fn round_trips_a_sorted_segment_as_runs() {
    let segment = sorted_segment(BATCH_ROWS + 4_000);
    let key: Vec<String> =
        segment.order().key().iter().map(|(path, ty)| column_name(path, *ty)).collect();
    assert_eq!(key.len(), 3, "k, b and t are low-cardinality");
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("segment.bdb");
    let cluster_key = ClusterKey::from_bytes(&[7; 32]).unwrap();
    for encryption in [None, Some(&cluster_key)] {
        let (_, identity) = write_segment(&segment, &path, encryption).unwrap();
        let credentials = encryption.zip(identity);
        let reader = BatchReader::open(&path, |_| true, credentials).unwrap();
        assert_eq!(reader.order(), (key.as_slice(), segment.order().ends()));
        let name = column_name(&["n".into()], ScalarType::Int);
        let values =
            segment.column(&["n".into()], ScalarType::Int).unwrap().as_primitive::<Int64Type>();
        for batch in 0..reader.batches() {
            let start = batch * BATCH_ROWS;
            let end = (start + BATCH_ROWS).min(segment.rows());
            let expected: Vec<_> = crate::sort::runs_within(segment.order().ends(), &(start..end))
                .map(|run| {
                    let slice = &values.values()[run];
                    (*slice.iter().min().unwrap(), *slice.iter().max().unwrap())
                })
                .collect();
            assert_eq!(reader.bounds(&name, batch).unwrap(), expected);
        }
        for column in &reader.footer.columns {
            assert_eq!(
                matches!(column.kind, Kind::Runs(_)),
                key.contains(&column.name),
                "{}",
                column.name
            );
        }
        let read = |paths: Option<&[crate::plan::Path]>| match credentials {
            Some((key, identity)) => read_segment_with_key(&path, paths, key, identity).unwrap(),
            None => read_segment(&path, paths).unwrap(),
        };
        let full = read(None);
        assert_eq!(full.order(), segment.order());
        for (read, built) in full.columns().iter().zip(segment.columns()) {
            assert_eq!(read.array.to_data(), built.array.to_data(), "{}", built.name());
        }
        let projected = read(Some(&[vec!["n".into()]]));
        assert_eq!(projected.order(), segment.order(), "an unread key column keeps its runs");
    }
}

#[test]
fn keyed_reads_refuse_another_authenticated_object() {
    use crate::store::write_segment_with_key;

    let dir = tempfile::tempdir().unwrap();
    let first = dir.path().join("first");
    let second = dir.path().join("second");
    let other_kind = dir.path().join("other");
    let key = ClusterKey::from_bytes(&[7; 32]).unwrap();
    let segment = sorted_segment(256);
    let (_, expected) = write_segment_with_key(&segment, &first, &key).unwrap();
    let (_, other) = write_segment_with_key(&segment, &second, &key).unwrap();
    assert_ne!(expected, other);
    assert_eq!(
        read_segment_with_key(&first, None, &key, expected).unwrap().order(),
        segment.order()
    );
    assert_eq!(read_segment_with_key(&second, None, &key, other).unwrap().order(), segment.order());
    let error = read_segment_with_key(&second, None, &key, expected).unwrap_err();
    assert!(error.to_string().contains("does not match its reference"));

    // Even a valid encrypted file with the segment as its payload is not a
    // segment when the writer sealed it under a different object kind.
    let plain = dir.path().join("plain");
    write_segment(&segment, &plain, None).unwrap();
    let mut writer = Writer::create(&other_kind, Some((&key, FileKind::DataFile))).unwrap();
    let other = writer.identity().unwrap();
    writer.write_all(&fs_err::read(&plain).unwrap()).unwrap();
    writer.finish().unwrap();
    let error = read_segment_with_key(&other_kind, None, &key, other).unwrap_err();
    assert!(error.to_string().contains("does not match its reference"));
    let forged = FileIdentity { kind: FileKind::ColumnarSegment, ..other };
    let error = read_segment_with_key(&other_kind, None, &key, forged).unwrap_err();
    assert!(error.to_string().contains("does not match its reference"));
}

#[test]
fn can_write_a_projected_segment_with_only_some_sort_columns() {
    let segment = sorted_segment(4_000);
    let dir = tempfile::tempdir().unwrap();
    let original = dir.path().join("original.bdb");
    let projection = dir.path().join("projection.bdb");
    write_segment(&segment, &original, None).unwrap();
    let key = segment.order().key()[0].clone();
    let projected = read_segment(&original, Some(std::slice::from_ref(&key.0))).unwrap();
    write_segment(&projected, &projection, None).unwrap();
    let restored = read_segment(&projection, None).unwrap();
    assert_eq!(restored.order().key(), &[key]);
    assert_eq!(restored.order().ends(), segment.order().ends());

    let later = &segment.order().key()[1].0;
    let projected = read_segment(&original, Some(std::slice::from_ref(later))).unwrap();
    write_segment(&projected, &projection, None).unwrap();
    let restored = read_segment(&projection, None).unwrap();
    assert_eq!(restored.order().key(), []);
    assert_eq!(restored.columns()[0].array.to_data(), projected.columns()[0].array.to_data());
}

#[test]
fn rejects_runs_a_key_column_breaks() {
    let segment = sorted_segment(4_000);
    let ends = segment.order().ends();
    let merged = [&ends[..1], &ends[2..]].concat();
    let order = crate::sort::Order::new(segment.order().key().to_vec(), merged, 4_000).unwrap();
    let wrong = Segment::with_order(4_000, segment.columns().to_vec(), order).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("segment.bdb");
    write_segment(&wrong, &path, None).unwrap();
    let error = read_segment(&path, None).unwrap_err().to_string();
    assert!(error.contains("changes value inside a run"), "{error}");
}

#[test]
fn rejects_a_key_change_across_batches_inside_a_run() {
    let rows = BATCH_ROWS + 1;
    let path = vec!["key".into()];
    let array =
        Arc::new(Int64Array::from_iter_values(std::iter::repeat_n(1, BATCH_ROWS).chain([2])));
    let order = crate::sort::Order::new(
        vec![(path.clone(), ScalarType::Int)],
        vec![u32::try_from(rows).unwrap()],
        rows,
    )
    .unwrap();
    let columns = vec![SegmentColumn { path, ty: ScalarType::Int, array }];
    let wrong = Segment::with_order(rows, columns, order).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("segment.bdb");
    write_segment(&wrong, &path, None).unwrap();
    let error = read_segment(&path, None).unwrap_err().to_string();
    assert!(error.contains("changes across batches inside a run"), "{error}");
    write_catalog(
        dir.path(),
        &Catalog {
            segments: vec![SegmentEntry { file: "segment.bdb".into(), rows }],
            skipped_lines: 0,
        },
    )
    .unwrap();
    let error = read_table(dir.path(), None).unwrap_err().to_string();
    assert!(error.contains("changes across batches inside a run"), "{error}");
}

#[test]
fn rejects_truncated_footer_and_invalid_integer_width() {
    assert!(packing::decode(&[0; 9], 128, 8, Encoding::Packed).is_err());
    let mut bad = vec![0; 10];
    bad[8] = 33;
    assert!(packing::decode(&bad, 128, 8, Encoding::Packed).is_err());
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("segment.bdb");
    for bytes in [vec![], MAGIC.to_vec(), vec![0; 20]] {
        fs_err::write(&path, bytes).unwrap();
        assert!(BatchReader::open(&path, |_| true, None).is_err());
    }
}

#[test]
fn bounds_run_lists_before_decoding() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("runs");
    fs_err::write(&path, [3; 32]).unwrap();
    let file = Reader::open(&path, None).unwrap();

    let oversized = Extent { offset: 0, length: 32 };
    let invalid_count = Extent { offset: 0, length: 1 };
    for (extent, expected) in [
        (oversized, "run buffer exceeds its row bound"),
        (invalid_count, "run list exceeds its row count"),
    ] {
        let error = read_list::<u32>(&file, extent, 32, &path, 2, 5).unwrap_err().to_string();
        assert!(error.contains(expected), "{error}");
    }
}
