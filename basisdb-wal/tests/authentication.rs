//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//
#![allow(clippy::unwrap_used)]

use basisdb_crypto::{ClusterKey, HEADER_LEN, TAG_LEN};
use basisdb_wal::{Corruption, RecordKind, Wal, WalError, WalOptions};

fn key() -> ClusterKey {
    ClusterKey::from_bytes(&[7; 32]).unwrap()
}

#[test]
fn empty_and_zero_payloads_authenticate_after_reopening() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open_encrypted(dir.path(), WalOptions::default(), key()).unwrap();
    let lengths = [0, 1, 16, 31, 32, 511, 512, 513, 1025];
    for len in lengths {
        wal.append(RecordKind::new(1).unwrap(), vec![0; len]).unwrap();
    }
    wal.sync().unwrap();
    drop(wal);
    let wal = Wal::open_encrypted(dir.path(), WalOptions::default(), key()).unwrap();
    let records = wal.records().unwrap().collect::<Result<Vec<_>, _>>().unwrap();
    assert_eq!(records.len(), lengths.len());
    for (record, len) in records.iter().zip(lengths) {
        assert_eq!(record.record.payload, vec![0; len]);
    }
}

#[test]
fn forged_header_and_tag_changes_are_rejected() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open_encrypted(dir.path(), WalOptions::default(), key()).unwrap();
    wal.append(RecordKind::new(1).unwrap(), [17; 64]).unwrap();
    wal.sync().unwrap();
    drop(wal);
    let path = dir.path().join("00000000000000000000.wal");
    let original = fs_err::read(&path).unwrap();
    for at in [6, 16, 32, 32 + 64, 32 + 64 + TAG_LEN - 1] {
        let mut damaged = original.clone();
        damaged[HEADER_LEN + at] ^= 2;
        // Recomputing the public checksum cannot forge authenticated header fields.
        let checksum = crc32fast::hash(&damaged[HEADER_LEN..HEADER_LEN + 28]);
        damaged[HEADER_LEN + 28..HEADER_LEN + 32].copy_from_slice(&checksum.to_le_bytes());
        fs_err::write(&path, damaged).unwrap();
        assert!(matches!(
            Wal::open_encrypted(dir.path(), WalOptions::default(), key()),
            Err(WalError::CorruptRecord { reason: Corruption::Authentication, .. })
        ));
    }
}

#[test]
fn valid_records_cannot_move_to_another_offset_or_segment() {
    let dir = tempfile::tempdir().unwrap();
    let mut wal = Wal::open_encrypted(dir.path(), WalOptions::default(), key()).unwrap();
    wal.append(RecordKind::new(1).unwrap(), [17; 64]).unwrap();
    wal.append(RecordKind::new(1).unwrap(), [18; 64]).unwrap();
    wal.sync().unwrap();
    drop(wal);
    let path = dir.path().join("00000000000000000000.wal");
    let original = fs_err::read(&path).unwrap();
    let stride = 32 + 64 + TAG_LEN;
    let mut swapped = original.clone();
    swapped[HEADER_LEN..HEADER_LEN + stride]
        .copy_from_slice(&original[HEADER_LEN + stride..HEADER_LEN + 2 * stride]);
    fs_err::write(&path, swapped).unwrap();
    assert!(Wal::open_encrypted(dir.path(), WalOptions::default(), key()).is_err());
    fs_err::write(&path, original).unwrap();
    fs_err::rename(&path, dir.path().join("00000000000000000001.wal")).unwrap();
    assert!(Wal::open_encrypted(dir.path(), WalOptions::default(), key()).is_err());
}

#[test]
fn a_replica_rejects_other_slots_ranges_and_substituted_segments() {
    let options = WalOptions { segment_size: 512, ..WalOptions::default() };
    let replica = key().for_replica(2, 3);
    let dir = tempfile::tempdir().unwrap();
    let other = tempfile::tempdir().unwrap();
    for root in [dir.path(), other.path()] {
        let mut wal = Wal::open_encrypted(root, options.clone(), replica.clone()).unwrap();
        for payload in 0..4 {
            wal.append(RecordKind::new(1).unwrap(), [payload; 320]).unwrap();
        }
        wal.sync().unwrap();
    }
    for wrong in [key().for_replica(1, 3), key().for_replica(2, 4)] {
        assert!(Wal::open_encrypted(dir.path(), options.clone(), wrong).is_err());
    }
    let segment = "00000000000000000001.wal";
    fs_err::copy(other.path().join(segment), dir.path().join(segment)).unwrap();
    assert!(matches!(
        Wal::open_encrypted(dir.path(), options, replica),
        Err(WalError::CorruptRecord { reason: Corruption::Authentication, .. })
    ));
}

#[test]
fn recovery_distinguishes_retired_files_from_a_missing_head() {
    let dir = tempfile::tempdir().unwrap();
    let options = WalOptions { segment_size: 512, ..WalOptions::default() };
    let mut wal = Wal::open_encrypted(dir.path(), options.clone(), key()).unwrap();
    for payload in 0..4 {
        wal.append(RecordKind::new(1).unwrap(), [payload; 320]).unwrap();
    }
    wal.sync().unwrap();
    let old = dir.path().join("00000000000000000000.wal");
    let bytes = fs_err::read(&old).unwrap();
    assert_eq!(wal.drop_before(2).unwrap(), 2);
    drop(wal);
    fs_err::write(&old, bytes).unwrap();
    let wal = Wal::open_encrypted(dir.path(), options.clone(), key()).unwrap();
    assert!(!old.exists());
    assert_eq!(wal.records().unwrap().collect::<Result<Vec<_>, _>>().unwrap().len(), 2);
    drop(wal);
    fs_err::remove_file(dir.path().join("00000000000000000002.wal")).unwrap();
    assert!(Wal::open_encrypted(dir.path(), options, key()).is_err());
}
