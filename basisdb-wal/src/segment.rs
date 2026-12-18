//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use basisdb_crypto::{ClusterKey, LogFile, Reader, Writer};
use std::io::Write;
use std::path::{Path, PathBuf};

use fs_err::{self as fs, File, OpenOptions};

use crate::error::{Corruption, Result, WalError};
use crate::format::{self, ReadOne};
use crate::record::{Lsn, StoredRecord};

const SEGMENT_SUFFIX: &str = "wal";
const LOCK_FILE: &str = "LOCK";
/// The unit a disk writes whole.
const SECTOR: u64 = 512;
const SECTOR_USIZE: usize = 512;

pub(crate) fn recover(
    dir: &Path,
    segment_size: u64,
    key: Option<&ClusterKey>,
) -> Result<(u64, u64)> {
    let mut ids = sorted_ids(dir)?;
    let anchor = dir.join("wal.head");
    if anchor.try_exists().map_err(|e| WalError::io(anchor.clone(), e))? {
        let key = key.ok_or_else(|| damaged(0))?;
        let head = Reader::open(&anchor, Some(key)).map_err(|e| WalError::io(anchor.clone(), e))?;
        let mut bytes = [0; 24];
        if head.len() != 24 {
            return Err(damaged(0));
        }
        head.read_exact_at(&mut bytes, 0).map_err(|e| WalError::io(anchor.clone(), e))?;
        let oldest = u64::from_be_bytes(bytes[..8].try_into().map_err(|_| damaged(0))?);
        let index = ids.binary_search(&oldest).map_err(|_| damaged(oldest))?;
        let (identity, _) = identity_at(dir, oldest, key)?;
        if bytes[8..] != identity {
            return Err(damaged(oldest));
        }
        check_contiguous(&ids[index..])?;
        // A crash may leave files whose retirement was already published.
        for id in ids.drain(..index) {
            let path = segment_path(dir, id);
            fs::remove_file(&path).map_err(|e| WalError::io(path, e))?;
        }
        if index != 0 {
            sync_dir(dir)?;
        }
    } else if let Some(key) = key {
        // Only a fresh, empty first segment can predate its first anchor.
        if !ids.is_empty()
            && (ids.as_slice() != [0] || segment_len(dir, 0)? != basisdb_crypto::HEADER_LEN as u64)
        {
            return Err(damaged(0));
        }
        open_segment(dir, 0, Some(key))?;
        sync_dir(dir)?;
        publish_head(dir, 0, key)?;
        ids = vec![0];
    }
    check_contiguous(&ids)?;
    if let Some(key) = key {
        let mut previous = None;
        for &id in &ids {
            let (identity, link) = identity_at(dir, id, key)?;
            if let Some((parent, length)) = previous
                && link != predecessor(id, parent, length)
            {
                return Err(damaged(id));
            }
            previous = Some((identity, segment_len(dir, id)?));
        }
    }
    if ids.is_empty() {
        let segment_id = 0;
        open_segment(dir, segment_id, key)?;
        sync_dir(dir)?;
        ids.push(segment_id);
    }
    let (last, sealed) = ids.split_last().ok_or(WalError::SegmentIdExhausted)?;
    for segment_id in sealed {
        check_sealed(dir, *segment_id, segment_size, key)?;
    }
    Ok((*last, recover_last(dir, *last, segment_size, key)?))
}

/// A sealed segment was cut to its records and synced before the next one began, so its
/// records end exactly at its length, and anything else is damage to synced records.
fn check_sealed(
    dir: &Path,
    segment_id: u64,
    segment_size: u64,
    key: Option<&ClusterKey>,
) -> Result<()> {
    let (scan, physical_len) = scan(dir, segment_id, segment_size, key)?;
    let (offset, reason) = match scan {
        Scan::End(offset) if offset == physical_len => return Ok(()),
        Scan::End(offset) => (offset, Corruption::SyncedDamage { synced: physical_len }),
        Scan::Damaged(offset, reason) => (offset, reason),
    };
    Err(WalError::CorruptRecord { lsn: Lsn { segment_id, offset }, reason })
}

/// The active segment's valid length, after cutting off its preallocated space and any record a
/// crash left half written. A damaged record with no unwritten sector is corruption, not a crash.
fn recover_last(
    dir: &Path,
    segment_id: u64,
    segment_size: u64,
    key: Option<&ClusterKey>,
) -> Result<u64> {
    let (scan, physical_len) = scan(dir, segment_id, segment_size, key)?;
    let len = match scan {
        Scan::End(offset) | Scan::Damaged(offset, Corruption::IncompleteRecord) => offset,
        Scan::Damaged(offset, reason) => {
            if !is_torn(dir, segment_id, offset, physical_len, key)? {
                return Err(WalError::CorruptRecord { lsn: Lsn { segment_id, offset }, reason });
            }
            offset
        }
    };
    if len == physical_len {
        return Ok(len);
    }
    // A record past the break that a sync covered makes the break damage, not a torn write.
    let synced = synced_past(dir, segment_id, len, physical_len, key)?;
    if synced > len {
        return Err(WalError::CorruptRecord {
            lsn: Lsn { segment_id, offset: len },
            reason: Corruption::SyncedDamage { synced },
        });
    }
    truncate_segment(dir, segment_id, len, key)?;
    Ok(len)
}

/// The furthest synced offset any record header past `cut` declares, or zero when none does.
fn synced_past(
    dir: &Path,
    segment_id: u64,
    cut: u64,
    physical_len: u64,
    key: Option<&ClusterKey>,
) -> Result<u64> {
    let tail = usize::try_from(physical_len - cut).map_err(|_| WalError::SegmentIdExhausted)?;
    let mut bytes = vec![0; tail];
    read_at(dir, segment_id, cut, &mut bytes, key)?;
    let magic = format::MAGIC.to_le_bytes();
    let starts = memchr::memmem::find_iter(&bytes, &magic);
    Ok(starts.filter_map(|start| format::header_synced(&bytes[start..])).max().unwrap_or(0))
}

pub(crate) struct SegmentReader {
    path: PathBuf,
    segment_id: u64,
    segment_size: u64,
    physical_len: u64,
    offset: u64,
    file: LogFile,
}

impl SegmentReader {
    pub(crate) fn open(
        dir: &Path,
        segment_id: u64,
        segment_size: u64,
        key: Option<&ClusterKey>,
    ) -> Result<Self> {
        let path = segment_path(dir, segment_id);
        let file =
            LogFile::open(&path, key).map_err(|source| WalError::io(path.clone(), source))?;
        let physical_len = file.len().map_err(|source| WalError::io(path.clone(), source))?;
        Ok(Self { path, segment_id, segment_size, physical_len, offset: 0, file })
    }

    pub(crate) fn next_record(&mut self) -> Result<Option<StoredRecord>> {
        let lsn = Lsn { segment_id: self.segment_id, offset: self.offset };
        match format::read_one(
            &self.path,
            &mut self.file,
            lsn,
            self.segment_size,
            self.physical_len,
        )? {
            ReadOne::Record { record, next_offset } => {
                self.offset = next_offset;
                Ok(Some(StoredRecord { lsn, record }))
            }
            ReadOne::Eof | ReadOne::Zero => Ok(None),
            ReadOne::Incomplete => {
                Err(WalError::CorruptRecord { lsn, reason: Corruption::IncompleteRecord })
            }
        }
    }
}

pub(crate) fn segment_ids(dir: &Path) -> Result<Vec<u64>> {
    let ids = sorted_ids(dir)?;
    check_contiguous(&ids)?;
    Ok(ids)
}

pub(crate) fn sorted_ids(dir: &Path) -> Result<Vec<u64>> {
    let mut ids = Vec::new();
    for entry in fs::read_dir(dir).map_err(|source| WalError::io(dir.to_path_buf(), source))? {
        let entry = entry.map_err(|source| WalError::io(dir.to_path_buf(), source))?;
        let path = entry.path();
        if path.extension().and_then(std::ffi::OsStr::to_str) == Some(SEGMENT_SUFFIX) {
            ids.push(segment_id(&path)?);
        }
    }
    ids.sort_unstable();
    Ok(ids)
}

fn check_contiguous(ids: &[u64]) -> Result<()> {
    // Dropping segments starts at the oldest, so the ids left are contiguous from the first.
    for pair in ids.windows(2) {
        let expected = pair[0].checked_add(1).ok_or(WalError::SegmentIdExhausted)?;
        if pair[1] != expected {
            return Err(WalError::MissingSegment { expected, found: pair[1] });
        }
    }
    Ok(())
}

pub(crate) fn segment_path(dir: &Path, segment_id: u64) -> PathBuf {
    dir.join(format!("{segment_id:020}.wal"))
}

fn damaged(segment_id: u64) -> WalError {
    WalError::CorruptRecord {
        lsn: Lsn { segment_id, offset: 0 },
        reason: Corruption::Authentication,
    }
}

fn identity_at(dir: &Path, id: u64, key: &ClusterKey) -> Result<([u8; 16], [u8; 32])> {
    let path = segment_path(dir, id);
    let file = LogFile::open(&path, Some(key)).map_err(|e| WalError::io(path, e))?;
    let (identity, link) = file.identity().ok_or_else(|| damaged(id))?;
    if link[..8] != id.to_be_bytes() {
        return Err(damaged(id));
    }
    Ok((identity, link))
}

fn predecessor(id: u64, parent: [u8; 16], length: u64) -> [u8; 32] {
    let mut link = [0; 32];
    link[..8].copy_from_slice(&id.to_be_bytes());
    link[8..24].copy_from_slice(&parent);
    link[24..].copy_from_slice(&length.to_be_bytes());
    link
}

/// Publish the retained prefix boundary before removing any sealed files.
pub(crate) fn publish_head(dir: &Path, id: u64, key: &ClusterKey) -> Result<()> {
    let (identity, _) = identity_at(dir, id, key)?;
    let temp = dir.join("wal.head.tmp");
    let write = || -> std::io::Result<()> {
        let mut writer = Writer::create(&temp, Some(key))?;
        writer.write_all(&id.to_be_bytes())?;
        writer.write_all(&identity)?;
        writer.finish()?.sync_all()?;
        fs::rename(&temp, dir.join("wal.head"))
    };
    write().map_err(|e| WalError::io(temp, e))?;
    sync_dir(dir)
}

pub(crate) fn open_segment(
    dir: &Path,
    segment_id: u64,
    key: Option<&ClusterKey>,
) -> Result<LogFile> {
    let path = segment_path(dir, segment_id);
    let file = if path.try_exists().map_err(|source| WalError::io(path.clone(), source))? {
        LogFile::open(&path, key)
    } else {
        let link = if let (Some(key), Some(parent)) = (key, segment_id.checked_sub(1)) {
            let (identity, _) = identity_at(dir, parent, key)?;
            predecessor(segment_id, identity, segment_len(dir, parent)?)
        } else {
            [0; 32]
        };
        LogFile::create_linked(&path, key, link)
    };
    file.map_err(|source| WalError::io(path, source))
}

pub(crate) fn create_dir_all(path: &Path) -> Result<()> {
    let mut missing = Vec::new();
    let mut cursor = path;
    while !cursor.try_exists().map_err(|source| WalError::io(cursor.to_path_buf(), source))? {
        missing.push(cursor.to_path_buf());
        cursor = cursor.parent().ok_or(WalError::SegmentIdExhausted)?;
    }
    fs::create_dir_all(path).map_err(|source| WalError::io(path.to_path_buf(), source))?;
    for created in missing.iter().rev() {
        let parent = created.parent().ok_or(WalError::SegmentIdExhausted)?;
        sync_dir(parent)?;
    }
    Ok(())
}

pub(crate) fn lock(dir: &Path) -> Result<File> {
    let path = dir.join(LOCK_FILE);
    let file = OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .open(&path)
        .map_err(|source| WalError::io(path.clone(), source))?;
    match file.try_lock() {
        Ok(()) => Ok(file),
        Err(std::fs::TryLockError::WouldBlock) => Err(WalError::Locked { path }),
        Err(std::fs::TryLockError::Error(source)) => Err(WalError::io(path, source)),
    }
}

pub(crate) fn sync_dir(dir: &Path) -> Result<()> {
    File::open(dir)
        .and_then(|file| file.sync_all())
        .map_err(|source| WalError::io(dir.to_path_buf(), source))
}

/// Where a segment's records stop: at its end or an all-zero header, or at a damaged record.
enum Scan {
    End(u64),
    Damaged(u64, Corruption),
}

fn scan(
    dir: &Path,
    segment_id: u64,
    segment_size: u64,
    key: Option<&ClusterKey>,
) -> Result<(Scan, u64)> {
    let path = segment_path(dir, segment_id);
    let mut file =
        LogFile::open(&path, key).map_err(|source| WalError::io(path.clone(), source))?;
    let physical_len = file.len().map_err(|source| WalError::io(path.clone(), source))?;
    let mut offset = 0;
    loop {
        let lsn = Lsn { segment_id, offset };
        let scan = match format::read_one(&path, &mut file, lsn, segment_size, physical_len) {
            Ok(ReadOne::Record { next_offset, .. }) => {
                offset = next_offset;
                continue;
            }
            Ok(ReadOne::Eof | ReadOne::Zero) => Scan::End(offset),
            Ok(ReadOne::Incomplete) => Scan::Damaged(offset, Corruption::IncompleteRecord),
            Err(WalError::CorruptRecord { lsn, reason }) if reason.is_damage() => {
                Scan::Damaged(lsn.offset, reason)
            }
            Err(error) => return Err(error),
        };
        return Ok((scan, physical_len));
    }
}

/// Whether the record at `offset` has a sector no write reached: sectors land whole, so a record
/// the crash cut short keeps the zeros preallocation left, where corruption leaves none.
fn is_torn(
    dir: &Path,
    segment_id: u64,
    offset: u64,
    physical_len: u64,
    key: Option<&ClusterKey>,
) -> Result<bool> {
    let mut header = [0; format::HEADER_LEN];
    read_at(dir, segment_id, offset, &mut header, key)?;
    let extent =
        format::record_extent(&header, if key.is_some() { basisdb_crypto::TAG_LEN } else { 0 })
            .min(physical_len - offset);
    let mut record = vec![0; usize::try_from(extent).map_err(|_| WalError::SegmentIdExhausted)?];
    let path = segment_path(dir, segment_id);
    let file = LogFile::open(&path, key).map_err(|source| WalError::io(path.clone(), source))?;
    file.read_raw_at(&mut record, offset).map_err(|source| WalError::io(path, source))?;
    let first = usize::try_from(SECTOR - offset % SECTOR).unwrap_or(record.len()).min(record.len());
    let (head, rest) = record.split_at(first);
    let mut sectors = std::iter::once(head).chain(rest.chunks(SECTOR_USIZE));
    Ok(sectors.any(format::is_zero))
}

fn read_at(
    dir: &Path,
    segment_id: u64,
    offset: u64,
    buf: &mut [u8],
    key: Option<&ClusterKey>,
) -> Result<()> {
    let path = segment_path(dir, segment_id);
    let file = LogFile::open(&path, key).map_err(|source| WalError::io(path.clone(), source))?;
    file.read_exact_at(buf, offset).map_err(|source| WalError::io(path, source))
}

fn segment_id(path: &Path) -> Result<u64> {
    let Some(stem) = path.file_stem().and_then(std::ffi::OsStr::to_str) else {
        return Err(WalError::BadSegmentName { path: path.to_path_buf() });
    };
    stem.parse::<u64>().map_err(|_| WalError::BadSegmentName { path: path.to_path_buf() })
}

pub(crate) fn segment_len(dir: &Path, segment_id: u64) -> Result<u64> {
    let path = segment_path(dir, segment_id);
    fs::metadata(&path).map_err(|source| WalError::io(path, source)).map(|meta| meta.len())
}

pub(crate) fn total_len(dir: &Path) -> Result<u64> {
    segment_ids(dir)?.into_iter().try_fold(0_u64, |total, segment_id| {
        total
            .checked_add(segment_len(dir, segment_id)?)
            .ok_or(WalError::WalFull { len: u64::MAX, max_size: u64::MAX })
    })
}

fn truncate_segment(dir: &Path, segment_id: u64, len: u64, key: Option<&ClusterKey>) -> Result<()> {
    let path = segment_path(dir, segment_id);
    let file = LogFile::open(&path, key).map_err(|source| WalError::io(path.clone(), source))?;
    file.set_len(len).map_err(|source| WalError::io(path.clone(), source))?;
    file.sync_all().map_err(|source| WalError::io(path, source))
}
