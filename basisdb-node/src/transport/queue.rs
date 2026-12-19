//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Ordered peer queues. Bound both queue depth and outstanding command bytes.

use anyhow::Result;
use dedalus_raft::raft::Payload;
use serde_json::value::RawValue;
use tokio::sync::{OwnedSemaphorePermit, mpsc};
use tracing::warn;

use super::{COALESCE_BYTES, MAX_RAFT_MESSAGE_BYTES, Peer, RangeMessage};

/// Dropping or dequeuing a message releases the same permit. Control
/// traffic has a separate lane and never waits for command capacity.
pub(super) struct Queued {
    message: RangeMessage,
    bytes: Option<OwnedSemaphorePermit>,
}

impl Peer {
    pub(super) fn enqueue(&self, message: RangeMessage) -> bool {
        let (lane, permit) = match &message.message.payload {
            Payload::AppendRequest(append) => {
                let bytes = append.entries.iter().map(|e| e.payload.command_len()).sum::<u64>();
                let Ok(charge) = u32::try_from(bytes) else {
                    return false;
                };
                let Ok(permit) = self.capacity.clone().try_acquire_many_owned(charge) else {
                    return false;
                };
                (&self.appends, Some(permit))
            }
            _ => (&self.control, None),
        };
        lane.try_send(Queued { message, bytes: permit }).is_ok()
    }
}

/// Wait for one message, then take whatever else is queued that fits one envelope.
/// A message that does not fit waits in `held` for the next envelope.
pub(super) async fn next_batch(
    outbox: &mut mpsc::Receiver<Queued>,
    held: &mut Option<Box<RawValue>>,
) -> Result<Option<Vec<Box<RawValue>>>> {
    let mut batch = Vec::from_iter(held.take());
    while batch.is_empty() {
        let Some(item) = outbox.recv().await else { return Ok(None) };
        batch.extend(item.encode().await?);
    }
    // A JSON array's brackets, then each element and its comma.
    let mut len = 1 + batch.iter().map(|message| message.get().len() + 1).sum::<usize>();
    while len < COALESCE_BYTES
        && let Ok(message) = outbox.try_recv()
    {
        let Some(encoded) = message.encode().await? else {
            continue;
        };
        len += encoded.get().len() + 1;
        if len > COALESCE_BYTES {
            *held = Some(encoded);
            break;
        }
        batch.push(encoded);
    }
    Ok(Some(batch))
}

impl Queued {
    /// The append stream awaits its own codec work in order. Keep large
    /// base64 conversions off the executor that services heartbeat streams.
    async fn encode(self) -> Result<Option<Box<RawValue>>> {
        if self.bytes.as_ref().is_some_and(|p| p.num_permits() > COALESCE_BYTES) {
            return Ok(tokio::task::spawn_blocking(move || encode(&self.message)).await?);
        }
        Ok(encode(&self.message))
    }
}

fn encode(message: &RangeMessage) -> Option<Box<RawValue>> {
    let encoded = match serde_json::value::to_raw_value(message) {
        Ok(encoded) => encoded,
        Err(error) => {
            warn!(%error, to = message.message.to.0, "failed to encode Raft message");
            return None;
        }
    };
    if encoded.get().len() + 2 > MAX_RAFT_MESSAGE_BYTES {
        warn!(
            to = message.message.to.0,
            "dropping Raft message over the {MAX_RAFT_MESSAGE_BYTES}-byte limit"
        );
        return None;
    }
    Some(encoded)
}
