//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

use std::future::IntoFuture;
use std::io::ErrorKind::{BrokenPipe, ConnectionReset, UnexpectedEof};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::Router;
use axum::routing::get;
use basisdb_sql::kv::Memory;
use basisdb_sql::serve::Login;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};

use super::auth::sql_startup;
use crate::listener::{Capped, Slots};

const SLOTS: usize = 2;
/// An open-file limit small enough that a test fills every client slot.
const LIMIT: u64 = 16;
const PEER_CONNECTIONS: usize = 2;
const TIMEOUT: Duration = Duration::from_secs(5);
const GET: &[u8] = b"GET / HTTP/1.1\r\nHost: node\r\n\r\n";

/// A connection holding a slot after one answered request, or `None` when the listener closed it.
async fn hold(addr: SocketAddr, request: &[u8], expected: u8) -> Result<Option<TcpStream>> {
    let mut stream = TcpStream::connect(addr).await?;
    let reply = async {
        stream.write_all(request).await?;
        stream.read_u8().await
    };
    match tokio::time::timeout(TIMEOUT, reply).await? {
        Ok(first) => {
            assert_eq!(first, expected, "reply from {addr}");
            Ok(Some(stream))
        }
        Err(e) if matches!(e.kind(), UnexpectedEof | ConnectionReset | BrokenPipe) => Ok(None),
        Err(e) => Err(e.into()),
    }
}

async fn answers(addr: SocketAddr) -> Result<String> {
    let mut stream = TcpStream::connect(addr).await?;
    stream.write_all(b"GET / HTTP/1.1\r\nHost: node\r\nConnection: close\r\n\r\n").await?;
    let mut reply = String::new();
    stream.read_to_string(&mut reply).await?;
    Ok(reply)
}

/// The invariant: client connections never take more descriptors than the
/// cap, and the node keeps serving past it. The witness is a listener with
/// two slots: two held connections fill it, a third is closed as soon as it
/// is accepted, and once one held connection closes, a new request is served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_connections_past_the_cap_are_refused_not_fatal() -> Result<()> {
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let app = Router::new().route("/", get(|| async { "ok" }));
    let capped = Capped::new(listener, SLOTS);
    let slots = capped.slots();
    tokio::spawn(async move { axum::serve(capped, app).await });

    let mut held = Vec::new();
    for _ in 0..SLOTS {
        let mut stream = TcpStream::connect(addr).await?;
        stream.write_all(b"GET / HTTP/1.1\r\nHost: node\r\n\r\n").await?;
        let mut first = [0; 12];
        stream.read_exact(&mut first).await?;
        held.push(stream);
    }
    let mut refused = TcpStream::connect(addr).await?;
    let mut byte = [0; 1];
    let read = tokio::time::timeout(Duration::from_secs(5), refused.read(&mut byte)).await?;
    assert!(matches!(read, Ok(0) | Err(_)), "a connection past the cap was served: {read:?}");

    drop(held.pop());
    drop(tokio::time::timeout(Duration::from_secs(5), slots.acquire()).await??);
    let served = answers(addr).await?;
    assert!(served.ends_with("ok"), "a freed slot was not reused: {served:?}");
    Ok(())
}

/// The invariant: clients never hold the connections peers need, so no number
/// of clients stops replication. The witness builds both listeners from one
/// small limit as the node does, holds client connections until the client
/// listener closes one, and a request to the peer listener is still served.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn invariant_clients_never_take_peer_slots() -> Result<()> {
    let slots = Slots::within(LIMIT, PEER_CONNECTIONS)?;
    let clients = TcpListener::bind("127.0.0.1:0").await?;
    let peers = TcpListener::bind("127.0.0.1:0").await?;
    let (client_addr, peer_addr) = (clients.local_addr()?, peers.local_addr()?);
    let app = Router::new().route("/", get(|| async { "ok" }));
    tokio::spawn(axum::serve(slots.clients(clients), app.clone()).into_future());
    tokio::spawn(axum::serve(slots.peers(peers), app).into_future());

    let mut held = Vec::new();
    while let Some(stream) = hold(client_addr, GET, b'H').await? {
        held.push(stream);
        assert!(held.len() <= usize::try_from(LIMIT)?, "clients passed the open-file limit");
    }
    let served = answers(peer_addr).await.unwrap_or_else(|error| error.to_string());
    assert!(
        served.ends_with("ok"),
        "a peer was refused while {} clients held their slots: {served:?}",
        held.len()
    );
    Ok(())
}

/// KV and SQL share the client cap and leave the peer reserve free.
/// A KV request and a SQL startup fill the cap, then closing SQL admits another startup.
#[tokio::test]
async fn invariant_sql_connections_share_the_descriptor_cap() -> Result<()> {
    // Six descriptors leave three for connections, one reserved for peers.
    let slots = Slots::within(6, 1)?;
    let kv = TcpListener::bind("127.0.0.1:0").await?;
    let sql = TcpListener::bind("127.0.0.1:0").await?;
    let peers = TcpListener::bind("127.0.0.1:0").await?;
    let (kv_addr, sql_addr, peer_addr) = (kv.local_addr()?, sql.local_addr()?, peers.local_addr()?);
    let app = Router::new().route("/", get(|| async { "ok" }));
    tokio::spawn(axum::serve(slots.clients(kv), app.clone()).into_future());
    tokio::spawn(axum::serve(slots.peers(peers), app).into_future());
    tokio::spawn(slots.clients(sql).serve_sql(Arc::new(Memory::new()), Login::Trust));

    let startup = sql_startup()?;
    let _kv = hold(kv_addr, GET, b'H').await?.context("KV refused below cap")?;
    let session = hold(sql_addr, &startup, b'R').await?.context("SQL refused below cap")?;
    assert!(hold(sql_addr, &startup, b'R').await?.is_none(), "SQL used a peer slot");
    assert!(hold(kv_addr, GET, b'H').await?.is_none(), "KV used a peer slot");
    let _peer = hold(peer_addr, GET, b'H').await?.context("peer refused at client cap")?;
    assert!(hold(peer_addr, GET, b'H').await?.is_none(), "peer exceeded total cap");

    drop(session);
    drop(tokio::time::timeout(TIMEOUT, slots.clients.acquire()).await??);
    drop(tokio::time::timeout(TIMEOUT, slots.all.acquire()).await??);
    assert!(hold(sql_addr, &startup, b'R').await?.is_some(), "SQL did not reuse its slots");
    Ok(())
}

/// The invariant: a node whose limit leaves no client slot beside the peer
/// reserve refuses to start rather than serve without one.
#[test]
fn invariant_no_client_slot_refuses_start() -> Result<()> {
    assert!(Slots::within(LIMIT, usize::try_from(LIMIT)?).is_err());
    Ok(())
}
