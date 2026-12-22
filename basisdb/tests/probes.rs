//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scenario: a three-node cluster on 127.0.0.31 to 127.0.0.33 starts one node
//! at a time, as a supervisor brings machines up.
//!
//! Witnesses: alone, the first node cannot elect, so `/readyz` answers 503
//! naming the range with no leader. Once the others run, it answers 200.
//! `/metrics` refuses a call without the client token, and with it reports
//! the range's indexes and counts the proposal that a write made.
//! SQL clients meet the same wait at startup, on fresh and on existing data.

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::time::sleep;
use tokio_postgres::error::SqlState;
use tokio_postgres::{Client, Config, NoTls};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const HOSTS: [&str; 3] = ["127.0.0.31", "127.0.0.32", "127.0.0.33"];
const WAIT: Duration = Duration::from_millis(20);
const WAITS: u32 = 500;
/// The example client token in docs/quickstart.md, and its digest below.
const CLIENT_TOKEN: &str = "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff";

/// Kills every node when the test ends, however it ends.
struct Nodes(Vec<Child>);

impl Drop for Nodes {
    fn drop(&mut self) {
        for node in &mut self.0 {
            let _ = node.kill();
            let _ = node.wait();
        }
    }
}

const TOKEN_AUTH: &str = r#"mode = "token"
client_token_sha256 = "2a8abfa8cb9906290437854193ca6bca41d4d4e26d1d454bd66a35158095e737"
admin_token_sha256 = "8588cdfcd6d2b0d521bcf0bf5e7017c06a3f4a10a172d9af1436205e3af205ad""#;

/// What every node of a cluster shares. Each serves on these ports at its own host.
#[derive(Clone, Copy)]
struct Layout {
    client: u16,
    raft: u16,
    sql: u16,
    auth: &'static str,
    split_keys: &'static str,
}

impl Layout {
    /// One range behind tokens. The listeners hold its ports on a host no node uses, so no
    /// other test draws them.
    fn reserve() -> Result<(Self, [TcpListener; 3])> {
        let bind = || TcpListener::bind("127.0.0.1:0");
        let held = [bind()?, bind()?, bind()?];
        let [client, raft, sql] = [&held[0], &held[1], &held[2]].map(TcpListener::local_addr);
        let (client, raft, sql) = (client?.port(), raft?.port(), sql?.port());
        Ok((Self { client, raft, sql, auth: TOKEN_AUTH, split_keys: "[]" }, held))
    }
}

fn config(id: usize, layout: Layout, data: &std::path::Path) -> String {
    let Layout { client: client_port, raft: raft_port, sql: sql_port, auth, split_keys } = layout;
    let peers: Vec<String> = HOSTS
        .iter()
        .enumerate()
        .map(|(index, host)| {
            format!(
                r#"{{ id = {}, host = "{host}", client_port = {client_port}, raft_port = {raft_port} }}"#,
                index + 1
            )
        })
        .collect();
    format!(
        r#"[node]
id = {id}
host = "{host}"
client_port = {client_port}
raft_port = {raft_port}
sql_port = {sql_port}

[storage]
data_dir = "{data}"

[durability]
disk = "stable"

[cluster]
raft_key = "000102030405060708090a0b0c0d0e0f101112131415161718191a1b1c1d1e1f"
peers = [{peers}]
split_keys = {split_keys}

[auth]
{auth}
"#,
        host = HOSTS[id - 1],
        data = data.display(),
        peers = peers.join(", "),
    )
}

fn start(dir: &std::path::Path, id: usize, layout: Layout) -> Result<Child> {
    let path = dir.join(format!("node-{id}.toml"));
    fs_err::write(&path, config(id, layout, &dir.join(format!("data-{id}"))))?;
    Ok(Command::new(env!("CARGO_BIN_EXE_bdb"))
        .args(["start", "--config"])
        .arg(path)
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()?)
}

#[tokio::test]
async fn invariant_readyz_waits_for_a_leader_and_metrics_need_the_token() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (layout, _held) = Layout::reserve()?;
    let first = (HOSTS[0], layout.client);
    let mut nodes = Nodes(vec![start(dir.path(), 1, layout)?]);

    // Alone, the node serves its API but can never elect.
    let alone = wait_for(|| call(first, "GET", "/readyz", None, "")).await?;
    assert_eq!((503, "range 1: no leader is known\n".to_owned()), alone);

    for id in 2..=3 {
        nodes.0.push(start(dir.path(), id, layout)?);
    }
    wait_until_ready(first).await?;

    let leader = write(layout.client).await?;

    assert_eq!(401, call(leader, "GET", "/metrics", None, "")?.0);
    let (status, metrics) = call(leader, "GET", "/metrics", Some(CLIENT_TOKEN), "")?;
    assert_eq!(200, status, "{metrics}");
    for series in [
        r#"basisdb_range_applied_index{range="1"}"#,
        r#"basisdb_range_commit_index{range="1"}"#,
        r#"basisdb_range_is_leader{range="1"} 1"#,
    ] {
        assert!(metrics.contains(series), "{series} missing from:\n{metrics}");
    }
    let proposals = metrics
        .lines()
        .find_map(|line| {
            line.strip_prefix(r#"basisdb_range_proposal_duration_seconds_count{range="1"} "#)
        })
        .ok_or("no proposal count for range 1")?;
    assert!(proposals.parse::<u64>()? >= 1, "the write's proposal was not counted");
    Ok(())
}

/// Property: SQL startup completes only on a node that can read a table.
/// Invariant: with one range, a client whose connection opened has its first query answered.
/// Witness: a node alone of three refuses startup with a fatal 57P03, after it checks the
/// password, on fresh data and again on the data it restarts from. With a leader elected, each
/// follower's refusal names it, and the leader answers the first query.
#[tokio::test]
async fn invariant_sql_startup_waits_for_a_readable_table() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (layout, _held) = Layout::reserve()?;
    let mut nodes = Nodes(vec![start(dir.path(), 1, layout)?]);
    refuses_alone(layout.sql).await?;

    for id in 2..=3 {
        nodes.0.push(start(dir.path(), id, layout)?);
    }
    let (leader, _) = write(layout.client).await?;
    let client = connect(leader, layout.sql, CLIENT_TOKEN).await?;
    let answer = client.simple_query("SELECT count(*) FROM absent").await;
    let error = answer.err().ok_or("a query on an absent table succeeded")?;
    assert_eq!(Some(&SqlState::UNDEFINED_TABLE), error.code(), "{error:?}");
    for follower in HOSTS.into_iter().filter(|host| *host != leader) {
        wait_for(|| Ok(TcpStream::connect((follower, layout.client))?)).await?;
        wait_until_ready((follower, layout.client)).await?;
        let message = refusal(follower, layout.sql).await?;
        assert!(message.contains(&format!("at http://{leader}:")), "{message}");
    }

    drop(nodes);
    let _restarted = Nodes(vec![start(dir.path(), 1, layout)?]);
    refuses_alone(layout.sql).await
}

/// Invariant: a node that can read either kind of table completes SQL startup, since the two may
/// lie in ranges with different leaders. Witness: with ingested tables in range 1, SQL tables in
/// range 2 and no password, the leaders of both accept a client and the third node refuses it.
#[tokio::test]
async fn invariant_sql_startup_needs_either_kind_of_table() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let (layout, _held) = Layout::reserve()?;
    let layout = Layout { auth: r#"mode = "none""#, split_keys: r#"["s/"]"#, ..layout };
    let mut nodes = Nodes(Vec::new());
    for id in 1..=3 {
        nodes.0.push(start(dir.path(), id, layout)?);
    }
    let ingested = range_leader(layout.client, 1).await?;
    if range_leader(layout.client, 2).await? == ingested {
        let target = HOSTS.iter().position(|host| *host != ingested).ok_or("one host")? as u64 + 1;
        let transfer = format!(r#"{{"rangeId":"2","nodeId":"{}"}}"#, (target << 32) | 1);
        let path = "/basisdb.admin.v1.AdminService/TransferLeadership";
        let (status, body) = call((ingested, layout.client), "POST", path, None, &transfer)?;
        assert_eq!(200, status, "{body}");
    }
    let rows = range_leader(layout.client, 2).await?;
    assert_ne!(ingested, rows, "one node leads both ranges");
    for host in HOSTS {
        if host == ingested || host == rows {
            connect(host, layout.sql, "").await?;
        } else {
            refusal(host, layout.sql).await?;
        }
    }
    Ok(())
}

/// The host that leads the range at `position` in key order, once one does.
async fn range_leader(port: u16, position: usize) -> Result<&'static str> {
    let path = "/basisdb.kv.v1.KvService/Status";
    let led = |host: &&str| {
        let Ok((_, status)) = call((*host, port), "POST", path, None, "{}") else { return false };
        let range = status.split(r#"{"rangeId""#).nth(position);
        range.is_some_and(|range| range.contains(r#""mode":"leader""#))
    };
    wait_for(|| HOSTS.into_iter().find(led).ok_or_else(|| "no leader".into())).await
}

/// Check that the first node, with no peer to elect it, refuses SQL startup.
async fn refuses_alone(port: u16) -> Result<()> {
    wait_for(|| Ok(TcpStream::connect((HOSTS[0], port))?)).await?;
    let message = refusal(HOSTS[0], port).await?;
    assert!(message.contains("no leader is known"), "{message}");
    let wrong = connect(HOSTS[0], port, "wrong").await.err().ok_or("a wrong password logged in")?;
    assert_eq!(Some(&SqlState::INVALID_PASSWORD), wrong.code(), "{wrong:?}");
    Ok(())
}

/// The message of the fatal 57P03 that ends SQL startup on `host`.
async fn refusal(host: &str, port: u16) -> Result<String> {
    let Err(error) = connect(host, port, CLIENT_TOKEN).await else {
        return Err(format!("{host} completed SQL startup").into());
    };
    let refused = error.as_db_error().ok_or_else(|| format!("no refusal: {error:?}"))?;
    assert_eq!(("FATAL", &SqlState::CANNOT_CONNECT_NOW), (refused.severity(), refused.code()));
    Ok(refused.message().to_owned())
}

async fn connect(
    host: &str,
    port: u16,
    password: &str,
) -> std::result::Result<Client, tokio_postgres::Error> {
    let mut config = Config::new();
    config.host(host).port(port).user("probe").password(password);
    let (client, connection) = config.connect(NoTls).await?;
    tokio::spawn(connection);
    Ok(client)
}

/// Write one key through the leader, again on the next leader while
/// leadership settles, and return the node that committed it.
async fn write(port: u16) -> Result<(&'static str, u16)> {
    let put = r#"{"success":[{"requestPut":{"key":"cHJvYmU=","value":"b2s="}}]}"#;
    for _ in 0..WAITS {
        let leader = wait_for_leader(port).await?;
        let (status, body) =
            call(leader, "POST", "/basisdb.kv.v1.KvService/Txn", Some(CLIENT_TOKEN), put)?;
        if status == 200 {
            return Ok(leader);
        }
        if !body.contains("leadership changed") && !body.contains("not leader") {
            return Err(format!("the write failed with {status}: {body}").into());
        }
        sleep(WAIT).await;
    }
    Err("leadership never settled for the write".into())
}

async fn wait_until_ready(node: (&str, u16)) -> Result<()> {
    for _ in 0..WAITS {
        if call(node, "GET", "/readyz", None, "")? == (200, "ready\n".to_owned()) {
            return Ok(());
        }
        sleep(WAIT).await;
    }
    Err("the node never became ready".into())
}

/// Retry `probe` until the node answers at all.
async fn wait_for<T>(probe: impl Fn() -> Result<T>) -> Result<T> {
    for _ in 0..WAITS {
        if let Ok(answer) = probe() {
            return Ok(answer);
        }
        sleep(WAIT).await;
    }
    Err("the node never answered".into())
}

async fn wait_for_leader(port: u16) -> Result<(&'static str, u16)> {
    for _ in 0..WAITS {
        for host in HOSTS {
            let status = call(
                (host, port),
                "POST",
                "/basisdb.kv.v1.KvService/Status",
                Some(CLIENT_TOKEN),
                "{}",
            );
            if status.is_ok_and(|(_, body)| body.contains(r#""mode":"leader""#)) {
                return Ok((host, port));
            }
        }
        sleep(WAIT).await;
    }
    Err("no node became the leader".into())
}

/// One request over a fresh HTTP/1.1 connection, returning its status and body.
fn call(
    (host, port): (&str, u16),
    method: &str,
    path: &str,
    token: Option<&str>,
    body: &str,
) -> Result<(u16, String)> {
    let mut stream = TcpStream::connect((host, port))?;
    let authorization =
        token.map_or_else(String::new, |token| format!("Authorization: Bearer {token}\r\n"));
    write!(
        stream,
        "{method} {path} HTTP/1.1\r\nHost: {host}:{port}\r\n{authorization}\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    let (head, body) = response.split_once("\r\n\r\n").ok_or("no HTTP response")?;
    let status = head.split(' ').nth(1).ok_or("no status")?.parse()?;
    Ok((status, body.to_owned()))
}
