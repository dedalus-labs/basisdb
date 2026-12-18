//===----------------------------------------------------------------------===//
// Copyright (c) 2026 Dedalus Labs, Inc. and its contributors
// SPDX-License-Identifier: MIT
//===----------------------------------------------------------------------===//

//! Scenario: `bdb init` writes a three-node cluster, and each node starts
//! from its config alone, in a directory of its own, as each would on a
//! machine of its own. The hosts are 127.0.0.21 to 127.0.0.23, which Linux
//! routes to loopback, so every node serves on the same ports.
//!
//! Witnesses: the nodes elect a leader, the client token from tokens.toml
//! writes and reads a key, the admin token lists three voters, the secrets
//! directory is readable by its owner alone, and a second init into the same
//! directory is refused rather than overwriting the tokens.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::os::unix::fs::PermissionsExt;
use std::path::Path;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

use tokio::time::sleep;

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const HOSTS: [&str; 3] = ["127.0.0.21", "127.0.0.22", "127.0.0.23"];
const WAIT: Duration = Duration::from_millis(20);
const WAITS: u32 = 500;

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

fn bdb() -> Command {
    Command::new(env!("CARGO_BIN_EXE_bdb"))
}

fn free_port() -> Result<u16> {
    Ok(std::net::TcpListener::bind("127.0.0.1:0")?.local_addr()?.port())
}

fn init(out: &Path, client_port: u16, raft_port: u16) -> Result<std::process::Output> {
    let mut command = bdb();
    command.args(["init", "--cluster", "init-test", "--data-dir", "data"]);
    command.args([
        "--client-port",
        &client_port.to_string(),
        "--raft-port",
        &raft_port.to_string(),
    ]);
    command.arg("--out").arg(out);
    for host in HOSTS {
        command.args(["--host", host]);
    }
    Ok(command.output()?)
}

#[tokio::test]
async fn invariant_init_writes_a_cluster_that_starts() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = dir.path().join("cluster");
    let (client_port, raft_port) = (free_port()?, free_port()?);
    let written = init(&out, client_port, raft_port)?;
    assert!(written.status.success(), "{}", String::from_utf8_lossy(&written.stderr));
    let mode = fs_err::metadata(&out)?.permissions().mode() & 0o777;
    assert_eq!(0o700, mode, "the secrets directory is {mode:o}");
    let again = init(&out, client_port, raft_port)?;
    assert!(!again.status.success(), "a second init overwrote {}", out.display());

    let tokens: toml::Table = toml::from_str(&fs_err::read_to_string(out.join("tokens.toml"))?)?;
    let token = |name: &str| tokens[name].as_str().map(str::to_owned).ok_or("missing token");
    let (client, admin) = (token("client_token")?, token("admin_token")?);

    let mut nodes = Nodes(Vec::new());
    for id in 1..=HOSTS.len() {
        let home = dir.path().join(format!("machine-{id}"));
        fs_err::create_dir(&home)?;
        nodes.0.push(
            bdb()
                .args(["start", "--config"])
                .arg(out.join(format!("node-{id}.toml")))
                .current_dir(&home)
                .stdout(Stdio::null())
                .stderr(Stdio::null())
                .spawn()?,
        );
    }

    let cluster = Cluster { port: client_port, client: &client };
    let put = r#"{"success":[{"requestPut":{"key":"aW5pdA==","value":"b2s="}}]}"#;
    let committed = cluster.send("basisdb.kv.v1.KvService/Txn", &client, put).await?;
    assert!(committed.contains(r#""succeeded":true"#), "{committed}");
    let read =
        cluster.send("basisdb.kv.v1.KvService/Range", &client, r#"{"key":"aW5pdA=="}"#).await?;
    assert!(read.contains(r#""value":"b2s=""#), "{read}");
    let members = cluster.send("basisdb.admin.v1.AdminService/Membership", &admin, "{}").await?;
    for slot in 1..=3u64 {
        let voter = format!("\"{}\"", (slot << 32) | 1);
        assert!(members.contains(&voter), "voter {slot} missing from {members}");
    }
    Ok(())
}

/// The started cluster as a client sees it: the client port every node
/// serves, and the client token that finds the leader.
struct Cluster<'a> {
    port: u16,
    client: &'a str,
}

impl Cluster<'_> {
    /// Send one call to the leader, again to the next leader while leadership
    /// settles, and return the body of the reply that answered.
    async fn send(&self, path: &str, token: &str, body: &str) -> Result<String> {
        for _ in 0..WAITS {
            let leader = (wait_for_leader(self.port, self.client).await?, self.port);
            match post(leader, path, token, body) {
                Ok(reply) => return Ok(reply),
                Err(error) if moved(&error.to_string()) => sleep(WAIT).await,
                Err(error) => return Err(error),
            }
        }
        Err(format!("leadership never settled for {path}").into())
    }
}

/// Leadership moved between finding the leader and its answer.
fn moved(reply: &str) -> bool {
    reply.contains("leadership changed") || reply.contains("not leader")
}

/// The ready host whose node reports itself the leader.
async fn wait_for_leader(port: u16, token: &str) -> Result<&'static str> {
    for _ in 0..WAITS {
        for host in HOSTS {
            if !ready(host, port).unwrap_or(false) {
                continue;
            }
            let status = post((host, port), "basisdb.kv.v1.KvService/Status", token, "{}");
            if status.is_ok_and(|status| status.contains(r#""mode":"leader""#)) {
                return Ok(host);
            }
        }
        sleep(WAIT).await;
    }
    Err("no ready node became the leader".into())
}

fn ready(host: &str, port: u16) -> std::io::Result<bool> {
    let mut stream = TcpStream::connect((host, port))?;
    stream.set_read_timeout(Some(Duration::from_secs(1)))?;
    write!(stream, "GET /readyz HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n\r\n")?;
    let mut status = [0; b"HTTP/1.1 200 ".len()];
    stream.read_exact(&mut status)?;
    Ok(&status == b"HTTP/1.1 200 ")
}

/// One Connect call over a fresh HTTP/1.1 connection, returning the body of a 200.
fn post((host, port): (&str, u16), path: &str, token: &str, body: &str) -> Result<String> {
    let mut stream = TcpStream::connect((host, port))?;
    write!(
        stream,
        "POST /{path} HTTP/1.1\r\nHost: {host}:{port}\r\nAuthorization: Bearer {token}\r\n\
         Content-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    )?;
    let mut response = String::new();
    stream.read_to_string(&mut response)?;
    match response.split_once("\r\n\r\n") {
        Some((head, body)) if head.starts_with("HTTP/1.1 200") => Ok(body.to_owned()),
        _ => Err(format!("{path} on {host} failed: {response}").into()),
    }
}

#[test]
fn init_generates_one_private_external_key_unless_explicitly_disabled() -> Result<()> {
    let dir = tempfile::tempdir()?;
    let out = dir.path().join("cluster");
    let written = init(&out, 19090, 19091)?;
    assert!(written.status.success(), "{}", String::from_utf8_lossy(&written.stderr));
    let key = out.join("cluster.key");
    assert_eq!(fs_err::metadata(&key)?.permissions().mode() & 0o777, 0o600);
    let original = fs_err::read(&key)?;
    assert_eq!(original.len(), 32);
    for id in 1..=HOSTS.len() {
        let config: toml::Table =
            toml::from_str(&fs_err::read_to_string(out.join(format!("node-{id}.toml")))?)?;
        assert_eq!(config["encryption"]["key_file"].as_str(), Some("cluster.key"));
    }
    assert!(!init(&out, 19090, 19091)?.status.success());
    assert_eq!(fs_err::read(&key)?, original);
    let off = dir.path().join("plaintext");
    let result = bdb()
        .args([
            "init",
            "--cluster",
            "plaintext",
            "--host",
            "127.0.0.1",
            "--data-dir",
            "data",
            "--encryption",
            "off",
            "--out",
        ])
        .arg(&off)
        .output()?;
    assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
    assert!(!off.join("cluster.key").exists());
    let config: toml::Table = toml::from_str(&fs_err::read_to_string(off.join("node-1.toml"))?)?;
    assert_eq!(config["encryption"].as_str(), Some("off"));
    Ok(())
}

#[tokio::test]
async fn encrypted_single_node_reopens_after_kill_and_refuses_wrong_secret() -> Result<()> {
    let host = "127.0.0.1";
    for passphrase in [false, true] {
        let dir = tempfile::tempdir()?;
        let out = dir.path().join("cluster");
        let data = dir.path().join("data");
        let port = free_port()?;
        let result = bdb()
            .args([
                "init",
                "--cluster",
                "local",
                "--host",
                host,
                "--client-port",
                &port.to_string(),
                "--raft-port",
                &free_port()?.to_string(),
                "--data-dir",
            ])
            .arg(&data)
            .arg("--out")
            .arg(&out)
            .output()?;
        assert!(result.status.success(), "{}", String::from_utf8_lossy(&result.stderr));
        let config = out.join("node-1.toml");
        let secret = if passphrase {
            let text = fs_err::read_to_string(&config)?
                .replace("key_file = \"cluster.key\"", "passphrase_file = \"password\"");
            fs_err::write(&config, text)?;
            fs_err::remove_file(out.join("cluster.key"))?;
            fs_err::write(out.join("password"), b"local test passphrase")?;
            out.join("password")
        } else {
            out.join("cluster.key")
        };
        let tokens: toml::Table =
            toml::from_str(&fs_err::read_to_string(out.join("tokens.toml"))?)?;
        let token = tokens["client_token"].as_str().ok_or("missing token")?;
        assert!(bdb().args(["check-config", "--config"]).arg(&config).status()?.success());
        assert!(!data.exists(), "checking a config must not initialize storage");
        let start = || bdb().args(["start", "--config"]).arg(&config).stdout(Stdio::null()).spawn();
        for first in [true, false] {
            let mut nodes = Nodes(vec![start()?]);
            let mut leader = false;
            for _ in 0..WAITS {
                if let Some(status) = nodes.0[0].try_wait()? {
                    return Err(format!("node exited early with {status}").into());
                }
                if ready(host, port).unwrap_or(false)
                    && post((host, port), "basisdb.kv.v1.KvService/Status", token, "{}")
                        .is_ok_and(|s| s.contains(r#""mode":"leader""#))
                {
                    leader = true;
                    break;
                }
                sleep(WAIT).await;
            }
            assert!(leader);
            if first {
                let put = r#"{"success":[{"requestPut":{"key":"aW5pdA==","value":"b2s="}}]}"#;
                let reply = post((host, port), "basisdb.kv.v1.KvService/Txn", token, put)?;
                assert!(reply.contains(r#""succeeded":true"#), "{reply}");
            }
            let read = post(
                (host, port),
                "basisdb.kv.v1.KvService/Range",
                token,
                r#"{"key":"aW5pdA=="}"#,
            )?;
            assert!(read.contains(r#""value":"b2s=""#), "{read}");
        }
        assert!(fs_err::read(data.join(".basisdb-encryption"))?.starts_with(b"BDBCRYPT"));
        let mut bytes = fs_err::read(&secret)?;
        bytes[0] ^= 1;
        fs_err::write(&secret, bytes)?;
        let mut wrong = Nodes(vec![start()?]);
        for _ in 0..WAITS {
            if wrong.0[0].try_wait()?.is_some() {
                break;
            }
            sleep(WAIT).await;
        }
        assert!(wrong.0[0].try_wait()?.is_some_and(|status| !status.success()));
    }
    Ok(())
}
