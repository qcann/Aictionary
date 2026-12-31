use super::*;
use crate::net::ProxyMode;
use std::cell::RefCell;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::time::timeout;

const CUT: &str = "200 OK\r\nETag: \"v1\"\r\nContent-Length: 6\r\n\r\nabc";
const REST: &str = "206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes 3-5/6\r\nContent-Length: 3\r\n\r\ndef";
const FULL: &str = "200 OK\r\nETag: \"v2\"\r\nContent-Length: 6\r\n\r\nUVWXYZ";

struct Fixture {
    dir: tempfile::TempDir,
    server: TcpListener,
    args: DownloadArgs,
}

impl Fixture {
    async fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let server = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let args = DownloadArgs {
            url: format!("http://{}/archive", server.local_addr().unwrap()),
            file_path: dir.path().join("archive.gz").to_str().unwrap().into(),
            max_retries: Some(0),
            expected_sha256: None,
            network: NetworkSettings {
                proxy_mode: ProxyMode::Direct,
                ..Default::default()
            },
        };
        Self { dir, server, args }
    }

    fn read(&self, name: &str) -> String {
        fs::read_to_string(self.dir.path().join(name)).unwrap()
    }

    async fn reply(&self, response: &str) -> (String, TcpStream) {
        let (mut socket, _) = self.server.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        let mut request = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
            request += &format!("{}\n", line.to_ascii_lowercase());
        }
        let reply = format!("HTTP/1.1 {response}");
        socket.write_all(reply.as_bytes()).await.unwrap();
        (request, socket)
    }

    async fn run(&self, replies: &[&str], success: bool) -> Vec<String> {
        let requests = async {
            let mut requests = vec![];
            for response in replies {
                requests.push(self.reply(response).await.0);
            }
            requests
        };
        let downloads = Downloads::default();
        let transfer = downloads.run(&self.args, |_| Ok(()), |_| {}, |_, _| {});
        let (result, requests) = timeout(Duration::from_secs(6), async {
            tokio::join!(transfer, requests)
        })
        .await
        .expect("unexpected number of HTTP requests");
        assert_eq!(matches!(result, Ok(Some(_))), success, "{result:?}");
        requests
    }
}

#[tokio::test]
async fn interrupted_get_resumes_from_disk_without_a_probe() {
    let fixture = Fixture::new().await;
    let first = fixture.run(&[CUT], false).await;
    assert!(first[0].starts_with("get /archive "));
    assert!(!first[0].contains("range:"));
    assert!(first[0].contains("accept-encoding: identity"));
    assert_eq!(fixture.read("archive.gz.part"), "abc");
    assert_eq!(
        serde_json::from_str::<serde_json::Value>(&fixture.read("archive.gz.part.json")).unwrap(),
        serde_json::json!({"url":fixture.args.url,"etag":"\"v1\"","totalSize":6})
    );
    let progress = RefCell::new(vec![]);
    let downloads = Downloads::default();
    let download = downloads.run(
        &fixture.args,
        |_| Ok(()),
        |p| progress.borrow_mut().push((p.downloaded, p.total)),
        |_, _| unreachable!(),
    );
    let (result, (request, _)) = tokio::join!(download, fixture.reply(REST));
    assert_eq!(result.unwrap(), Some(6));
    assert!(request.contains("range: bytes=3-\n"));
    assert!(request.contains("if-range: \"v1\"\n"));
    assert_eq!(progress.into_inner(), [(3, 6), (6, 6)]);
    assert_eq!(fixture.read("archive.gz"), "abcdef");
    assert_eq!(fs::read_dir(fixture.dir.path()).unwrap().count(), 1);
}

#[tokio::test]
async fn retry_uses_the_written_prefix() {
    let mut fixture = Fixture::new().await;
    fixture.args.max_retries = Some(1);
    let requests = fixture.run(&[CUT, REST], true).await;
    assert!(requests[1].contains("range: bytes=3-"));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn full_response_replaces_the_validator_before_writing_new_bytes() {
    let fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    fixture.run(&[&FULL[..FULL.len() - 3]], false).await;
    assert_eq!(fixture.read("archive.gz.part"), "UVW");
    let req = fixture
        .run(&[&REST.replace("v1", "v2").replace("def", "XYZ")], true)
        .await;
    assert!(req[0].contains("if-range: \"v2\""));
    assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
}

#[tokio::test]
async fn invalid_range_falls_back_once_even_without_retries() {
    for reply in [
        "416 Range Not Satisfiable\r\nContent-Length: 0\r\n\r\n".into(),
        REST.replace("3-5/6", "2-4/6"),
        REST.replace("3-5/6", "3-5/7"),
        REST.replace("v1", "v2"),
        REST.replace("ETag: \"v1\"\r\n", ""),
        REST.replace("Length: 3", "Length: 4"),
    ] {
        let fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        let req = fixture.run(&[&reply, FULL], true).await;
        assert!(!req[1].contains("range:"));
        assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
    }
}

#[tokio::test]
async fn weak_or_missing_validator_cannot_inherit_old_progress() {
    for reply in [
        CUT.replace("\"v1\"", "W/\"v2\""),
        CUT.replace("ETag: \"v1\"\r\n", ""),
    ] {
        let fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        fixture.run(&[&reply], false).await;
        assert!(!fixture.dir.path().join("archive.gz.part.json").exists());
        assert!(!fixture.run(&[FULL], true).await[0].contains("range:"));
    }
}

#[tokio::test]
async fn stop_interrupts_a_stalled_body_and_cannot_cancel_the_next_run() {
    let fixture = Fixture::new().await;
    let id = std::cell::OnceCell::<String>::new();
    let downloads = Downloads::default();
    let run = downloads.run(
        &fixture.args,
        |key| {
            id.set(key.to_string()).unwrap();
            Ok(())
        },
        |_| {},
        |_, _| unreachable!(),
    );
    let stop = async {
        let (_, socket) = fixture.reply(CUT).await;
        while !fs::metadata(fixture.dir.path().join("archive.gz.part")).is_ok_and(|m| m.len() == 3)
        {
            tokio::task::yield_now().await;
        }
        assert!(downloads
            .run(&fixture.args, |_| Ok(()), |_| {}, |_, _| {})
            .await
            .is_err());
        downloads.stop(id.get().unwrap()).unwrap();
        assert!(!fixture.dir.path().join("archive.gz").exists());
        socket // Keep the server silent and connected until cancellation completes.
    };
    let (result, _) = timeout(Duration::from_secs(3), async { tokio::join!(run, stop) })
        .await
        .unwrap();
    assert_eq!(result.unwrap(), None);
    assert_eq!(fixture.read("archive.gz.part"), "abc");
    let next = downloads.run(
        &fixture.args,
        |_| downloads.stop(id.get().unwrap()),
        |_| {},
        |_, _| unreachable!(),
    );
    let (result, _) = tokio::join!(next, fixture.reply(REST));
    assert_eq!(result.unwrap(), Some(6));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn a_full_part_needs_the_release_digest_before_it_can_be_promoted() {
    let mut fixture = Fixture::new().await;
    fixture.args.expected_sha256 = Some(format!("{:x}", Sha256::digest(b"abcdef")));
    fixture.run(&[CUT], false).await;
    fs::write(fixture.dir.path().join("archive.gz.part"), b"abcdef").unwrap();
    fixture.run(&[], true).await;
    assert_eq!(fixture.read("archive.gz"), "abcdef");

    fixture.run(&[CUT], false).await;
    fs::write(fixture.dir.path().join("archive.gz.part"), b"broken").unwrap();
    assert!(!fixture.run(&[FULL], true).await[0].contains("range:"));
    assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
}

#[tokio::test]
async fn invalid_metadata_or_a_different_url_cannot_authorize_appending() {
    let mut fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    fixture.args.url.push_str("-new");
    assert!(!fixture.run(&[CUT], false).await[0].contains("range:"));
    fs::write(fixture.dir.path().join("archive.gz.part.json"), "{").unwrap();
    assert!(!fixture.run(&[FULL], true).await[0].contains("range:"));
    assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
}

#[tokio::test]
async fn unsolicited_partial_response_cannot_replace_the_archive() {
    let fixture = Fixture::new().await;
    fs::write(fixture.dir.path().join("archive.gz"), "old").unwrap();
    fixture.run(&[REST], false).await;
    fixture.run(&[CUT], false).await;
    fixture.run(&[&REST.replace("v1", "v2"), REST], false).await;
    assert_eq!(fixture.read("archive.gz"), "old");
    assert_eq!(fixture.read("archive.gz.part"), "abc");
}

#[tokio::test]
async fn stop_during_the_final_write_prevents_publication() {
    let fixture = Fixture::new().await;
    let downloads = Downloads::default();
    let id = std::cell::OnceCell::<String>::new();
    let run = downloads.run(
        &fixture.args,
        |key| {
            id.set(key.to_string()).unwrap();
            Ok(())
        },
        |p| {
            if p.downloaded == 6 {
                downloads.stop(id.get().unwrap()).unwrap();
            }
        },
        |_, _| unreachable!(),
    );
    let (result, _) = tokio::join!(run, fixture.reply(FULL));
    assert_eq!(result.unwrap(), None);
    assert!(!fixture.dir.path().join("archive.gz").exists());
    assert_eq!(fixture.read("archive.gz.part"), "UVWXYZ");
}

#[tokio::test]
async fn repeated_interruptions_keep_new_bytes_and_temporary_errors_keep_the_prefix() {
    let fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    fixture.run(&[REST.trim_end_matches("ef")], false).await;
    fixture
        .run(&["503 Unavailable\r\nContent-Length: 0\r\n\r\n"], false)
        .await;
    assert_eq!(fixture.read("archive.gz.part"), "abcd");
    let rest = REST
        .replace("3-5", "4-5")
        .replace("Length: 3", "Length: 2")
        .replace("def", "ef");
    let request = fixture.run(&[&rest], true).await;
    assert!(request[0].contains("range: bytes=4-"));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn stop_during_backoff_does_not_issue_another_request() {
    let mut fixture = Fixture::new().await;
    fixture.args.max_retries = Some(3);
    let downloads = Downloads::default();
    let id = std::cell::OnceCell::<String>::new();
    let transfer = downloads.run(
        &fixture.args,
        |key| {
            id.set(key.to_string()).unwrap();
            Ok(())
        },
        |_| {},
        |attempt, _| {
            assert_eq!(attempt, 1);
            downloads.stop(id.get().unwrap()).unwrap();
        },
    );
    let (result, _) = timeout(Duration::from_secs(3), async {
        tokio::join!(transfer, async {
            fixture.reply(CUT).await;
        })
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap(), None);
    assert_eq!(fixture.read("archive.gz.part"), "abc");
}
