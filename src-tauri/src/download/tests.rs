use super::*;
use crate::net::ProxyMode;
use std::cell::RefCell;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::TcpListener;
use tokio::time::{timeout, Duration};

const CUT: &str = "200 OK\r\nETag: \"v1\"\r\nContent-Length: 6\r\n\r\nabc";
const REST: &str = "206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes 3-5/6\r\nContent-Length: 3\r\n\r\ndef";
const FULL: &str = "200 OK\r\nETag: \"v2\"\r\nContent-Length: 6\r\n\r\nabcdef";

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
            expected_sha256: Some(format!("{:x}", Sha256::digest(b"abcdef"))),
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

    async fn reply(&self, response: &str) -> String {
        let (mut socket, _) = self.server.accept().await.unwrap();
        let mut lines = BufReader::new(&mut socket).lines();
        let mut request = String::new();
        while let Some(line) = lines.next_line().await.unwrap() {
            if line.is_empty() {
                break;
            }
            request += &format!("{}\n", line.to_ascii_lowercase());
        }
        let (status, rest) = response.split_once("\r\n").unwrap();
        let reply = format!("HTTP/1.1 {status}\r\nConnection: close\r\n{rest}");
        socket.write_all(reply.as_bytes()).await.unwrap();
        request
    }

    async fn run(&self, replies: &[&str], success: bool) -> Vec<String> {
        let requests = async {
            let mut requests = vec![];
            for response in replies {
                requests.push(self.reply(response).await);
            }
            requests
        };
        let transfer = download_with_progress(&self.args, |_| {}, |_, _| {}, |_| {});
        let (result, requests) = timeout(Duration::from_secs(6), async {
            tokio::join!(transfer, requests)
        })
        .await
        .expect("unexpected number of HTTP requests");
        assert_eq!(result.is_ok(), success, "{result:?}");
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
        serde_json::json!({"sha256":fixture.args.expected_sha256,"etag":"\"v1\"","totalSize":6})
    );
    let progress = RefCell::new(vec![]);
    let download = download_with_progress(
        &fixture.args,
        |p| progress.borrow_mut().push((p.downloaded, p.total)),
        |_, _| unreachable!(),
        |_| {},
    );
    let (result, request) = timeout(Duration::from_secs(3), async {
        tokio::join!(download, fixture.reply(REST))
    })
    .await
    .unwrap();
    assert_eq!(result.unwrap(), 6);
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
    fixture.run(&[&CUT.replace("abc", "UVW")], false).await;
    fixture.run(&[&FULL[..FULL.len() - 3]], false).await;
    assert_eq!(fixture.read("archive.gz.part"), "abc");
    let req = fixture.run(&[&REST.replace("v1", "v2")], true).await;
    assert!(req[0].contains("if-range: \"v2\""));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn invalid_range_falls_back_once_even_without_retries() {
    for reply in [
        "416 Range Not Satisfiable\r\nContent-Length: 0\r\n\r\n".into(),
        REST.replace("3-5/6", "2-4/6"),
        REST.replace("3-5/6", "3-5/7"),
        REST.replace("v1", "v2"),
        REST.replace("3-5/6", "3-4/6")
            .replace("Length: 3", "Length: 2")
            .replace("def", "de"),
        REST.replace("ETag: \"v1\"\r\n", ""),
        REST.replace("Length: 3", "Length: 4"),
    ] {
        let fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        let req = fixture.run(&[&reply, FULL], true).await;
        assert!(!req[1].contains("range:"));
        assert_eq!(fixture.read("archive.gz"), "abcdef");
    }
}

#[tokio::test]
async fn a_full_response_needs_a_unique_strong_etag_to_resume() {
    for reply in [
        CUT.replace("\"v1\"", "W/\"v2\""),
        CUT.replace("\"v1\"", "v1"),
        CUT.replace("\"v1\"", "\"v1\"\r\nETag: \"v2\""),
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
async fn matching_checksum_resumes_across_urls() {
    let mut fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    fixture.args.url.push_str("-new");
    let request = fixture.run(&[REST], true).await;
    assert!(request[0].starts_with("get /archive-new "));
    assert!(request[0].contains("range: bytes=3-"));
    assert!(request[0].contains("if-range: \"v1\""));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn changed_checksum_requires_a_full_get_even_with_the_same_url_and_etag() {
    let mut fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    let saved = fixture.read("archive.gz.part.json");
    fixture.args.expected_sha256 = Some(format!("{:x}", Sha256::digest(b"UVWXYZ")));
    let failed = fixture
        .run(&["503 Unavailable\r\nContent-Length: 0\r\n\r\n"], false)
        .await;
    assert!(!failed[0].contains("range:"));
    assert_eq!(fixture.read("archive.gz.part"), "abc");
    assert_eq!(fixture.read("archive.gz.part.json"), saved);
    let new_file = FULL.replace("v2", "v1").replace("abcdef", "UVWXYZ");
    let request = fixture.run(&[&new_file], true).await;
    assert!(!request[0].contains("range:"));
    assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
}

#[tokio::test]
async fn a_missing_manifest_resumes_and_verifies_the_saved_checksum() {
    let mut fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    let json = fixture.read("archive.gz.part.json");
    fixture.args.expected_sha256 = None;
    fixture.args.url.push_str("-latest");
    let req = fixture.run(&[REST.trim_end_matches("ef")], false).await;
    assert!(req[0].contains("range: bytes=3-"));
    assert!(req[0].contains("if-range: \"v1\""));
    assert_eq!(fixture.read("archive.gz.part"), "abcd");
    assert_eq!(fixture.read("archive.gz.part.json"), json);
    let rest = "206 Partial Content\r\nETag: \"v1\"\r\nContent-Range: bytes 4-5/6\r\nContent-Length: 2\r\n\r\nef";
    fixture.run(&[rest], true).await;
    assert_eq!(fixture.read("archive.gz"), "abcdef");
    assert!(!fixture.dir.path().join("archive.gz.part.json").exists());
}

#[tokio::test]
async fn a_mixed_archive_is_rejected_even_when_the_manifest_is_unavailable() {
    let mut fixture = Fixture::new().await;
    fs::write(&fixture.args.file_path, "previous").unwrap();
    fixture.run(&[CUT], false).await;
    fixture.args.expected_sha256 = None;
    let req = fixture.run(&[&REST.replace("def", "XYZ")], false).await;
    assert!(req[0].contains("range: bytes=3-"));
    assert_eq!(fixture.read("archive.gz"), "previous");
    assert!(!fixture.dir.path().join("archive.gz.part").exists());
    assert!(!fixture.dir.path().join("archive.gz.part.json").exists());
}

#[tokio::test]
async fn a_replacement_never_inherits_the_saved_checksum() {
    let changed = FULL.replace("abcdef", "UVWXYZ");
    for replies in [
        vec![changed.as_str()],
        vec!["416 Invalid range\r\nContent-Length: 0\r\n\r\n", &changed],
    ] {
        let mut fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        fixture.args.expected_sha256 = None;
        let requests = fixture.run(&replies, true).await;
        assert!(requests[0].contains("range: bytes=3-"));
        assert_eq!(fixture.read("archive.gz"), "UVWXYZ");
        assert_eq!(fs::read_dir(fixture.dir.path()).unwrap().count(), 1);
    }
}

#[tokio::test]
async fn ignored_range_restarts_in_place_even_with_the_same_etag() {
    let fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    let request = fixture.run(&[CUT.trim_end_matches('c')], false).await;
    assert!(request[0].contains("range: bytes=3-"));
    assert_eq!(fixture.read("archive.gz.part"), "ab");
    let rest = REST
        .replace("3-5", "2-5")
        .replace("Length: 3", "Length: 4")
        .replace("def", "cdef");
    assert!(fixture.run(&[&rest], true).await[0].contains("range: bytes=2-"));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn checkpoint_survives_verification_and_a_failed_rename() {
    let mut fixture = Fixture::new().await;
    fs::create_dir(&fixture.args.file_path).unwrap();
    let dir = fixture.dir.path().to_owned();
    let transfer = download_with_progress(
        &fixture.args,
        |_| {},
        |_, _| unreachable!(),
        move |p| {
            assert_eq!((p.current, p.total), (6, 6));
            assert!(dir.join("archive.gz.part.json").exists());
            assert_eq!(fs::read(dir.join("archive.gz.part")).unwrap(), b"abcdef");
        },
    );
    let (result, _) = tokio::join!(transfer, fixture.reply(FULL));
    assert!(result.unwrap_err().contains("rename"));
    assert!(fixture.dir.path().join("archive.gz.part.json").exists());
    fs::remove_dir(&fixture.args.file_path).unwrap();
    fixture.args.url = "invalid://no-request-expected".into();
    fixture.run(&[], true).await;
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn a_complete_part_is_verified_locally_before_publish() {
    for contents in ["abcdef", "abcXYZ"] {
        let mut fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        fs::write(fixture.dir.path().join("archive.gz.part"), contents).unwrap();
        fixture.args.expected_sha256 = None;
        fixture.args.url = "invalid://no-request-expected".into();
        fixture.run(&[], contents == "abcdef").await;
        if contents == "abcdef" {
            assert_eq!(fixture.read("archive.gz"), "abcdef");
        } else {
            assert!(!Path::new(&fixture.args.file_path).exists());
        }
        assert!(!fixture.dir.path().join("archive.gz.part").exists());
        assert!(!fixture.dir.path().join("archive.gz.part.json").exists());
    }
}

#[tokio::test]
async fn a_fresh_download_without_a_valid_checksum_has_no_checkpoint() {
    for hash in [
        None,
        Some(String::new()),
        Some("a".repeat(63)),
        Some("z".repeat(64)),
    ] {
        let mut fixture = Fixture::new().await;
        fixture.args.expected_sha256 = hash;
        assert!(!fixture.run(&[CUT], false).await[0].contains("range:"));
        assert!(!fixture.dir.path().join("archive.gz.part.json").exists());
        assert!(!fixture.run(&[FULL], true).await[0].contains("range:"));
        assert_eq!(fixture.read("archive.gz"), "abcdef");
    }
}

#[tokio::test]
async fn invalid_or_url_only_metadata_cannot_authorize_appending() {
    let fixture = Fixture::new().await;
    let legacy = serde_json::json!({"url":fixture.args.url,"etag":"\"v1\"","totalSize":6});
    let invalid = serde_json::json!({"sha256":"z".repeat(64),"etag":"\"v1\"","totalSize":6});
    for metadata in ["{".to_string(), legacy.to_string(), invalid.to_string()] {
        fixture.run(&[CUT], false).await;
        fs::write(fixture.dir.path().join("archive.gz.part.json"), metadata).unwrap();
        assert!(!fixture.run(&[FULL], true).await[0].contains("range:"));
        assert_eq!(fixture.read("archive.gz"), "abcdef");
    }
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
async fn untrusted_offsets_cannot_promote_or_resume_a_part() {
    for contents in ["", "abcdefg"] {
        let fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        fs::write(fixture.dir.path().join("archive.gz.part"), contents).unwrap();
        let req = fixture.run(&[FULL], true).await;
        assert!(!req[0].contains("range:"));
        assert_eq!(fixture.read("archive.gz"), "abcdef");
    }
}

#[tokio::test]
async fn failed_fallback_keeps_the_original_checkpoint() {
    let fixture = Fixture::new().await;
    fixture.run(&[CUT], false).await;
    fixture
        .run(
            &[
                "416 Range Not Satisfiable\r\nContent-Length: 0\r\n\r\n",
                "503 Unavailable\r\nContent-Length: 0\r\n\r\n",
            ],
            false,
        )
        .await;
    assert_eq!(fixture.read("archive.gz.part"), "abc");
    assert!(fixture.run(&[REST], true).await[0].contains("range: bytes=3-"));
    assert_eq!(fixture.read("archive.gz"), "abcdef");
}

#[tokio::test]
async fn unframed_range_body_must_still_match_saved_size() {
    for body in ["de", "defg"] {
        let fixture = Fixture::new().await;
        fixture.run(&[CUT], false).await;
        let response = REST
            .replace("Content-Length: 3\r\n", "")
            .replace("def", body);
        fixture.run(&[&response], false).await;
        assert!(!fixture.dir.path().join("archive.gz").exists());
    }
}

#[tokio::test]
async fn invalid_full_response_never_replaces_archive_or_prefix() {
    let fixture = Fixture::new().await;
    fs::write(&fixture.args.file_path, "old").unwrap();
    fixture.run(&[CUT], false).await;
    for response in [
        "200 OK\r\nContent-Length: 0\r\n\r\n",
        "200 OK\r\nContent-Encoding: gzip\r\nContent-Length: 3\r\n\r\ndef",
        "200 OK\r\nContent-Range: bytes 3-5/6\r\nContent-Length: 3\r\n\r\ndef",
    ] {
        fixture.run(&[response], false).await;
        assert_eq!(fixture.read("archive.gz"), "old");
        assert_eq!(fixture.read("archive.gz.part"), "abc");
    }
}
