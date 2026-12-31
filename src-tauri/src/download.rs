use crate::net::{http_client_builder, NetworkSettings};
use flate2::read::GzDecoder;
use futures_util::StreamExt;
use reqwest::{header, Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use tauri::{AppHandle, Emitter};

#[cfg(test)]
mod tests;

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadProgress {
    pub downloaded: u64,
    pub total: u64,
    pub percentage: f64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadComplete {
    pub file_path: String,
    pub total_bytes: u64,
}

#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadError {
    pub message: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DownloadArgs {
    pub url: String,
    pub file_path: String,
    pub max_retries: Option<u32>,
    pub expected_sha256: Option<String>,
    #[serde(default)]
    pub network: NetworkSettings,
}

async fn download_with_progress(
    args: &DownloadArgs,
    progress: impl Fn(DownloadProgress),
    retry: impl Fn(u32, u32),
    verify: impl Fn(ExtractProgress) + Send + 'static,
) -> Result<u64, String> {
    let max_retries = args.max_retries.unwrap_or(3);
    let dest = PathBuf::from(&args.file_path);
    let mut attempt = 0;
    let mut last_error = String::new();

    while attempt <= max_retries {
        if attempt > 0 {
            retry(attempt, max_retries);
        }

        match try_download(&progress, args).await {
            Ok(download) => {
                return tauri::async_runtime::spawn_blocking(move || {
                    download.publish(&dest, verify)
                })
                .await
                .map_err(|e| format!("Verification task failed: {e}"))?;
            }
            Err(err) => {
                last_error = err;
                attempt += 1;
                if attempt <= max_retries {
                    tokio::time::sleep(tokio::time::Duration::from_secs(2_u64.pow(attempt - 1)))
                        .await;
                }
            }
        }
    }

    Err(format!(
        "Download failed after {} attempts: {}",
        max_retries + 1,
        last_error
    ))
}

struct PendingDownload {
    size: u64,
    sha256: Option<String>,
}

impl PendingDownload {
    fn publish(self, dest: &Path, verify: impl Fn(ExtractProgress)) -> Result<u64, String> {
        let part = dest.with_added_extension("part");
        let meta = part.with_added_extension("json");
        if let Some(expected) = self.sha256 {
            let actual = compute_sha256(verify, &part, self.size)?;
            if !actual.eq_ignore_ascii_case(&expected) {
                let _ = remove_metadata(&meta);
                let _ = fs::remove_file(&part);
                return Err(format!(
                    "Checksum mismatch for downloaded dictionary: expected {expected}, got {actual}"
                ));
            }
        }
        fs::rename(&part, dest).map_err(|e| format!("Failed to rename downloaded file: {e}"))?;
        let _ = remove_metadata(&meta);
        Ok(self.size)
    }
}

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct ResumeMetadata {
    // The same archive may be served through both latest and versioned URLs.
    sha256: String,
    etag: String,
    total_size: u64,
}

fn strong_etag(value: &str) -> bool {
    value
        .strip_prefix('"')
        .and_then(|s| s.strip_suffix('"'))
        .is_some_and(|s| s.bytes().all(|b| matches!(b, 0x21 | 0x23..=0x7e)))
}

fn single_header(response: &Response, name: header::HeaderName) -> Option<&str> {
    let mut values = response.headers().get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|b| b.is_ascii_hexdigit())
}

impl ResumeMetadata {
    fn load(path: &Path, sha256: Option<&str>, offset: u64) -> Option<Self> {
        let saved: Self = serde_json::from_reader(File::open(path).ok()?).ok()?;
        (valid_sha256(&saved.sha256)
            && sha256.is_none_or(|hash| saved.sha256.eq_ignore_ascii_case(hash))
            && strong_etag(&saved.etag)
            && (1..=saved.total_size).contains(&offset))
        .then_some(saved)
    }

    fn accepts(&self, response: &Response, offset: u64) -> bool {
        let end = self.total_size - 1;
        let expected = format!("bytes {offset}-{end}/{}", self.total_size);
        single_header(response, header::CONTENT_RANGE)
            .is_some_and(|r| r.eq_ignore_ascii_case(&expected))
            && single_header(response, header::ETAG) == Some(self.etag.as_str())
            && response
                .content_length()
                .is_none_or(|n| n == self.total_size - offset)
    }

    fn save(&self, path: &Path) -> std::io::Result<()> {
        let tmp = path.with_added_extension("tmp");
        fs::write(&tmp, serde_json::to_vec(self)?)?;
        fs::rename(tmp, path)
    }
}

fn remove_metadata(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

async fn request_download(
    client: &Client,
    url: &str,
    saved: Option<ResumeMetadata>,
    offset: u64,
) -> reqwest::Result<(Response, Option<ResumeMetadata>)> {
    let get = || client.get(url).header(header::ACCEPT_ENCODING, "identity");
    if let Some(saved) = saved {
        let response = get()
            .header(header::RANGE, format!("bytes={offset}-"))
            .header(header::IF_RANGE, &saved.etag)
            .send()
            .await?;
        match response.status() {
            StatusCode::PARTIAL_CONTENT if saved.accepts(&response, offset) => {
                return Ok((response, Some(saved)));
            }
            // Fall back to a full GET even if no retries remain.
            StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE => {}
            _ => return Ok((response, None)),
        }
    }
    Ok((get().send().await?, None))
}

async fn try_download(
    progress: &impl Fn(DownloadProgress),
    args: &DownloadArgs,
) -> Result<PendingDownload, String> {
    let dest_path = Path::new(&args.file_path);
    let part = dest_path.with_added_extension("part");
    let meta = part.with_added_extension("json");
    let offset = match fs::metadata(&part) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(format!("Failed to inspect partial file: {e}")),
    };
    let sha256 = args
        .expected_sha256
        .as_deref()
        .filter(|hash| valid_sha256(hash));
    let saved = ResumeMetadata::load(&meta, sha256, offset);
    if let Some(record) = saved.as_ref().filter(|record| offset == record.total_size) {
        // A previous process may have exited during verification.
        progress(DownloadProgress {
            downloaded: offset,
            total: offset,
            percentage: 100.0,
        });
        return Ok(PendingDownload {
            size: offset,
            sha256: Some(record.sha256.clone()),
        });
    }

    let network = &args.network;
    let client = http_client_builder(
        network.proxy_mode,
        Some(&network.proxy_url),
        &network.custom_ca_pem,
    )?
    .timeout(std::time::Duration::from_secs(300))
    .build()
    .map_err(|e| e.to_string())?;
    let (response, resumed) = request_download(&client, &args.url, saved, offset)
        .await
        .map_err(|e| format!("Failed to send request: {}", e))?;

    if !response.status().is_success() {
        return Err(format!("HTTP error: {}", response.status()));
    }

    let headers = response.headers();
    if headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err("Unexpected content encoding for download".into());
    }

    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed to create directory: {}", e))?;
    }

    let (mut file, mut downloaded, total_size, expected) = if let Some(record) = resumed {
        let file = File::options()
            .append(true)
            .open(&part)
            .map_err(|e| format!("Failed to open partial file: {e}"))?;
        if file.metadata().map_err(|e| e.to_string())?.len() != offset {
            return Err("Partial file changed during download".into());
        }
        (file, offset, record.total_size, Some(record.sha256))
    } else {
        if response.status() != StatusCode::OK || headers.contains_key(header::CONTENT_RANGE) {
            return Err(format!(
                "Expected a full download, got {}",
                response.status()
            ));
        }
        if response.content_length() == Some(0) {
            return Err("Empty download".into());
        }
        let total = response.content_length().unwrap_or(0);
        // Invalidate the old checkpoint before replacing any bytes.
        remove_metadata(&meta).map_err(|e| format!("Failed to clear resume metadata: {e}"))?;
        let file = File::create(&part).map_err(|e| format!("Failed to create file: {}", e))?;
        let etag =
            single_header(&response, header::ETAG).filter(|tag| total > 0 && strong_etag(tag));
        if let (Some(hash), Some(etag)) = (sha256, etag) {
            ResumeMetadata {
                sha256: hash.into(),
                etag: etag.into(),
                total_size: total,
            }
            .save(&meta)
            .map_err(|e| format!("Failed to save resume metadata: {e}"))?;
        }
        (file, 0, total, sha256.map(str::to_owned))
    };

    let report = |downloaded| {
        progress(DownloadProgress {
            downloaded,
            total: total_size,
            percentage: if total_size > 0 {
                (downloaded as f64 / total_size as f64) * 100.0
            } else {
                0.0
            },
        })
    };
    report(downloaded);
    let mut stream = response.bytes_stream();
    let mut last_progress_emit = downloaded;

    while let Some(chunk_result) = stream.next().await {
        let chunk = chunk_result.map_err(|e| format!("Failed to read chunk: {}", e))?;
        if total_size > 0 && chunk.len() as u64 > total_size - downloaded {
            remove_metadata(&meta).map_err(|e| format!("Failed to clear resume metadata: {e}"))?;
            return Err("Response exceeds the expected file size".into());
        }
        file.write_all(&chunk)
            .map_err(|e| format!("Failed to write chunk: {}", e))?;

        downloaded += chunk.len() as u64;

        if downloaded != total_size && downloaded - last_progress_emit >= 1024 * 100 {
            report(downloaded);
            last_progress_emit = downloaded;
        }
    }

    if downloaded == 0 || (total_size > 0 && downloaded != total_size) {
        return Err("Incomplete download".into());
    }
    file.flush()
        .map_err(|e| format!("Failed to flush file: {}", e))?;

    report(downloaded);
    Ok(PendingDownload {
        size: downloaded,
        sha256: expected,
    })
}

#[tauri::command]
pub async fn download_file(app: AppHandle, args: DownloadArgs) -> Result<DownloadComplete, String> {
    if args.url.trim().is_empty() {
        return Err("URL is required".into());
    }

    if args.file_path.trim().is_empty() {
        return Err("File path is required".into());
    }

    app.emit("download-start", serde_json::json!({ "url": args.url }))
        .ok();
    let progress = |p| {
        let _ = app.emit("download-progress", p);
    };
    let retry = |attempt, max_retries| {
        let _ = app.emit(
            "download-retry",
            serde_json::json!({ "attempt": attempt, "maxRetries": max_retries }),
        );
    };
    match download_with_progress(&args, progress, retry, verify_progress(app.clone())).await {
        Ok(total_bytes) => {
            let result = DownloadComplete {
                file_path: args.file_path,
                total_bytes,
            };
            app.emit("download-complete", result.clone()).ok();
            Ok(result)
        }
        Err(err) => {
            app.emit(
                "download-error",
                DownloadError {
                    message: err.clone(),
                },
            )
            .ok();
            Err(err)
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtractGzipArgs {
    pub gzip_path: String,
    pub dest_path: String,
    /// Lowercase hex SHA-256 of the gzip file, taken from the release's
    /// SHA256SUMS.txt. When present, the archive is verified before
    /// extraction and rejected on mismatch.
    pub expected_sha256: Option<String>,
}

/// Progress for verification and extraction, measured in bytes of the
/// compressed archive consumed so far.
#[derive(Clone, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct ExtractProgress {
    pub current: u64,
    pub total: u64,
    pub file_name: String,
}

const PROGRESS_CHUNK: u64 = 4 * 1024 * 1024;

fn verify_progress(app: AppHandle) -> impl Fn(ExtractProgress) {
    move |p| {
        let _ = app.emit("verify-progress", p);
    }
}

fn compute_sha256(
    progress: impl Fn(ExtractProgress),
    path: &Path,
    total: u64,
) -> Result<String, String> {
    let mut file =
        File::open(path).map_err(|e| format!("Failed to open archive for verification: {}", e))?;
    let mut hasher = Sha256::new();
    let mut buffer = vec![0u8; 1024 * 1024];
    let mut read_total: u64 = 0;
    let mut last_emit: u64 = 0;

    loop {
        let read = file
            .read(&mut buffer)
            .map_err(|e| format!("Failed to read archive for verification: {}", e))?;
        if read == 0 {
            break;
        }
        hasher.update(&buffer[..read]);
        read_total += read as u64;

        if read_total - last_emit >= PROGRESS_CHUNK || read_total >= total {
            progress(ExtractProgress {
                current: read_total,
                total,
                file_name: path
                    .file_name()
                    .map(|name| name.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            });
            last_emit = read_total;
        }
    }

    let digest = hasher.finalize();
    Ok(digest.iter().map(|b| format!("{:02x}", b)).collect())
}

fn gunzip_with_progress(
    app: &AppHandle,
    gzip_path: &Path,
    dest_path: &Path,
    total: u64,
) -> Result<(), String> {
    struct CountingReader<R: Read> {
        inner: R,
        read: std::rc::Rc<std::cell::Cell<u64>>,
    }

    impl<R: Read> Read for CountingReader<R> {
        fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
            let read = self.inner.read(buf)?;
            self.read.set(self.read.get() + read as u64);
            Ok(read)
        }
    }

    let file = File::open(gzip_path).map_err(|e| format!("Failed to open archive: {}", e))?;
    let compressed_read = std::rc::Rc::new(std::cell::Cell::new(0u64));
    let counting = CountingReader {
        inner: std::io::BufReader::new(file),
        read: compressed_read.clone(),
    };
    let mut decoder = GzDecoder::new(counting);

    if let Some(parent) = dest_path.parent() {
        fs::create_dir_all(parent)
            .map_err(|e| format!("Failed to create extraction directory: {}", e))?;
    }

    // Decompress into a temporary sibling first so an interrupted run never
    // leaves a truncated database at the final path.
    let partial_path = dest_path.with_extension("sqlite.part");
    let mut out =
        File::create(&partial_path).map_err(|e| format!("Failed to create output file: {}", e))?;

    let file_name = dest_path
        .file_name()
        .map(|name| name.to_string_lossy().into_owned())
        .unwrap_or_default();

    let mut buffer = vec![0u8; 1024 * 1024];
    let mut last_emit: u64 = 0;

    let result: Result<(), String> = loop {
        let read = match decoder.read(&mut buffer) {
            Ok(read) => read,
            Err(e) => break Err(format!("Failed to decompress archive: {}", e)),
        };
        if read == 0 {
            break Ok(());
        }
        if let Err(e) = out.write_all(&buffer[..read]) {
            break Err(format!("Failed to write extracted data: {}", e));
        }

        let current = compressed_read.get();
        if current - last_emit >= PROGRESS_CHUNK {
            app.emit(
                "extract-progress",
                ExtractProgress {
                    current,
                    total,
                    file_name: file_name.clone(),
                },
            )
            .ok();
            last_emit = current;
        }
    };

    if let Err(err) = result {
        drop(out);
        fs::remove_file(&partial_path).ok();
        return Err(err);
    }

    out.flush()
        .map_err(|e| format!("Failed to flush extracted data: {}", e))?;
    drop(out);

    fs::rename(&partial_path, dest_path)
        .map_err(|e| format!("Failed to move extracted file into place: {}", e))?;

    app.emit(
        "extract-progress",
        ExtractProgress {
            current: total,
            total,
            file_name,
        },
    )
    .ok();

    Ok(())
}

/// Verify (optionally) and decompress a downloaded gzip archive, then
/// delete the archive on success. Used for the dictionary's
/// distribution.sqlite.gz release asset.
#[tauri::command]
pub async fn extract_gzip(app: AppHandle, args: ExtractGzipArgs) -> Result<String, String> {
    let gzip_path = PathBuf::from(&args.gzip_path);
    let dest_path = PathBuf::from(&args.dest_path);

    if !gzip_path.is_file() {
        return Err("Archive file does not exist".into());
    }

    let total = fs::metadata(&gzip_path).map(|meta| meta.len()).unwrap_or(0);

    app.emit("extract-start", serde_json::json!({ "totalBytes": total }))
        .ok();

    let expected = args
        .expected_sha256
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_lowercase);

    let result = tauri::async_runtime::spawn_blocking(move || -> Result<String, String> {
        if let Some(expected) = expected {
            let actual = compute_sha256(verify_progress(app.clone()), &gzip_path, total)?;
            if actual != expected {
                return Err(format!(
                    "Checksum mismatch for downloaded dictionary: expected {}, got {}",
                    expected, actual
                ));
            }
        }

        gunzip_with_progress(&app, &gzip_path, &dest_path, total)?;
        fs::remove_file(&gzip_path).ok();

        app.emit("extract-complete", serde_json::json!({})).ok();

        Ok(dest_path.to_string_lossy().into_owned())
    })
    .await
    .map_err(|e| format!("Extraction task failed: {}", e))?;

    result
}

/// Fetch a small text file (e.g. a release's SHA256SUMS.txt) over HTTP.
/// Runs in Rust so release-asset downloads never depend on webview CORS.
#[tauri::command]
pub async fn fetch_text_file(
    url: String,
    network: Option<NetworkSettings>,
) -> Result<String, String> {
    let network = network.unwrap_or_default();
    let url = url.trim().to_string();
    if url.is_empty() {
        return Err("URL is required".into());
    }

    let client = http_client_builder(
        network.proxy_mode,
        Some(&network.proxy_url),
        &network.custom_ca_pem,
    )?
    .timeout(std::time::Duration::from_secs(60))
    .build()
    .map_err(|e| e.to_string())?;

    let response = client
        .get(&url)
        .send()
        .await
        .map_err(|e| format!("Failed to fetch {}: {}", url, e))?;

    if !response.status().is_success() {
        return Err(format!("HTTP error: {}", response.status()));
    }

    response
        .text()
        .await
        .map_err(|e| format!("Failed to read response body: {}", e))
}
