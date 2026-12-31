use crate::net::{http_client_builder, NetworkSettings};
use flate2::read::GzDecoder;
use futures_util::future::{AbortHandle, Abortable};
use reqwest::{header, Client, Response, StatusCode};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::sync::Mutex;
use std::time::Duration;
use tauri::{AppHandle, Emitter};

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

#[derive(Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
struct Resume {
    url: String,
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

impl Resume {
    fn load(path: &Path, url: &str, offset: u64) -> Option<Self> {
        let saved: Self = serde_json::from_reader(File::open(path).ok()?).ok()?;
        (saved.url == url && strong_etag(&saved.etag) && (1..=saved.total_size).contains(&offset))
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

    fn save(path: &Path, url: &str, response: &Response, total_size: u64) -> std::io::Result<()> {
        let Some(etag) =
            single_header(response, header::ETAG).filter(|tag| total_size > 0 && strong_etag(tag))
        else {
            return Ok(());
        };
        let saved = Self {
            url: url.into(),
            etag: etag.into(),
            total_size,
        };
        let tmp = path.with_added_extension("tmp");
        fs::write(&tmp, serde_json::to_vec(&saved)?)?;
        fs::rename(tmp, path)
    }
}

fn invalidate(path: &Path) -> std::io::Result<()> {
    match fs::remove_file(path) {
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => Ok(()),
        result => result,
    }
}

type TransferResult = Result<u64, Box<dyn std::error::Error + Send + Sync>>;

async fn try_download(
    client: &Client,
    args: &DownloadArgs,
    part: &Path,
    progress: &impl Fn(DownloadProgress),
) -> TransferResult {
    let meta = part.with_added_extension("json");
    let url = &args.url;
    let offset = match fs::metadata(part) {
        Ok(m) => m.len(),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => 0,
        Err(e) => return Err(e.into()),
    };
    let saved = Resume::load(&meta, url, offset);
    // A crash can leave all bytes on disk before rename. Length alone proves nothing.
    if let (Some(saved), Some(expected)) = (&saved, &args.expected_sha256) {
        if offset == saved.total_size
            && compute_sha256(part, offset, |_| {})?.eq_ignore_ascii_case(expected)
        {
            return Ok(offset);
        }
    }
    let get = || client.get(url).header(header::ACCEPT_ENCODING, "identity");
    let partial = saved.filter(|s| offset < s.total_size);
    let (response, resumed_total) = if let Some(saved) = partial {
        let response = get()
            .header(header::RANGE, format!("bytes={offset}-"))
            .header(header::IF_RANGE, &saved.etag)
            .send()
            .await?;
        match response.status() {
            StatusCode::PARTIAL_CONTENT if saved.accepts(&response, offset) => {
                (response, Some(saved.total_size))
            }
            // One full GET within this attempt, even on the last retry.
            StatusCode::PARTIAL_CONTENT | StatusCode::RANGE_NOT_SATISFIABLE => {
                drop(response);
                invalidate(&meta)?;
                (get().send().await?, None)
            }
            _ => (response, None),
        }
    } else {
        (get().send().await?, None)
    };

    let headers = response.headers();
    if headers
        .get_all(header::CONTENT_ENCODING)
        .iter()
        .any(|v| !v.as_bytes().eq_ignore_ascii_case(b"identity"))
    {
        return Err("Unexpected content encoding for download".into());
    }

    let (file, downloaded, total) = if let Some(total) = resumed_total {
        let file = File::options().append(true).open(part)?;
        if file.metadata()?.len() != offset {
            return Err("Partial file changed during download".into());
        }
        (file, offset, total)
    } else {
        if response.status() != StatusCode::OK || headers.contains_key(header::CONTENT_RANGE) {
            return Err(format!("Expected a full download, got {}", response.status()).into());
        }
        let total = match response.content_length() {
            Some(0) => return Err("Empty download".into()),
            n => n.unwrap_or(0),
        };
        // Never let new bytes inherit the previous representation's validator.
        invalidate(&meta)?;
        let file = File::create(part)?;
        Resume::save(&meta, url, &response, total)?;
        (file, 0, total)
    };

    write_body(response, file, downloaded, total, &meta, progress).await
}

async fn write_body(
    mut response: Response,
    mut file: File,
    mut downloaded: u64,
    total: u64,
    meta: &Path,
    progress: &impl Fn(DownloadProgress),
) -> TransferResult {
    let report = |downloaded| {
        progress(DownloadProgress {
            downloaded,
            total,
            percentage: if total == 0 {
                0.0
            } else {
                downloaded as f64 * 100.0 / total as f64
            },
        })
    };
    report(downloaded);
    let mut last_emit = downloaded;
    while let Some(chunk) = response.chunk().await? {
        if total > 0 && chunk.len() as u64 > total - downloaded {
            invalidate(meta)?;
            return Err("Response exceeds the expected file size".into());
        }
        file.write_all(&chunk)?;
        downloaded += chunk.len() as u64;
        if downloaded != total && downloaded - last_emit >= 100 * 1024 {
            report(downloaded);
            last_emit = downloaded;
        }
    }
    if downloaded == 0 || (total != 0 && downloaded != total) {
        return Err("Incomplete download".into());
    }
    file.flush()?;
    report(downloaded);
    Ok(downloaded)
}

async fn download_with_progress(
    args: &DownloadArgs,
    part: &Path,
    progress: impl Fn(DownloadProgress),
    retry: impl Fn(u32, u32),
) -> Result<u64, String> {
    if let Some(parent) = part.parent() {
        fs::create_dir_all(parent).map_err(|e| format!("Failed to create directory: {e}"))?;
    }
    let network = &args.network;
    let client = http_client_builder(
        network.proxy_mode,
        Some(&network.proxy_url),
        &network.custom_ca_pem,
    )?
    .read_timeout(Duration::from_secs(60))
    .build()
    .map_err(|e| e.to_string())?;

    let max_retries = args.max_retries.unwrap_or(3);
    let mut attempt = 0;
    loop {
        match try_download(&client, args, part, &progress).await {
            Ok(bytes) => return Ok(bytes),
            Err(e) if e.is::<std::io::Error>() => return Err(e.to_string()),
            Err(e) if attempt >= max_retries => {
                return Err(format!(
                    "Download failed after {} attempts: {e}",
                    attempt + 1
                ));
            }
            Err(_) => {
                retry(attempt + 1, max_retries);
                tokio::time::sleep(Duration::from_secs(1 << attempt.min(5))).await;
                attempt += 1;
            }
        }
    }
}

#[derive(Default)]
pub struct Downloads(Mutex<Option<(String, AbortHandle)>>);

impl Downloads {
    fn stop(&self, id: &str) -> Result<(), String> {
        if let Some((active, handle)) = &*self.0.lock().map_err(|e| e.to_string())? {
            if active == id {
                handle.abort();
            }
        }
        Ok(())
    }

    async fn run(
        &self,
        args: &DownloadArgs,
        start: impl FnOnce(&str) -> Result<(), String>,
        progress: impl Fn(DownloadProgress),
        retry: impl Fn(u32, u32),
    ) -> Result<Option<u64>, String> {
        let id = uuid::Uuid::new_v4().to_string();
        let (handle, registration) = AbortHandle::new_pair();
        {
            let mut active = self.0.lock().map_err(|e| e.to_string())?;
            if active.is_some() {
                return Err("A download is already running".into());
            }
            *active = Some((id.clone(), handle));
        }

        let part = Path::new(&args.file_path).with_added_extension("part");
        let transfer = async {
            start(&id)?;
            download_with_progress(args, &part, progress, retry).await
        };
        let result = Abortable::new(transfer, registration).await;

        // A stop during the last write must win before the archive is published.
        let mut active = self.0.lock().map_err(|e| e.to_string())?;
        if active.take().is_some_and(|(_, h)| h.is_aborted()) {
            return Ok(None);
        }
        let bytes = result.map_err(|e| e.to_string())??;
        fs::rename(&part, &args.file_path).map_err(|e| format!("Failed to move download: {e}"))?;
        let _ = fs::remove_file(part.with_added_extension("json"));
        Ok(Some(bytes))
    }
}

#[tauri::command]
pub fn stop_download(id: String, downloads: tauri::State<'_, Downloads>) -> Result<(), String> {
    downloads.stop(&id)
}

#[tauri::command]
pub async fn download_file(
    app: AppHandle,
    args: DownloadArgs,
    downloads: tauri::State<'_, Downloads>,
) -> Result<Option<DownloadComplete>, String> {
    if args.url.trim().is_empty() || args.file_path.trim().is_empty() {
        return Err("URL and file path are required".into());
    }
    let start = |id: &str| {
        app.emit(
            "download-start",
            serde_json::json!({ "id": id, "url": args.url }),
        )
        .map_err(|e| e.to_string())
    };
    let progress = |p| {
        let _ = app.emit("download-progress", p);
    };
    let retry = |attempt, max_retries| {
        let _ = app.emit(
            "download-retry",
            serde_json::json!({
                "attempt": attempt, "maxRetries": max_retries
            }),
        );
    };
    match downloads.run(&args, start, progress, retry).await {
        Ok(None) => Ok(None),
        Ok(Some(total_bytes)) => {
            let result = DownloadComplete {
                file_path: args.file_path,
                total_bytes,
            };
            app.emit("download-complete", result.clone()).ok();
            Ok(Some(result))
        }
        Err(message) => {
            app.emit(
                "download-error",
                DownloadError {
                    message: message.clone(),
                },
            )
            .ok();
            Err(message)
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

fn compute_sha256(
    path: &Path,
    total: u64,
    progress: impl Fn(ExtractProgress),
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
            let actual = compute_sha256(&gzip_path, total, |progress| {
                let _ = app.emit("verify-progress", progress);
            })?;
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

#[cfg(test)]
mod tests;
