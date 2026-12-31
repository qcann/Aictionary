import { getRuntimeNetworkSettings } from "@/shared/state/network-runtime";
import { invoke } from "@tauri-apps/api/core";
import { listen, type UnlistenFn } from "@tauri-apps/api/event";
import type {
  DownloadOptions,
  DownloadComplete,
  DownloadProgress,
  DownloadRetry,
  ExtractProgress,
} from "@/shared/types/download";

export function stopDownload(id: string) {
  return invoke<void>("stop_download", { id });
}

// Only the command result settles a download. A stopped transfer returns null.
export async function downloadFile(
  options: DownloadOptions
): Promise<DownloadComplete | null> {
  const { url, filePath, maxRetries = 3 } = options;
  const unlisten: UnlistenFn[] = [];
  async function track<T>(name: string, callback?: (payload: T) => void) {
    if (callback) unlisten.push(await listen<T>(name, (event) => callback(event.payload)));
  }

  try {
    await track<{ id: string }>("download-start", ({ id }) => options.onStart?.(id));
    await track<DownloadProgress>("download-progress", options.onProgress);
    await track<DownloadRetry>("download-retry", options.onRetry);

    const result = await invoke<DownloadComplete | null>("download_file", {
      args: {
        url,
        filePath,
        maxRetries,
        expectedSha256: options.gunzip?.expectedSha256,
        network: getRuntimeNetworkSettings(),
      },
    });
    if (!result) return null;
    options.onComplete?.(result);

    if (options.gunzip) {
      await track<ExtractProgress>("verify-progress", options.onVerifyProgress);
      await track<ExtractProgress>("extract-progress", options.onExtractProgress);
      await invoke<string>("extract_gzip", {
        args: {
          gzipPath: result.filePath,
          destPath: options.gunzip.destPath,
          expectedSha256: options.gunzip.expectedSha256 ?? null,
        },
      });
      options.onExtractComplete?.();
    }
    return result;
  } catch (error) {
    options.onError?.({ message: String(error) });
    throw error;
  } finally {
    for (const off of unlisten) off();
  }
}

/**
 * Fetch a text file (e.g. SHA256SUMS.txt) through the Rust backend so
 * release-asset downloads never depend on webview CORS policies.
 */
export async function fetchTextFile(url: string): Promise<string> {
  return invoke<string>("fetch_text_file", { url, network: getRuntimeNetworkSettings() });
}
