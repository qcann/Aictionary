import { useEffect, useState } from "react";
import { downloadFile, stopDownload } from "@/shared/services/download-service";
import type { DownloadOptions, DownloadState } from "@/shared/types/download";

const initial: DownloadState = { phase: "downloading" };

export function useDownload(
  options: DownloadOptions | null,
  onClose: () => void,
  onSuccess?: () => void
) {
  const [state, setState] = useState(initial);

  useEffect(() => {
    if (!options) {
      setState(initial);
      return;
    }

    let timer: ReturnType<typeof setTimeout> | undefined;
    downloadFile({
      ...options,
      onStart: (id) => {
        setState({ phase: "downloading", id });
        options.onStart?.(id);
      },
      onProgress: (progress) => {
        setState((prev) => ({ ...prev, progress }));
        options.onProgress?.(progress);
      },
      onRetry: (retry) => {
        setState((prev) => ({ ...prev, retryAttempt: retry.attempt }));
        options.onRetry?.(retry);
      },
      onComplete: (result) => {
        if (options.gunzip) {
          setState({ phase: options.gunzip.expectedSha256 ? "verifying" : "extracting" });
        }
        options.onComplete?.(result);
      },
      onVerifyProgress: (extractProgress) => {
        setState({ phase: "verifying", extractProgress });
        options.onVerifyProgress?.(extractProgress);
      },
      onExtractProgress: (extractProgress) => {
        setState({ phase: "extracting", extractProgress });
        options.onExtractProgress?.(extractProgress);
      },
    })
      .then((result) => {
        if (!result) return onClose();
        setState({ phase: "complete" });
        onSuccess?.();
        timer = setTimeout(onClose, 1500);
      })
      .catch((error) => setState({ phase: "error", error: String(error) }));

    return () => clearTimeout(timer);
  }, [options]);

  async function stop() {
    const { id, phase } = state;
    if (!id || phase !== "downloading") return;
    setState({ ...state, phase: "stopping", stopFailed: false });
    try {
      await stopDownload(id);
    } catch {
      // The transfer may have finished while the stop request was in flight.
      setState((prev) =>
        prev.id === id && prev.phase === "stopping"
          ? { ...prev, phase: "downloading", stopFailed: true }
          : prev
      );
    }
  }

  return { ...state, stop };
}
