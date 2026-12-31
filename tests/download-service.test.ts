import { afterEach, expect, mock, test } from "bun:test";

const listeners = new Map<string, (event: { payload: unknown }) => void>();
const invoke = mock(async (_command: string, _params: unknown): Promise<unknown> => null);
mock.module("@tauri-apps/api/core", () => ({ invoke }));
mock.module("@tauri-apps/api/event", () => ({
  listen: async (name: string, handler: (event: { payload: unknown }) => void) => {
    listeners.set(name, handler);
    return () => listeners.delete(name);
  },
}));

const { downloadFile, stopDownload } = await import("../src/shared/services/download-service");
const options = {
  url: "https://example.test/archive.gz",
  filePath: "archive.gz",
  gunzip: { destPath: "archive", expectedSha256: "digest" },
};

afterEach(() => {
  invoke.mockClear();
  expect(listeners.size).toBe(0);
});

test("stopping a download waits for the original command and skips extraction", async () => {
  const complete = mock(() => {});
  const started = Promise.withResolvers<string>();
  const transfer = Promise.withResolvers<null>();
  invoke.mockImplementation(async (command) => {
    if (command === "download_file") {
      listeners.get("download-start")!({ payload: { id: "current" } });
      return transfer.promise;
    }
  });
  const task = downloadFile({ ...options, onStart: started.resolve, onComplete: complete });
  await stopDownload(await started.promise);
  expect(invoke).toHaveBeenLastCalledWith("stop_download", { id: "current" });
  expect(listeners.size).toBeGreaterThan(0);
  transfer.resolve(null);
  expect(await task).toBeNull();
  expect(invoke).toHaveBeenCalledTimes(2);
  expect(complete).not.toHaveBeenCalled();
});

test("completion follows the commands even if no completion event is delivered", async () => {
  const phases: string[] = [];
  invoke.mockImplementation(async (command, params) => {
    if (command === "download_file") return { filePath: "archive.gz", totalBytes: 6 };
    expect(command).toBe("extract_gzip");
    expect(params).toEqual({ args: { gzipPath: "archive.gz", ...options.gunzip } });
    phases.push("extract");
  });
  await downloadFile({
    ...options,
    onComplete: () => phases.push("downloaded"),
    onExtractComplete: () => phases.push("installed"),
  });
  expect(phases).toEqual(["downloaded", "extract", "installed"]);
});

test("failed verification never reports a successful install", async () => {
  const installed = mock(() => {});
  invoke.mockResolvedValueOnce({ filePath: "archive.gz" }).mockRejectedValueOnce(new Error("checksum"));
  await expect(downloadFile({ ...options, onExtractComplete: installed })).rejects.toThrow("checksum");
  expect(installed).not.toHaveBeenCalled();
});
