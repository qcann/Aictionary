import { useTranslation } from "react-i18next";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { Progress } from "@/components/ui/progress";
import { Button } from "@/components/ui/button";
import { Spinner } from "@/components/ui/spinner";
import { Alert, AlertDescription } from "@/components/ui/alert";
import { useDownload } from "@/shared/hooks/use-download";
import type { DownloadOptions } from "@/shared/types/download";

interface DownloadDialogProps {
  onClose: () => void;
  downloadOptions: DownloadOptions | null;
  onSuccess?: () => void;
}

function formatBytes(bytes: number): string {
  if (bytes === 0) return "0 B";
  const k = 1024;
  const sizes = ["B", "KB", "MB", "GB"];
  const i = Math.floor(Math.log(bytes) / Math.log(k));
  return `${(bytes / Math.pow(k, i)).toFixed(2)} ${sizes[i]}`;
}

export function DownloadDialog({
  onClose,
  downloadOptions,
  onSuccess,
}: DownloadDialogProps) {
  const { t } = useTranslation();
  const { phase, id, progress, extractProgress, error, retryAttempt = 0, stop, stopFailed } =
    useDownload(downloadOptions, onClose, onSuccess);
  const isDownloading = phase === "downloading" || phase === "stopping";
  const isVerifying = phase === "verifying";
  const isExtracting = phase === "extracting";
  const canClose = phase === "complete" || phase === "error";
  const showProgress = progress && progress.total > 0;

  return (
    <Dialog open={!!downloadOptions} onOpenChange={canClose ? onClose : undefined}>
      <DialogContent
        className="sm:max-w-md"
        showCloseButton={canClose}
        onPointerDownOutside={(e) => {
          if (!canClose) {
            e.preventDefault();
          }
        }}
        onEscapeKeyDown={(e) => {
          if (!canClose) {
            e.preventDefault();
          }
        }}
      >
        <DialogHeader>
          <DialogTitle>{t("download.dialog.title")}</DialogTitle>
          <DialogDescription>
            {t(stopFailed ? "download.dialog.stop_error" : `download.dialog.${phase}`)}
          </DialogDescription>
        </DialogHeader>

        <div className="space-y-4 py-4">
          {error ? (
            <Alert variant="destructive">
              <AlertDescription>{error}</AlertDescription>
            </Alert>
          ) : (
            <>
              {phase === "downloading" && retryAttempt > 0 && (
                <div className="text-sm text-muted-foreground text-center">
                  {t("download.dialog.retry", {
                    attempt: retryAttempt,
                    maxRetries: downloadOptions?.maxRetries ?? 3,
                  })}
                </div>
              )}

              {isDownloading && showProgress && (
                <div className="space-y-2">
                  <Progress
                    value={Math.min(100, progress.percentage)}
                    className="h-2"
                  />
                  <div className="text-sm text-muted-foreground text-center">
                    {t("download.dialog.progress", {
                      downloaded: formatBytes(progress.downloaded),
                      total: formatBytes(progress.total),
                      percentage: Math.min(100, progress.percentage).toFixed(1),
                    })}
                  </div>
                </div>
              )}

              {isDownloading && !showProgress && (
                <div className="flex justify-center">
                  <Spinner />
                </div>
              )}

              {(isVerifying || isExtracting) && extractProgress && (
                <div className="space-y-2">
                  <Progress
                    value={
                      extractProgress.total > 0
                        ? Math.min(
                            100,
                            (extractProgress.current / extractProgress.total) *
                              100
                          )
                        : 0
                    }
                    className="h-2"
                  />
                  <div className="text-sm text-muted-foreground text-center">
                    {extractProgress.total > 0
                      ? Math.min(
                          100,
                          Math.round(
                            (extractProgress.current / extractProgress.total) *
                              100
                          )
                        )
                      : 0}
                    %
                  </div>
                </div>
              )}

              {(isVerifying || isExtracting) && !extractProgress && (
                <div className="flex justify-center">
                  <Spinner />
                </div>
              )}

              {phase === "complete" && (
                <div className="text-center text-sm font-medium text-green-600 dark:text-green-500">
                  {t("download.dialog.complete")}
                </div>
              )}
            </>
          )}
        </div>

        <DialogFooter>
          {isDownloading ? (
            <Button onClick={stop} disabled={!id || phase === "stopping"} variant="outline">
              {t(phase === "stopping" ? "download.dialog.stopping" : "download.dialog.cancel")}
            </Button>
          ) : (
            <Button onClick={onClose} disabled={!canClose} variant="outline">
              {t("download.dialog.close")}
            </Button>
          )}
        </DialogFooter>
      </DialogContent>
    </Dialog>
  );
}
