import React, { useEffect, useMemo, useState } from 'react';
import { downloadStore, useAppPreferences } from '../store/downloadStore';
import {
  extractFileNameFromUrl,
  extractHost,
  extractUrlsFromText,
} from '../utils/format';
import { Icon, iconNameForFile } from './Icon';

interface AddDownloadModalProps {
  open: boolean;
  onClose: () => void;
}

const THREAD_OPTIONS = [4, 8, 16, 32] as const;

export const AddDownloadModal: React.FC<AddDownloadModalProps> = ({
  open,
  onClose,
}) => {
  const prefs = useAppPreferences();

  const [urlsText, setUrlsText] = useState('');
  const [destDir, setDestDir] = useState(prefs.defaultDestDir);
  const [customFileName, setCustomFileName] = useState('');
  const [threads, setThreads] = useState<number>(prefs.defaultThreadsUi);
  const [autoExtract, setAutoExtract] = useState<boolean>(prefs.autoExtract);
  const [verifySha256, setVerifySha256] = useState<boolean>(prefs.verifySha256);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  useEffect(() => {
    if (open) {
      setDestDir(prefs.defaultDestDir);
      setThreads(prefs.defaultThreadsUi);
      setAutoExtract(prefs.autoExtract);
      setVerifySha256(prefs.verifySha256);
      setError(null);
    }
  }, [open, prefs]);

  useEffect(() => {
    if (!open) return;
    const onKeyDown = (e: KeyboardEvent) => {
      if (e.key === 'Escape') {
        onClose();
      }
    };
    window.addEventListener('keydown', onKeyDown);
    return () => window.removeEventListener('keydown', onKeyDown);
  }, [open, onClose]);

  const parsedUrls = useMemo(
    () => extractUrlsFromText(urlsText),
    [urlsText],
  );

  const preview = useMemo(() => {
    const first = parsedUrls[0];
    if (!first) {
      return {
        fileName: 'Bağlantı bekleniyor...',
        host: 'URL girin veya panodan yapıştırın',
        ready: false,
      };
    }
    return {
      fileName: customFileName.trim() || extractFileNameFromUrl(first),
      host: extractHost(first),
      ready: true,
    };
  }, [parsedUrls, customFileName]);

  if (!open) return null;

  const handlePaste = async () => {
    try {
      const text = await navigator.clipboard.readText();
      if (text.trim()) {
        setUrlsText(text.trim());
        setError(null);
      }
    } catch {
      setError('Pano erişimi engellendi; bağlantıyı Ctrl+V ile yapıştırın.');
    }
  };

  const handleSubmit = async (startImmediately: boolean) => {
    if (parsedUrls.length === 0) {
      setError('En az bir geçerli indirme bağlantısı girin.');
      return;
    }

    setSubmitting(true);
    setError(null);
    try {
      downloadStore.updatePreferences({
        defaultThreadsUi: threads,
        autoExtract,
        verifySha256,
      });

      for (let i = 0; i < parsedUrls.length; i++) {
        const nameOverride =
          parsedUrls.length === 1 && customFileName.trim()
            ? customFileName.trim()
            : undefined;
        const task = await downloadStore.addTask(
          parsedUrls[i],
          destDir,
          nameOverride,
        );
        if (!startImmediately) {
          await downloadStore.pauseTask(task.id);
        }
      }
      setUrlsText('');
      setCustomFileName('');
      onClose();
    } catch (err) {
      setError(
        err instanceof Error ? err.message : 'İndirme görevi eklenemedi.',
      );
    } finally {
      setSubmitting(false);
    }
  };

  return (
    <div
      className="fixed inset-0 z-50 flex items-center justify-center p-gutter-lg bg-black/75"
      onMouseDown={(e) => {
        if (e.target === e.currentTarget) onClose();
      }}
    >
      <div
        role="dialog"
        aria-modal="true"
        aria-labelledby="modal-title"
        className="w-full max-w-2xl rounded-md border border-dark-outline-variant bg-dark-surface flex flex-col max-h-[90vh] overflow-hidden"
      >
        {/* Modal Header */}
        <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex items-center justify-between gap-gutter-md bg-dark-surface-container-low">
          <div className="flex items-center gap-gutter-sm">
            <div className="w-8 h-8 rounded bg-accent text-on-accent flex items-center justify-center shrink-0">
              <Icon name="bolt" className="w-4 h-4" />
            </div>
            <div className="flex flex-col">
              <h2
                id="modal-title"
                className="font-headline text-headline-md text-dark-on-surface"
              >
                Yeni İndirme Ekle
              </h2>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                TEK TIKLA VEYA TOPLU BAĞLANTI ÇÖZÜMLEYİCİ
              </span>
            </div>
          </div>

          <button
            type="button"
            aria-label="Modalı kapat"
            onClick={onClose}
            className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-low text-dark-on-surface transition-colors duration-state-change ease-state-change hover:border-accent hover:text-accent focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
          >
            <Icon name="close" className="w-4 h-4" />
          </button>
        </header>

        {/* Modal Body */}
        <form
          id="add-download-modal-form"
          onSubmit={(e) => {
            e.preventDefault();
            void handleSubmit(true);
          }}
          className="p-gutter-lg flex flex-col gap-gutter-lg overflow-y-auto"
        >
          {/* URL Input Block */}
          <div className="flex flex-col gap-gutter-xs">
            <div className="flex items-center justify-between gap-gutter-sm">
              <label
                htmlFor="modal-url-input"
                className="font-body text-label-lg text-dark-on-surface"
              >
                İndirme Bağlantısı (URL)
              </label>
              <button
                type="button"
                onClick={() => void handlePaste()}
                className="inline-flex items-center gap-1 px-gutter-sm py-0.5 rounded border border-dark-outline-variant bg-dark-surface-container-low text-accent font-mono text-label-sm uppercase hover:border-accent transition-colors duration-state-change ease-state-change"
              >
                <Icon name="content_paste" className="w-3.5 h-3.5" />
                <span>Panodan yapıştır</span>
              </button>
            </div>

            <div className="relative flex items-start">
              <span className="absolute left-3 top-3 text-accent pointer-events-none">
                <Icon name="link" className="w-4 h-4" />
              </span>
              <textarea
                id="modal-url-input"
                rows={3}
                value={urlsText}
                onChange={(e) => setUrlsText(e.target.value)}
                placeholder="https://... (Her satıra bir bağlantı)"
                className="w-full pl-10 pr-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-mono text-mono-sm text-dark-on-surface placeholder:text-dark-on-surface-variant focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none resize-none"
              />
            </div>
          </div>

          {/* Detected File Preview Card */}
          <div className="p-gutter-md rounded border border-dark-outline-variant bg-dark-surface-container-low flex flex-col sm:flex-row sm:items-center justify-between gap-gutter-md">
            <div className="flex items-center gap-gutter-md min-w-0">
              <div className="w-10 h-10 rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-center shrink-0 text-accent">
                <Icon
                  name={
                    preview.ready
                      ? iconNameForFile(preview.fileName)
                      : 'deployed_code'
                  }
                  className="w-5 h-5"
                />
              </div>
              <div className="min-w-0 flex flex-col gap-0.5">
                <span className="font-body text-title-md text-dark-on-surface break-all">
                  {preview.fileName}
                </span>
                <div className="flex flex-wrap items-center gap-gutter-md">
                  <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                    {preview.host}
                  </span>
                  {parsedUrls.length > 1 && (
                    <span className="font-mono text-mono-sm text-accent tabular-nums">
                      +{parsedUrls.length - 1} ek bağlantı
                    </span>
                  )}
                </div>
              </div>
            </div>

            <span
              role="status"
              className={`inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border font-mono uppercase shrink-0 self-start sm:self-center ${
                preview.ready
                  ? 'border-success text-success bg-dark-surface-container-lowest'
                  : 'border-dark-outline-variant text-dark-on-surface-variant bg-dark-surface-container-lowest'
              }`}
            >
              <span
                className={`w-1.5 h-1.5 rounded-full ${
                  preview.ready ? 'bg-success' : 'bg-dark-outline'
                }`}
              />
              <span className="font-mono text-label-sm">
                {preview.ready ? 'Hazır' : 'Bekliyor'}
              </span>
            </span>
          </div>

          {/* Destination & File Name */}
          <div className="grid grid-cols-1 sm:grid-cols-2 gap-gutter-md">
            <label className="flex flex-col gap-gutter-xs">
              <span className="font-body text-label-lg text-dark-on-surface">
                Kayıt klasörü
              </span>
              <input
                type="text"
                value={destDir}
                onChange={(e) => setDestDir(e.target.value)}
                placeholder="Varsayılan (Downloads/Vortex)"
                className="w-full px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-mono text-mono-sm text-dark-on-surface focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none"
              />
            </label>

            <label className="flex flex-col gap-gutter-xs">
              <span className="font-body text-label-lg text-dark-on-surface">
                Dosya adı (opsiyonel)
              </span>
              <input
                type="text"
                value={customFileName}
                onChange={(e) => setCustomFileName(e.target.value)}
                disabled={parsedUrls.length > 1}
                placeholder="Otomatik algılanır"
                className="w-full px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-body text-body-md text-dark-on-surface placeholder:text-dark-on-surface-variant focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none disabled:opacity-50"
              />
            </label>
          </div>

          {/* Connection Threads & Automation Options */}
          <div className="pt-gutter-md border-t border-dark-outline-variant flex flex-col gap-gutter-md">
            <div className="flex flex-wrap items-center justify-between gap-gutter-sm">
              <div className="flex flex-col">
                <span className="font-body text-label-lg text-dark-on-surface">
                  Bağlantı parçacığı (Threads)
                </span>
                <span className="font-body text-body-sm text-dark-on-surface-variant">
                  Yüksek parçacık sayısı paralel indirme hızını artırır.
                </span>
              </div>

              <div
                className="flex items-center gap-gutter-xs"
                role="radiogroup"
                aria-label="Parçacık sayısı"
              >
                {THREAD_OPTIONS.map((count) => {
                  const selected = threads === count;
                  return (
                    <button
                      key={count}
                      type="button"
                      aria-checked={selected}
                      onClick={() => setThreads(count)}
                      className={`px-gutter-md py-gutter-xs rounded border font-mono text-label-sm transition-colors duration-state-change ease-state-change ${
                        selected
                          ? 'border-accent bg-accent text-on-accent'
                          : 'border-dark-outline-variant bg-dark-surface-container-low text-dark-on-surface-variant hover:border-accent'
                      }`}
                    >
                      {count}
                    </button>
                  );
                })}
              </div>
            </div>

            <div className="grid grid-cols-1 sm:grid-cols-2 gap-gutter-sm">
              <label className="p-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-low flex items-center justify-between gap-gutter-sm cursor-pointer">
                <span className="font-body text-body-md text-dark-on-surface">
                  Otomatik arşiv çıkar
                </span>
                <input
                  type="checkbox"
                  checked={autoExtract}
                  onChange={(e) => setAutoExtract(e.target.checked)}
                  className="w-4 h-4 accent-[#00E5FF]"
                />
              </label>

              <label className="p-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-low flex items-center justify-between gap-gutter-sm cursor-pointer">
                <span className="font-body text-body-md text-dark-on-surface">
                  SHA256 doğrulaması yap
                </span>
                <input
                  type="checkbox"
                  checked={verifySha256}
                  onChange={(e) => setVerifySha256(e.target.checked)}
                  className="w-4 h-4 accent-[#00E5FF]"
                />
              </label>
            </div>
          </div>

          {error && (
            <div
              role="alert"
              className="px-gutter-md py-gutter-sm rounded border border-dark-error bg-dark-error-container/40 font-body text-body-sm text-dark-error"
            >
              {error}
            </div>
          )}
        </form>

        {/* Modal Footer */}
        <footer className="px-gutter-lg py-gutter-md border-t border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-sm bg-dark-surface-container-low">
          <button
            type="button"
            disabled={submitting || parsedUrls.length === 0}
            onClick={() => void handleSubmit(false)}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg transition-colors duration-state-change ease-state-change hover:bg-dark-surface-container-high disabled:opacity-40"
          >
            <span>Duraklatılmış ekle</span>
          </button>

          <div className="flex items-center gap-gutter-sm">
            <button
              type="button"
              onClick={onClose}
              className="inline-flex items-center justify-center gap-gutter-sm px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg transition-colors duration-state-change ease-state-change hover:bg-dark-surface-container-high"
            >
              <span>İptal</span>
            </button>

            <button
              type="submit"
              form="add-download-modal-form"
              disabled={submitting}
              className="inline-flex items-center justify-center gap-gutter-sm px-gutter-lg py-gutter-sm rounded bg-accent text-on-accent font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-primary disabled:opacity-40"
            >
              <Icon name="bolt" className="w-4 h-4" />
              <span>{submitting ? 'Ekleniyor...' : 'Hemen indir'}</span>
            </button>
          </div>
        </footer>
      </div>
    </div>
  );
};
