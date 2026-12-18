import React, { useEffect, useState } from 'react';
import { getApiBaseUrl } from '../api/transport';
import {
  downloadStore,
  useAppPreferences,
  useStoreStats,
} from '../store/downloadStore';
import { formatSpeed } from '../utils/format';

const CONCURRENCY_OPTIONS = [1, 3, 4, 8] as const;

export const SettingsView: React.FC = () => {
  const prefs = useAppPreferences();
  const stats = useStoreStats();

  const [destDir, setDestDir] = useState(prefs.defaultDestDir);
  const [speedMbInput, setSpeedMbInput] = useState('');
  const [concurrency, setConcurrency] = useState(prefs.maxConcurrencyUi);
  const [clipboardMonitor, setClipboardMonitor] = useState(
    prefs.clipboardMonitor,
  );
  const [autoExtract, setAutoExtract] = useState(prefs.autoExtract);
  const [savedFeedback, setSavedFeedback] = useState(false);

  useEffect(() => {
    setDestDir(prefs.defaultDestDir);
    setConcurrency(prefs.maxConcurrencyUi);
    setClipboardMonitor(prefs.clipboardMonitor);
    setAutoExtract(prefs.autoExtract);
  }, [prefs]);

  useEffect(() => {
    if (stats.speedLimitBps === null) {
      setSpeedMbInput('');
    } else {
      const mb = stats.speedLimitBps / (1024 * 1024);
      setSpeedMbInput(mb >= 1 ? mb.toFixed(1) : mb.toFixed(2));
    }
  }, [stats.speedLimitBps]);

  const handleSave = async () => {
    downloadStore.updatePreferences({
      defaultDestDir: destDir.trim(),
      maxConcurrencyUi: concurrency,
      clipboardMonitor,
      autoExtract,
    });

    const trimmedSpeed = speedMbInput.trim();
    if (!trimmedSpeed || Number(trimmedSpeed) <= 0) {
      await downloadStore.setSpeedLimit(null);
    } else {
      const mbVal = Number(trimmedSpeed);
      if (Number.isFinite(mbVal) && mbVal > 0) {
        await downloadStore.setSpeedLimit(Math.round(mbVal * 1024 * 1024));
      }
    }

    setSavedFeedback(true);
    window.setTimeout(() => setSavedFeedback(false), 1800);
  };

  const wsBadge =
    stats.wsStatus === 'connected'
      ? { label: 'Etkin', cls: 'border-success text-success', dot: 'bg-success' }
      : stats.wsStatus === 'connecting'
        ? {
            label: 'Bağlanıyor',
            cls: 'border-warning text-warning',
            dot: 'bg-warning',
          }
        : {
            label: 'Bağlı Değil',
            cls: 'border-dark-error text-dark-error',
            dot: 'bg-dark-error',
          };

  return (
    <div className="flex-1 min-h-0 flex flex-col overflow-y-auto">
      {/* Top Header */}
      <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-md shrink-0">
        <div className="flex items-center gap-gutter-md">
          <h1 className="font-headline text-headline-lg text-dark-on-surface">
            Ayarlar ve Motor
          </h1>
          <span className="font-mono text-mono-sm text-dark-on-surface-variant">
            VORTEXDL v0.1.0
          </span>
        </div>

        <button
          type="button"
          onClick={() => void handleSave()}
          className="inline-flex items-center justify-center gap-gutter-sm px-gutter-lg py-gutter-sm rounded bg-accent text-on-accent font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-primary"
        >
          <span>
            {savedFeedback ? 'Kaydedildi' : 'Değişiklikleri kaydet'}
          </span>
        </button>
      </header>

      {/* Settings Content */}
      <div className="p-gutter-lg flex flex-col gap-gutter-lg max-w-5xl w-full mx-auto">
        {/* Section 1: Storage & Paths */}
        <section
          aria-label="Depolama ve dizin"
          className="p-gutter-lg rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
        >
          <header className="pb-gutter-sm border-b border-dark-outline-variant flex items-center justify-between gap-gutter-sm">
            <h2 className="font-headline text-headline-sm text-dark-on-surface">
              Depolama ve Dizin
            </h2>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              AKTİF LİMİT:{' '}
              {stats.speedLimitBps ? formatSpeed(stats.speedLimitBps) : 'SINIRSIZ'}
            </span>
          </header>

          <div className="grid grid-cols-1 md:grid-cols-2 gap-gutter-md">
            <label className="flex flex-col gap-gutter-xs">
              <span className="font-body text-label-lg text-dark-on-surface">
                Varsayılan indirme klasörü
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
                Global hız limiti (MB/s — boş bırakılırsa sınırsız)
              </span>
              <input
                type="number"
                min={0}
                step={0.5}
                value={speedMbInput}
                onChange={(e) => setSpeedMbInput(e.target.value)}
                placeholder="Sınırsız (0)"
                className="w-full px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-mono text-mono-sm text-dark-on-surface focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none"
              />
            </label>
          </div>
        </section>

        {/* Section 2: Engine & Concurrency */}
        <section
          aria-label="İndirme motoru ve eşzamanlılık"
          className="p-gutter-lg rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
        >
          <header className="pb-gutter-sm border-b border-dark-outline-variant flex items-center justify-between gap-gutter-sm">
            <h2 className="font-headline text-headline-sm text-dark-on-surface">
              İndirme Motoru
            </h2>
            <span className="font-mono text-mono-sm text-accent">
              MULTI-CHUNK · TOKEN BUCKET
            </span>
          </header>

          <div className="flex flex-wrap items-center justify-between gap-gutter-md">
            <div className="flex flex-col">
              <span className="font-body text-label-lg text-dark-on-surface">
                Eşzamanlı indirme sayısı
              </span>
              <span className="font-body text-body-sm text-dark-on-surface-variant">
                Aynı anda aktif olacak maksimum indirme görevi tercihi.
              </span>
            </div>

            <div
              className="flex items-center gap-gutter-xs"
              role="radiogroup"
              aria-label="Eşzamanlı indirme"
            >
              {CONCURRENCY_OPTIONS.map((num) => {
                const selected = concurrency === num;
                return (
                  <button
                    key={num}
                    type="button"
                    aria-checked={selected}
                    onClick={() => setConcurrency(num)}
                    className={`px-gutter-md py-gutter-xs rounded border font-mono text-label-sm transition-colors duration-state-change ${
                      selected
                        ? 'border-accent bg-accent text-on-accent'
                        : 'border-dark-outline-variant bg-dark-surface-container-lowest text-dark-on-surface-variant hover:border-accent'
                    }`}
                  >
                    {num}
                  </button>
                );
              })}
            </div>
          </div>

          <div className="grid grid-cols-1 md:grid-cols-2 gap-gutter-sm pt-gutter-sm">
            <label className="p-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-between gap-gutter-sm cursor-pointer">
              <span className="font-body text-body-md text-dark-on-surface">
                Pano bağlantısını otomatik yakala
              </span>
              <input
                type="checkbox"
                checked={clipboardMonitor}
                onChange={(e) => setClipboardMonitor(e.target.checked)}
                className="w-4 h-4 accent-[#00E5FF]"
              />
            </label>

            <label className="p-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-between gap-gutter-sm cursor-pointer">
              <span className="font-body text-body-md text-dark-on-surface">
                Arşivleri otomatik çıkar (ZIP/RAR/7Z)
              </span>
              <input
                type="checkbox"
                checked={autoExtract}
                onChange={(e) => setAutoExtract(e.target.checked)}
                className="w-4 h-4 accent-[#00E5FF]"
              />
            </label>
          </div>
        </section>

        {/* Section 3: Daemon & Plugin Sandbox Status */}
        <section
          aria-label="Bağlı sunucu ve eklenti çalışma zamanı"
          className="rounded-md border border-dark-outline-variant bg-dark-surface-container-low overflow-hidden"
        >
          <div className="px-gutter-lg py-gutter-sm border-b border-dark-outline-variant flex items-center justify-between gap-gutter-sm bg-dark-surface-container-lowest">
            <h2 className="font-headline text-headline-sm text-dark-on-surface">
              Yerel Daemon ve Eklenti Çalışma Zamanı
            </h2>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              LOCAL-FIRST
            </span>
          </div>

          <div className="divide-y divide-dark-outline-variant">
            <div className="px-gutter-lg py-gutter-md flex items-center justify-between gap-gutter-md">
              <div className="flex flex-col gap-0.5">
                <span className="font-body text-title-md text-dark-on-surface">
                  Vortex Daemon HTTP + WebSocket API
                </span>
                <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                  {getApiBaseUrl()} · SQLite WAL Kalıcılığı
                </span>
              </div>
              <span
                role="status"
                className={`inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border bg-dark-surface-container-lowest font-mono uppercase ${wsBadge.cls}`}
              >
                <span className={`w-1.5 h-1.5 rounded-full ${wsBadge.dot}`} />
                <span className="font-mono text-label-sm">{wsBadge.label}</span>
              </span>
            </div>

            <div className="px-gutter-lg py-gutter-md flex items-center justify-between gap-gutter-md">
              <div className="flex flex-col gap-0.5">
                <span className="font-body text-title-md text-dark-on-surface">
                  QuickJS Eklenti Sandbox’ı (`direct_http.js`)
                </span>
                <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                  İzole 32 MiB bellek sınırı · Yalnızca HTTP/HTTPS Host API
                </span>
              </div>
              <span
                role="status"
                className="inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border border-success text-success bg-dark-surface-container-lowest font-mono uppercase"
              >
                <span className="w-1.5 h-1.5 rounded-full bg-success" />
                <span className="font-mono text-label-sm">Etkin</span>
              </span>
            </div>
          </div>
        </section>
      </div>
    </div>
  );
};
