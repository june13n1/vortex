import React, { useMemo, useRef, useState } from 'react';
import { useVirtualizer } from '@tanstack/react-virtual';
import {
  downloadStore,
  useAllTasks,
  useAppPreferences,
  useStoreStats,
  useUiNotice,
} from '../store/downloadStore';
import {
  extractHost,
  extractUrlsFromText,
  formatBytes,
  formatEta,
  formatRelativeTime,
  formatSpeed,
} from '../utils/format';
import { DownloadRow } from './DownloadRow';
import { Icon, iconNameForFile } from './Icon';
import type { AppView } from './NavRail';

interface ActiveQueueViewProps {
  onOpenAddModal: () => void;
  onNavigate: (view: AppView) => void;
}

type QueueFilter = 'all' | 'downloading' | 'paused' | 'completed';

const ROW_HEIGHT = 96;

export const ActiveQueueView: React.FC<ActiveQueueViewProps> = ({
  onOpenAddModal,
  onNavigate,
}) => {
  const allTasks = useAllTasks();
  const stats = useStoreStats();
  const prefs = useAppPreferences();
  const notice = useUiNotice();

  const [filter, setFilter] = useState<QueueFilter>('all');
  const [urlInput, setUrlInput] = useState('');
  const [submitting, setSubmitting] = useState(false);
  const [formError, setFormError] = useState<string | null>(null);

  const scrollParentRef = useRef<HTMLDivElement | null>(null);

  const counts = useMemo(() => {
    let downloading = 0;
    let paused = 0;
    let completed = 0;
    for (const task of allTasks) {
      const s = task.state.status;
      if (
        s === 'downloading' ||
        s === 'queued' ||
        s === 'pending' ||
        s === 'resolving' ||
        s === 'verifying' ||
        s === 'extracting'
      ) {
        downloading += 1;
      } else if (s === 'paused') {
        paused += 1;
      } else if (s === 'completed') {
        completed += 1;
      }
    }
    return {
      all: allTasks.length,
      downloading,
      paused,
      completed,
    };
  }, [allTasks]);

  const filteredIds = useMemo(() => {
    return allTasks
      .filter((task) => {
        const s = task.state.status;
        if (filter === 'all') return true;
        if (filter === 'downloading') {
          return (
            s === 'downloading' ||
            s === 'queued' ||
            s === 'pending' ||
            s === 'resolving' ||
            s === 'verifying' ||
            s === 'extracting'
          );
        }
        if (filter === 'paused') return s === 'paused';
        return s === 'completed';
      })
      .map((t) => t.id);
  }, [allTasks, filter]);

  const recentCompleted = useMemo(() => {
    return allTasks
      .filter((t) => t.state.status === 'completed')
      .slice(0, 5);
  }, [allTasks]);

  const completedTotalBytes = useMemo(
    () =>
      allTasks
        .filter((t) => t.state.status === 'completed')
        .reduce((sum, t) => sum + (t.total_bytes ?? t.downloaded_bytes), 0),
    [allTasks],
  );

  const rowVirtualizer = useVirtualizer({
    count: filteredIds.length,
    getScrollElement: () => scrollParentRef.current,
    estimateSize: () => ROW_HEIGHT,
    overscan: 10,
  });

  const handleQuickSubmit = async (e: React.FormEvent) => {
    e.preventDefault();
    const urls = extractUrlsFromText(urlInput);
    if (urls.length === 0) {
      setFormError('Lütfen en az bir geçerli http/https indirme bağlantısı girin.');
      return;
    }

    setSubmitting(true);
    setFormError(null);
    try {
      for (const targetUrl of urls) {
        await downloadStore.addTask(targetUrl, prefs.defaultDestDir);
      }
      setUrlInput('');
    } catch (err) {
      setFormError(
        err instanceof Error ? err.message : 'İndirme görevi eklenemedi.',
      );
    } finally {
      setSubmitting(false);
    }
  };

  const displayError = formError ?? notice.error;
  const speedRatioPercent = useMemo(() => {
    if (stats.speedLimitBps && stats.speedLimitBps > 0) {
      return Math.min(100, (stats.totalSpeedBps / stats.speedLimitBps) * 100);
    }
    if (stats.totalSpeedBps <= 0) return 0;
    return Math.min(100, Math.max(12, Math.log10(stats.totalSpeedBps + 1) * 11));
  }, [stats.totalSpeedBps, stats.speedLimitBps]);

  const globalEta = formatEta(stats.remainingBytes, stats.totalSpeedBps);
  const hasPauseable = stats.activeCount > 0;

  return (
    <div className="flex-1 min-h-0 flex flex-col overflow-y-auto">
      {/* Top Header */}
      <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-md shrink-0">
        <div className="flex items-center gap-gutter-md">
          <h1 className="font-headline text-headline-lg text-dark-on-surface">
            Aktif İndirme Kuyruğu
          </h1>
          <span
            role="status"
            className="inline-flex items-center justify-center px-gutter-sm py-0.5 rounded-full bg-accent text-on-accent font-mono text-label-sm tabular-nums"
          >
            {stats.totalCount}
          </span>
        </div>

        <div className="flex items-center gap-gutter-sm">
          <button
            type="button"
            onClick={() => onNavigate('settings')}
            title="Varsayılan indirme klasörünü düzenle"
            className="hidden sm:flex items-center gap-gutter-xs px-gutter-md py-gutter-xs rounded border border-dark-outline-variant bg-dark-surface-container-low hover:border-accent transition-colors duration-state-change"
          >
            <Icon name="folder" className="w-4 h-4 text-dark-on-surface-variant" />
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              {prefs.defaultDestDir || 'Downloads/Vortex'}
            </span>
          </button>

          <button
            type="button"
            onClick={() => void downloadStore.refreshTasks()}
            disabled={notice.loadingTasks}
            title="Listeyi yenile"
            className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface hover:border-accent hover:text-accent transition-colors duration-state-change disabled:opacity-40"
          >
            <Icon name="refresh" className="w-4 h-4" />
          </button>

          <button
            type="button"
            onClick={() =>
              void (hasPauseable
                ? downloadStore.pauseAll()
                : downloadStore.resumeAll())
            }
            disabled={stats.totalCount === 0}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-surface-container-high disabled:opacity-40"
          >
            <span>
              {hasPauseable ? 'Tümünü duraklat' : 'Tümünü devam ettir'}
            </span>
          </button>
        </div>
      </header>

      {/* Workspace Content */}
      <div className="p-gutter-lg flex flex-col gap-gutter-lg max-w-6xl w-full mx-auto">
        {/* One-Click Download Bar */}
        <section
          aria-label="Tek tıkla bağlantı ekle"
          className="p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-sm"
        >
          <form
            onSubmit={handleQuickSubmit}
            className="flex flex-col sm:flex-row items-stretch sm:items-center gap-gutter-sm"
          >
            <label className="flex-1 flex flex-col gap-gutter-xs">
              <span className="sr-only">İndirme bağlantısı</span>
              <div className="relative flex items-center">
                <span className="absolute left-3 text-accent pointer-events-none">
                  <Icon name="link" className="w-4 h-4" />
                </span>
                <input
                  id="quick-url-input"
                  type="text"
                  value={urlInput}
                  onChange={(e) => setUrlInput(e.target.value)}
                  disabled={submitting}
                  placeholder="Bir veya birden fazla bağlantıyı yapıştırın (HTTP/HTTPS) — tek tıkla başlasın"
                  className="w-full pl-10 pr-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-body text-body-md text-dark-on-surface placeholder:text-dark-on-surface-variant focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none"
                />
              </div>
            </label>

            <button
              type="submit"
              disabled={submitting}
              className="inline-flex items-center justify-center gap-gutter-sm px-gutter-lg py-gutter-sm rounded bg-accent text-on-accent font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-primary focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent shrink-0 disabled:opacity-50"
            >
              <Icon name="bolt" className="w-4 h-4" />
              <span>{submitting ? 'Ekleniyor...' : 'Tek tıkla indir'}</span>
            </button>
          </form>

          <div className="flex flex-wrap items-center justify-between gap-gutter-sm">
            <span className="font-body text-body-sm text-dark-on-surface-variant">
              {prefs.clipboardMonitor
                ? 'Pano izleyici etkin · Bağlantı yapıştırıldığında dosya adı ve çok parçalı motor otomatik başlatılır.'
                : 'Bağlantıyı yapıştırıp Enter ile hemen kuyruğa ekleyebilirsiniz.'}
            </span>
            <div className="flex items-center gap-gutter-md">
              <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                {prefs.defaultThreadsUi} PARÇACIK · YEREL MOTOR
              </span>
              <button
                type="button"
                onClick={onOpenAddModal}
                className="font-mono text-label-sm uppercase text-accent hover:underline"
              >
                + Gelişmiş Ekle
              </button>
            </div>
          </div>
        </section>

        {displayError && (
          <div
            role="alert"
            className="px-gutter-md py-gutter-sm rounded-md border border-dark-error bg-dark-error-container/40 flex items-center justify-between gap-gutter-md text-dark-error font-body text-body-sm"
          >
            <span>{displayError}</span>
            <button
              type="button"
              onClick={() => {
                setFormError(null);
                downloadStore.clearError();
              }}
              className="font-mono text-label-sm uppercase underline shrink-0"
            >
              Kapat
            </button>
          </div>
        )}

        {/* Live Telemetry Strip */}
        <section
          aria-label="Anlık indirme telemetrisi"
          className="grid grid-cols-1 md:grid-cols-3 gap-gutter-md items-stretch"
        >
          {/* Speed Card */}
          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Anlık İndirme Hızı
              </h2>
              <button
                type="button"
                onClick={() => onNavigate('graphs')}
                className="inline-flex items-center gap-1 text-accent hover:underline"
              >
                <span className="font-mono text-mono-sm">Grafikler</span>
                <Icon name="speed" className="w-4 h-4" />
              </button>
            </header>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <p className="font-headline text-headline-lg text-accent tabular-nums">
                {formatSpeed(stats.totalSpeedBps)}
              </p>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                LİMİT:{' '}
                {stats.speedLimitBps
                  ? formatSpeed(stats.speedLimitBps)
                  : 'YOK'}
              </span>
            </div>
            {/* Tick-mark bandwidth ruler motif */}
            <div aria-hidden="true" className="flex flex-col gap-1 pt-1">
              <div className="w-full h-1.5 rounded-full bg-dark-surface-container-highest overflow-hidden">
                <div
                  className="h-full bg-accent rounded-full transition-[width] duration-state-change"
                  style={{ width: `${speedRatioPercent.toFixed(1)}%` }}
                />
              </div>
              <div className="flex justify-between items-center">
                {Array.from({ length: 9 }).map((_, idx) => (
                  <span
                    key={idx}
                    className={`w-px ${
                      idx === 8
                        ? 'h-1.5 bg-accent'
                        : idx % 2 === 0
                          ? 'h-1.5 bg-dark-outline-variant'
                          : 'h-1 bg-dark-outline-variant'
                    }`}
                  />
                ))}
              </div>
            </div>
          </article>

          {/* Queue Summary Card */}
          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Kuyruk Durumu
              </h2>
              <Icon
                name="layers"
                className="w-4 h-4 text-dark-on-surface-variant"
              />
            </header>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <p className="font-headline text-headline-lg text-dark-on-surface tabular-nums">
                {stats.activeCount} Aktif
              </p>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                {stats.pausedCount} DURAKLATILDI
              </span>
            </div>
            <p className="font-body text-body-sm text-dark-on-surface-variant">
              Aynı anda en fazla {prefs.maxConcurrencyUi} eşzamanlı indirme
              etkin.
            </p>
          </article>

          {/* ETA Card */}
          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Kalan Süre (ETA)
              </h2>
              <Icon
                name="schedule"
                className="w-4 h-4 text-dark-on-surface-variant"
              />
            </header>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <p className="font-headline text-headline-lg text-dark-on-surface tabular-nums">
                {globalEta}
              </p>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                {formatBytes(stats.totalDownloadedBytes)} /{' '}
                {formatBytes(stats.totalPlannedBytes)}
              </span>
            </div>
            <p className="font-body text-body-sm text-dark-on-surface-variant">
              {stats.completedCount} dosya tamamlandı · SQLite WAL kalıcılığı
              aktif.
            </p>
          </article>
        </section>

        {/* Queue Filter Bar + Virtualized List */}
        <section
          aria-label="İndirme listesi"
          className="rounded-md border border-dark-outline-variant bg-dark-surface-container-low overflow-hidden flex flex-col"
        >
          <div className="px-gutter-md py-gutter-sm border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-sm bg-dark-surface-container-lowest">
            <div
              className="flex flex-wrap items-center gap-gutter-xs"
              role="tablist"
              aria-label="Kuyruk filtreleri"
            >
              {(
                [
                  { id: 'all', label: `Tümü (${counts.all})` },
                  { id: 'downloading', label: `İniyor (${counts.downloading})` },
                  { id: 'paused', label: `Duraklatıldı (${counts.paused})` },
                  { id: 'completed', label: `Tamamlandı (${counts.completed})` },
                ] as const
              ).map((tab) => {
                const selected = filter === tab.id;
                return (
                  <button
                    key={tab.id}
                    type="button"
                    role="tab"
                    aria-selected={selected}
                    onClick={() => setFilter(tab.id)}
                    className={`px-gutter-md py-gutter-xs rounded font-mono text-label-sm uppercase transition-colors duration-state-change ease-state-change ${
                      selected
                        ? 'bg-accent text-on-accent'
                        : 'text-dark-on-surface-variant hover:text-dark-on-surface'
                    }`}
                  >
                    {tab.label}
                  </button>
                );
              })}
            </div>

            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              OTOMATİK ARŞİV ÇIKARMA: {prefs.autoExtract ? 'AÇIK' : 'KAPALI'}
            </span>
          </div>

          <div
            ref={scrollParentRef}
            role="table"
            aria-label="İndirme Görevleri"
            className="h-[360px] overflow-y-auto bg-dark-surface-container-low"
          >
            {filteredIds.length === 0 ? (
              <div className="h-full flex flex-col items-center justify-center p-gutter-xl text-center gap-gutter-xs">
                <Icon
                  name="download"
                  className="w-8 h-8 text-dark-outline mb-1"
                />
                <div className="font-headline text-headline-sm text-dark-on-surface">
                  {filter === 'all'
                    ? 'Kuyrukta indirme görevi yok'
                    : 'Bu filtrede görev bulunamadı'}
                </div>
                <p className="font-body text-body-sm text-dark-on-surface-variant max-w-md">
                  Yukarıdaki tek tıkla çubuktan bağlantı ekleyebilir veya
                  Yakalayıcı sekmesinden toplu URL analiz edebilirsiniz.
                </p>
              </div>
            ) : (
              <div
                className="relative w-full"
                style={{ height: `${rowVirtualizer.getTotalSize()}px` }}
              >
                {rowVirtualizer.getVirtualItems().map((virtualItem) => {
                  const taskId = filteredIds[virtualItem.index];
                  return (
                    <DownloadRow
                      key={taskId}
                      taskId={taskId}
                      offsetY={virtualItem.start}
                      height={virtualItem.size}
                    />
                  );
                })}
              </div>
            )}
          </div>
        </section>

        {/* Recent Completed Strip */}
        {recentCompleted.length > 0 && (
          <section
            aria-label="Tamamlanan dosyalar listesi"
            className="rounded-md border border-dark-outline-variant bg-dark-surface-container-low overflow-hidden"
          >
            <div className="px-gutter-md py-gutter-sm border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-sm bg-dark-surface-container-lowest">
              <div className="flex items-center gap-gutter-sm">
                <h2 className="font-headline text-headline-sm text-dark-on-surface">
                  Tamamlanan Dosyalar
                </h2>
                <span className="inline-flex items-center justify-center px-gutter-sm py-0.5 rounded-full bg-dark-surface-container-high text-dark-on-surface border border-dark-outline-variant font-mono text-label-sm tabular-nums">
                  {counts.completed}
                </span>
              </div>

              <div className="flex items-center gap-gutter-sm">
                <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                  TOPLAM {formatBytes(completedTotalBytes)}
                </span>
                <button
                  type="button"
                  onClick={() => onNavigate('archive')}
                  className="px-gutter-md py-gutter-xs rounded border border-dark-outline-variant bg-dark-surface-container text-accent font-mono text-label-sm uppercase hover:border-accent transition-colors duration-state-change"
                >
                  Tüm Arşiv
                </button>
                <button
                  type="button"
                  onClick={() => void downloadStore.clearCompleted()}
                  className="px-gutter-md py-gutter-xs rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg font-medium hover:bg-dark-surface-container-high transition-colors duration-state-change"
                >
                  Geçmişi temizle
                </button>
              </div>
            </div>

            <div className="divide-y divide-dark-outline-variant">
              {recentCompleted.map((task) => (
                <div
                  key={task.id}
                  className="px-gutter-md py-gutter-sm flex flex-col sm:flex-row sm:items-center justify-between gap-gutter-md hover:bg-dark-surface-container transition-colors duration-state-change"
                >
                  <div className="flex items-center gap-gutter-md min-w-0 flex-1">
                    <div className="w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-center shrink-0 text-success">
                      <Icon
                        name={iconNameForFile(task.file_name)}
                        className="w-4 h-4"
                      />
                    </div>
                    <div className="min-w-0 flex flex-col gap-0.5">
                      <span className="font-body text-title-md text-dark-on-surface truncate">
                        {task.file_name}
                      </span>
                      <div className="flex flex-wrap items-center gap-gutter-md">
                        <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                          {formatBytes(task.total_bytes ?? task.downloaded_bytes)}
                        </span>
                        <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                          {extractHost(task.source_url)}
                        </span>
                        <span className="font-mono text-mono-sm text-success">
                          TAMAMLANDI
                        </span>
                      </div>
                    </div>
                  </div>
                  <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums shrink-0">
                    {formatRelativeTime(task.updated_at)}
                  </span>
                </div>
              ))}
            </div>
          </section>
        )}
      </div>
    </div>
  );
};
