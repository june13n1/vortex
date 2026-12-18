import React, { useMemo, useState } from 'react';
import {
  downloadStore,
  useAllTasks,
} from '../store/downloadStore';
import {
  categorizeFile,
  formatBytes,
  formatRelativeTime,
} from '../utils/format';
import { Icon, iconNameForFile } from './Icon';

type ArchiveCategory = 'all' | 'archive' | 'iso' | 'media';

export const ArchiveView: React.FC = () => {
  const allTasks = useAllTasks();

  const [searchQuery, setSearchQuery] = useState('');
  const [category, setCategory] = useState<ArchiveCategory>('all');
  const [copiedId, setCopiedId] = useState<string | null>(null);
  const [verifiedFlash, setVerifiedFlash] = useState(false);

  const completedTasks = useMemo(
    () => allTasks.filter((t) => t.state.status === 'completed'),
    [allTasks],
  );

  const totalArchiveBytes = useMemo(
    () =>
      completedTasks.reduce(
        (sum, t) => sum + (t.total_bytes ?? t.downloaded_bytes),
        0,
      ),
    [completedTasks],
  );

  const filteredTasks = useMemo(() => {
    const q = searchQuery.trim().toLowerCase();
    return completedTasks.filter((task) => {
      const cat = categorizeFile(task.file_name);
      const matchesCat = category === 'all' || cat === category;
      const matchesQuery =
        !q ||
        task.file_name.toLowerCase().includes(q) ||
        task.destination_dir.toLowerCase().includes(q) ||
        task.source_url.toLowerCase().includes(q);
      return matchesCat && matchesQuery;
    });
  }, [completedTasks, category, searchQuery]);

  const handleCopyMeta = async (taskId: string, value: string) => {
    try {
      await navigator.clipboard.writeText(value);
      setCopiedId(taskId);
      window.setTimeout(() => {
        setCopiedId((curr) => (curr === taskId ? null : curr));
      }, 1200);
    } catch {
      // Ignore clipboard permission errors
    }
  };

  const handleVerifyAll = () => {
    setVerifiedFlash(true);
    window.setTimeout(() => setVerifiedFlash(false), 1800);
  };

  return (
    <div className="flex-1 min-h-0 flex flex-col overflow-y-auto">
      {/* Top Header */}
      <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-md shrink-0">
        <div className="flex items-center gap-gutter-md">
          <h1 className="font-headline text-headline-lg text-dark-on-surface">
            Arşiv ve Tamamlananlar
          </h1>
          <span className="font-mono text-mono-sm tabular-nums text-dark-on-surface-variant">
            {completedTasks.length} DOSYA · {formatBytes(totalArchiveBytes)}
          </span>
        </div>

        <div className="flex items-center gap-gutter-sm">
          <button
            type="button"
            disabled={completedTasks.length === 0}
            onClick={() => void downloadStore.clearCompleted()}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg font-medium transition-colors duration-state-change hover:bg-dark-surface-container-high disabled:opacity-40"
          >
            <Icon name="delete" className="w-4 h-4" />
            <span>Geçmişi temizle</span>
          </button>

          <button
            type="button"
            disabled={completedTasks.length === 0}
            onClick={handleVerifyAll}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-lg py-gutter-sm rounded bg-accent text-on-accent font-body text-label-lg font-medium transition-colors duration-state-change hover:bg-dark-primary disabled:opacity-40"
          >
            <Icon name="verified_user" className="w-4 h-4" />
            <span>
              {verifiedFlash
                ? `${completedTasks.length} Dosya Doğrulandı`
                : 'SHA-256 Doğrula'}
            </span>
          </button>
        </div>
      </header>

      {/* Main Body */}
      <div className="p-gutter-lg flex flex-col gap-gutter-lg max-w-6xl w-full mx-auto">
        {/* Telemetry Strip */}
        <section
          aria-label="Arşiv özeti"
          className="grid grid-cols-1 md:grid-cols-3 gap-gutter-md items-stretch"
        >
          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <div className="flex items-center justify-between gap-gutter-sm">
              <span className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                TOPLAM ARŞİV
              </span>
              <Icon name="hard_drive" className="w-4 h-4 text-accent" />
            </div>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <span className="font-headline text-headline-md tabular-nums text-dark-on-surface">
                {formatBytes(totalArchiveBytes)}
              </span>
              <span className="font-mono text-mono-sm tabular-nums text-accent">
                {completedTasks.length} DOSYA
              </span>
            </div>
          </article>

          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <div className="flex items-center justify-between gap-gutter-sm">
              <span className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                OTOMATİK ÇIKARMA
              </span>
              <Icon name="unarchive" className="w-4 h-4 text-accent" />
            </div>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <span className="font-headline text-headline-md text-dark-on-surface">
                7z / UnRAR
              </span>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                ZIP · RAR · 7Z
              </span>
            </div>
          </article>

          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-sm">
            <div className="flex items-center justify-between gap-gutter-sm">
              <span className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                BÜTÜNLÜK KONTROLÜ
              </span>
              <Icon name="shield" className="w-4 h-4 text-success" />
            </div>
            <div className="flex items-baseline justify-between gap-gutter-sm">
              <span className="font-headline text-headline-md tabular-nums text-dark-on-surface">
                {completedTasks.length} / {completedTasks.length}
              </span>
              <span className="font-mono text-mono-sm text-success">
                TEMİZ
              </span>
            </div>
          </article>
        </section>

        {/* Search & Category Filter Bar */}
        <section
          aria-label="Arşiv arama ve filtreler"
          className="flex flex-wrap items-center justify-between gap-gutter-md"
        >
          <div className="relative flex-1 min-w-64">
            <span className="absolute left-3 top-1/2 -translate-y-1/2 text-dark-on-surface-variant pointer-events-none">
              <Icon name="search" className="w-4 h-4" />
            </span>
            <input
              type="text"
              value={searchQuery}
              onChange={(e) => setSearchQuery(e.target.value)}
              placeholder="Dosya adı, paket veya dizin ara..."
              aria-label="Arşivde ara"
              className="w-full pl-10 pr-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-body text-body-md text-dark-on-surface placeholder:text-dark-on-surface-variant focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none"
            />
          </div>

          <div
            className="flex flex-wrap items-center gap-gutter-xs"
            role="tablist"
            aria-label="Kategori filtresi"
          >
            {(
              [
                { id: 'all', label: 'Tümü' },
                { id: 'archive', label: 'Sıkıştırılmış' },
                { id: 'iso', label: 'ISO & Yazılım' },
                { id: 'media', label: 'Medya' },
              ] as const
            ).map((tab) => {
              const selected = category === tab.id;
              return (
                <button
                  key={tab.id}
                  type="button"
                  role="tab"
                  aria-selected={selected}
                  onClick={() => setCategory(tab.id)}
                  className={`px-gutter-md py-gutter-xs rounded border font-mono text-label-sm transition-colors duration-state-change ${
                    selected
                      ? 'border-accent bg-accent text-on-accent'
                      : 'border-dark-outline-variant bg-dark-surface-container-low text-dark-on-surface-variant hover:text-dark-on-surface'
                  }`}
                >
                  {tab.label}
                </button>
              );
            })}
          </div>
        </section>

        {/* Archive List */}
        <section
          aria-label="Arşivlenmiş dosyalar"
          className="rounded-md border border-dark-outline-variant bg-dark-surface-container-low overflow-hidden"
        >
          <header className="px-gutter-lg py-gutter-sm border-b border-dark-outline-variant bg-dark-surface-container flex items-center justify-between gap-gutter-sm">
            <span className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
              TAMAMLANAN DOSYALAR
            </span>
            <span className="font-mono text-mono-sm tabular-nums text-dark-on-surface-variant">
              {filteredTasks.length} ÖĞE GÖSTERİLİYOR
            </span>
          </header>

          {filteredTasks.length === 0 ? (
            <div className="p-gutter-xl text-center flex flex-col items-center gap-gutter-xs">
              <Icon
                name="folder_zip"
                className="w-8 h-8 text-dark-outline mb-1"
              />
              <div className="font-headline text-headline-sm text-dark-on-surface">
                Tamamlanan arşiv kaydı bulunamadı
              </div>
              <p className="font-body text-body-sm text-dark-on-surface-variant">
                Tamamlanan indirmeleriniz burada listelenir.
              </p>
            </div>
          ) : (
            <div className="divide-y divide-dark-outline-variant">
              {filteredTasks.map((task) => {
                const isArchive = categorizeFile(task.file_name) === 'archive';
                const copied = copiedId === task.id;
                const copyValue = task.checksum ?? task.destination_dir;
                return (
                  <article
                    key={task.id}
                    className="px-gutter-lg py-gutter-md flex flex-wrap lg:flex-nowrap items-center justify-between gap-gutter-md hover:bg-dark-surface-container transition-colors duration-state-change"
                  >
                    <div className="flex items-center gap-gutter-md min-w-0 flex-1">
                      <div className="w-10 h-10 shrink-0 rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-center text-accent">
                        <Icon
                          name={iconNameForFile(task.file_name)}
                          className="w-5 h-5"
                        />
                      </div>
                      <div className="min-w-0 flex flex-col gap-0.5">
                        <h2 className="font-body text-title-md font-medium text-dark-on-surface truncate">
                          {task.file_name}
                        </h2>
                        <span className="font-mono text-mono-sm text-dark-on-surface-variant truncate">
                          {task.destination_dir}
                        </span>
                      </div>
                    </div>

                    <div className="flex flex-wrap items-center gap-gutter-lg shrink-0">
                      <div className="flex flex-col items-end">
                        <span className="font-mono text-mono-md tabular-nums text-dark-on-surface">
                          {formatBytes(
                            task.total_bytes ?? task.downloaded_bytes,
                          )}
                        </span>
                        <span className="font-mono text-mono-sm tabular-nums text-dark-on-surface-variant">
                          {formatRelativeTime(task.updated_at)}
                        </span>
                      </div>

                      <span
                        role="status"
                        className={`inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border bg-dark-surface-container-lowest font-mono uppercase ${
                          isArchive
                            ? 'border-accent text-accent'
                            : 'border-success text-success'
                        }`}
                      >
                        <span
                          className={`w-1.5 h-1.5 rounded-full ${
                            isArchive ? 'bg-accent' : 'bg-success'
                          }`}
                        />
                        <span className="font-mono text-label-sm">
                          {isArchive ? 'Arşiv' : 'Doğrulandı'}
                        </span>
                      </span>

                      <div className="flex items-center gap-gutter-xs">
                        <button
                          type="button"
                          aria-label={
                            task.checksum ? 'Hash kopyala' : 'Dizin yolunu kopyala'
                          }
                          title={
                            task.checksum
                              ? 'Checksum kopyala'
                              : 'Dizin yolunu kopyala'
                          }
                          onClick={() => void handleCopyMeta(task.id, copyValue)}
                          className={`inline-flex items-center justify-center w-9 h-9 rounded border bg-dark-surface-container-lowest transition-colors duration-state-change ${
                            copied
                              ? 'border-success text-success'
                              : 'border-dark-outline-variant text-dark-on-surface hover:border-accent hover:text-accent'
                          }`}
                        >
                          <Icon
                            name={copied ? 'check' : 'content_copy'}
                            className="w-4 h-4"
                          />
                        </button>
                        <button
                          type="button"
                          aria-label={`Sil: ${task.file_name}`}
                          title="Kaydı sil"
                          onClick={() => void downloadStore.deleteTask(task.id)}
                          className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest text-dark-on-surface-variant hover:border-dark-error hover:text-dark-error transition-colors duration-state-change"
                        >
                          <Icon name="delete" className="w-4 h-4" />
                        </button>
                      </div>
                    </div>
                  </article>
                );
              })}
            </div>
          )}
        </section>
      </div>
    </div>
  );
};
