import React, { useEffect, useState } from 'react';
import { downloadStore, useStoreStats } from '../store/downloadStore';
import { formatSpeed } from '../utils/format';

const SPEED_PRESETS: Array<{ label: string; bytesPerSec: number | null }> = [
  { label: 'Sınırsız', bytesPerSec: null },
  { label: '512 KB/s', bytesPerSec: 512 * 1024 },
  { label: '2 MB/s', bytesPerSec: 2 * 1024 * 1024 },
  { label: '10 MB/s', bytesPerSec: 10 * 1024 * 1024 },
];

export const StatusBar: React.FC = () => {
  const stats = useStoreStats();
  const [customKbps, setCustomKbps] = useState('');

  useEffect(() => {
    if (stats.speedLimitBps === null) {
      setCustomKbps('');
    } else {
      setCustomKbps(String(Math.round(stats.speedLimitBps / 1024)));
    }
  }, [stats.speedLimitBps]);

  const wsLabel =
    stats.wsStatus === 'connected'
      ? 'Canlı Bağlı'
      : stats.wsStatus === 'connecting'
        ? 'Bağlanıyor...'
        : stats.wsStatus === 'error'
          ? 'WS Hatası'
          : 'Bağlantı Kesildi';

  const wsDotClass =
    stats.wsStatus === 'connected'
      ? 'bg-accent'
      : stats.wsStatus === 'connecting'
        ? 'bg-warning'
        : 'bg-dark-error';

  const handleApplyCustomKbps = (e: React.FormEvent) => {
    e.preventDefault();
    const parsed = Number(customKbps);
    if (!Number.isFinite(parsed) || parsed <= 0) {
      void downloadStore.setSpeedLimit(null);
      return;
    }
    void downloadStore.setSpeedLimit(Math.round(parsed * 1024));
  };

  return (
    <footer className="h-10 shrink-0 px-gutter-md bg-dark-surface-container-lowest border-t border-dark-outline-variant flex items-center justify-between gap-gutter-md overflow-x-auto">
      <div className="flex items-center gap-gutter-md shrink-0">
        <div
          className="flex items-center gap-gutter-xs font-mono text-mono-sm text-dark-on-surface-variant"
          title={`WebSocket: ${wsLabel}`}
        >
          <span className={`inline-block w-2 h-2 rounded-full ${wsDotClass}`} />
          <span>{wsLabel}</span>
        </div>

        <span className="text-dark-outline-variant" aria-hidden="true">
          |
        </span>

        <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
          <strong className="text-dark-on-surface">{stats.activeCount}</strong>{' '}
          aktif /{' '}
          <strong className="text-dark-on-surface">{stats.totalCount}</strong>{' '}
          toplam
        </span>
      </div>

      <div className="flex items-center gap-gutter-md shrink-0">
        <div className="hidden md:flex items-center gap-gutter-xs">
          <span className="font-mono text-mono-sm text-dark-on-surface-variant mr-1">
            LİMİT:
          </span>
          {SPEED_PRESETS.map((preset) => {
            const isSelected = stats.speedLimitBps === preset.bytesPerSec;
            return (
              <button
                key={preset.label}
                type="button"
                onClick={() =>
                  void downloadStore.setSpeedLimit(preset.bytesPerSec)
                }
                className={`px-2 py-0.5 rounded border font-mono text-[11px] transition-colors duration-state-change ease-state-change ${
                  isSelected
                    ? 'border-accent bg-accent text-on-accent font-bold'
                    : 'border-dark-outline-variant bg-dark-surface-container-low text-dark-on-surface-variant hover:border-accent hover:text-dark-on-surface'
                }`}
              >
                {preset.label}
              </button>
            );
          })}

          <form
            className="flex items-center gap-1 ml-1"
            onSubmit={handleApplyCustomKbps}
          >
            <input
              type="number"
              min={0}
              step={64}
              value={customKbps}
              onChange={(e) => setCustomKbps(e.target.value)}
              placeholder="KB/s"
              aria-label="Özel hız limiti KB/s"
              className="w-20 px-2 py-0.5 rounded border border-dark-outline-variant bg-dark-surface font-mono text-[11px] text-dark-on-surface tabular-nums focus:border-accent focus:outline-none"
            />
            <button
              type="submit"
              className="px-2 py-0.5 rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-mono text-[11px] hover:border-accent hover:text-accent transition-colors duration-state-change"
            >
              Uygula
            </button>
          </form>
        </div>

        <span
          className="hidden md:inline text-dark-outline-variant"
          aria-hidden="true"
        >
          |
        </span>

        <div
          className="flex items-center gap-gutter-sm tabular-nums"
          title="Toplam İndirme Hızı"
        >
          <span className="font-mono text-mono-sm text-dark-on-surface-variant uppercase">
            TOPLAM HIZ
          </span>
          <span className="font-mono text-mono-md text-accent">
            {formatSpeed(stats.totalSpeedBps)}
          </span>
        </div>
      </div>
    </footer>
  );
};
