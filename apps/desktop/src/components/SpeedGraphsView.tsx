import React, { useMemo, useState } from 'react';
import {
  downloadStore,
  useAllTasks,
  useAppPreferences,
  useSpeedHistory,
  useStoreStats,
} from '../store/downloadStore';
import { formatBytes, formatMbps, formatSpeed } from '../utils/format';
import { Icon } from './Icon';

type TimeRange = '1m' | '3m' | 'all';

const TIME_RANGES: Array<{
  id: TimeRange;
  label: string;
  windowSamples: number;
  subtitle: string;
  xLabels: string[];
}> = [
  {
    id: '1m',
    label: '1 Dk',
    windowSamples: 60,
    subtitle: 'Son 1 dakikalık yüksek çözünürlüklü indirme hızı',
    xLabels: ['-01:00', '-00:45', '-00:30', '-00:15', 'Şimdi'],
  },
  {
    id: '3m',
    label: '3 Dk',
    windowSamples: 180,
    subtitle: 'Son 3 dakikalık indirme hızı ve ortalama seyir eğrisi',
    xLabels: ['-03:00', '-02:15', '-01:30', '-00:45', 'Şimdi'],
  },
  {
    id: 'all',
    label: 'Oturum',
    windowSamples: 180,
    subtitle: 'Aktif oturum bant genişliği ve bağlantı dağılımı',
    xLabels: ['Başlangıç', '', 'Orta', '', 'Şimdi'],
  },
];

export const SpeedGraphsView: React.FC = () => {
  const stats = useStoreStats();
  const history = useSpeedHistory();
  const allTasks = useAllTasks();
  const prefs = useAppPreferences();

  const [range, setRange] = useState<TimeRange>('1m');

  const activeRange =
    TIME_RANGES.find((r) => r.id === range) ?? TIME_RANGES[0];

  const chartData = useMemo(() => {
    const sliced = history.samples.slice(-activeRange.windowSamples);
    const points =
      sliced.length >= 2
        ? sliced
        : [
            { ts: Date.now() - 1000, speedBps: 0 },
            { ts: Date.now(), speedBps: stats.totalSpeedBps },
          ];

    const maxSample = Math.max(
      ...points.map((p) => p.speedBps),
      stats.totalSpeedBps,
      1024 * 1024, // at least 1 MB/s Y-axis scale
    );
    const yCeil = maxSample * 1.15;
    const width = 800;
    const height = 240;

    const coords = points.map((p, idx) => {
      const x =
        points.length === 1 ? width : (idx / (points.length - 1)) * width;
      const ratio = Math.min(1, Math.max(0, p.speedBps / yCeil));
      const y = height - ratio * (height - 16) - 8;
      return { x: Number(x.toFixed(1)), y: Number(y.toFixed(1)) };
    });

    const linePath = coords
      .map((pt, i) => `${i === 0 ? 'M' : 'L'} ${pt.x},${pt.y}`)
      .join(' ');
    const areaPath = `${linePath} L ${width},${height} L 0,${height} Z`;

    const avgRatio = Math.min(1, Math.max(0, history.avgSpeedBps / yCeil));
    const avgY = Number((height - avgRatio * (height - 16) - 8).toFixed(1));
    const lastPt = coords[coords.length - 1] ?? { x: width, y: height - 8 };

    const yTicks = [1, 0.75, 0.5, 0.25, 0].map((f) =>
      formatSpeed(yCeil * f).replace('/s', ''),
    );

    return {
      linePath,
      areaPath,
      avgY,
      lastPt,
      yTicks,
    };
  }, [history.samples, history.avgSpeedBps, stats.totalSpeedBps, activeRange]);

  const hostBreakdown = downloadStore.getActiveHostSpeeds();
  const maxHostSpeed = Math.max(
    ...hostBreakdown.map((h) => h.speedBps),
    1,
  );

  const threadBars = useMemo(() => {
    const activeChunks = allTasks
      .filter((t) => t.state.status === 'downloading')
      .flatMap((t) => t.chunks);

    if (activeChunks.length === 0) {
      return Array.from({ length: 4 }, (_, i) => ({
        label: `T${i + 1}`,
        pct: 0,
        bytesLabel: '0 B',
      }));
    }

    return activeChunks.slice(0, 8).map((chunk, idx) => {
      const span = Math.max(1, chunk.end_byte - chunk.start_byte + 1);
      const pct = chunk.completed
        ? 100
        : Math.min(100, Math.round((chunk.downloaded_bytes / span) * 100));
      return {
        label: `T${idx + 1}`,
        pct,
        bytesLabel: formatBytes(chunk.downloaded_bytes),
      };
    });
  }, [allTasks]);

  return (
    <div className="flex-1 min-h-0 flex flex-col overflow-y-auto">
      {/* Top Header */}
      <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-md shrink-0">
        <div className="flex items-center gap-gutter-md">
          <h1 className="font-headline text-headline-lg text-dark-on-surface">
            İndirme Hızı Grafikleri
          </h1>
          <span
            role="status"
            className="inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border border-accent text-accent bg-dark-surface-container-low font-mono uppercase"
          >
            <span className="w-1.5 h-1.5 rounded-full bg-accent" />
            <span className="font-mono text-label-sm">Canlı</span>
          </span>
        </div>

        {/* Time Range Selector */}
        <div
          role="tablist"
          aria-label="Zaman aralığı"
          className="inline-flex items-center p-1 rounded border border-dark-outline-variant bg-dark-surface-container-lowest gap-1"
        >
          {TIME_RANGES.map((item) => {
            const selected = range === item.id;
            return (
              <button
                key={item.id}
                type="button"
                role="tab"
                aria-selected={selected}
                onClick={() => setRange(item.id)}
                className={`px-gutter-sm py-1 rounded font-mono text-label-sm uppercase transition-colors duration-state-change ease-state-change ${
                  selected
                    ? 'bg-accent text-on-accent'
                    : 'text-dark-on-surface-variant hover:text-dark-on-surface'
                }`}
              >
                {item.label}
              </button>
            );
          })}
        </div>
      </header>

      {/* Content */}
      <div className="p-gutter-lg flex flex-col gap-gutter-lg max-w-6xl w-full mx-auto">
        {/* Top 4 Telemetry Cards */}
        <section
          aria-label="Hız metrikleri"
          className="grid grid-cols-1 sm:grid-cols-2 lg:grid-cols-4 gap-gutter-md items-stretch"
        >
          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-xs">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Anlık Hız
              </h2>
              <Icon name="speed" className="w-4 h-4 text-accent" />
            </header>
            <p className="font-headline text-headline-lg text-accent tabular-nums">
              {formatSpeed(stats.totalSpeedBps)}
            </p>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              {formatMbps(stats.totalSpeedBps)}
            </span>
          </article>

          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-xs">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Zirve Hız
              </h2>
              <Icon
                name="trending_up"
                className="w-4 h-4 text-dark-on-surface-variant"
              />
            </header>
            <p className="font-headline text-headline-lg text-dark-on-surface tabular-nums">
              {formatSpeed(history.peakSpeedBps)}
            </p>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              {formatMbps(history.peakSpeedBps)}
            </span>
          </article>

          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-xs">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Ortalama Hız
              </h2>
              <Icon
                name="show_chart"
                className="w-4 h-4 text-dark-on-surface-variant"
              />
            </header>
            <p className="font-headline text-headline-lg text-dark-on-surface tabular-nums">
              {formatSpeed(history.avgSpeedBps)}
            </p>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              {stats.downloadingCount > 0 ? 'Kararlı akış' : 'Beklemede'}
            </span>
          </article>

          <article className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col justify-between gap-gutter-xs">
            <header className="flex items-center justify-between gap-gutter-sm">
              <h2 className="font-mono text-label-sm uppercase text-dark-on-surface-variant">
                Oturum Verisi
              </h2>
              <Icon
                name="database"
                className="w-4 h-4 text-dark-on-surface-variant"
              />
            </header>
            <p className="font-headline text-headline-lg text-dark-on-surface tabular-nums">
              {formatBytes(history.sessionDownloadedBytes)}
            </p>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant">
              Bu oturumda aktarılan
            </span>
          </article>
        </section>

        {/* Primary Bandwidth & Speed Graph */}
        <section
          aria-label="Bant genişliği zaman grafiği"
          className="p-gutter-lg rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
        >
          <div className="flex flex-wrap items-center justify-between gap-gutter-sm">
            <div className="flex flex-col gap-0.5">
              <h2 className="font-headline text-headline-sm text-dark-on-surface">
                Gerçek Zamanlı Bant Genişliği
              </h2>
              <span className="font-body text-body-sm text-dark-on-surface-variant">
                {activeRange.subtitle}
              </span>
            </div>

            <div className="flex items-center gap-gutter-md">
              <div className="flex items-center gap-gutter-xs">
                <span className="w-3 h-0.5 bg-accent inline-block" />
                <span className="font-mono text-mono-sm text-dark-on-surface">
                  Anlık Hız
                </span>
              </div>
              <div className="flex items-center gap-gutter-xs">
                <span className="w-3 h-0.5 bg-dark-secondary inline-block" />
                <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                  Ortalama
                </span>
              </div>
            </div>
          </div>

          <div className="w-full flex gap-gutter-sm items-stretch">
            <div className="flex flex-col justify-between py-2 text-right shrink-0 select-none w-16">
              {chartData.yTicks.map((tick, idx) => (
                <span
                  key={idx}
                  className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums"
                >
                  {tick}
                </span>
              ))}
            </div>

            <div className="flex-1 min-w-0 flex flex-col gap-gutter-xs">
              <div className="w-full h-64 rounded border border-dark-outline-variant bg-dark-surface-container-lowest relative overflow-hidden">
                <svg
                  viewBox="0 0 800 240"
                  preserveAspectRatio="none"
                  className="w-full h-full block"
                  role="img"
                  aria-label="İndirme hızı çizgi grafiği"
                >
                  <g
                    className="text-dark-outline-variant"
                    stroke="currentColor"
                    strokeWidth="1"
                    strokeDasharray="3 4"
                    opacity="0.6"
                  >
                    <line x1="0" y1="48" x2="800" y2="48" />
                    <line x1="0" y1="96" x2="800" y2="96" />
                    <line x1="0" y1="144" x2="800" y2="144" />
                    <line x1="0" y1="192" x2="800" y2="192" />
                  </g>

                  <path
                    className="text-accent"
                    fill="currentColor"
                    fillOpacity="0.12"
                    d={chartData.areaPath}
                  />

                  <line
                    x1="0"
                    y1={chartData.avgY}
                    x2="800"
                    y2={chartData.avgY}
                    className="text-dark-secondary"
                    stroke="currentColor"
                    strokeWidth="1.5"
                    strokeDasharray="6 5"
                  />

                  <path
                    className="text-accent"
                    fill="none"
                    stroke="currentColor"
                    strokeWidth="2.5"
                    strokeLinejoin="round"
                    d={chartData.linePath}
                  />

                  <circle
                    className="text-accent"
                    cx={chartData.lastPt.x}
                    cy={chartData.lastPt.y}
                    r="4.5"
                    fill="currentColor"
                  />
                </svg>
              </div>

              <div className="flex items-center justify-between pt-1">
                {activeRange.xLabels.map((lbl, idx) => (
                  <span
                    key={idx}
                    className={`font-mono text-mono-sm tabular-nums ${
                      idx === activeRange.xLabels.length - 1
                        ? 'text-accent'
                        : 'text-dark-on-surface-variant'
                    }`}
                  >
                    {lbl}
                  </span>
                ))}
              </div>
            </div>
          </div>
        </section>

        {/* Bottom 2-Column Split: Host Distribution + Thread Load */}
        <div className="grid grid-cols-1 lg:grid-cols-2 gap-gutter-md items-stretch">
          {/* Host Speed Distribution */}
          <section
            aria-label="Sunucu bazlı hız dağılımı"
            className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
          >
            <header className="flex items-center justify-between gap-gutter-sm pb-gutter-sm border-b border-dark-outline-variant">
              <h2 className="font-headline text-headline-sm text-dark-on-surface">
                Sunucu Hız Dağılımı
              </h2>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                {hostBreakdown.length} KAYNAK
              </span>
            </header>

            {hostBreakdown.length === 0 ? (
              <p className="font-body text-body-sm text-dark-on-surface-variant py-gutter-md">
                Kuyrukta kaynak bulunmuyor. İndirme başladığında sunucu bazlı
                hız dağılımı burada gösterilir.
              </p>
            ) : (
              <div className="flex flex-col gap-gutter-md">
                {hostBreakdown.map((item) => {
                  const pct = Math.min(
                    100,
                    Math.round((item.speedBps / maxHostSpeed) * 100),
                  );
                  return (
                    <div key={item.host} className="flex flex-col gap-gutter-xs">
                      <div className="flex items-center justify-between gap-gutter-sm">
                        <span className="font-mono text-mono-sm text-dark-on-surface truncate">
                          {item.host}
                        </span>
                        <span
                          className={`font-mono text-mono-md tabular-nums ${
                            item.speedBps > 0
                              ? 'text-accent'
                              : 'text-dark-on-surface-variant'
                          }`}
                        >
                          {formatSpeed(item.speedBps)}
                        </span>
                      </div>
                      <div className="w-full h-1.5 rounded-full bg-dark-surface-container-highest overflow-hidden">
                        <div
                          className={`h-full rounded-full ${
                            item.speedBps > 0 ? 'bg-accent' : 'bg-warning'
                          }`}
                          style={{ width: `${item.speedBps > 0 ? pct : 0}%` }}
                        />
                      </div>
                    </div>
                  );
                })}
              </div>
            )}
          </section>

          {/* Parallel Thread Throughput */}
          <section
            aria-label="Parçacık kanalı yükü"
            className="h-full p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
          >
            <header className="flex items-center justify-between gap-gutter-sm pb-gutter-sm border-b border-dark-outline-variant">
              <h2 className="font-headline text-headline-sm text-dark-on-surface">
                Parçacık Kanalı Yükü ({prefs.defaultThreadsUi} Thread)
              </h2>
              <span className="font-mono text-mono-sm text-accent">
                MULTI-CHUNK · RANGE
              </span>
            </header>

            <div className="grid grid-cols-4 sm:grid-cols-8 gap-gutter-sm items-end h-32 pt-gutter-sm">
              {threadBars.map((bar) => (
                <div
                  key={bar.label}
                  className="flex flex-col items-center gap-gutter-xs h-full justify-end"
                >
                  <span className="font-mono text-[11px] text-dark-on-surface-variant tabular-nums">
                    %{bar.pct}
                  </span>
                  <div className="w-full h-20 rounded-sm bg-dark-surface-container-highest flex items-end overflow-hidden">
                    <div
                      className="w-full bg-accent transition-[height] duration-state-change"
                      style={{ height: `${bar.pct}%` }}
                    />
                  </div>
                  <span className="font-mono text-label-sm text-dark-on-surface-variant">
                    {bar.label}
                  </span>
                </div>
              ))}
            </div>
          </section>
        </div>
      </div>
    </div>
  );
};
