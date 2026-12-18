import React from 'react';
import { useStoreStats } from '../store/downloadStore';
import { Icon, type IconName } from './Icon';

export type AppView = 'queue' | 'grabber' | 'graphs' | 'archive' | 'settings';

interface NavRailProps {
  activeView: AppView;
  onSelectView: (view: AppView) => void;
}

const NAV_ITEMS: Array<{ id: AppView; label: string; icon: IconName }> = [
  { id: 'queue', label: 'Kuyruk', icon: 'download' },
  { id: 'grabber', label: 'Yakalayıcı', icon: 'link' },
  { id: 'graphs', label: 'Grafikler', icon: 'show_chart' },
  { id: 'archive', label: 'Arşiv', icon: 'folder_zip' },
  { id: 'settings', label: 'Ayarlar', icon: 'tune' },
];

export const NavRail: React.FC<NavRailProps> = ({
  activeView,
  onSelectView,
}) => {
  const stats = useStoreStats();

  const dotClass =
    stats.wsStatus === 'connected'
      ? 'bg-accent'
      : stats.wsStatus === 'connecting'
        ? 'bg-warning'
        : 'bg-dark-error';

  const statusText =
    stats.wsStatus === 'connected'
      ? 'CANLI'
      : stats.wsStatus === 'connecting'
        ? 'BAĞL.'
        : 'KOPUK';

  return (
    <aside
      aria-label="Ana gezinme"
      className="w-full lg:w-24 shrink-0 bg-dark-surface-container-lowest border-b lg:border-b-0 lg:border-r border-dark-outline-variant flex lg:flex-col items-center justify-between px-gutter-md py-gutter-sm lg:py-gutter-lg lg:px-gutter-sm"
    >
      {/* Brand Mark */}
      <button
        type="button"
        onClick={() => onSelectView('queue')}
        className="flex lg:flex-col items-center gap-gutter-sm focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent rounded"
      >
        <img
          src="/vortex-icon.png"
          alt="Vortex"
          className="w-11 h-11 rounded-lg object-contain select-none"
        />
        <span className="font-mono text-label-sm uppercase text-dark-on-surface tracking-wider">
          VORTEX
        </span>
      </button>

      {/* Navigation Rail Items */}
      <nav className="flex lg:flex-col items-center gap-gutter-xs lg:gap-gutter-sm lg:w-full">
        {NAV_ITEMS.map((item) => {
          const active = activeView === item.id;
          return (
            <button
              key={item.id}
              type="button"
              aria-current={active ? 'page' : undefined}
              onClick={() => onSelectView(item.id)}
              className={`relative flex flex-col items-center justify-center gap-1 px-gutter-sm lg:w-full py-gutter-sm rounded border transition-colors duration-state-change ease-state-change focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent ${
                active
                  ? 'bg-dark-surface-container text-accent border-dark-outline-variant'
                  : 'border-transparent text-dark-on-surface-variant hover:text-dark-on-surface hover:bg-dark-surface-container-low'
              }`}
            >
              <Icon name={item.icon} className="w-[18px] h-[18px]" />
              <span className="font-mono text-[11px] leading-4 font-bold">
                {item.label}
              </span>
            </button>
          );
        })}
      </nav>

      {/* Connection Status HUD Dot */}
      <div
        className="hidden lg:flex flex-col items-center gap-gutter-xs"
        title={`Daemon WebSocket: ${statusText}`}
      >
        <span
          role="status"
          aria-label={`Bağlantı durumu: ${statusText}`}
          className={`inline-block w-2.5 h-2.5 rounded-full ${dotClass}`}
        />
        <span className="font-mono text-[11px] text-dark-on-surface-variant">
          {statusText}
        </span>
      </div>
    </aside>
  );
};
