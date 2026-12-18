import React from 'react';
import { downloadStore, useTask, useTaskSpeed } from '../store/downloadStore';
import type { TaskId, TaskStatusKey } from '../types/vortex';
import {
  canPauseStatus,
  canResumeStatus,
  extractFileNameFromUrl,
  extractHost,
  formatBytes,
  formatEta,
  formatProgressPercent,
  formatSpeed,
  formatTaskStateLabel,
} from '../utils/format';
import { Icon, iconNameForFile } from './Icon';

interface DownloadRowProps {
  taskId: TaskId;
  offsetY: number;
  height: number;
}

function badgeStyle(status: TaskStatusKey): {
  border: string;
  text: string;
  dot: string;
  bar: string;
  iconColor: string;
} {
  switch (status) {
    case 'downloading':
    case 'extracting':
    case 'verifying':
    case 'resolving':
      return {
        border: 'border-accent',
        text: 'text-accent',
        dot: 'bg-accent',
        bar: 'bg-accent',
        iconColor: 'text-accent',
      };
    case 'completed':
      return {
        border: 'border-success',
        text: 'text-success',
        dot: 'bg-success',
        bar: 'bg-success',
        iconColor: 'text-success',
      };
    case 'paused':
    case 'queued':
    case 'pending':
      return {
        border: 'border-warning',
        text: 'text-warning',
        dot: 'bg-warning',
        bar: 'bg-warning',
        iconColor: 'text-warning',
      };
    case 'failed':
    case 'cancelled':
      return {
        border: 'border-dark-error',
        text: 'text-dark-error',
        dot: 'bg-dark-error',
        bar: 'bg-dark-error',
        iconColor: 'text-dark-error',
      };
  }
}

export const DownloadRow: React.FC<DownloadRowProps> = React.memo(
  ({ taskId, offsetY, height }) => {
    const task = useTask(taskId);
    const speedBps = useTaskSpeed(taskId);

    if (!task) {
      return null;
    }

    const status = task.state.status;
    const displayName =
      task.file_name.trim() || extractFileNameFromUrl(task.source_url);
    const host = extractHost(task.source_url);
    const percent = formatProgressPercent(
      task.downloaded_bytes,
      task.total_bytes,
      status,
    );
    const statusLabel = formatTaskStateLabel(task.state);
    const failReason =
      task.state.status === 'failed' ? task.state.detail.reason : undefined;
    const remainingBytes =
      task.total_bytes !== null
        ? Math.max(0, task.total_bytes - task.downloaded_bytes)
        : 0;
    const eta =
      status === 'downloading' ? formatEta(remainingBytes, speedBps) : null;

    const showPause = canPauseStatus(status);
    const showResume = canResumeStatus(status);
    const style = badgeStyle(status);
    const fileIcon =
      status === 'completed' ? 'check_circle' : iconNameForFile(displayName);

    return (
      <div
        role="row"
        style={{
          height: `${height}px`,
          transform: `translateY(${offsetY}px)`,
        }}
        className="absolute top-0 left-0 w-full px-gutter-md flex items-center justify-between gap-gutter-md border-b border-dark-outline-variant bg-dark-surface-container-low hover:bg-dark-surface-container transition-colors duration-state-change ease-state-change"
      >
        <div className="flex items-center gap-gutter-md min-w-0 flex-1">
          <div
            className={`w-10 h-10 rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-center shrink-0 ${style.iconColor}`}
          >
            <Icon name={fileIcon} className="w-5 h-5" />
          </div>

          <div className="min-w-0 flex-1 flex flex-col gap-1">
            <div className="flex items-center gap-gutter-sm min-w-0">
              <span
                className="font-body text-title-md text-dark-on-surface truncate"
                title={displayName}
              >
                {displayName}
              </span>

              <span
                role="status"
                title={failReason ?? statusLabel}
                className={`inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border ${style.border} ${style.text} bg-dark-surface-container-lowest font-mono uppercase shrink-0`}
              >
                <span className={`w-1.5 h-1.5 rounded-full ${style.dot}`} />
                <span className="font-mono text-[11px] leading-3 font-bold">
                  {statusLabel}
                </span>
              </span>
            </div>

            <div className="flex flex-wrap items-center gap-gutter-md min-w-0">
              <span
                className="font-mono text-mono-sm text-dark-on-surface-variant truncate max-w-[220px]"
                title={task.source_url}
              >
                {host}
              </span>
              <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                {formatBytes(task.downloaded_bytes)} /{' '}
                {formatBytes(task.total_bytes)}
              </span>
              {failReason && (
                <span
                  className="font-mono text-mono-sm text-dark-error truncate max-w-[260px]"
                  title={failReason}
                >
                  {failReason}
                </span>
              )}
            </div>

            <div className="w-full h-1.5 rounded-full bg-dark-surface-container-highest overflow-hidden">
              <div
                className={`h-full rounded-full transition-[width] duration-state-change ${style.bar}`}
                style={{ width: `${percent.toFixed(1)}%` }}
              />
            </div>
          </div>
        </div>

        <div className="flex items-center gap-gutter-lg shrink-0">
          <div className="flex flex-col items-end min-w-[104px]">
            <span
              className={`font-mono text-mono-md tabular-nums ${
                status === 'downloading'
                  ? 'text-accent'
                  : status === 'completed'
                    ? 'text-success'
                    : 'text-dark-on-surface-variant'
              }`}
            >
              {status === 'downloading'
                ? formatSpeed(speedBps)
                : status === 'completed'
                  ? '%100'
                  : '0.0 MB/s'}
            </span>
            <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
              {status === 'completed'
                ? 'Tamamlandı'
                : task.total_bytes !== null
                  ? `%${Math.round(percent)}${eta ? ` · ${eta}` : ''}`
                  : 'Boyut bekleniyor'}
            </span>
          </div>

          <div className="flex items-center gap-gutter-xs">
            {showPause && (
              <button
                type="button"
                aria-label={`Duraklat: ${displayName}`}
                title="Duraklat"
                onClick={() => void downloadStore.pauseTask(task.id)}
                className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest text-dark-on-surface transition-colors duration-state-change ease-state-change hover:border-accent hover:text-accent focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
              >
                <Icon name="pause" className="w-4 h-4" />
              </button>
            )}
            {showResume && (
              <button
                type="button"
                aria-label={`Devam ettir: ${displayName}`}
                title="Devam ettir"
                onClick={() => void downloadStore.resumeTask(task.id)}
                className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest text-dark-on-surface transition-colors duration-state-change ease-state-change hover:border-accent hover:text-accent focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
              >
                <Icon name="play_arrow" className="w-4 h-4" />
              </button>
            )}
            <button
              type="button"
              aria-label={`Sil: ${displayName}`}
              title="Sil"
              onClick={() => void downloadStore.deleteTask(task.id)}
              className="inline-flex items-center justify-center w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest text-dark-on-surface-variant transition-colors duration-state-change ease-state-change hover:border-dark-error hover:text-dark-error focus-visible:outline focus-visible:outline-2 focus-visible:outline-accent"
            >
              <Icon name="delete" className="w-4 h-4" />
            </button>
          </div>
        </div>
      </div>
    );
  },
);

DownloadRow.displayName = 'DownloadRow';
