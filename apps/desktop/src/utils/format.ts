import type { TaskState, TaskStatusKey } from '../types/vortex';

export function formatBytes(bytes: number | null | undefined): string {
  if (bytes === null || bytes === undefined || !Number.isFinite(bytes)) {
    return '—';
  }
  if (bytes <= 0) return '0 B';
  const units = ['B', 'KB', 'MB', 'GB', 'TB'];
  const exp = Math.min(
    Math.floor(Math.log(bytes) / Math.log(1024)),
    units.length - 1,
  );
  const value = bytes / Math.pow(1024, exp);
  const decimals = exp === 0 ? 0 : value >= 100 ? 0 : value >= 10 ? 1 : 2;
  return `${value.toFixed(decimals)} ${units[exp]}`;
}

export function formatSpeed(bytesPerSec: number | null | undefined): string {
  if (!bytesPerSec || bytesPerSec <= 0 || !Number.isFinite(bytesPerSec)) {
    return '0 B/s';
  }
  return `${formatBytes(bytesPerSec)}/s`;
}

export function formatMbps(bytesPerSec: number | null | undefined): string {
  if (!bytesPerSec || bytesPerSec <= 0 || !Number.isFinite(bytesPerSec)) {
    return '0.0 Mbps';
  }
  const mbps = (bytesPerSec * 8) / 1_000_000;
  return `${mbps.toFixed(1)} Mbps`;
}

export function formatEta(
  remainingBytes: number,
  speedBps: number,
): string {
  if (
    !Number.isFinite(remainingBytes) ||
    remainingBytes <= 0 ||
    !Number.isFinite(speedBps) ||
    speedBps <= 0
  ) {
    return '--:--';
  }
  const totalSec = Math.ceil(remainingBytes / speedBps);
  const hours = Math.floor(totalSec / 3600);
  const mins = Math.floor((totalSec % 3600) / 60);
  const secs = totalSec % 60;
  const pad = (n: number) => String(n).padStart(2, '0');
  if (hours > 0) {
    return `${pad(hours)}:${pad(mins)}:${pad(secs)}`;
  }
  return `${pad(mins)}:${pad(secs)}`;
}

export function formatRelativeTime(iso: string): string {
  const date = new Date(iso);
  if (Number.isNaN(date.getTime())) return iso;
  const diffSec = Math.max(0, Math.floor((Date.now() - date.getTime()) / 1000));
  if (diffSec < 60) return 'Az önce';
  if (diffSec < 3600) return `${Math.floor(diffSec / 60)} dk önce`;
  const hh = String(date.getHours()).padStart(2, '0');
  const mm = String(date.getMinutes()).padStart(2, '0');
  if (diffSec < 86_400) return `Bugün, ${hh}:${mm}`;
  return `${date.toLocaleDateString('tr-TR', { day: '2-digit', month: 'short' })}, ${hh}:${mm}`;
}

export function categorizeFile(
  fileName: string,
): 'archive' | 'iso' | 'media' | 'other' {
  const lower = fileName.toLowerCase();
  if (
    lower.endsWith('.zip') ||
    lower.endsWith('.7z') ||
    lower.endsWith('.rar') ||
    lower.endsWith('.tar') ||
    lower.endsWith('.gz') ||
    lower.endsWith('.zst') ||
    lower.endsWith('.xz') ||
    /\.part\d+\.rar$/i.test(lower) ||
    /\.(7z|zip)\.\d{3}$/i.test(lower)
  ) {
    return 'archive';
  }
  if (
    lower.endsWith('.iso') ||
    lower.endsWith('.img') ||
    lower.endsWith('.dmg') ||
    lower.endsWith('.exe') ||
    lower.endsWith('.msi') ||
    lower.endsWith('.run') ||
    lower.endsWith('.deb')
  ) {
    return 'iso';
  }
  if (
    lower.endsWith('.mp4') ||
    lower.endsWith('.mkv') ||
    lower.endsWith('.mov') ||
    lower.endsWith('.avi') ||
    lower.endsWith('.flac') ||
    lower.endsWith('.mp3') ||
    lower.endsWith('.wav')
  ) {
    return 'media';
  }
  return 'other';
}

export function formatProgressPercent(
  downloaded: number,
  total: number | null,
  status: TaskStatusKey,
): number {
  if (status === 'completed') return 100;
  if (!total || total <= 0) return 0;
  return Math.min(100, Math.max(0, (downloaded / total) * 100));
}

export function extractUrlsFromText(raw: string): string[] {
  const matches = raw.match(/https?:\/\/[^\s<>"'`]+/gi) ?? [];
  const unique: string[] = [];
  const seen = new Set<string>();
  for (const candidate of matches) {
    const cleaned = candidate.trim();
    if (cleaned && !seen.has(cleaned)) {
      seen.add(cleaned);
      unique.push(cleaned);
    }
  }
  return unique;
}

export function extractHost(rawUrl: string): string {
  try {
    return new URL(rawUrl).hostname || rawUrl;
  } catch {
    return rawUrl;
  }
}

export function extractFileNameFromUrl(rawUrl: string): string {
  try {
    const parsed = new URL(rawUrl);
    const segments = parsed.pathname.split('/').filter(Boolean);
    if (segments.length > 0) {
      return decodeURIComponent(segments[segments.length - 1]);
    }
    return parsed.hostname;
  } catch {
    return rawUrl;
  }
}

export const STATUS_LABELS: Record<TaskStatusKey, string> = {
  pending: 'Bekliyor',
  resolving: 'Çözümleniyor',
  queued: 'Sırada',
  downloading: 'İndiriliyor',
  paused: 'Duraklatıldı',
  verifying: 'Doğrulanıyor',
  extracting: 'Çıkarılıyor',
  completed: 'Tamamlandı',
  failed: 'Başarısız',
  cancelled: 'İptal',
};

export function formatTaskStateLabel(state: TaskState): string {
  return STATUS_LABELS[state.status] ?? state.status;
}

export function isActiveStatus(status: TaskStatusKey): boolean {
  return (
    status === 'downloading' ||
    status === 'resolving' ||
    status === 'queued' ||
    status === 'verifying' ||
    status === 'extracting'
  );
}

export function canPauseStatus(status: TaskStatusKey): boolean {
  return (
    status === 'downloading' ||
    status === 'queued' ||
    status === 'pending' ||
    status === 'resolving'
  );
}

export function canResumeStatus(status: TaskStatusKey): boolean {
  return status === 'paused' || status === 'failed' || status === 'cancelled';
}
