import React from 'react';

export type IconName =
  | 'bolt'
  | 'download'
  | 'link'
  | 'link_off'
  | 'folder_zip'
  | 'tune'
  | 'folder'
  | 'folder_open'
  | 'speed'
  | 'layers'
  | 'schedule'
  | 'album'
  | 'deployed_code'
  | 'movie'
  | 'movie_edit'
  | 'check_circle'
  | 'task_alt'
  | 'pause'
  | 'play_arrow'
  | 'delete'
  | 'close'
  | 'content_paste'
  | 'trending_up'
  | 'show_chart'
  | 'database'
  | 'radar'
  | 'hard_drive'
  | 'unarchive'
  | 'shield'
  | 'search'
  | 'verified_user'
  | 'content_copy'
  | 'terminal'
  | 'graphic_eq'
  | 'check'
  | 'refresh'
  | 'plus'
  | 'error';

interface IconProps {
  name: IconName;
  className?: string;
}

export const Icon: React.FC<IconProps> = ({ name, className = 'w-5 h-5' }) => {
  const common = {
    viewBox: '0 0 24 24',
    fill: 'none',
    stroke: 'currentColor',
    strokeWidth: 1.8,
    strokeLinecap: 'round' as const,
    strokeLinejoin: 'round' as const,
    className: `inline-block shrink-0 ${className}`,
    'aria-hidden': true as const,
  };

  switch (name) {
    case 'bolt':
      return (
        <svg {...common}>
          <path d="M13 2L4 14h7l-1 8 9-12h-7l1-8z" fill="currentColor" stroke="none" />
        </svg>
      );
    case 'download':
      return (
        <svg {...common}>
          <path d="M12 3v12m0 0l-4-4m4 4l4-4" />
          <path d="M4 17v2a2 2 0 002 2h12a2 2 0 002-2v-2" />
        </svg>
      );
    case 'link':
      return (
        <svg {...common}>
          <path d="M10 13a5 5 0 007.54.54l3-3a5 5 0 00-7.07-7.07l-1.72 1.71" />
          <path d="M14 11a5 5 0 00-7.54-.54l-3 3a5 5 0 007.07 7.07l1.71-1.71" />
        </svg>
      );
    case 'link_off':
      return (
        <svg {...common}>
          <path d="M9 17H7A5 5 0 017 7h2m6 0h2a5 5 0 013.5 8.5M3 3l18 18" />
        </svg>
      );
    case 'folder_zip':
      return (
        <svg {...common}>
          <path d="M3 7a2 2 0 012-2h4l2 2h8a2 2 0 012 2v8a2 2 0 01-2 2H5a2 2 0 01-2-2V7z" />
          <path d="M12 9v8m-1.5-6h3m-3 3h3" />
        </svg>
      );
    case 'tune':
      return (
        <svg {...common}>
          <path d="M4 6h16M4 12h16M4 18h16" />
          <circle cx="8" cy="6" r="2" fill="currentColor" />
          <circle cx="16" cy="12" r="2" fill="currentColor" />
          <circle cx="10" cy="18" r="2" fill="currentColor" />
        </svg>
      );
    case 'folder':
    case 'folder_open':
      return (
        <svg {...common}>
          <path d="M3 7a2 2 0 012-2h4l2 2h8a2 2 0 012 2v8a2 2 0 01-2 2H5a2 2 0 01-2-2V7z" />
          {name === 'folder_open' && <path d="M3 11h18" />}
        </svg>
      );
    case 'speed':
      return (
        <svg {...common}>
          <path d="M12 14l4-4" />
          <path d="M3.34 19a10 10 0 1117.32 0" />
          <circle cx="12" cy="14" r="1.5" fill="currentColor" />
        </svg>
      );
    case 'layers':
      return (
        <svg {...common}>
          <path d="M12 2L2 7l10 5 10-5-10-5z" />
          <path d="M2 12l10 5 10-5M2 17l10 5 10-5" />
        </svg>
      );
    case 'schedule':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="9" />
          <path d="M12 7v5l3 2" />
        </svg>
      );
    case 'album':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="9" />
          <circle cx="12" cy="12" r="2.5" />
        </svg>
      );
    case 'deployed_code':
      return (
        <svg {...common}>
          <path d="M12 2l8.5 5v10L12 22l-8.5-5V7L12 2z" />
          <path d="M12 22V12m0 0l8.5-5M12 12L3.5 7" />
        </svg>
      );
    case 'movie':
    case 'movie_edit':
      return (
        <svg {...common}>
          <rect x="3" y="5" width="18" height="14" rx="2" />
          <path d="M7 5v14M17 5v14M3 10h4M17 10h4M3 14h4M17 14h4" />
        </svg>
      );
    case 'check_circle':
    case 'task_alt':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="9" />
          <path d="M8.5 12.5l2.5 2.5 4.5-5" />
        </svg>
      );
    case 'pause':
      return (
        <svg {...common}>
          <rect x="6" y="5" width="4" height="14" rx="1" fill="currentColor" stroke="none" />
          <rect x="14" y="5" width="4" height="14" rx="1" fill="currentColor" stroke="none" />
        </svg>
      );
    case 'play_arrow':
      return (
        <svg {...common}>
          <path d="M7 5v14l11-7-11-7z" fill="currentColor" stroke="none" />
        </svg>
      );
    case 'delete':
      return (
        <svg {...common}>
          <path d="M4 7h16M9 7V4h6v3M6 7l1 13h10l1-13" />
        </svg>
      );
    case 'close':
      return (
        <svg {...common}>
          <path d="M6 6l12 12M18 6L6 18" />
        </svg>
      );
    case 'content_paste':
      return (
        <svg {...common}>
          <rect x="5" y="4" width="14" height="17" rx="2" />
          <path d="M9 4V2h6v2" />
        </svg>
      );
    case 'trending_up':
      return (
        <svg {...common}>
          <path d="M3 17l6-6 4 4 8-8" />
          <path d="M15 7h6v6" />
        </svg>
      );
    case 'show_chart':
      return (
        <svg {...common}>
          <path d="M3 16l5-5 4 4 9-9" />
        </svg>
      );
    case 'database':
      return (
        <svg {...common}>
          <ellipse cx="12" cy="5" rx="8" ry="3" />
          <path d="M4 5v14c0 1.66 3.58 3 8 3s8-1.34 8-3V5" />
          <path d="M4 12c0 1.66 3.58 3 8 3s8-1.34 8-3" />
        </svg>
      );
    case 'radar':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="9" />
          <circle cx="12" cy="12" r="4.5" />
          <path d="M12 12l6-6" />
        </svg>
      );
    case 'hard_drive':
      return (
        <svg {...common}>
          <rect x="3" y="5" width="18" height="14" rx="2" />
          <path d="M3 14h18" />
          <circle cx="17" cy="16.5" r="0.8" fill="currentColor" />
        </svg>
      );
    case 'unarchive':
      return (
        <svg {...common}>
          <rect x="3" y="4" width="18" height="4" rx="1" />
          <path d="M5 8v11a2 2 0 002 2h10a2 2 0 002-2V8" />
          <path d="M12 17v-6m0 0l-3 3m3-3l3 3" />
        </svg>
      );
    case 'shield':
    case 'verified_user':
      return (
        <svg {...common}>
          <path d="M12 2l8 3v6c0 5.25-3.4 9.74-8 11-4.6-1.26-8-5.75-8-11V5l8-3z" />
          {name === 'verified_user' && <path d="M9 12l2 2 4-4" />}
        </svg>
      );
    case 'search':
      return (
        <svg {...common}>
          <circle cx="11" cy="11" r="7" />
          <path d="M20 20l-4-4" />
        </svg>
      );
    case 'content_copy':
      return (
        <svg {...common}>
          <rect x="9" y="9" width="11" height="11" rx="2" />
          <path d="M5 15H4a2 2 0 01-2-2V4a2 2 0 012-2h9a2 2 0 012 2v1" />
        </svg>
      );
    case 'terminal':
      return (
        <svg {...common}>
          <rect x="3" y="4" width="18" height="16" rx="2" />
          <path d="M7 9l3 3-3 3M13 15h4" />
        </svg>
      );
    case 'graphic_eq':
      return (
        <svg {...common}>
          <path d="M4 10v4M8 7v10M12 4v16M16 7v10M20 10v4" />
        </svg>
      );
    case 'check':
      return (
        <svg {...common}>
          <path d="M5 12l5 5 9-9" />
        </svg>
      );
    case 'refresh':
      return (
        <svg {...common}>
          <path d="M20 11a8 8 0 10-2 5.3M20 4v7h-7" />
        </svg>
      );
    case 'plus':
      return (
        <svg {...common}>
          <path d="M12 5v14M5 12h14" />
        </svg>
      );
    case 'error':
      return (
        <svg {...common}>
          <circle cx="12" cy="12" r="9" />
          <path d="M12 8v5M12 16h.01" />
        </svg>
      );
  }
};

export function iconNameForFile(fileName: string): IconName {
  const lower = fileName.toLowerCase();
  if (
    lower.endsWith('.iso') ||
    lower.endsWith('.img') ||
    lower.endsWith('.dmg')
  ) {
    return 'album';
  }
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
    return 'folder_zip';
  }
  if (
    lower.endsWith('.mp4') ||
    lower.endsWith('.mkv') ||
    lower.endsWith('.mov') ||
    lower.endsWith('.avi') ||
    lower.endsWith('.webm')
  ) {
    return 'movie';
  }
  if (
    lower.endsWith('.flac') ||
    lower.endsWith('.mp3') ||
    lower.endsWith('.wav') ||
    lower.endsWith('.ogg')
  ) {
    return 'graphic_eq';
  }
  if (
    lower.endsWith('.exe') ||
    lower.endsWith('.msi') ||
    lower.endsWith('.run') ||
    lower.endsWith('.sh') ||
    lower.endsWith('.deb') ||
    lower.endsWith('.appimage')
  ) {
    return 'terminal';
  }
  return 'deployed_code';
}
