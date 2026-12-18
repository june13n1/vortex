import React, { useMemo, useState } from 'react';
import {
  downloadStore,
  useAppPreferences,
  useLinkGrabber,
} from '../store/downloadStore';
import type { LinkGrabberItem } from '../types/vortex';
import {
  extractFileNameFromUrl,
  extractHost,
  formatBytes,
} from '../utils/format';
import { Icon, iconNameForFile } from './Icon';

interface LinkGrabberViewProps {
  onQueuedSuccess: () => void;
}

function describePluginResult(item: LinkGrabberItem): {
  title: string;
  host: string;
  sizeText: string;
  badge: string;
  online: boolean;
  bytes: number;
  detail: string;
} {
  const host = extractHost(item.url);

  if (item.error) {
    return {
      title: extractFileNameFromUrl(item.url),
      host,
      sizeText: '—',
      badge: 'Çevrimdışı',
      online: false,
      bytes: 0,
      detail: item.error,
    };
  }

  const res = item.result;
  if (!res) {
    return {
      title: extractFileNameFromUrl(item.url),
      host,
      sizeText: 'Doğrudan URL',
      badge: 'Çevrimiçi',
      online: true,
      bytes: 0,
      detail: 'Doğrudan indirme kuyruğuna eklenebilir',
    };
  }

  switch (res.kind) {
    case 'direct_download': {
      const title =
        res.data.file_name || extractFileNameFromUrl(res.data.direct_url);
      const sizeBytes = res.data.file_size ?? 0;
      return {
        title,
        host: extractHost(res.data.direct_url),
        sizeText: formatBytes(res.data.file_size),
        badge: 'Çevrimiçi',
        online: true,
        bytes: sizeBytes,
        detail: res.data.resumable ? 'Çok parçalı (Resume)' : 'Tek parça',
      };
    }
    case 'link_collection':
      return {
        title: res.data.package_name || 'Bağlantı Koleksiyonu',
        host,
        sizeText: `${res.data.urls.length} bağlantı`,
        badge: 'Koleksiyon',
        online: true,
        bytes: 0,
        detail: `${res.data.urls.length} alt dosya yakalandı`,
      };
    case 'wait_required':
      return {
        title: extractFileNameFromUrl(item.url),
        host,
        sizeText: `${res.data.wait_seconds}s bekleme`,
        badge: 'Bekleme',
        online: true,
        bytes: 0,
        detail: res.data.reason || 'Sunucu bekleme süresi istiyor',
      };
    case 'requires_auth':
      return {
        title: extractFileNameFromUrl(item.url),
        host,
        sizeText: res.data.provider,
        badge: 'Yetki Gerekli',
        online: false,
        bytes: 0,
        detail: `Sağlayıcı hesabı gerekli: ${res.data.provider}`,
      };
    case 'captcha_required':
      return {
        title: extractFileNameFromUrl(item.url),
        host,
        sizeText: res.data.challenge_type,
        badge: 'Captcha',
        online: false,
        bytes: 0,
        detail: `Doğrulama tipi: ${res.data.challenge_type}`,
      };
    case 'unavailable':
      return {
        title: extractFileNameFromUrl(item.url),
        host,
        sizeText: 'Erişilemiyor',
        badge: 'Çevrimdışı',
        online: false,
        bytes: 0,
        detail: res.data.reason,
      };
  }
}

export const LinkGrabberView: React.FC<LinkGrabberViewProps> = ({
  onQueuedSuccess,
}) => {
  const { items, analyzing, error } = useLinkGrabber();
  const prefs = useAppPreferences();

  const [rawUrls, setRawUrls] = useState('');
  const [queuing, setQueuing] = useState(false);

  const selectedCount = useMemo(
    () => items.filter((item) => item.selected && !item.added).length,
    [items],
  );

  const summary = useMemo(() => {
    let onlineCount = 0;
    let offlineCount = 0;
    let totalBytes = 0;
    for (const item of items) {
      const info = describePluginResult(item);
      if (info.online) onlineCount += 1;
      else offlineCount += 1;
      totalBytes += info.bytes;
    }
    return { onlineCount, offlineCount, totalBytes };
  }, [items]);

  const allPendingSelected = useMemo(() => {
    const pending = items.filter((item) => !item.added);
    return pending.length > 0 && pending.every((item) => item.selected);
  }, [items]);

  const handleAnalyze = async () => {
    await downloadStore.analyzeUrls(rawUrls);
  };

  const handlePasteClipboard = async () => {
    try {
      const text = await navigator.clipboard.readText();
      if (text.trim()) {
        setRawUrls(text.trim());
      }
    } catch {
      // Clipboard API may require user gesture/permission
    }
  };

  const handleStartSelected = async () => {
    if (selectedCount === 0) return;
    setQueuing(true);
    try {
      const added = await downloadStore.addSelectedLinkGrabberItems(
        prefs.defaultDestDir,
      );
      if (added > 0) {
        onQueuedSuccess();
      }
    } finally {
      setQueuing(false);
    }
  };

  return (
    <div className="flex-1 min-h-0 flex flex-col overflow-y-auto">
      {/* Top Header */}
      <header className="px-gutter-lg py-gutter-md border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-md shrink-0">
        <div className="flex items-center gap-gutter-md">
          <h1 className="font-headline text-headline-lg text-dark-on-surface">
            Bağlantı Yakalayıcı
          </h1>
          <span
            role="status"
            className="inline-flex items-center justify-center px-gutter-sm py-0.5 rounded-full bg-accent text-on-accent font-mono text-label-sm tabular-nums"
          >
            {items.length}
          </span>
        </div>

        <div className="flex flex-wrap items-center gap-gutter-sm">
          <button
            type="button"
            disabled={analyzing || (items.length === 0 && rawUrls.length === 0)}
            onClick={() => {
              setRawUrls('');
              downloadStore.clearLinkGrabber();
            }}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-surface-container-high disabled:opacity-40"
          >
            <span>Listeyi temizle</span>
          </button>

          <button
            type="button"
            disabled={selectedCount === 0 || queuing}
            onClick={() => void handleStartSelected()}
            className="inline-flex items-center justify-center gap-gutter-sm px-gutter-lg py-gutter-sm rounded bg-accent text-on-accent font-body text-label-lg font-medium transition-colors duration-state-change ease-state-change hover:bg-dark-primary disabled:opacity-40"
          >
            <Icon name="bolt" className="w-4 h-4" />
            <span>
              {queuing
                ? 'Başlatılıyor...'
                : `Seçilenleri başlat (${selectedCount})`}
            </span>
          </button>
        </div>
      </header>

      {/* Content */}
      <div className="p-gutter-lg flex flex-col gap-gutter-lg max-w-6xl w-full mx-auto">
        {/* Clipboard & Batch URL Scanner Card */}
        <section
          aria-label="Pano ve bağlantı tarayıcı"
          className="p-gutter-md rounded-md border border-dark-outline-variant bg-dark-surface-container-low flex flex-col gap-gutter-md"
        >
          <div className="flex flex-col sm:flex-row sm:items-center justify-between gap-gutter-md">
            <div className="flex items-center gap-gutter-md">
              <div className="w-10 h-10 rounded border border-accent bg-dark-surface-container-lowest flex items-center justify-center shrink-0 text-accent">
                <Icon name="radar" className="w-5 h-5" />
              </div>
              <div className="flex flex-col gap-0.5">
                <span className="font-body text-title-md text-dark-on-surface">
                  Pano İzleyici Aktif
                </span>
                <span className="font-body text-body-sm text-dark-on-surface-variant">
                  Yapıştırılan bağlantılar eklenti sandbox’ı ile taranır, dosya
                  adı ve çevrimiçi durumu doğrulanır.
                </span>
              </div>
            </div>

            <div className="flex items-center gap-gutter-sm shrink-0">
              <button
                type="button"
                onClick={() => void handlePasteClipboard()}
                className="inline-flex items-center justify-center gap-gutter-xs px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container text-dark-on-surface font-body text-label-lg font-medium hover:border-accent hover:text-accent transition-colors duration-state-change"
              >
                <Icon name="content_paste" className="w-4 h-4" />
                <span>Yapıştır</span>
              </button>

              <button
                type="button"
                disabled={analyzing || rawUrls.trim().length === 0}
                onClick={() => void handleAnalyze()}
                className="inline-flex items-center justify-center gap-gutter-xs px-gutter-md py-gutter-sm rounded border border-accent bg-dark-surface-container text-accent font-body text-label-lg font-medium hover:bg-accent hover:text-on-accent transition-colors duration-state-change disabled:opacity-40"
              >
                <span>{analyzing ? 'Taranıyor...' : 'Bağlantı tara'}</span>
              </button>
            </div>
          </div>

          <textarea
            id="lg-textarea"
            rows={4}
            value={rawUrls}
            onChange={(e) => setRawUrls(e.target.value)}
            disabled={analyzing}
            placeholder={
              'Her satıra bir bağlantı yapıştırın:\nhttps://example.com/archive.part1.rar\nhttps://example.com/archive.part2.rar'
            }
            className="w-full px-gutter-md py-gutter-sm rounded border border-dark-outline-variant bg-dark-surface-container-lowest font-mono text-mono-sm text-dark-on-surface placeholder:text-dark-on-surface-variant focus:border-accent focus:ring-1 focus:ring-accent focus:outline-none resize-y"
          />
        </section>

        {error && (
          <div
            role="alert"
            className="px-gutter-md py-gutter-sm rounded-md border border-dark-error bg-dark-error-container/40 text-dark-error font-body text-body-sm"
          >
            {error}
          </div>
        )}

        {/* Captured Packages List */}
        <section
          aria-label="Yakalanan paketler"
          className="rounded-md border border-dark-outline-variant bg-dark-surface-container-low overflow-hidden"
        >
          <div className="px-gutter-md py-gutter-sm border-b border-dark-outline-variant flex flex-wrap items-center justify-between gap-gutter-sm bg-dark-surface-container-lowest">
            <div className="flex items-center gap-gutter-md">
              <label className="inline-flex items-center gap-gutter-sm cursor-pointer">
                <input
                  type="checkbox"
                  checked={allPendingSelected}
                  disabled={items.length === 0}
                  onChange={(e) =>
                    downloadStore.setAllLinkGrabberSelected(e.target.checked)
                  }
                  className="w-4 h-4 accent-[#00E5FF]"
                />
                <span className="font-headline text-headline-sm text-dark-on-surface">
                  Yakalanan Bağlantılar
                </span>
              </label>

              {summary.totalBytes > 0 && (
                <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                  TOPLAM {formatBytes(summary.totalBytes)}
                </span>
              )}
            </div>

            <span className="font-mono text-mono-sm text-success">
              {summary.onlineCount} ÇEVRİMİÇİ · {summary.offlineCount} ÇEVRİMDIŞI
            </span>
          </div>

          {items.length === 0 ? (
            <div className="p-gutter-xl text-center flex flex-col items-center gap-gutter-xs">
              <Icon name="radar" className="w-8 h-8 text-dark-outline mb-1" />
              <div className="font-headline text-headline-sm text-dark-on-surface">
                Henüz yakalanan bağlantı yok
              </div>
              <p className="font-body text-body-sm text-dark-on-surface-variant">
                Yukarıdaki alana bağlantıları yapıştırıp “Bağlantı tara”
                butonuna tıklayın.
              </p>
            </div>
          ) : (
            <div className="divide-y divide-dark-outline-variant">
              {items.map((item) => {
                const info = describePluginResult(item);
                const badgeClass = item.added
                  ? 'border-accent text-accent'
                  : info.online
                    ? 'border-success text-success'
                    : 'border-dark-error text-dark-error';
                const dotClass = item.added
                  ? 'bg-accent'
                  : info.online
                    ? 'bg-success'
                    : 'bg-dark-error';

                return (
                  <label
                    key={item.id}
                    className={`p-gutter-md flex flex-col md:flex-row md:items-center justify-between gap-gutter-md hover:bg-dark-surface-container transition-colors duration-state-change cursor-pointer ${
                      item.added ? 'opacity-65' : ''
                    }`}
                  >
                    <div className="flex items-center gap-gutter-md min-w-0 flex-1">
                      <input
                        type="checkbox"
                        checked={item.selected}
                        disabled={item.added}
                        onChange={() =>
                          downloadStore.toggleLinkGrabberItem(item.id)
                        }
                        className="w-4 h-4 accent-[#00E5FF] shrink-0"
                      />
                      <div
                        className={`w-9 h-9 rounded border border-dark-outline-variant bg-dark-surface-container-lowest flex items-center justify-center shrink-0 ${
                          info.online ? 'text-accent' : 'text-dark-error'
                        }`}
                      >
                        <Icon
                          name={
                            info.online
                              ? iconNameForFile(info.title)
                              : 'link_off'
                          }
                          className="w-4 h-4"
                        />
                      </div>
                      <div className="min-w-0 flex flex-col gap-0.5">
                        <span
                          className={`font-body text-title-md break-all ${
                            info.online
                              ? 'text-dark-on-surface'
                              : 'text-dark-on-surface-variant'
                          }`}
                        >
                          {info.title}
                        </span>
                        <div className="flex flex-wrap items-center gap-gutter-md">
                          <span className="font-mono text-mono-sm text-dark-on-surface-variant">
                            {info.host}
                          </span>
                          <span className="font-mono text-mono-sm text-dark-on-surface-variant tabular-nums">
                            {info.sizeText}
                          </span>
                          <span
                            className={`font-mono text-mono-sm ${
                              info.online
                                ? 'text-dark-on-surface-variant'
                                : 'text-dark-error'
                            }`}
                          >
                            {info.detail}
                          </span>
                        </div>
                      </div>
                    </div>

                    <span
                      role="status"
                      className={`inline-flex items-center gap-1.5 px-gutter-sm py-0.5 rounded-full border bg-dark-surface-container-lowest font-mono uppercase shrink-0 self-start md:self-center ${badgeClass}`}
                    >
                      <span className={`w-1.5 h-1.5 rounded-full ${dotClass}`} />
                      <span className="font-mono text-label-sm">
                        {item.added ? 'Kuyruğa Eklendi' : info.badge}
                      </span>
                    </span>
                  </label>
                );
              })}
            </div>
          )}
        </section>
      </div>
    </div>
  );
};
