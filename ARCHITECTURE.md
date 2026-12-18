# Vortex — Mimari ve Ajan Sınırları

Vortex, JDownloader benzeri, **yerel-öncelikli (local-first)**, hafif ve modüler bir indirme yöneticisidir. Bu doküman Cargo Workspace yapısını, `crates/core` içindeki sözleşmeleri ve paralel çalışan ajanların dokunabileceği/dokunamayacağı dizin sınırlarını tanımlar.

---

## 1. Temel Mimari Kurallar

1. **Yerel-Öncelikli (Local-First):** Tüm durum, kuyruk, parça (chunk) ilerlemesi ve eklenti bağlamı yerel disk üzerinde saklanır; dış bulut bağımlılığı yoktur.
2. **Saf Sözleşme Çekirdeği (`crates/core`):** `vortex-core` yalnızca ortak veri modellerini, domain hatalarını ve async katman trait'lerini barındırır. Hiçbir somut implementasyon (SQLite sürücüsü, HTTP istemcisi, JS/WASM motoru vb.) içermez.
3. **Tokio Async Uyumluluğu:** Tüm async trait'ler `#[async_trait::async_trait]` ile tanımlanır (`Send + Sync` güvenli future'lar) ve `tokio` ekosistemi ile doğrudan uyumludur.
4. **Hata Yönetimi Ayrımı:**
   - Kütüphane crate'lerinde (`crates/*`) tipli ve yapısal hatalar için **`thiserror`** kullanılır.
   - Uygulama crate'lerinde (`apps/*`) üst seviye hata bağlamı ve yayılımı için **`anyhow`** kullanılır.

---

## 2. Workspace Dizin Yapısı ve Bağımlılık Yönü

```text
vortex/
├── Cargo.toml                  # Workspace kök tanımı ve ortak bağımlılıklar
├── ARCHITECTURE.md             # Mimari ve ajan sınırları sözleşmesi
├── crates/
│   ├── core/                   # vortex-core: Modeller, hatalar ve trait sözleşmeleri
│   ├── db/                     # vortex-db: StorageBackend implementasyonu
│   ├── plugin-host/            # vortex-plugin-host: PluginRunner implementasyonu
│   ├── extractor/              # vortex-extractor: ArchiveExtractor implementasyonu
│   └── api/                    # vortex-api: Yerel HTTP/WebSocket/RPC API katmanı
└── apps/
    ├── daemon/                 # vortex-daemon: Arka plan indirme motoru ve orkestrasyon
    └── desktop/                # Tauri v2 masaüstü istemcisi (UI + src-tauri kabuğu)
```

Bağımlılık yönü **tek yönlüdür**:

```text
apps/daemon  ──▶ crates/api, crates/db, crates/plugin-host, crates/extractor ──▶ crates/core
apps/desktop ──▶ crates/core (ve yerel API üzerinden daemon ile haberleşir)
```

Alt katman kütüphaneleri (`db`, `plugin-host`, `extractor`, `api`) birbirine doğrudan bağımlı olmamalıdır; tüm katmanlar arası iletişim `crates/core` sözleşmeleri üzerinden kurulur.

---

## 3. `crates/core` Ortak Modeller ve Trait Sözleşmeleri

### Veri Modelleri (`crates/core/src/models.rs`)
- **`TaskState`**: `Pending`, `Resolving`, `Queued`, `Downloading`, `Paused`, `Verifying`, `Extracting`, `Completed`, `Failed { reason }`, `Cancelled`
- **`ChunkInfo`**: Parça indeksi, bayt aralığı (`start_byte`, `end_byte`), `downloaded_bytes`, `completed`, `etag`
- **`DownloadTask`**: Tekil indirme görevine ait kimlik, kaynak/çözümlenmiş URL, hedef dizin, boyut, durum, chunk listesi, başlıklar, doğrulama özeti, öncelik ve yeniden deneme sayacı
- **`Package`**: İlgili `DownloadTask` kayıtlarını gruplayan paket yapısı (`auto_extract`, `extract_password`, `task_ids`)
- **`ResolvedFile` & `PluginResult`**: Eklenti çözümleme sonuçları (`DirectDownload`, `LinkCollection`, `WaitRequired`, `RequiresAuth`, `CaptchaRequired`, `Unavailable`)
- **`PluginMetadata`, `PluginContext`, `DomainEvent`**: Eklenti tanımları, çözümleme bağlamı ve katmanlar arası olay bildirimleri

### Katmanlar Arası Trait Sözleşmeleri (`crates/core/src/traits.rs`)
- **`StorageBackend`**: Görev (`DownloadTask`) ve paket (`Package`) kalıcılığı (CRUD, duruma göre listeleme, chunk güncelleme)
- **`PluginRunner`**: Desteklenen eklentileri listeleme, URL eşleştirme (`can_handle`) ve URL çözümleme (`resolve_url`)
- **`EventBus` & `EventSubscription`**: `DomainEvent` yayınlama ve asenkron abonelik akışı
- **`ArchiveExtractor`**: İndirme sonrası arşiv formatı algılama ve açma (`supports`, `extract`)

---

## 4. Ajan Bazlı Dizin Sınırları

Her ajan yalnızca kendi sorumluluk alanındaki dizinlere yazabilir. Başka bir katmana ait kod veya sözleşme değişikliği gerektiğinde doğrudan dosya düzenlemek yerine Baş Mimar / Orchestrator üzerinden koordinasyon kurulur.

| Ajan Rolü | Dokunabileceği Dizinler (Yazma Yetkisi) | Salt-Okunur Bağımlılıklar | Dokunamayacağı Dizinler |
| :--- | :--- | :--- | :--- |
| **Baş Mimar / Orchestrator** | `Cargo.toml`, `.gitignore`, `ARCHITECTURE.md`, `crates/core/**` | Tüm workspace | *(Onaylı koordinasyon dışında alt crate implementasyon detaylarına müdahale etmez)* |
| **Veritabanı / Depolama Ajanı** | `crates/db/**` | `crates/core/**`, kök `Cargo.toml` | `crates/core/**`, `crates/plugin-host/**`, `crates/extractor/**`, `crates/api/**`, `apps/**` |
| **Plugin Host Ajanı** | `crates/plugin-host/**` | `crates/core/**`, kök `Cargo.toml` | `crates/core/**`, `crates/db/**`, `crates/extractor/**`, `crates/api/**`, `apps/**` |
| **Arşiv / Extractor Ajanı** | `crates/extractor/**` | `crates/core/**`, kök `Cargo.toml` | `crates/core/**`, `crates/db/**`, `crates/plugin-host/**`, `crates/api/**`, `apps/**` |
| **API Ajanı** | `crates/api/**` | `crates/core/**`, kök `Cargo.toml` | `crates/core/**`, `crates/db/**`, `crates/plugin-host/**`, `crates/extractor/**`, `apps/**` |
| **İndirme Motoru / Daemon Ajanı** | `apps/daemon/**` | `crates/**`, kök `Cargo.toml` | `crates/core/**`, `crates/db/**`, `crates/plugin-host/**`, `crates/extractor/**`, `crates/api/**`, `apps/desktop/**` |
| **Masaüstü / Tauri UI Ajanı** | `apps/desktop/**` | `crates/core/**`, `crates/api/**` (şema referansı), kök `Cargo.toml` | `crates/**`, `apps/daemon/**` |

---

## 5. Sözleşme Değişikliği Protokolü

1. `crates/core/**` içindeki tipler veya trait imzaları değişecekse, ilgili ajan değişikliği önerir; yalnızca **Baş Mimar** `crates/core` ve kök `Cargo.toml` üzerinde güncelleme yapar.
2. Herhangi bir crate'e yeni üçüncü parti bağımlılık eklenecekse sürüm uyumu için önce kök `Cargo.toml` içindeki `[workspace.dependencies]` güncellenir.
3. Kütüphane crate'lerinde (`crates/*`) dışarıya `anyhow::Error` sızdırılmaz; her crate kendi `thiserror` hata tipini tanımlar ve gerektiğinde `vortex-core` hata tiplerine dönüştürür.

---

## 6. Derleme ve Doğrulama

Workspace'in bütünlüğünü doğrulamak için kök dizinde aşağıdaki komut çalıştırılır:

```powershell
cargo check --workspace --all-targets
```
