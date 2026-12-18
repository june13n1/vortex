# Vortex Desktop (Tauri v2 Skeleton)

Bu dizin masaüstü arayüzü (Tauri v2) için boş iskelettir.

## Yapı
- `apps/desktop/` — Frontend (HTML/CSS/TS veya JS framework) dosyaları için ayrılmıştır.
- `apps/desktop/src-tauri/` — Tauri Rust kabuğu (`vortex-desktop`).

> Not: `src-tauri/Cargo.toml` içinde `tauri` ve `tauri-build` bağımlılıkları şimdilik yer tutucu yorum satırı olarak bırakılmıştır. Bu sayede ön-uç derleme çıktıları veya ikon varlıkları olmadan `cargo check --workspace` hatasız çalışır.
