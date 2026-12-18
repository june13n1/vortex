//! Post-download archive extraction implementing [`vortex_core::ArchiveExtractor`].

pub mod format;

use std::collections::HashSet;
use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::process::Stdio;

use async_trait::async_trait;
use thiserror::Error;
use tokio::process::Command;
use vortex_core::{ArchiveExtractor, ExtractorError};

use format::{inspect_archive, is_supported_entry, match_and_sort_volumes, ArchiveDescriptor, ArchiveFormat};

/// Crate-specific errors for archive inspection and extraction.
#[derive(Debug, Error)]
pub enum ArchiveError {
    #[error(transparent)]
    Core(#[from] ExtractorError),

    #[error("archive backend error: {0}")]
    Backend(String),
}

impl From<std::io::Error> for ArchiveError {
    fn from(err: std::io::Error) -> Self {
        Self::Core(ExtractorError::Io(err))
    }
}

impl From<ArchiveError> for ExtractorError {
    fn from(err: ArchiveError) -> Self {
        match err {
            ArchiveError::Core(core_err) => core_err,
            ArchiveError::Backend(msg) => ExtractorError::Failed(msg),
        }
    }
}

/// Configuration options controlling archive verification, password retries, and cleanup.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct ExtractOptions {
    /// Candidate passwords tried in order if the archive is encrypted.
    pub passwords: Vec<String>,
    /// Run archive integrity / CRC verification (`7z t` / `unrar t`) before extracting.
    pub verify_crc: bool,
    /// Delete the archive and all discovered multi-part volumes after successful extraction.
    pub delete_after_extract: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum BackendKind {
    SevenZip,
    Unrar,
}

/// Archive extractor backed by external `7z` (`7z`/`7za`/`7zz`) and `unrar` CLI binaries.
#[derive(Debug, Clone)]
pub struct SystemArchiveExtractor {
    seven_zip_path: Option<PathBuf>,
    unrar_path: Option<PathBuf>,
}

impl Default for SystemArchiveExtractor {
    fn default() -> Self {
        Self::new()
    }
}

impl SystemArchiveExtractor {
    /// Creates a new extractor by auto-discovering `7z` and `unrar` binaries on the host system.
    pub fn new() -> Self {
        Self {
            seven_zip_path: discover_seven_zip(),
            unrar_path: discover_unrar(),
        }
    }

    /// Creates an extractor with explicit binary path overrides (without auto-discovery).
    pub fn with_binaries(seven_zip_path: Option<PathBuf>, unrar_path: Option<PathBuf>) -> Self {
        Self {
            seven_zip_path,
            unrar_path,
        }
    }

    /// Overrides the `7z` binary path.
    pub fn with_seven_zip(mut self, path: impl Into<PathBuf>) -> Self {
        self.seven_zip_path = Some(path.into());
        self
    }

    /// Overrides the `unrar` binary path.
    pub fn with_unrar(mut self, path: impl Into<PathBuf>) -> Self {
        self.unrar_path = Some(path.into());
        self
    }

    /// Returns the configured `7z` executable path, if found or set.
    pub fn seven_zip_path(&self) -> Option<&Path> {
        self.seven_zip_path.as_deref()
    }

    /// Returns the configured `unrar` executable path, if found or set.
    pub fn unrar_path(&self) -> Option<&Path> {
        self.unrar_path.as_deref()
    }

    /// Discovers all volume files belonging to the archive at `archive_path` in volume order.
    pub fn discover_volumes(archive_path: &Path) -> Result<Vec<PathBuf>, ArchiveError> {
        let descriptor = inspect_archive(archive_path).ok_or_else(|| {
            ArchiveError::Core(ExtractorError::UnsupportedFormat(
                archive_path.display().to_string(),
            ))
        })?;

        let parent = match archive_path.parent() {
            Some(dir) if !dir.as_os_str().is_empty() => dir,
            _ => Path::new("."),
        };

        let mut entries = Vec::new();
        for entry in std::fs::read_dir(parent)? {
            let entry = entry?;
            if entry.file_type()?.is_file() {
                entries.push(entry.path());
            }
        }

        Ok(match_and_sort_volumes(archive_path, &descriptor, entries))
    }

    /// Extracts an archive with password list retries, optional CRC verification, and optional cleanup.
    pub async fn extract_with_options(
        &self,
        archive_path: &Path,
        destination_dir: &Path,
        options: &ExtractOptions,
    ) -> Result<Vec<PathBuf>, ArchiveError> {
        let descriptor = inspect_archive(archive_path).ok_or_else(|| {
            ArchiveError::Core(ExtractorError::UnsupportedFormat(
                archive_path.display().to_string(),
            ))
        })?;

        if !descriptor.is_primary_volume {
            return Err(ArchiveError::Core(ExtractorError::UnsupportedFormat(format!(
                "{} is a secondary multi-part volume; extract from the primary volume",
                archive_path.display()
            ))));
        }

        let meta = tokio::fs::metadata(archive_path).await?;
        if !meta.is_file() {
            return Err(ArchiveError::Core(ExtractorError::Failed(format!(
                "archive path is not a file: {}",
                archive_path.display()
            ))));
        }

        let volumes = discover_volumes_async(archive_path, &descriptor).await?;
        let (backend_kind, binary_path) = self.select_backend(descriptor.format)?;

        tokio::fs::create_dir_all(destination_dir).await?;

        let candidates = build_password_candidates(&options.passwords);
        let winning_password = if options.verify_crc {
            Some(
                verify_with_passwords(
                    backend_kind,
                    binary_path,
                    archive_path,
                    &candidates,
                )
                .await?,
            )
        } else {
            None
        };

        let extract_candidates: Vec<Option<String>> = match winning_password {
            Some(pw) => vec![pw],
            None => candidates,
        };

        let extracted_files = extract_with_passwords(
            backend_kind,
            binary_path,
            archive_path,
            destination_dir,
            &extract_candidates,
        )
        .await?;

        if options.delete_after_extract {
            for volume in volumes {
                if let Err(err) = tokio::fs::remove_file(&volume).await {
                    if err.kind() != std::io::ErrorKind::NotFound {
                        return Err(ArchiveError::from(err));
                    }
                }
            }
        }

        Ok(extracted_files)
    }

    fn select_backend(&self, format: ArchiveFormat) -> Result<(BackendKind, &Path), ArchiveError> {
        match format {
            ArchiveFormat::Rar => {
                if let Some(unrar) = self.unrar_path.as_deref() {
                    Ok((BackendKind::Unrar, unrar))
                } else if let Some(sz) = self.seven_zip_path.as_deref() {
                    Ok((BackendKind::SevenZip, sz))
                } else {
                    Err(ArchiveError::Backend(
                        "no RAR extractor binary found (checked unrar and 7z)".to_string(),
                    ))
                }
            }
            ArchiveFormat::Zip | ArchiveFormat::SevenZip => {
                if let Some(sz) = self.seven_zip_path.as_deref() {
                    Ok((BackendKind::SevenZip, sz))
                } else {
                    Err(ArchiveError::Backend(
                        "no 7-Zip extractor binary found (checked 7z, 7za, 7zz)".to_string(),
                    ))
                }
            }
        }
    }
}

#[async_trait]
impl ArchiveExtractor for SystemArchiveExtractor {
    fn supports(&self, archive_path: &Path) -> bool {
        is_supported_entry(archive_path)
    }

    async fn extract(
        &self,
        archive_path: &Path,
        destination_dir: &Path,
        password: Option<&str>,
    ) -> Result<Vec<PathBuf>, ExtractorError> {
        let options = ExtractOptions {
            passwords: password.map(|p| vec![p.to_string()]).unwrap_or_default(),
            verify_crc: false,
            delete_after_extract: false,
        };
        self.extract_with_options(archive_path, destination_dir, &options)
            .await
            .map_err(ExtractorError::from)
    }
}

async fn discover_volumes_async(
    archive_path: &Path,
    descriptor: &ArchiveDescriptor,
) -> Result<Vec<PathBuf>, ArchiveError> {
    let parent = match archive_path.parent() {
        Some(dir) if !dir.as_os_str().is_empty() => dir,
        _ => Path::new("."),
    };

    let mut dir = tokio::fs::read_dir(parent).await?;
    let mut entries = Vec::new();
    while let Some(entry) = dir.next_entry().await? {
        if entry.file_type().await?.is_file() {
            entries.push(entry.path());
        }
    }

    Ok(match_and_sort_volumes(archive_path, descriptor, entries))
}

fn build_password_candidates(passwords: &[String]) -> Vec<Option<String>> {
    if passwords.is_empty() {
        return vec![None];
    }
    let mut seen = HashSet::new();
    let mut out = Vec::with_capacity(passwords.len());
    for pw in passwords {
        if seen.insert(pw.clone()) {
            out.push(Some(pw.clone()));
        }
    }
    out
}

async fn verify_with_passwords(
    backend: BackendKind,
    binary: &Path,
    archive_path: &Path,
    candidates: &[Option<String>],
) -> Result<Option<String>, ArchiveError> {
    for candidate in candidates {
        let result = run_test_command(backend, binary, archive_path, candidate.as_deref()).await;
        match result {
            Ok(()) => return Ok(candidate.clone()),
            Err(ArchiveError::Core(ExtractorError::InvalidPassword)) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(ArchiveError::Core(ExtractorError::InvalidPassword))
}

async fn extract_with_passwords(
    backend: BackendKind,
    binary: &Path,
    archive_path: &Path,
    destination_dir: &Path,
    candidates: &[Option<String>],
) -> Result<Vec<PathBuf>, ArchiveError> {
    for candidate in candidates {
        let result = run_extract_command(
            backend,
            binary,
            archive_path,
            destination_dir,
            candidate.as_deref(),
        )
        .await;
        match result {
            Ok(files) => return Ok(files),
            Err(ArchiveError::Core(ExtractorError::InvalidPassword)) => continue,
            Err(err) => return Err(err),
        }
    }
    Err(ArchiveError::Core(ExtractorError::InvalidPassword))
}

async fn run_test_command(
    backend: BackendKind,
    binary: &Path,
    archive_path: &Path,
    password: Option<&str>,
) -> Result<(), ArchiveError> {
    let mut cmd = Command::new(binary);
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    match backend {
        BackendKind::SevenZip => {
            cmd.arg("t")
                .arg("-y")
                .arg("-bd")
                .arg("-sccUTF-8")
                .arg(seven_zip_password_arg(password))
                .arg("--")
                .arg(archive_path);
        }
        BackendKind::Unrar => {
            cmd.arg("t")
                .arg("-y")
                .arg(unrar_password_arg(password))
                .arg("--")
                .arg(archive_path);
        }
    }

    let output = cmd.output().await.map_err(|err| {
        ArchiveError::Backend(format!("failed to spawn {}: {err}", binary.display()))
    })?;

    if output.status.success() {
        return Ok(());
    }

    Err(classify_process_failure(
        backend,
        output.status.code(),
        &output.stdout,
        &output.stderr,
    ))
}

async fn run_extract_command(
    backend: BackendKind,
    binary: &Path,
    archive_path: &Path,
    destination_dir: &Path,
    password: Option<&str>,
) -> Result<Vec<PathBuf>, ArchiveError> {
    let mut cmd = Command::new(binary);
    cmd.kill_on_drop(true)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    match backend {
        BackendKind::SevenZip => {
            let mut out_arg = OsString::from("-o");
            out_arg.push(destination_dir.as_os_str());
            cmd.arg("x")
                .arg("-y")
                .arg("-bd")
                .arg("-bb1")
                .arg("-sccUTF-8")
                .arg("-aoa")
                .arg(out_arg)
                .arg(seven_zip_password_arg(password))
                .arg("--")
                .arg(archive_path);
        }
        BackendKind::Unrar => {
            let mut dest_arg = OsString::from(destination_dir.as_os_str());
            dest_arg.push(std::path::MAIN_SEPARATOR_STR);
            cmd.arg("x")
                .arg("-y")
                .arg("-o+")
                .arg(unrar_password_arg(password))
                .arg("--")
                .arg(archive_path)
                .arg(dest_arg);
        }
    }

    let output = cmd.output().await.map_err(|err| {
        ArchiveError::Backend(format!("failed to spawn {}: {err}", binary.display()))
    })?;

    if !output.status.success() {
        return Err(classify_process_failure(
            backend,
            output.status.code(),
            &output.stdout,
            &output.stderr,
        ));
    }

    let stdout_str = String::from_utf8_lossy(&output.stdout);
    let candidates = match backend {
        BackendKind::SevenZip => parse_seven_zip_extracted(&stdout_str, destination_dir),
        BackendKind::Unrar => parse_unrar_extracted(&stdout_str, destination_dir),
    };

    let mut files = Vec::with_capacity(candidates.len());
    let mut seen = HashSet::new();
    for path in candidates {
        if !seen.insert(path.clone()) {
            continue;
        }
        if let Ok(meta) = tokio::fs::metadata(&path).await {
            if meta.is_file() {
                files.push(path);
            }
        }
    }

    tracing::debug!(
        archive = %archive_path.display(),
        destination = %destination_dir.display(),
        extracted_count = files.len(),
        "archive extraction completed"
    );

    Ok(files)
}

fn seven_zip_password_arg(password: Option<&str>) -> OsString {
    let mut arg = OsString::from("-p");
    if let Some(pw) = password {
        arg.push(pw);
    }
    arg
}

fn unrar_password_arg(password: Option<&str>) -> OsString {
    match password {
        Some(pw) => {
            let mut arg = OsString::from("-p");
            arg.push(pw);
            arg
        }
        None => OsString::from("-p-"),
    }
}

fn parse_seven_zip_extracted(stdout: &str, destination_dir: &Path) -> Vec<PathBuf> {
    stdout
        .lines()
        .filter_map(|raw_line| {
            let line = raw_line.trim_end_matches('\r');
            let rel = line.strip_prefix("- ")?;
            if rel.is_empty() || rel.ends_with('/') || rel.ends_with('\\') {
                return None;
            }
            Some(destination_dir.join(rel))
        })
        .collect()
}

fn parse_unrar_extracted(stdout: &str, destination_dir: &Path) -> Vec<PathBuf> {
    stdout
        .lines()
        .filter_map(|raw_line| {
            let line = raw_line.trim_end_matches('\r').trim();
            let rest = line.strip_prefix("Extracting")?.trim_start();
            let rel = rest
                .strip_suffix("OK")
                .map(str::trim_end)
                .unwrap_or(rest);
            if rel.is_empty() {
                return None;
            }
            let path = PathBuf::from(rel);
            if path.is_absolute() {
                Some(path)
            } else {
                Some(destination_dir.join(path))
            }
        })
        .collect()
}

fn classify_process_failure(
    backend: BackendKind,
    exit_code: Option<i32>,
    stdout: &[u8],
    stderr: &[u8],
) -> ArchiveError {
    let combined = format!(
        "{}\n{}",
        String::from_utf8_lossy(stdout),
        String::from_utf8_lossy(stderr)
    );
    let lower = combined.to_ascii_lowercase();

    if (backend == BackendKind::Unrar && exit_code == Some(11))
        || lower.contains("wrong password")
        || lower.contains("incorrect password")
        || lower.contains("password is incorrect")
        || lower.contains("can not open encrypted archive")
        || lower.contains("cannot open encrypted archive")
    {
        return ArchiveError::Core(ExtractorError::InvalidPassword);
    }

    if lower.contains("crc failed")
        || lower.contains("data error")
        || lower.contains("headers error")
        || lower.contains("unexpected end of archive")
        || lower.contains("is not archive")
        || lower.contains("corrupt")
    {
        return ArchiveError::Core(ExtractorError::CorruptedArchive(
            summarize_process_output(&combined, exit_code),
        ));
    }

    ArchiveError::Core(ExtractorError::Failed(summarize_process_output(
        &combined, exit_code,
    )))
}

fn summarize_process_output(combined: &str, exit_code: Option<i32>) -> String {
    let message: Vec<&str> = combined
        .lines()
        .map(str::trim)
        .filter(|line| !line.is_empty())
        .rev()
        .take(5)
        .collect::<Vec<_>>()
        .into_iter()
        .rev()
        .collect();
    let detail = if message.is_empty() {
        "no process output".to_string()
    } else {
        message.join(" | ")
    };
    match exit_code {
        Some(code) => format!("exit code {code}: {detail}"),
        None => format!("terminated by signal: {detail}"),
    }
}

fn discover_seven_zip() -> Option<PathBuf> {
    let candidates = if cfg!(windows) {
        &["7z.exe", "7za.exe", "7zz.exe", "7z", "7za", "7zz"][..]
    } else {
        &["7z", "7za", "7zz"][..]
    };

    if let Some(found) = find_in_path(candidates) {
        return Some(found);
    }

    #[cfg(windows)]
    {
        let standard_paths = [
            r"C:\Program Files\7-Zip\7z.exe",
            r"C:\Program Files (x86)\7-Zip\7z.exe",
            r"C:\Program Files\7-Zip\7za.exe",
        ];
        for raw in standard_paths {
            let p = PathBuf::from(raw);
            if p.is_file() {
                return Some(p);
            }
        }
    }

    None
}

fn discover_unrar() -> Option<PathBuf> {
    let candidates = if cfg!(windows) {
        &["UnRAR.exe", "unrar.exe", "unrar"][..]
    } else {
        &["unrar"][..]
    };

    if let Some(found) = find_in_path(candidates) {
        return Some(found);
    }

    #[cfg(windows)]
    {
        let standard_paths = [
            r"C:\Program Files\WinRAR\UnRAR.exe",
            r"C:\Program Files (x86)\WinRAR\UnRAR.exe",
        ];
        for raw in standard_paths {
            let p = PathBuf::from(raw);
            if p.is_file() {
                return Some(p);
            }
        }
    }

    None
}

fn find_in_path(names: &[&str]) -> Option<PathBuf> {
    let path_var = std::env::var_os("PATH")?;
    for dir in std::env::split_paths(&path_var) {
        for name in names {
            let candidate = dir.join(name);
            if candidate.is_file() {
                return Some(candidate);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    #[test]
    fn supports_single_and_primary_multipart_formats() {
        let extractor = SystemArchiveExtractor::with_binaries(None, None);

        assert!(extractor.supports(Path::new("movie.zip")));
        assert!(extractor.supports(Path::new("backup.7z")));
        assert!(extractor.supports(Path::new("release.rar")));
        assert!(extractor.supports(Path::new("release.part1.rar")));
        assert!(extractor.supports(Path::new("release.part01.rar")));
        assert!(extractor.supports(Path::new("release.PART001.RAR")));
        assert!(extractor.supports(Path::new("bundle.7z.001")));
        assert!(extractor.supports(Path::new("bundle.zip.001")));

        assert!(!extractor.supports(Path::new("release.part2.rar")));
        assert!(!extractor.supports(Path::new("release.part02.rar")));
        assert!(!extractor.supports(Path::new("bundle.7z.002")));
        assert!(!extractor.supports(Path::new("bundle.zip.002")));
        assert!(!extractor.supports(Path::new("release.r00")));
        assert!(!extractor.supports(Path::new("release.r01")));
        assert!(!extractor.supports(Path::new("bundle.z01")));
        assert!(!extractor.supports(Path::new("notes.txt")));
        assert!(!extractor.supports(Path::new(".rar")));
    }

    #[test]
    fn discovers_multipart_rar_part_volumes_in_order() {
        let dir = tempdir().unwrap();
        let p3 = dir.path().join("show.part03.rar");
        let p1 = dir.path().join("show.part01.rar");
        let p2 = dir.path().join("show.part02.rar");
        let other = dir.path().join("other.part01.rar");

        for p in [&p3, &p1, &p2, &other] {
            fs::write(p, b"stub").unwrap();
        }

        let volumes = SystemArchiveExtractor::discover_volumes(&p1).unwrap();
        assert_eq!(volumes, vec![p1, p2, p3]);
    }

    #[test]
    fn discovers_legacy_rar_and_zip_volumes() {
        let dir = tempdir().unwrap();
        let rar = dir.path().join("pack.rar");
        let r01 = dir.path().join("pack.r01");
        let r00 = dir.path().join("pack.r00");
        let zip = dir.path().join("bundle.zip");
        let z02 = dir.path().join("bundle.z02");
        let z01 = dir.path().join("bundle.z01");

        for p in [&rar, &r01, &r00, &zip, &z02, &z01] {
            fs::write(p, b"stub").unwrap();
        }

        let rar_volumes = SystemArchiveExtractor::discover_volumes(&rar).unwrap();
        assert_eq!(rar_volumes, vec![rar, r00, r01]);

        let zip_volumes = SystemArchiveExtractor::discover_volumes(&zip).unwrap();
        assert_eq!(zip_volumes, vec![zip, z01, z02]);
    }

    #[test]
    fn discovers_7z_and_zip_numeric_split_volumes() {
        let dir = tempdir().unwrap();
        let s2 = dir.path().join("data.7z.002");
        let s1 = dir.path().join("data.7z.001");
        let z2 = dir.path().join("data.zip.002");
        let z1 = dir.path().join("data.zip.001");

        for p in [&s2, &s1, &z2, &z1] {
            fs::write(p, b"stub").unwrap();
        }

        assert_eq!(
            SystemArchiveExtractor::discover_volumes(&s1).unwrap(),
            vec![s1, s2]
        );
        assert_eq!(
            SystemArchiveExtractor::discover_volumes(&z1).unwrap(),
            vec![z1, z2]
        );
    }

    #[tokio::test]
    async fn integration_7z_password_retry_crc_and_cleanup() {
        let seven_zip = Path::new(r"C:\Program Files\7-Zip\7z.exe");
        if !seven_zip.is_file() {
            // Skip gracefully on environments without 7-Zip installed.
            return;
        }

        let dir = tempdir().unwrap();
        let src_dir = dir.path().join("src");
        let nested_dir = src_dir.join("nested");
        fs::create_dir_all(&nested_dir).unwrap();
        fs::write(src_dir.join("alpha.txt"), b"alpha-content").unwrap();
        fs::write(nested_dir.join("beta.txt"), b"beta-content").unwrap();

        let archive_path = dir.path().join("encrypted.7z");
        let status = Command::new(seven_zip)
            .arg("a")
            .arg("-y")
            .arg("-mhe=on")
            .arg("-pvortex-secret")
            .arg(&archive_path)
            .arg(src_dir.join("*"))
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .unwrap();
        assert!(status.success(), "7z failed to create test archive");

        let extractor = SystemArchiveExtractor::new().with_seven_zip(seven_zip);
        let out_dir = dir.path().join("out");

        // Wrong password list should fail with InvalidPassword and keep the archive intact.
        let bad_opts = ExtractOptions {
            passwords: vec!["wrong1".into(), "wrong2".into()],
            verify_crc: true,
            delete_after_extract: true,
        };
        let err = extractor
            .extract_with_options(&archive_path, &out_dir, &bad_opts)
            .await
            .unwrap_err();
        assert!(
            matches!(err, ArchiveError::Core(ExtractorError::InvalidPassword)),
            "expected InvalidPassword, got {err:?}"
        );
        assert!(archive_path.exists(), "archive must not be deleted on failure");

        // Password list with valid password after wrong ones should verify CRC, extract, and delete.
        let good_opts = ExtractOptions {
            passwords: vec!["wrong1".into(), "vortex-secret".into()],
            verify_crc: true,
            delete_after_extract: true,
        };
        let extracted = extractor
            .extract_with_options(&archive_path, &out_dir, &good_opts)
            .await
            .unwrap();

        assert_eq!(extracted.len(), 2);
        assert_eq!(fs::read(out_dir.join("alpha.txt")).unwrap(), b"alpha-content");
        assert_eq!(
            fs::read(out_dir.join("nested").join("beta.txt")).unwrap(),
            b"beta-content"
        );
        assert!(!archive_path.exists(), "archive should be deleted after extract");
    }

    #[tokio::test]
    async fn integration_7z_multipart_split_and_cleanup() {
        let seven_zip = Path::new(r"C:\Program Files\7-Zip\7z.exe");
        if !seven_zip.is_file() {
            return;
        }

        let dir = tempdir().unwrap();
        let payload_path = dir.path().join("big.bin");
        // Incompressible pseudo-random pattern so 7z splits into multiple 1KB volumes.
        let mut payload = Vec::with_capacity(4096);
        let mut state: u32 = 0x1234_5678;
        for _ in 0..4096 {
            state = state.wrapping_mul(1664525).wrapping_add(1013904223);
            payload.push((state >> 24) as u8);
        }
        fs::write(&payload_path, &payload).unwrap();

        let archive_base = dir.path().join("multi.7z");
        let status = Command::new(seven_zip)
            .arg("a")
            .arg("-y")
            .arg("-v1k")
            .arg(&archive_base)
            .arg(&payload_path)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::null())
            .status()
            .await
            .unwrap();
        assert!(status.success(), "7z failed to create multi-part archive");

        let part1 = dir.path().join("multi.7z.001");
        let part2 = dir.path().join("multi.7z.002");
        assert!(part1.is_file() && part2.is_file(), "expected multiple 7z volumes");

        let extractor = SystemArchiveExtractor::new().with_seven_zip(seven_zip);
        let out_dir = dir.path().join("extracted");
        let opts = ExtractOptions {
            passwords: vec![],
            verify_crc: true,
            delete_after_extract: true,
        };

        let extracted = extractor
            .extract_with_options(&part1, &out_dir, &opts)
            .await
            .unwrap();

        assert_eq!(extracted, vec![out_dir.join("big.bin")]);
        assert_eq!(fs::read(out_dir.join("big.bin")).unwrap(), payload);
        assert!(!part1.exists(), "part1 should be deleted");
        assert!(!part2.exists(), "part2 should be deleted");
    }
}
