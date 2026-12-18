use std::path::{Path, PathBuf};

/// Supported archive container families.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveFormat {
    Zip,
    SevenZip,
    Rar,
}

/// Naming scheme used by single-file or multi-part archive volumes.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeScheme {
    /// Single standalone `.7z` file.
    Single,
    /// Modern RAR split scheme: `<base>.part1.rar`, `<base>.part01.rar`, etc.
    RarPart { base: String, part: u32 },
    /// Legacy RAR split scheme: `<base>.rar` (`index: None`) + `<base>.r00`, `<base>.r01`, ...
    RarLegacy { base: String, index: Option<u32> },
    /// 7-Zip split scheme: `<base>.7z.001`, `<base>.7z.002`, ...
    SevenZipSplit { base: String, part: u32 },
    /// ZIP split scheme: `<base>.zip.001`, `<base>.zip.002`, ...
    ZipSplit { base: String, part: u32 },
    /// Legacy ZIP split scheme: `<base>.zip` (`index: None`) + `<base>.z01`, `<base>.z02`, ...
    ZipLegacy { base: String, index: Option<u32> },
}

/// Metadata describing an archive path and its multi-part volume role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveDescriptor {
    pub format: ArchiveFormat,
    pub is_multi_part: bool,
    pub is_primary_volume: bool,
    pub scheme: VolumeScheme,
}

/// Inspects a file path's name and returns its [`ArchiveDescriptor`] if recognized.
pub fn inspect_archive(path: &Path) -> Option<ArchiveDescriptor> {
    let file_name = path.file_name()?.to_str()?;
    let lower = file_name.to_ascii_lowercase();

    if let Some((base, part)) = parse_split_numeric(&lower, file_name, ".7z.") {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::SevenZip,
            is_multi_part: true,
            is_primary_volume: part == 1,
            scheme: VolumeScheme::SevenZipSplit { base, part },
        });
    }

    if let Some((base, part)) = parse_split_numeric(&lower, file_name, ".zip.") {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Zip,
            is_multi_part: true,
            is_primary_volume: part == 1,
            scheme: VolumeScheme::ZipSplit { base, part },
        });
    }

    if let Some((base, part)) = parse_rar_part(&lower, file_name) {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Rar,
            is_multi_part: true,
            is_primary_volume: part == 1,
            scheme: VolumeScheme::RarPart { base, part },
        });
    }

    if let Some(_base) = strip_suffix_ci(&lower, file_name, ".7z") {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::SevenZip,
            is_multi_part: false,
            is_primary_volume: true,
            scheme: VolumeScheme::Single,
        });
    }

    if let Some(base) = strip_suffix_ci(&lower, file_name, ".rar") {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Rar,
            is_multi_part: false,
            is_primary_volume: true,
            scheme: VolumeScheme::RarLegacy { base, index: None },
        });
    }

    if let Some((base, idx)) = parse_alpha_volume(&lower, file_name, 'r') {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Rar,
            is_multi_part: true,
            is_primary_volume: false,
            scheme: VolumeScheme::RarLegacy {
                base,
                index: Some(idx),
            },
        });
    }

    if let Some(base) = strip_suffix_ci(&lower, file_name, ".zip") {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Zip,
            is_multi_part: false,
            is_primary_volume: true,
            scheme: VolumeScheme::ZipLegacy { base, index: None },
        });
    }

    if let Some((base, idx)) = parse_alpha_volume(&lower, file_name, 'z') {
        return Some(ArchiveDescriptor {
            format: ArchiveFormat::Zip,
            is_multi_part: true,
            is_primary_volume: false,
            scheme: VolumeScheme::ZipLegacy {
                base,
                index: Some(idx),
            },
        });
    }

    None
}

/// Returns `true` if the path is a supported primary/entry-point archive volume.
pub fn is_supported_entry(path: &Path) -> bool {
    inspect_archive(path).is_some_and(|desc| desc.is_primary_volume)
}

/// Filters and sorts directory entries belonging to the same archive volume set as `target`.
pub(crate) fn match_and_sort_volumes(
    target_path: &Path,
    target: &ArchiveDescriptor,
    dir_entries: impl IntoIterator<Item = PathBuf>,
) -> Vec<PathBuf> {
    if matches!(target.scheme, VolumeScheme::Single) {
        return vec![target_path.to_path_buf()];
    }

    let mut matched: Vec<(u64, PathBuf)> = Vec::new();

    for candidate in dir_entries {
        let Some(cand_desc) = inspect_archive(&candidate) else {
            continue;
        };
        if let Some(sort_key) = volume_sort_key(&target.scheme, &cand_desc.scheme) {
            matched.push((sort_key, candidate));
        }
    }

    matched.sort_by(|(ka, pa), (kb, pb)| ka.cmp(kb).then_with(|| pa.cmp(pb)));
    let mut result: Vec<PathBuf> = matched.into_iter().map(|(_, p)| p).collect();

    if result.is_empty() {
        result.push(target_path.to_path_buf());
    }
    result
}

fn volume_sort_key(target: &VolumeScheme, candidate: &VolumeScheme) -> Option<u64> {
    match (target, candidate) {
        (
            VolumeScheme::RarPart { base: tb, .. },
            VolumeScheme::RarPart { base: cb, part },
        ) if bases_match(tb, cb) => Some(u64::from(*part)),

        (
            VolumeScheme::SevenZipSplit { base: tb, .. },
            VolumeScheme::SevenZipSplit { base: cb, part },
        ) if bases_match(tb, cb) => Some(u64::from(*part)),

        (
            VolumeScheme::ZipSplit { base: tb, .. },
            VolumeScheme::ZipSplit { base: cb, part },
        ) if bases_match(tb, cb) => Some(u64::from(*part)),

        (
            VolumeScheme::RarLegacy { base: tb, .. },
            VolumeScheme::RarLegacy { base: cb, index },
        ) if bases_match(tb, cb) => Some(match index {
            None => 0,
            Some(i) => u64::from(*i) + 1,
        }),

        (
            VolumeScheme::ZipLegacy { base: tb, .. },
            VolumeScheme::ZipLegacy { base: cb, index },
        ) if bases_match(tb, cb) => Some(match index {
            None => 0,
            Some(i) => u64::from(*i) + 1,
        }),

        _ => None,
    }
}

fn bases_match(a: &str, b: &str) -> bool {
    if cfg!(windows) {
        a.eq_ignore_ascii_case(b)
    } else {
        a == b
    }
}

fn strip_suffix_ci(lower: &str, original: &str, suffix: &str) -> Option<String> {
    if lower.ends_with(suffix) && original.len() > suffix.len() {
        let base_len = original.len() - suffix.len();
        if original.is_char_boundary(base_len) {
            return Some(original[..base_len].to_string());
        }
    }
    None
}

fn parse_split_numeric(lower: &str, original: &str, marker: &str) -> Option<(String, u32)> {
    let idx = lower.rfind(marker)?;
    if idx == 0 {
        return None;
    }
    let digits = &lower[idx + marker.len()..];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let part = digits.parse::<u32>().ok()?;
    if part == 0 {
        return None;
    }
    original
        .is_char_boundary(idx)
        .then(|| (original[..idx].to_string(), part))
}

fn parse_rar_part(lower: &str, original: &str) -> Option<(String, u32)> {
    let without_rar = lower.strip_suffix(".rar")?;
    let part_marker_idx = without_rar.rfind(".part")?;
    if part_marker_idx == 0 {
        return None;
    }
    let digits = &without_rar[part_marker_idx + ".part".len()..];
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let part = digits.parse::<u32>().ok()?;
    if part == 0 {
        return None;
    }
    original
        .is_char_boundary(part_marker_idx)
        .then(|| (original[..part_marker_idx].to_string(), part))
}

fn parse_alpha_volume(lower: &str, original: &str, prefix_char: char) -> Option<(String, u32)> {
    let dot_idx = lower.rfind('.')?;
    if dot_idx == 0 {
        return None;
    }
    let ext = &lower[dot_idx + 1..];
    let mut chars = ext.chars();
    let first = chars.next()?;
    if first != prefix_char {
        return None;
    }
    let digits = chars.as_str();
    if digits.len() < 2 || !digits.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let index = digits.parse::<u32>().ok()?;
    original
        .is_char_boundary(dot_idx)
        .then(|| (original[..dot_idx].to_string(), index))
}
