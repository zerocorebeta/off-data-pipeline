//! Shared Open Food Facts release manifest and checksum format.

use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::path::{Component, Path};

pub const INDEX_SCHEMA_VERSION: u32 = 1;
pub const SOURCE: &str = "openfoodfacts";
pub const MANIFEST_FILE: &str = "off-index-manifest.json";

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct ManifestFile {
    pub path: String,
    pub bytes: u64,
    pub sha256: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq)]
#[serde(rename_all = "camelCase")]
pub struct Manifest {
    pub schema_version: u32,
    pub pipeline_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub builder_git_commit: Option<String>,
    pub dataset_version: String,
    pub source: String,
    pub record_count: usize,
    pub input_sha256: String,
    pub normalized_sha256: String,
    pub index_sha256: String,
    pub input_lines: u64,
    #[serde(default)]
    pub raw_parsed: u64,
    #[serde(default)]
    pub accepted_products: u64,
    pub invalid_lines: u64,
    pub skipped_products: u64,
    #[serde(default)]
    pub skipped_invalid_barcode: u64,
    #[serde(default)]
    pub skipped_missing_name: u64,
    #[serde(default)]
    pub skipped_missing_nutrition: u64,
    #[serde(default)]
    pub skipped_validation: u64,
    #[serde(default)]
    pub sort_runs: u64,
    #[serde(default)]
    pub deduped_docs: usize,
    #[serde(default)]
    pub indexed_docs: usize,
    #[serde(default)]
    pub input_compressed_bytes: u64,
    pub files: Vec<ManifestFile>,
}

impl Manifest {
    /// Validate the manifest before using its paths to open index files.
    pub fn validate(&self) -> Result<(), String> {
        if self.schema_version != INDEX_SCHEMA_VERSION || self.source != SOURCE {
            return Err("unsupported OFF manifest schema or source".into());
        }
        if !valid_dataset_version(&self.dataset_version)
            || self.pipeline_version.trim().is_empty()
            || self.record_count == 0
        {
            return Err("OFF manifest has incomplete release metadata".into());
        }
        if !valid_sha256(&self.input_sha256)
            || !valid_sha256(&self.normalized_sha256)
            || !valid_sha256(&self.index_sha256)
            || self.files.iter().any(|file| !valid_sha256(&file.sha256))
        {
            return Err("OFF manifest contains an invalid checksum".into());
        }
        for file in &self.files {
            if !safe_relative_path(&file.path) {
                return Err(format!("unsafe OFF manifest path {}", file.path));
            }
        }
        if files_checksum(&self.files) != self.index_sha256 {
            return Err("OFF manifest file checksum list mismatch".into());
        }
        Ok(())
    }
}

/// Hash the file paths, decimal byte counts, and digests in path order.
pub fn files_checksum(files: &[ManifestFile]) -> String {
    let mut files: Vec<_> = files.iter().collect();
    files.sort_by_key(|file| &file.path);
    let mut hasher = Sha256::new();
    for file in files {
        hasher.update(file.path.as_bytes());
        hasher.update([0]);
        hasher.update(file.bytes.to_string().as_bytes());
        hasher.update([0]);
        hasher.update(file.sha256.as_bytes());
        hasher.update(b"\n");
    }
    hex_encode(hasher.finalize())
}

pub fn hex_encode(bytes: impl AsRef<[u8]>) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    bytes
        .as_ref()
        .iter()
        .flat_map(|byte| [HEX[(byte >> 4) as usize], HEX[(byte & 0x0f) as usize]])
        .map(char::from)
        .collect()
}

fn safe_relative_path(value: &str) -> bool {
    let path = Path::new(value);
    !value.is_empty()
        && !path.is_absolute()
        && path
            .components()
            .all(|component| matches!(component, Component::Normal(_)))
}

fn valid_sha256(value: &str) -> bool {
    value.len() == 64 && value.bytes().all(|byte| byte.is_ascii_hexdigit())
}

pub fn valid_dataset_version(value: &str) -> bool {
    let mut chars = value.chars();
    matches!(chars.next(), Some(first) if first.is_ascii_alphanumeric())
        && value.len() <= 64
        && chars.all(|character| {
            character.is_ascii_alphanumeric() || matches!(character, '_' | '-' | '.')
        })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn safe_paths_reject_parent_components() {
        assert!(safe_relative_path("segments/abc"));
        assert!(!safe_relative_path("../abc"));
        assert!(!safe_relative_path("/abc"));
        assert!(!safe_relative_path(""));
    }

    #[test]
    fn dataset_versions_match_activation_names() {
        assert!(valid_dataset_version("2026-01-17"));
        assert!(valid_dataset_version("fixture_1.0"));
        assert!(!valid_dataset_version("../unsafe"));
        assert!(!valid_dataset_version(""));
    }
}
