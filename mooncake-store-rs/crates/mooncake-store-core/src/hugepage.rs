use crate::{Result, StoreError};

const HUGE_2MB: usize = 2 * 1024 * 1024;
// PMD hugepage size on arm64 kernels with 64K base pages.
const HUGE_512MB: usize = 512 * 1024 * 1024;
const HUGE_1GB: usize = 1024 * 1024 * 1024;
const ENV_USE_HUGEPAGE: &str = "MC_STORE_USE_HUGEPAGE";
const ENV_HUGEPAGE_SIZE: &str = "MC_STORE_HUGEPAGE_SIZE";
const ENV_MADV_HUGEPAGE: &str = "MC_STORE_MADV_HUGEPAGE";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct HugePageConfig {
    bytes: usize,
}

impl HugePageConfig {
    pub const DEFAULT_BYTES: usize = HUGE_2MB;

    pub fn new(bytes: usize) -> Result<Self> {
        match bytes {
            HUGE_2MB | HUGE_512MB | HUGE_1GB => Ok(Self { bytes }),
            other => Err(StoreError::Allocator(format!(
                "unsupported hugepage size {other}; supported values are 2MB, 512MB and 1GB"
            ))),
        }
    }

    pub fn bytes(self) -> usize {
        self.bytes
    }

    pub fn label(self) -> &'static str {
        match self.bytes {
            HUGE_2MB => "2MB",
            HUGE_512MB => "512MB",
            HUGE_1GB => "1GB",
            _ => "unknown",
        }
    }

    pub fn align_up(self, value: usize) -> usize {
        align_up(value, self.bytes)
    }

    pub fn resolve(
        enabled_override: Option<bool>,
        size_override: Option<usize>,
    ) -> Result<Option<Self>> {
        let env_enabled = std::env::var_os(ENV_USE_HUGEPAGE).is_some();
        let env_size = std::env::var(ENV_HUGEPAGE_SIZE).ok();
        Self::resolve_from_inputs(
            enabled_override,
            size_override,
            env_enabled,
            env_size.as_deref(),
        )
    }

    pub fn resolve_from_inputs(
        enabled_override: Option<bool>,
        size_override: Option<usize>,
        env_enabled: bool,
        env_size: Option<&str>,
    ) -> Result<Option<Self>> {
        let enabled = enabled_override.unwrap_or(env_enabled || size_override.is_some());
        if !enabled {
            return Ok(None);
        }

        let size = match size_override {
            Some(size) => size,
            None => env_size
                .map(parse_hugepage_size)
                .transpose()?
                .unwrap_or(Self::DEFAULT_BYTES),
        };
        Ok(Some(Self::new(size)?))
    }
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum PageMode {
    Default,
    HugeTlb(HugePageConfig),
    Transparent,
}

impl PageMode {
    pub const TRANSPARENT_ALIGNMENT: usize = HUGE_2MB;

    pub fn resolve(
        hugepage_enabled: Option<bool>,
        hugepage_size_bytes: Option<usize>,
        madv_hugepage: Option<bool>,
    ) -> Result<Self> {
        if let Some(config) = HugePageConfig::resolve(hugepage_enabled, hugepage_size_bytes)? {
            return Ok(Self::HugeTlb(config));
        }
        let enabled = madv_hugepage.unwrap_or_else(|| {
            std::env::var_os(ENV_MADV_HUGEPAGE)
                .as_deref()
                .is_some_and(|value| parse_madv_hugepage(&value.to_string_lossy()))
        });
        Ok(if enabled {
            Self::Transparent
        } else {
            Self::Default
        })
    }
}

fn parse_madv_hugepage(value: &str) -> bool {
    if value.is_empty() {
        return false;
    }
    let normalized = value
        .trim_matches(|ch: char| ch.is_ascii_whitespace() || ch == '\x0b')
        .to_ascii_lowercase();
    match normalized.as_str() {
        "1" | "true" | "yes" | "on" | "enable" => true,
        "0" | "false" | "no" | "off" | "disable" => false,
        _ => {
            tracing::warn!(
                value = %value,
                "ignoring invalid MC_STORE_MADV_HUGEPAGE value; expected 1/0, true/false, yes/no, on/off, enable/disable"
            );
            false
        }
    }
}

#[cfg(target_os = "linux")]
pub mod linux {
    use super::{align_up, Result, StoreError};
    use std::ffi::c_void;
    use std::os::fd::RawFd;
    use std::ptr;
    use std::sync::Once;

    /// Create an aligned writable anonymous mapping or a shared mapping of a
    /// file descriptor at offset zero. The caller owns the resulting mapping.
    pub fn map_aligned(len: usize, alignment: usize, fd: Option<RawFd>) -> Result<*mut c_void> {
        let reserve_len = len.checked_add(alignment).ok_or_else(|| {
            StoreError::Allocator("transparent hugepage mapping overflow".to_string())
        })?;
        let reservation = unsafe {
            libc::mmap(
                ptr::null_mut(),
                reserve_len,
                if fd.is_some() {
                    libc::PROT_NONE
                } else {
                    libc::PROT_READ | libc::PROT_WRITE
                },
                libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
                -1,
                0,
            )
        };
        if reservation == libc::MAP_FAILED {
            return Err(StoreError::Allocator(format!(
                "transparent hugepage reservation failed (size={len}): {}",
                std::io::Error::last_os_error()
            )));
        }
        let raw_addr = reservation as usize;
        let aligned_addr = align_up(raw_addr, alignment);
        let aligned = aligned_addr as *mut c_void;
        let prefix_len = aligned_addr - raw_addr;
        let suffix_len = reserve_len - prefix_len - len;

        if prefix_len > 0 && unsafe { libc::munmap(reservation, prefix_len) } != 0 {
            return Err(cleanup_mapping(reservation, reserve_len, "prefix unmap"));
        }
        // After releasing the prefix, only the aligned range and suffix are ours.
        if suffix_len > 0
            && unsafe { libc::munmap((aligned_addr + len) as *mut c_void, suffix_len) } != 0
        {
            return Err(cleanup_mapping(aligned, len + suffix_len, "suffix unmap"));
        }
        if let Some(fd) = fd {
            // MAP_FIXED replaces only the aligned reservation we still own.
            let mapped = unsafe {
                libc::mmap(
                    aligned,
                    len,
                    libc::PROT_READ | libc::PROT_WRITE,
                    libc::MAP_SHARED | libc::MAP_FIXED,
                    fd,
                    0,
                )
            };
            if mapped == libc::MAP_FAILED {
                return Err(cleanup_mapping(aligned, len, "shared mmap"));
            }
        }
        Ok(aligned)
    }

    fn cleanup_mapping(base: *mut c_void, len: usize, operation: &str) -> StoreError {
        let error = std::io::Error::last_os_error();
        if unsafe { libc::munmap(base, len) } != 0 {
            tracing::error!(
                operation, len, error = %std::io::Error::last_os_error(),
                "failed to release the transparent hugepage reservation"
            );
        }
        StoreError::Allocator(format!("transparent hugepage {operation} failed: {error}"))
    }

    #[derive(Clone, Copy)]
    pub enum ThpMapping {
        Anonymous,
        Shared,
    }

    fn disabled_policy(mapping: ThpMapping, policy: &str) -> Option<&'static str> {
        policy
            .split_ascii_whitespace()
            .find_map(|mode| match (mapping, mode) {
                (_, "[never]") => Some("never"),
                (ThpMapping::Shared, "[deny]") => Some("deny"),
                _ => None,
            })
    }

    pub fn warn_if_thp_policy_disabled(mapping: ThpMapping) {
        static ANONYMOUS_POLICY: Once = Once::new();
        static SHARED_POLICY: Once = Once::new();
        let (once, path, suggested_policy) = match mapping {
            ThpMapping::Anonymous => (
                &ANONYMOUS_POLICY,
                "/sys/kernel/mm/transparent_hugepage/enabled",
                "madvise",
            ),
            ThpMapping::Shared => (
                &SHARED_POLICY,
                "/sys/kernel/mm/transparent_hugepage/shmem_enabled",
                "advise",
            ),
        };
        once.call_once(|| {
            let policy = match std::fs::read_to_string(path) {
                Ok(policy) => policy,
                Err(error) => {
                    tracing::debug!(path, %error, "could not read the host THP policy");
                    return;
                }
            };
            if let Some(active_policy) = disabled_policy(mapping, &policy) {
                tracing::warn!(
                    path, active_policy, suggested_policy,
                    "MADV_HUGEPAGE requested with a restrictive host THP policy. Check the effective policy for the desired page size or set the suggested host policy"
                );
            }
        });
    }

    #[cfg(test)]
    mod tests {
        use super::{disabled_policy, map_aligned, ThpMapping};

        #[test]
        fn detects_restrictive_active_thp_policies() {
            use ThpMapping::{Anonymous, Shared};
            for (mapping, policy, expected) in [
                (Anonymous, "always madvise [never]\n", Some("never")),
                (Anonymous, "always [madvise] never\n", None),
                (Shared, "always advise [never] deny\n", Some("never")),
                (Shared, "always advise never [deny]\n", Some("deny")),
                (Shared, "always [advise] never deny\n", None),
            ] {
                assert_eq!(disabled_policy(mapping, policy), expected);
            }
        }

        #[test]
        fn aligned_mapping_propagates_shared_mmap_failure() {
            let alignment = super::super::HUGE_2MB;
            let error = map_aligned(alignment, alignment, Some(-1)).unwrap_err();
            assert!(error.to_string().contains("shared mmap failed"));
        }
    }
}

pub fn parse_hugepage_size(input: &str) -> Result<usize> {
    let normalized = input.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "2m" | "2mb" | "2097152" => Ok(HUGE_2MB),
        "512m" | "512mb" | "536870912" => Ok(HUGE_512MB),
        "1g" | "1gb" | "1073741824" => Ok(HUGE_1GB),
        other => Err(StoreError::Allocator(format!(
            "unsupported hugepage size '{other}'; supported values are 2MB, 512MB and 1GB"
        ))),
    }
}

fn align_up(value: usize, alignment: usize) -> usize {
    let mask = alignment.saturating_sub(1);
    value.saturating_add(mask) & !mask
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolve_page_mode_keeps_hugetlb_precedence() {
        assert_eq!(
            PageMode::resolve(Some(true), Some(HUGE_1GB), Some(true)).unwrap(),
            PageMode::HugeTlb(HugePageConfig::new(HUGE_1GB).unwrap())
        );
        assert_eq!(
            PageMode::resolve(Some(false), None, Some(true)).unwrap(),
            PageMode::Transparent
        );
        assert_eq!(
            PageMode::resolve(Some(false), None, Some(false)).unwrap(),
            PageMode::Default
        );
        assert!(PageMode::resolve(Some(true), Some(4096), Some(true)).is_err());
    }

    #[test]
    fn parse_madv_hugepage_accepts_boolean_values() {
        for value in ["1", "true", "YES", "on", "\x0b ENABLE\t"] {
            assert!(parse_madv_hugepage(value));
        }
        for value in ["", "0", "FALSE", "no", "off", "\tdisable ", "enabled"] {
            assert!(!parse_madv_hugepage(value));
        }
    }

    #[test]
    fn parse_supported_hugepage_sizes() {
        assert_eq!(
            parse_hugepage_size("2MB").expect("2MB should parse"),
            HUGE_2MB
        );
        assert_eq!(
            parse_hugepage_size("2m").expect("2m should parse"),
            HUGE_2MB
        );
        assert_eq!(
            parse_hugepage_size("1GB").expect("1GB should parse"),
            HUGE_1GB
        );
        assert_eq!(
            parse_hugepage_size("1073741824").expect("1GB bytes should parse"),
            HUGE_1GB
        );
    }

    #[test]
    fn parse_512mb_hugepage_size() {
        for input in ["512MB", "512m", " 512mb ", "536870912"] {
            assert_eq!(
                parse_hugepage_size(input).expect("512MB should parse"),
                HUGE_512MB
            );
        }
        let config = HugePageConfig::new(HUGE_512MB).expect("512MB should be supported");
        assert_eq!(config.label(), "512MB");
        assert_eq!(config.align_up(1), HUGE_512MB);
    }

    #[test]
    fn resolve_hugepage_prefers_explicit_values() {
        let resolved = HugePageConfig::resolve_from_inputs(Some(true), Some(HUGE_1GB), false, None)
            .expect("explicit hugepage config should resolve")
            .expect("explicit hugepage config should be enabled");
        assert_eq!(resolved.bytes(), HUGE_1GB);
    }

    #[test]
    fn resolve_hugepage_uses_env_defaults() {
        let resolved = HugePageConfig::resolve_from_inputs(None, None, true, Some("2MB"))
            .expect("env hugepage config should resolve")
            .expect("env hugepage config should be enabled");
        assert_eq!(resolved.bytes(), HUGE_2MB);
    }

    #[test]
    fn resolve_hugepage_can_disable_env() {
        let resolved = HugePageConfig::resolve_from_inputs(Some(false), None, true, Some("1GB"))
            .expect("explicit disable should resolve");
        assert!(resolved.is_none());
    }
}
