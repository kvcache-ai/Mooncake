use crate::{Result, StoreError};

const THP_2MB: usize = 2 * 1024 * 1024;
const ENV_USE_HUGEPAGE: &str = "MC_STORE_USE_HUGEPAGE";
const ENV_HUGEPAGE_SIZE: &str = "MC_STORE_HUGEPAGE_SIZE";

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TransparentHugePageConfig {
    bytes: usize,
}

impl TransparentHugePageConfig {
    pub const DEFAULT_BYTES: usize = THP_2MB;

    pub fn new(bytes: usize) -> Result<Self> {
        match bytes {
            THP_2MB => Ok(Self { bytes }),
            other => Err(StoreError::Allocator(format!(
                "unsupported transparent hugepage size {other}; only 2MB is supported"
            ))),
        }
    }

    pub fn bytes(self) -> usize {
        self.bytes
    }

    pub fn label(self) -> &'static str {
        match self.bytes {
            THP_2MB => "2MB",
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
        let env_enabled = std::env::var(ENV_USE_HUGEPAGE)
            .ok()
            .map(|value| parse_env_bool(&value));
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
        env_enabled: Option<bool>,
        env_size: Option<&str>,
    ) -> Result<Option<Self>> {
        let enabled = enabled_override
            .or(env_enabled)
            .unwrap_or(size_override.is_some() || env_size.is_some());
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

pub fn parse_hugepage_size(input: &str) -> Result<usize> {
    let normalized = input.trim().to_ascii_lowercase();
    match normalized.as_str() {
        "2m" | "2mb" | "2097152" => Ok(THP_2MB),
        other => Err(StoreError::Allocator(format!(
            "unsupported transparent hugepage size '{other}'; only 2MB is supported"
        ))),
    }
}

fn parse_env_bool(value: &str) -> bool {
    !matches!(
        value.trim().to_ascii_lowercase().as_str(),
        "" | "0" | "f" | "false" | "n" | "no" | "off"
    )
}

fn align_up(value: usize, alignment: usize) -> usize {
    let mask = alignment.saturating_sub(1);
    value.saturating_add(mask) & !mask
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_supported_hugepage_sizes() {
        assert_eq!(
            parse_hugepage_size("2MB").expect("2MB should parse"),
            THP_2MB
        );
        assert_eq!(parse_hugepage_size("2m").expect("2m should parse"), THP_2MB);
        assert!(parse_hugepage_size("1GB").is_err());
    }

    #[test]
    fn resolve_hugepage_prefers_explicit_values() {
        let error = TransparentHugePageConfig::resolve_from_inputs(
            Some(true),
            Some(1024 * 1024 * 1024),
            None,
            None,
        )
        .expect_err("1GB THP must be rejected");
        assert!(error.to_string().contains("only 2MB is supported"));
    }

    #[test]
    fn resolve_hugepage_uses_env_defaults() {
        let resolved =
            TransparentHugePageConfig::resolve_from_inputs(None, None, Some(true), Some("2MB"))
                .expect("env hugepage config should resolve")
                .expect("env hugepage config should be enabled");
        assert_eq!(resolved.bytes(), THP_2MB);
    }

    #[test]
    fn resolve_hugepage_can_disable_env() {
        let resolved = TransparentHugePageConfig::resolve_from_inputs(
            Some(false),
            None,
            Some(true),
            Some("2MB"),
        )
        .expect("explicit disable should resolve");
        assert!(resolved.is_none());
    }

    #[test]
    fn resolve_hugepage_falsey_env_disables_size() {
        let resolved =
            TransparentHugePageConfig::resolve_from_inputs(None, None, Some(false), Some("2MB"))
                .expect("falsey environment should resolve");
        assert!(resolved.is_none());
    }
}
