#![allow(non_snake_case)]

pub mod r2;
pub mod simdata;
pub mod training;

pub mod types {
    pub mod training;
}

pub fn parseBoolFlag(raw: Option<&str>) -> bool {
    let Some(val) = raw else {
        return false;
    };
    matches!(
        val.trim().to_ascii_lowercase().as_str(),
        "1" | "true" | "yes" | "on"
    )
}

pub fn readNewStatisticsTables() -> bool {
    let raw = std::env::var("READ_NEW_STATISTICS_TABLES").ok();
    parseBoolFlag(raw.as_deref())
}

#[cfg(test)]
mod tests {
    use super::parseBoolFlag;

    #[test]
    fn parseBoolFlagDefaultsFalseAndAcceptsTruthyValues() {
        assert!(!parseBoolFlag(None));
        assert!(!parseBoolFlag(Some("")));
        assert!(!parseBoolFlag(Some("false")));
        assert!(!parseBoolFlag(Some("0")));
        assert!(!parseBoolFlag(Some("no")));
        assert!(!parseBoolFlag(Some("invalid")));

        assert!(parseBoolFlag(Some("true")));
        assert!(parseBoolFlag(Some("TRUE")));
        assert!(parseBoolFlag(Some(" 1 ")));
        assert!(parseBoolFlag(Some("yes")));
        assert!(parseBoolFlag(Some("on")));
    }
}
