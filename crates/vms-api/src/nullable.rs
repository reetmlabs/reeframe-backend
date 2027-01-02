//! Serde helper for PATCH fields where `null` and a missing field mean different things.

use serde::{Deserialize, Deserializer};

/// Reads a present field as `Some`, so `null` becomes `Some(None)` (clear) and
/// only a missing field stays `None` (keep). Use with `#[serde(default)]`.
pub fn deserialize<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Option::<T>::deserialize(deserializer).map(Some)
}

#[cfg(test)]
mod tests {
    use serde::Deserialize;

    #[derive(Deserialize)]
    struct Body {
        #[serde(default, deserialize_with = "super::deserialize")]
        field: Option<Option<String>>,
    }

    fn parse(json: &str) -> Option<Option<String>> {
        serde_json::from_str::<Body>(json).unwrap().field
    }

    #[test]
    fn null_clears_a_missing_field_keeps_and_a_value_sets() {
        assert_eq!(parse(r#"{"field":null}"#), Some(None));
        assert_eq!(parse("{}"), None);
        assert_eq!(parse(r#"{"field":"x"}"#), Some(Some("x".into())));
    }
}
