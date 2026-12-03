//! A batch's fingerprint: its tool's name and its config in canonical JSON
//! (object keys sorted, recursively), so two configs that differ only in
//! key order have the same one. Natively the daemon routes each fingerprint
//! to a worker of its own (`registry`); a WebAssembly module instance serves
//! one (`module`), and reports it in its string form (`Fingerprint::abi`).

use serde_json::Value;

#[derive(Debug, PartialEq, Eq, Hash, Clone)]
pub struct Fingerprint {
    pub tool: String,
    pub canonical_config: String,
}

impl Fingerprint {
    pub fn new(tool: &str, config: &Value) -> Self {
        Self {
            tool: tool.to_string(),
            canonical_config: canonical_json(config),
        }
    }

    /// The fingerprint as one string, the canonical JSON of `[tool,
    /// config]`: equal for two fingerprints exactly when they are equal.
    #[cfg_attr(not(any(target_os = "emscripten", test)), allow(dead_code))]
    pub fn abi(&self) -> String {
        format!(
            "[{},{}]",
            Value::from(self.tool.as_str()),
            self.canonical_config
        )
    }
}

/// `value` as JSON, with every object's keys sorted.
fn canonical_json(value: &Value) -> String {
    fn canonicalize(value: &Value) -> Value {
        match value {
            Value::Object(map) => {
                let mut entries: Vec<(&String, &Value)> = map.iter().collect();
                entries.sort_by(|a, b| a.0.cmp(b.0));
                let canonical: serde_json::Map<String, Value> = entries
                    .into_iter()
                    .map(|(k, v)| (k.clone(), canonicalize(v)))
                    .collect();
                Value::Object(canonical)
            }
            Value::Array(items) => Value::Array(items.iter().map(canonicalize).collect()),
            other => other.clone(),
        }
    }
    serde_json::to_string(&canonicalize(value)).unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn test_canonical_json_orders_keys() {
        let a = json!({"a": 1, "b": 2});
        let b = json!({"b": 2, "a": 1});
        assert_eq!(canonical_json(&a), canonical_json(&b));
        assert_eq!(canonical_json(&a), r#"{"a":1,"b":2}"#);
    }

    #[test]
    fn test_canonical_json_recurses_into_nested_objects() {
        let a = json!({"outer": {"a": 1, "b": 2}, "x": 3});
        let b = json!({"x": 3, "outer": {"b": 2, "a": 1}});
        assert_eq!(canonical_json(&a), canonical_json(&b));
    }

    #[test]
    fn test_canonical_json_preserves_array_order() {
        let a = json!({"v": [3, 1, 2]});
        let b = json!({"v": [1, 2, 3]});
        assert_ne!(canonical_json(&a), canonical_json(&b));
    }

    #[test]
    fn test_fingerprint_equal_for_reordered_keys() {
        let a = Fingerprint::new("prodigal", &json!({"meta_mode": true, "trans_table": 11}));
        let b = Fingerprint::new("prodigal", &json!({"trans_table": 11, "meta_mode": true}));
        assert_eq!(a, b);
    }

    /// The string form is equal for two fingerprints exactly when the
    /// fingerprints are, and is JSON: `[tool, config]`, config canonical.
    #[test]
    fn test_the_abi_string_is_equal_exactly_when_the_fingerprints_are() {
        let cases = [
            ("prodigal", json!({"meta_mode": true, "trans_table": 11})),
            ("prodigal", json!({"trans_table": 11, "meta_mode": true})),
            ("prodigal", json!({"meta_mode": false})),
            ("prodigal", json!({})),
            ("prodigal", json!(null)),
            ("prodigal-train", json!({})),
            ("fasttree", json!({"gtrrates": [1, 2, 3, 4, 5, 6]})),
            ("fasttree", json!({"gtrrates": [6, 5, 4, 3, 2, 1]})),
            ("fasttree", json!({"seed": 1})),
            ("fasttree", json!({"seed": 1.0})),
            ("a\",\"b", json!({})),
            ("a", json!({"\",\"b": 1})),
            (
                "bowtie2-align",
                json!({"index_path": "/i", "rg": {"b": 1, "a": 2}}),
            ),
            (
                "bowtie2-align",
                json!({"rg": {"a": 2, "b": 1}, "index_path": "/i"}),
            ),
        ];
        for (tool_a, config_a) in &cases {
            for (tool_b, config_b) in &cases {
                let (a, b) = (
                    Fingerprint::new(tool_a, config_a),
                    Fingerprint::new(tool_b, config_b),
                );
                assert_eq!(a == b, a.abi() == b.abi(), "{} vs {}", a.abi(), b.abi());
            }
            let abi = Fingerprint::new(tool_a, config_a).abi();
            let parsed: Value = serde_json::from_str(&abi).unwrap();
            assert_eq!(parsed, json!([tool_a, config_a]), "{abi}");
        }
    }
}
