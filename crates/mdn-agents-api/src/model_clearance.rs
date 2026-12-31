//! Classification of Foundry data and the clearance of the model that reads it.

use serde::{Deserialize, Serialize};
use serde_json::Value;

/// The key of the label in `_meta` of an MCP result.
pub(crate) const CLASSIFICATION_META_KEY: &str = "mdn.foundry/classification";

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "UPPERCASE")]
pub(crate) enum Sensitivity {
    Public,
    Internal,
    Confidential,
    Restricted,
}

/// How sensitive data is, or what a model may see.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct Classification {
    sensitivity: Sensitivity,
    compartments: Vec<String>,
}

impl Classification {
    /// A valid label of the contract `mdn-classification-v1`. `None`: the classification is unknown.
    pub(crate) fn from_label(_label: &Value) -> Option<Self> {
        None
    }

    /// A clearance covers data up to its sensitivity and only in its compartments.
    pub(crate) fn covers(&self, _data: &Self) -> bool {
        false
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use sha2::{Digest, Sha256};

    use super::*;

    /// A copy of the file in MDN-Foundry. Foundry owns the contract.
    const CONTRACT: &str =
        include_str!("../../../contracts/classification/mdn-classification-v1.json");
    const CONTRACT_SHA256: &str =
        "39e734b2e65c64ff95886dcc1230dab5f5c27bf8d66f6fb37a0ed40adad274bf";

    #[test]
    fn labels_and_clearances_follow_the_shared_contract() {
        assert_eq!(hex::encode(Sha256::digest(CONTRACT)), CONTRACT_SHA256);
        let contract: Value = serde_json::from_str(CONTRACT).expect("contract");
        assert_eq!(contract["contract"], "mdn-classification-v1");
        assert_eq!(contract["mcpMetaKey"], CLASSIFICATION_META_KEY);

        let valid = |label: &Value| Classification::from_label(label).expect("valid label");
        for case in contract["cases"].as_array().expect("cases") {
            let name = &case["name"];
            let observed: Vec<_> = case["observations"]
                .as_array()
                .expect("observations")
                .iter()
                .map(valid)
                .collect();
            let cap = case.get("cap").map(valid);
            if case["expected"].is_null() {
                // Foundry leaves the label out if the data is above the cap of the client.
                if let Some(cap) = cap {
                    assert!(!observed.iter().all(|data| cap.covers(data)), "{name}");
                }
                continue;
            }
            let label = valid(&case["expected"]);
            assert_eq!(json!(label), case["expected"], "{name}");
            assert!(observed.iter().all(|data| label.covers(data)), "{name}");
            if let Some(cap) = cap {
                assert!(cap.covers(&label), "{name}");
            }
        }
        for case in contract["invalid"].as_array().expect("invalid labels") {
            assert_eq!(
                Classification::from_label(&case["value"]),
                None,
                "{}",
                case["name"]
            );
        }
        // serde also reads a struct from an array.
        assert_eq!(Classification::from_label(&json!(["INTERNAL", []])), None);
    }

    #[test]
    fn a_label_has_at_most_100_compartments_of_80_characters() {
        let compartments =
            |count: usize| -> Vec<_> { (0..count).map(|n| format!("c{n:03}")).collect() };
        for (compartments, valid) in [
            (compartments(100), true),
            (compartments(101), false),
            (vec!["a".repeat(80)], true),
            (vec!["a".repeat(81)], false),
            (vec![String::new()], false),
        ] {
            let label = json!({ "sensitivity": "INTERNAL", "compartments": compartments });
            assert_eq!(
                Classification::from_label(&label).is_some(),
                valid,
                "{label}"
            );
        }
    }
}
