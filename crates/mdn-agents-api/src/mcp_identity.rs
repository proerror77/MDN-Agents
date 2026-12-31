#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_shared_vector_matches_byte_for_byte() {
        let v: Value = serde_json::from_str(include_str!(
            "../../../contracts/on-behalf-of/mdn-on-behalf-of-v1.json"
        ))
        .unwrap();
        let person = McpIdentity::person(
            v["token"].as_str().unwrap(),
            v["subject"].as_str().unwrap().into(),
            v["keyId"].as_str().unwrap(),
            v["privateKeyPem"].as_str().unwrap(),
        )
        .unwrap();
        let now = v["now"].as_i64().unwrap();
        let actual = person.assertion(now).unwrap().unwrap();
        assert!(actual == v["valid"].as_str().unwrap());
        assert!(person.assertion(now + 1).unwrap().unwrap() != actual);
        assert!(
            McpIdentity::Service(Some("example"))
                .assertion(now)
                .unwrap()
                .is_none()
        );
    }
}
