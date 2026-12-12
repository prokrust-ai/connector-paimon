use std::process::Command;

#[test]
fn failed_startup_emits_one_json_error_per_mode() {
    for (args, component) in [
        (vec![], "connector-runtime"),
        (vec!["controller"], "connector-controller"),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_prokrust-connector-paimon"))
            .args(args)
            .env("PROKRUST_CONNECTOR_SOURCE_JSON", "private-test-marker")
            .env_remove("POD_NAMESPACE")
            .output()
            .unwrap();
        assert!(!output.status.success());
        let stderr = String::from_utf8(output.stderr).unwrap();
        let record: serde_json::Value = serde_json::from_str(&stderr).unwrap();
        assert_eq!(record["component"], component);
        assert_eq!(record["provider"], "paimon");
        assert_eq!(record["level"], "error");
        assert!(
            record["message"]
                .as_str()
                .is_some_and(|msg| !msg.is_empty())
        );
        assert!(!stderr.contains("private-test-marker"));
    }
}
