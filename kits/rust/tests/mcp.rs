//! The kit's MCP tools: the copy beside the code is the shared file, every tool is declared on its
//! domain with an area (off until an app names it), and no tool is a sign-in, a secret or a key.

use kernable::tools_of;
use kit::{kit_domains, mcp::kit_tools};

#[test]
fn the_kits_copy_of_mcp_tools_json_is_the_shared_fixture() {
    let root = env!("CARGO_MANIFEST_DIR");
    let shared = std::fs::read_to_string(format!("{root}/../fixtures/mcp-tools.json")).unwrap();
    assert_eq!(kit::mcp::KIT_TOOLS, shared);
}

#[test]
fn the_kit_offers_its_reads_with_mcp_on_its_writes_once_allowed_exactly_the_files() {
    let domains = kit_domains();
    let file = kit_tools();
    let reads = file.iter().filter(|t| t.get("area").is_none()).count();
    assert_eq!(tools_of(&domains, "mcp", &[]).unwrap().len(), reads);
    assert!(
        file.iter()
            .filter(|t| t["kind"] == "command")
            .all(|t| t.get("area").is_some()),
        "every write needs allowing"
    );
    let tools = tools_of(&domains, "mcp", &["kit".to_owned()]).unwrap();
    let mut offered: Vec<String> = tools
        .iter()
        .map(|t| format!("{}.{}", t.domain, t.tool_type))
        .collect();
    offered.sort();
    let mut declared: Vec<String> = file
        .iter()
        .map(|t| t["type"].as_str().unwrap().to_owned())
        .collect();
    declared.sort();
    assert_eq!(offered, declared);
    for t in &tools {
        let d = file
            .iter()
            .find(|d| d["type"] == format!("{}.{}", t.domain, t.tool_type))
            .unwrap();
        assert_eq!(t.kind, d["kind"], "{}", t.name);
        assert_eq!(t.description, d["description"]);
    }
    let mut groups: Vec<String> = tools_of(&domains, "mcp", &["kit.groups".to_owned()])
        .unwrap()
        .into_iter()
        .filter(|t| t.annotations["readOnlyHint"] == false)
        .map(|t| t.name)
        .collect();
    groups.sort();
    assert_eq!(
        groups,
        [
            "group_CreateGroup",
            "group_SetPermissions",
            "group_UpdateGroup"
        ]
    );
}

#[test]
fn no_sign_in_secret_key_or_owner_is_ever_a_tool() {
    let never = [
        "SignIn",
        "Session",
        "Password",
        "Passkey",
        "Totp",
        "SecondFactor",
        "RecoveryCodes",
        "ApiKey",
        "Sso",
        "Account",
        "Owner",
        "DeleteTenant",
        "SuspendTenant",
        "Token",
        "Accept",
        "Join",
    ];
    for t in kit_tools() {
        let ty = t["type"].as_str().unwrap();
        assert!(!never.iter().any(|n| ty.contains(n)), "{ty}");
    }
    assert!(
        !kit::mcp::KIT_TOOLS.contains("\"owner\""),
        "owners cannot be invited by an agent"
    );
}
