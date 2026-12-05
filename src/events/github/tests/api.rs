use super::*;

#[test]
fn validates_repo_names_and_rejects_hostile_inputs() {
    for good in ["owner/name", "PixelFred0/agent-bots", "a_b.c-1/x.y-z_2"] {
        assert!(validate_repo(good).is_ok(), "{good}");
    }
    for bad in [
        "",
        "owner",
        "owner/name/extra",
        "/name",
        "owner/",
        "-owner/name",
        "../name",
        "owner/..",
        "owner/name; rm -rf /",
        "owner/name\n--flag",
        "owner/name with space",
    ] {
        assert!(validate_repo(bad).is_err(), "{bad}");
    }
}

#[test]
fn validates_numeric_ids() {
    assert_eq!(validate_numeric_id("46510523707").unwrap(), 46510523707);
    assert_eq!(validate_numeric_id("42").unwrap(), 42);
    for bad in ["", "-1", "42; id", "12a", " 12", "--help"] {
        assert!(validate_numeric_id(bad).is_err(), "{bad}");
    }
}

#[test]
fn parses_the_three_gh_json_shapes() {
    assert_eq!(parse_default_branch(REPO_VIEW_FIXTURE).unwrap(), "main");
    assert!(parse_default_branch(r#"{"defaultBranchRef": null}"#).is_err());

    let runs = parse_failed_runs(RUN_LIST_FIXTURE).unwrap();
    assert_eq!(runs.len(), 2);
    assert_eq!(runs[0].database_id, 46510523707);
    assert_eq!(runs[0].workflow_name, "CI");
    assert_eq!(runs[0].head_branch, "main");
    assert_eq!(runs[0].created_at, utc("2026-12-01T00:10:00Z"));

    let issues = parse_open_issues(ISSUE_LIST_FIXTURE).unwrap();
    assert_eq!(issues.len(), 2);
    assert_eq!(issues[0].number, 42);
    assert_eq!(issues[0].author, "octocat");
    assert_eq!(issues[1].number, 43);
    assert_eq!(issues[1].author, "unknown");
}

#[tokio::test]
#[ignore = "run by gh_child_process_does_not_see_the_discord_token"]
async fn probe_gh_child_env() {
    assert_eq!(
        std::env::var(executor::DISCORD_TOKEN_VAR).as_deref(),
        Ok("secret-token")
    );
    let dir = tempfile::tempdir().unwrap();
    let script = crate::test_support::executor::fake_command(
        dir.path(),
        "fake-gh",
        "printf '%s' \"${DISCORD_TOKEN-unset}\"",
    );
    let cli = GhCli::new(script.to_string_lossy().into_owned());
    let out = cli.run_gh(&[]).await.unwrap();
    assert_eq!(out, "unset");
}

#[test]
fn gh_child_process_does_not_see_the_discord_token() {
    let status = std::process::Command::new(std::env::current_exe().unwrap())
        .args([
            "--exact",
            "github::tests::probe_gh_child_env",
            "--ignored",
            "--quiet",
        ])
        .env(executor::DISCORD_TOKEN_VAR, "secret-token")
        .status()
        .unwrap();
    assert!(status.success(), "DISCORD_TOKEN leaked to gh child process");
}

#[test]
fn validates_branch_names_and_rejects_flag_or_hostile_inputs() {
    for good in ["main", "release/v1.2", "feat_1-test", "2026.12"] {
        assert!(validate_branch(good).is_ok(), "{good}");
    }
    for bad in [
        "",
        "-main",
        "--branch",
        ".hidden",
        "a..b",
        "a//b",
        "branch/",
        "branch.",
        "branch.lock",
        "main; rm -rf /",
        "main\n--flag",
        "branch with space",
    ] {
        assert!(validate_branch(bad).is_err(), "{bad}");
    }
    assert!(parse_default_branch(r#"{"defaultBranchRef": {"name": "--evil"}}"#).is_err());
}
