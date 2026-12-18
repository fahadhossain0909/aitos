from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def test_auto_fix_workflow_is_read_only_and_does_not_shell_interpolate_commit_text():
    source = (ROOT / ".github/workflows/auto-fix.yml").read_text(encoding="utf-8")

    assert "contents: read" in source
    assert "contents: write" not in source
    assert "git commit" not in source
    assert "git push" not in source
    assert "--fix" not in source
    assert "github.event.head_commit.message" not in source


def test_ci_test_environment_uses_disposable_credentials_not_repository_secrets():
    source = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")
    test_env = source.split("      - name: Create .env file for tests", 1)[1].split(
        "      - name: Run unit and integration tests", 1
    )[0]
    compose_setup = source.split("      - name: Prepare safe CI environment", 1)[
        1
    ].split("      - name: Validate Docker Compose configuration", 1)[0]

    assert "ci-only-not-a-secret" in test_env
    assert "secrets." not in test_env
    assert "DATABASE_URL=sqlite:///./.ci-test.db" in test_env
    assert "AITOS_RUNTIME_IMAGE=ghcr.io/" in compose_setup


def test_compose_ci_validates_normalized_model_not_only_yaml_syntax():
    source = (ROOT / ".github/workflows/ci.yml").read_text(encoding="utf-8")

    assert "docker compose config --format json" in source
    assert "scripts/validate_compose_policy.py" in source
    assert "AITOS_REQUIRE_DIGEST_IMAGES=true" in source


def test_staging_validation_is_opt_in_with_short_default_and_bounded_profiles():
    source = (ROOT / ".github/workflows/staging-cd.yml").read_text(encoding="utf-8")

    assert "workflow_dispatch:" in source
    assert "deployment_mode:" in source
    assert "default: publish_only" in source
    assert "allow_degraded_previous_paper:" in source
    assert "type: boolean" in source
    assert "default: false" in source
    assert "ALLOW_DEGRADED_PREVIOUS_PAPER" in source
    assert "- publish_only" in source
    assert "- deploy" in source
    assert "confirm_deploy:" not in source
    assert "test_profile:" in source
    assert "default: smoke" in source
    assert "- smoke" in source
    assert "- standard" in source
    assert "- extended" in source
    assert "'300'" in source
    assert "'1800'" in source
    assert "'5400'" in source
    readiness = (ROOT / "scripts" / "staging_soak_readiness.sh").read_text(
        encoding="utf-8"
    )
    assert "DEADLINE=$((START + DURATION_SECONDS))" in readiness
    assert "envs: SOAK_DURATION_SECONDS,SOAK_TEST_PROFILE" in source
    assert "pull_request:" not in source.split("permissions:", 1)[0]
    assert "push:" not in source.split("permissions:", 1)[0]
    assert "DEADLINE=$((START + 5400))" not in source


def test_staging_audit_distinguishes_deploy_failure_from_skipped_validation():
    source = (ROOT / ".github/workflows/staging-cd.yml").read_text(encoding="utf-8")
    deploy = source.split("      - name: Deploy immutable branch image to staging", 1)[
        1
    ].split("      - name:", 1)[0]
    gate = source.split("      - name: Enforce staging audit gate", 1)[1].split(
        "      - name: Cleanup SSH key", 1
    )[0]

    assert "id: deploy_image" in deploy
    assert "steps.deploy_image.outcome" in gate
    assert "steps.staging_observation.outcome" in gate
    assert gate.index("steps.deploy_image.outcome") < gate.index(
        "steps.staging_observation.outcome"
    )
    assert "Staging deployment failed" in gate
    assert "Deployment completed, but selected staging paper validation" in gate
