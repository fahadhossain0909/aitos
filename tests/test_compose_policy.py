from scripts.validate_compose_policy import validate


def valid_model():
    return {
        "services": {
            "redis": {
                "environment": {"REDIS_PASSWORD": "ci-test-password"},
                "command": [
                    "redis-server",
                    "--appendonly",
                    "yes",
                    "--appendfsync",
                    "everysec",
                    "--maxmemory",
                    "1gb",
                    "--maxmemory-policy",
                    "noeviction",
                    "--requirepass",
                    "ci-test-password",
                ],
            },
            "aitos-storage-maintenance": {
                "image": "ghcr.io/example/aitos@sha256:" + "a" * 64,
                "environment": {"DATA_DISK_MIN_FREE_GB": "2.5"},
            },
            "aitos-paper": {
                "image": "ghcr.io/example/aitos@sha256:" + "a" * 64,
                "environment": {"REDIS_PASSWORD": "ci-test-password"},
                "volumes": [{"type": "volume", "target": "/models"}],
            },
            "aitos-live": {
                "image": "ghcr.io/example/aitos@sha256:" + "a" * 64,
                "volumes": [],
            },
        }
    }


def test_compose_policy_accepts_secure_merged_runtime_model():
    assert validate(valid_model()) == []


def test_compose_policy_rejects_replaced_redis_security_command():
    model = valid_model()
    model["services"]["redis"]["command"] = ["redis-server", "--appendonly", "yes"]
    errors = validate(model)
    assert any("--requirepass" in error for error in errors)
    assert any("--maxmemory" in error for error in errors)
    assert any("--maxmemory-policy" in error for error in errors)
    assert any("--appendfsync" in error for error in errors)


def test_compose_policy_rejects_storage_threshold_override():
    model = valid_model()
    model["services"]["aitos-storage-maintenance"]["environment"][
        "DATA_DISK_MIN_FREE_GB"
    ] = "20"
    assert any("DATA_DISK_MIN_FREE_GB" in error for error in validate(model))


def test_compose_policy_rejects_paper_source_mount_and_image_drift():
    model = valid_model()
    model["services"]["aitos-paper"]["volumes"].append(
        {"type": "bind", "source": ".", "target": "/app"}
    )
    model["services"]["aitos-live"]["image"] = "different:tag"
    errors = validate(model)
    assert any("same runtime image" in error for error in errors)
    assert any("bind-mount" in error for error in errors)


def test_compose_policy_requires_all_runtime_workers_to_share_paper_image():
    model = valid_model()
    paper_image = model["services"]["aitos-paper"]["image"]
    model["services"]["aitos-learning"] = {"image": paper_image}
    model["services"]["redis-stream-archive"] = {"image": paper_image}
    assert validate(model) == []

    model["services"]["aitos-learning"]["image"] = "ghcr.io/example/aitos:mutable"
    errors = validate(model)
    assert any("aitos-learning" in error for error in errors)


def test_compose_policy_requires_paper_redis_authentication():
    model = valid_model()
    model["services"]["aitos-paper"]["environment"].pop("REDIS_PASSWORD")
    errors = validate(model)
    assert any(
        "Paper must receive a non-empty REDIS_PASSWORD" in error for error in errors
    )


def test_compose_policy_rejects_public_database_port_publication():
    model = valid_model()
    model["services"]["redis"]["ports"] = [{"published": "6379", "host_ip": "0.0.0.0"}]
    model["services"]["postgres"] = {
        "ports": [{"published": "15432", "host_ip": ""}],
    }
    errors = validate(model)
    assert any("redis publishes database port 6379" in error for error in errors)
    assert any("postgres publishes database port 15432" in error for error in errors)


def test_compose_policy_accepts_loopback_database_port_publication():
    model = valid_model()
    model["services"]["redis"]["ports"] = [
        {"published": "6379", "host_ip": "127.0.0.1"},
    ]
    model["services"]["clickhouse"] = {
        "ports": [{"published": "8123", "host_ip": "::1"}],
    }
    assert validate(model) == []
