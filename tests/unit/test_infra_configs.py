"""Unit tests validating Docker, Kubernetes, CI, and secret-hygiene configurations."""

from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


def test_docker_and_ci_files_exist_without_hardcoded_dev_passwords() -> None:
    tracked_infra_files = [
        REPO_ROOT / ".dockerignore",
        REPO_ROOT / ".env.example",
        REPO_ROOT / "docker-compose.yml",
        REPO_ROOT / "infra" / "docker" / "Dockerfile",
        REPO_ROOT / ".github" / "workflows" / "ci.yml",
        REPO_ROOT / "src" / "gridpulse" / "common" / "config.py",
    ]
    for path in tracked_infra_files:
        assert path.is_file(), f"Missing file: {path}"
        content = path.read_text(encoding="utf-8")
        assert "gridpulse_dev_password" not in content, (
            f"Hardcoded dev password found in tracked file: {path}"
        )

    dockerfile = (REPO_ROOT / "infra" / "docker" / "Dockerfile").read_text(encoding="utf-8")
    assert "USER gridpulse" in dockerfile
    for target in ("AS kafka-init", "AS ingestion", "AS simulator", "AS api"):
        assert target in dockerfile


def test_kubernetes_manifests_exist_with_probes_and_resource_limits() -> None:
    k8s_dir = REPO_ROOT / "infra" / "k8s"
    expected_files = [
        "00-namespace.yaml",
        "01-configmap.yaml",
        "02-secret.example.yaml",
        "03-postgres.yaml",
        "04-kafka.yaml",
        "05-bootstrap-job.yaml",
        "06-ingestion.yaml",
        "07-simulator.yaml",
        "08-api.yaml",
    ]
    for filename in expected_files:
        path = k8s_dir / filename
        assert path.is_file(), f"Missing Kubernetes manifest: {filename}"
        text = path.read_text(encoding="utf-8")
        assert "apiVersion:" in text
        assert "kind:" in text

    # Ensure secret template never contains real credentials
    secret_text = (k8s_dir / "02-secret.example.yaml").read_text(encoding="utf-8")
    assert "REPLACE_WITH_SECURE_POSTGRES_PASSWORD" in secret_text

    # Ensure workload manifests define resource requests/limits and probes
    for workload in ("03-postgres.yaml", "04-kafka.yaml", "06-ingestion.yaml", "08-api.yaml"):
        text = (k8s_dir / workload).read_text(encoding="utf-8")
        assert "requests:" in text and "limits:" in text
        assert "livenessProbe:" in text

    api_manifest = (k8s_dir / "08-api.yaml").read_text(encoding="utf-8")
    assert "readinessProbe:" in api_manifest
    assert "path: /health" in api_manifest
    assert "HorizontalPodAutoscaler" in api_manifest


def test_ci_workflow_runs_pytest_frontend_tests_and_ruff() -> None:
    ci_text = (REPO_ROOT / ".github" / "workflows" / "ci.yml").read_text(encoding="utf-8")
    assert "ruff check src tests scripts" in ci_text
    assert "pytest" in ci_text
    assert "node --test tests/frontend/dashboard.test.mjs" in ci_text
    assert "docker compose build" in ci_text
