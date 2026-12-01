"""Phase 1 smoke tests verifying the GridPulse package and directory structure."""

import importlib
import unittest
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parents[2]


class TestProjectFoundation(unittest.TestCase):
    """Verify the baseline package imports and project directories exist."""

    def test_packages_are_importable(self) -> None:
        packages = [
            "gridpulse",
            "gridpulse.common",
            "gridpulse.simulator",
            "gridpulse.ingestion",
            "gridpulse.storage",
            "gridpulse.api",
            "gridpulse.dashboard",
        ]
        for pkg in packages:
            module = importlib.import_module(pkg)
            self.assertIsNotNone(module)

    def test_required_directories_exist(self) -> None:
        required_dirs = [
            ".github/workflows",
            "docs",
            "infra/docker",
            "infra/postgres",
            "infra/k8s",
            "scripts",
            "src/gridpulse",
            "tests/unit",
            "tests/integration",
        ]
        for rel_path in required_dirs:
            full_path = REPO_ROOT / rel_path
            self.assertTrue(full_path.is_dir(), f"Missing directory: {rel_path}")


if __name__ == "__main__":
    unittest.main()
