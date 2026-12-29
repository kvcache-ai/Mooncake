"""Reject invalid prefix eviction factors before the HA supervisor starts."""

from pathlib import Path
import subprocess
import sys
import tempfile


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as path:
        config = Path(path) / "master.yaml"
        for value in ("-1", ".inf", ".nan"):
            config.write_text(f"eviction_age_ms_per_prefix_token: {value}\n")
            result = subprocess.run(
                [
                    sys.argv[1],
                    f"--config_path={config}",
                    "--enable_ha=true",
                    "--logtostderr",
                ],
                capture_output=True,
                text=True,
                timeout=10,
            )
            assert result.returncode == 1, (value, result.returncode, result.stderr)
            assert (
                "eviction_age_ms_per_prefix_token must be finite and non-negative"
                in result.stderr
            ), (value, result.stderr)
