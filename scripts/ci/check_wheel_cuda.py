"""Check installed Mooncake ELF files for unintended CUDA dependencies."""

import os
from pathlib import Path
import re
import subprocess
import sys


CUDA_LIBRARY = re.compile(
    r"lib(cuda|cudart|cublas|cufft|curand|cusolver|cusparse|cufile|cupti|"
    r"nvrtc|nvJitLink|nvToolsExt|nvfatbin|nvidia|nccl)\.so(?:\.|$)"
)


def forbidden_dependencies(dynamic, non_cuda):
    for name in re.findall(r"\(NEEDED\).*?\[([^]]+)\]", dynamic):
        match = CUDA_LIBRARY.match(name)
        if match and (non_cuda or match.group(1) == "cuda"):
            yield name


def driver_symbols(symbols):
    # cuFile belongs to libcufile. Weak references and versioned symbols count.
    return re.findall(r"\b[Uw] (cu(?!File)[A-Z]\w*(?:@\S+)?)$", symbols, re.M)


def check_wheel(site_packages, non_cuda):
    failed = False
    checked = 0
    for path in site_packages.rglob("*"):
        if not path.relative_to(site_packages).parts[0].startswith("mooncake"):
            continue
        if not path.is_file():
            continue
        with path.open("rb") as stream:
            if stream.read(4) != b"\x7fELF":
                continue
        checked += 1
        dynamic = subprocess.check_output(["readelf", "-d", path], text=True)
        # Shared objects can have unresolved driver calls without a DT_NEEDED.
        symbols = subprocess.check_output(
            ["nm", "-D", "--undefined-only", path], text=True
        )
        for name in forbidden_dependencies(dynamic, non_cuda):
            print(f"::error file={path}::Unexpected dependency on {name}")
            failed = True
        unresolved = driver_symbols(symbols)
        if unresolved:
            print(
                f"::error file={path}::Unresolved CUDA driver symbols: {', '.join(unresolved)}"
            )
            failed = True
    if not checked:
        raise SystemExit(f"No Mooncake ELF files found in {site_packages}")
    print(f"Checked {checked} Mooncake ELF files")
    return not failed


if __name__ == "__main__":
    non_cuda = os.environ.get("VARIANT_FLAG") == "NON_CUDA_BUILD"
    sys.exit(0 if check_wheel(Path(sys.argv[1]), non_cuda) else 1)
