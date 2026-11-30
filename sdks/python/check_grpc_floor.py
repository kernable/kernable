"""Refuses generated stubs that need a newer grpcio than the package allows (`make py`).

grpc_tools writes the version it is into the stubs, and they refuse to import on an older grpcio:
a release whose tools were newer than pyproject.toml's `grpcio>=` floor, even by a patch
version (1.85.4 against 1.85), broke every project that still had a grpcio at that floor.
"""

import pathlib
import re
import sys

here = pathlib.Path(__file__).parent
stubs = (here / "kernable/v1/kernable_pb2_grpc.py").read_text()
generated = re.search(r"GRPC_GENERATED_VERSION = '([0-9.]+)'", stubs).group(1)
floor = re.search(r'"grpcio>=([0-9.]+)"', (here / "pyproject.toml").read_text()).group(1)


def parts(v: str) -> tuple[int, ...]:
    # 1.85 is 1.85.0: the stubs compare to the patch.
    return (tuple(int(p) for p in v.split(".")) + (0, 0, 0))[:3]


if parts(generated) > parts(floor):
    sys.exit(
        f"the stubs need grpcio>={generated}, but pyproject.toml allows grpcio>={floor}: "
        "raise the floor, or pin grpcio-tools in requirements.txt to it"
    )
