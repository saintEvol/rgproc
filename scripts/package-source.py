#!/usr/bin/env python3
"""Package the exact Cargo sources and lockfile for a standalone build."""

import argparse
import gzip
import os
import tarfile
import tempfile
import tomllib
from pathlib import Path


def main():
    root = Path(__file__).resolve().parent.parent
    package = tomllib.loads((root / "Cargo.toml").read_text())["package"]
    name = f"{package['name']}-{package['version']}"

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "output",
        type=Path,
        nargs="?",
        default=root / "target" / "package" / f"{name}-source.tar.gz",
    )
    output = parser.parse_args().output.resolve()
    files = [
        root / path
        for path in (
            "Cargo.toml",
            "Cargo.lock",
            "README.md",
            ".config/nextest.toml",
            "third_party/openraft/LICENSE-APACHE",
            "third_party/openraft/LICENSE-MIT",
            "third_party/openraft/README.md",
        )
    ]
    for directory, pattern in (
        ("docs", "*.md"),
        ("examples", "*.rs"),
        ("scripts", "*.py"),
        ("src", "*.rs"),
        ("tests", "*.rs"),
    ):
        files.extend((root / directory).rglob(pattern))
    for path in files:
        if not path.is_file() or path.resolve() != path:
            parser.error(f"source package requires a regular file at {path.relative_to(root)}")
    if output in files:
        parser.error("the archive would overwrite one of its source files")

    output.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(dir=output.parent, delete=False) as destination:
        staged = Path(destination.name)
        try:
            with gzip.GzipFile(filename="", fileobj=destination, mode="wb", mtime=0) as gzip_stream:
                with tarfile.open(fileobj=gzip_stream, mode="w") as archive:
                    for path in sorted(files):
                        with path.open("rb") as content:
                            info = tarfile.TarInfo(f"{name}/{path.relative_to(root).as_posix()}")
                            info.size = os.fstat(content.fileno()).st_size
                            info.mode = 0o644
                            archive.addfile(info, content)
            destination.close()
            staged.replace(output)
        finally:
            staged.unlink(missing_ok=True)
    print(output)


if __name__ == "__main__":
    main()
