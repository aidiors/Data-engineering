import argparse
import hashlib
import json
import zipfile
from pathlib import Path

ROOT = Path(__file__).resolve().parent
REPO = ROOT.parent


def main():
    parser = argparse.ArgumentParser(description="Frontend vacancies")
    parser.add_argument("destination", type=Path)
    args = parser.parse_args()
    lake = ROOT / "lake"
    (lake / "bundle.json").write_text(
        json.dumps({"lake_uri": lake.as_uri(), "format": 1}, indent=2), encoding="utf-8"
    )
    excluded = {
        ".git",
        ".venv",
        "__pycache__",
        ".pytest_cache",
        ".ruff_cache",
        ".ty_cache",
    }
    args.destination.parent.mkdir(parents=True, exist_ok=True)
    with zipfile.ZipFile(
        args.destination, "w", zipfile.ZIP_DEFLATED, compresslevel=6
    ) as archive:
        for path in sorted(REPO.rglob("*")):
            if path.is_file() and not excluded.intersection(
                path.relative_to(REPO).parts
            ):
                archive.write(path, Path("Data-engineering") / path.relative_to(REPO))
    digest = hashlib.file_digest(args.destination.open("rb"), "sha256").hexdigest()
    args.destination.with_suffix(".zip.sha256").write_text(
        f"{digest}  {args.destination.name}\n", encoding="utf-8"
    )
    print(
        json.dumps(
            {
                "archive": str(args.destination),
                "bytes": args.destination.stat().st_size,
                "sha256": digest,
            }
        )
    )


if __name__ == "__main__":
    main()
