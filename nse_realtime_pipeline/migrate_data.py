import argparse
import shutil
from pathlib import Path

import duckdb


def migrate(source, target, force=False):
    source = Path(source)
    target = Path(target)
    target.mkdir(parents=True, exist_ok=True)

    if not source.exists():
        raise SystemExit(f"Source not found: {source}")

    # Copy everything (CSVs, parquets, .compacted markers, duckdb) without overwriting.
    for item in source.iterdir():
        dest = target / item.name
        if item.is_dir():
            if dest.exists():
                # Merge directory contents.
                for child in item.iterdir():
                    cdest = dest / child.name
                    if cdest.exists() and not force:
                        continue
                    if child.is_dir():
                        shutil.copytree(child, cdest, dirs_exist_ok=True)
                    else:
                        shutil.copy2(child, cdest)
            else:
                shutil.copytree(item, dest)
        else:
            if dest.exists() and not force:
                print(f"Skip existing: {dest}")
                continue
            shutil.copy2(item, dest)
            print(f"Copied: {item.name}")

    # Verify DuckDB row counts.
    src_db = source / "nse.duckdb"
    tgt_db = target / "nse.duckdb"
    if src_db.exists() and tgt_db.exists():
        src_count = duckdb.connect(str(src_db)).execute(
            "SELECT COUNT(*) FROM ohlcv"
        ).fetchone()[0]
        tgt_count = duckdb.connect(str(tgt_db)).execute(
            "SELECT COUNT(*) FROM ohlcv"
        ).fetchone()[0]
        if src_count != tgt_count:
            print(
                f"WARNING: DuckDB row mismatch: source={src_count}, target={tgt_count}"
            )
        else:
            print(f"DuckDB verified: {tgt_count} rows")

    # Verify CSV counts per day.
    for day_dir in sorted(source.iterdir()):
        if not day_dir.is_dir() or day_dir.name.startswith("."):
            continue
        tday = target / day_dir.name
        src_csvs = {p.name for p in day_dir.glob("*.csv")}
        tgt_csvs = {p.name for p in tday.glob("*.csv")} if tday.exists() else set()
        if src_csvs and not src_csvs.issubset(tgt_csvs):
            print(
                f"WARNING: missing CSVs in {day_dir.name}: "
                f"{sorted(src_csvs - tgt_csvs)}"
            )
        else:
            if src_csvs:
                print(f"CSVs verified for {day_dir.name}: {len(src_csvs)} file(s)")

    print("Migration complete.")


def main():
    parser = argparse.ArgumentParser(description="Migrate pipeline data safely.")
    parser.add_argument("--source", required=True, help="Source data directory")
    parser.add_argument("--target", required=True, help="Target data directory")
    parser.add_argument(
        "--force", action="store_true", help="Overwrite existing files"
    )
    args = parser.parse_args()
    migrate(args.source, args.target, force=args.force)


if __name__ == "__main__":
    main()
