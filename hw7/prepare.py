import hashlib

from common import ART, LAKE, catalog, dump


def main():
    cat = catalog()
    silver = cat.load_table("silver.frontend")
    bronze = cat.load_table("bronze.vacancies")
    rows = (
        silver.scan(
            selected_fields=("source", "vacancy_id", "vacancy_id_num", "name", "published_date")
        )
        .to_arrow()
        .to_pylist()
    )
    keys = {(r["source"], r["vacancy_id"]) for r in rows}
    descriptions = {}
    for batch in bronze.scan(
        selected_fields=("source", "vacancy_id", "description")
    ).to_arrow_batch_reader():
        for row in batch.to_pylist():
            key = row["source"], row["vacancy_id"]
            if key in keys:
                if key in descriptions:
                    raise ValueError(f"Duplicate Bronze identity {key}")
                descriptions[key] = row["description"]
    rows.sort(key=lambda r: (r["published_date"], r["vacancy_id_num"]), reverse=True)
    seen = set()
    unique = []
    for row in rows:
        description = descriptions[(row["source"], row["vacancy_id"])]
        if description in seen:
            continue
        if not isinstance(description, str):
            raise ValueError("Missing description")
        seen.add(description)
        unique.append(
            {
                "vacancy_id": row["vacancy_id_num"],
                "name": row["name"],
                "description": description,
                "published_date": row["published_date"].isoformat(),
            }
        )
    selected = unique[:150]
    assert len(selected) == len({r["vacancy_id"] for r in selected}) == 150
    dump(ART / "vacancies.json", selected)
    dump(
        ART / "selection.json",
        {
            "lake": str(LAKE),
            "silver_table": "silver.frontend",
            "silver_snapshot": silver.current_snapshot().snapshot_id,
            "bronze_snapshot": bronze.current_snapshot().snapshot_id,
            "silver_rows": len(rows),
            "unique_descriptions": len(unique),
            "selected": len(selected),
            "order": ["published_date DESC", "vacancy_id_num DESC"],
            "description_source": "bronze.vacancies joined on source and vacancy_id",
            "first": {k: selected[0][k] for k in ("vacancy_id", "published_date")},
            "last": {k: selected[-1][k] for k in ("vacancy_id", "published_date")},
            "sha256": hashlib.sha256((ART / "vacancies.json").read_bytes()).hexdigest(),
        },
    )
    print(f"Selected {len(selected)} vacancies")


if __name__ == "__main__":
    main()
