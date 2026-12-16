import time

import requests

from common import ART, BACKEND, dump, event, read


def main():
    session = requests.Session()
    warmup = session.post(
        BACKEND + "/decide",
        json={"name": "Frontend", "description": "Удалённая работа", "format_only": True},
        timeout=600,
    )
    warmup.raise_for_status()
    rows = sorted(read("vacancies.json"), key=lambda r: len(r["description"]), reverse=True)[:20]
    results = []
    for index, row in enumerate(rows):
        item = {
            "vacancy_id": row["vacancy_id"],
            "name": row["name"],
            "characters": len(row["description"]),
        }
        modes = ("whole", "chunks") if index % 2 == 0 else ("chunks", "whole")
        for mode in modes:
            started = time.perf_counter()
            response = session.post(
                BACKEND + "/decide",
                json={
                    "name": row["name"],
                    "description": row["description"],
                    "mode": mode,
                    "format_only": True,
                },
                timeout=600,
            )
            response.raise_for_status()
            item[mode] = {**response.json(), "http_seconds": time.perf_counter() - started}
        item["changed"] = item["whole"]["work_format"] != item["chunks"]["work_format"]
        results.append(item)
        dump(ART / "experiment.json", results)
        event(
            "experiment",
            vacancy_id=row["vacancy_id"],
            index=index + 1,
            whole=item["whole"]["work_format"],
            chunks=item["chunks"]["work_format"],
        )
    summary = {
        "count": len(results),
        "changed": sum(r["changed"] for r in results),
        "whole_seconds": sum(r["whole"]["http_seconds"] for r in results),
        "chunks_seconds": sum(r["chunks"]["http_seconds"] for r in results),
        "chunk_tokens": 384,
        "overlap_tokens": 64,
        "whole_max_len": 8192,
    }
    summary["time_ratio"] = summary["chunks_seconds"] / summary["whole_seconds"]
    reference = {r["vacancy_id"]: r["accepted"] for r in read("format_reference.json")}
    for mode in ("whole", "chunks"):
        summary[mode + "_accepted"] = sum(
            r[mode]["work_format"] in reference[r["vacancy_id"]] for r in results
        )
    summary["selected_mode"] = (
        "chunks" if summary["chunks_accepted"] > summary["whole_accepted"] else "whole"
    )
    dump(ART / "experiment_summary.json", summary)


if __name__ == "__main__":
    main()
