import html
import json
import os
import re
import time
from contextlib import asynccontextmanager
from importlib.metadata import version
from pathlib import Path
from typing import Literal

import uvicorn
from fastapi import FastAPI
from frida_decisions import OnnxJudge
from pydantic import BaseModel

from common import ART, MODEL, ROOT, dump, event

QUESTIONS = {
    "grade": {
        "type": "choice",
        "instructions": "Какой грейд требуется по названию, опыту и обязанностям вакансии?",
        "criteria": {
            "junior": "Начинающий разработчик, стажёр, небольшой опыт, работа с наставником.",
            "middle": "Самостоятельный разработчик с опытом, решает типовые задачи.",
            "senior": "Старший разработчик, сложные задачи, архитектура, большой опыт.",
            "lead": "Руководитель команды разработки, тимлид, управление людьми.",
        },
    },
    "work_format": {
        "type": "choice",
        "instructions": "Какой формат работы предложен кандидату? Если формат прямо не назван, ответ 'не указано'.",
        "criteria": {
            "офис": "Обязательная работа в офисе, удалённая работа не предусмотрена.",
            "гибрид": "Часть дней в офисе, часть из дома, регулярные посещения офиса.",
            "удалённо": "Можно работать дистанционно без обязательных регулярных посещений офиса.",
            "не указано": "В тексте не сказано, где работает сотрудник. Упоминание адреса или уютного офиса само по себе не задаёт формат.",
        },
    },
}
agent = None


@asynccontextmanager
async def lifespan(app):
    global agent
    spec = json.loads((ROOT / "model.json").read_text(encoding="utf-8"))
    location = os.environ.get("HW7_MODEL_PATH")
    agent = OnnxJudge.from_pretrained(
        Path(location).resolve() if location else MODEL,
        revision=spec["revision"],
        threads=4,
        state_max=8192,
        rows_per_forward=1,
    )
    agent.config.max_row_tokens = 8704
    dump(
        ART / "backend.json",
        {
            **spec,
            "runtime": version("frida-decisions"),
            "onnxruntime": version("onnxruntime"),
            "device": "cpu",
            "threads": 4,
            "questions": QUESTIONS,
        },
    )
    event("backend_ready", device="cpu", model=MODEL)
    yield


app = FastAPI(lifespan=lifespan)


class Vacancy(BaseModel):
    name: str
    description: str
    mode: Literal["whole", "chunks"] = "whole"
    format_only: bool = False


def plain(value):
    return re.sub(r"\s+", " ", html.unescape(re.sub(r"<[^>]+>", " ", value))).strip()


@app.get("/health")
def health():
    return {"ready": agent is not None, "model": MODEL}


@app.post("/decide")
def decide(vacancy: Vacancy):
    started = time.perf_counter()
    name = plain(vacancy.name)
    description = plain(vacancy.description)
    ids = agent.text.encode(description)
    if vacancy.mode == "chunks":
        pieces = []
        for start in range(0, max(1, len(ids)), 320):
            pieces.append(
                agent.text.tokenizer.decode(ids[start : start + 384], skip_special_tokens=True)
            )
            if start + 384 >= len(ids):
                break
    else:
        pieces = [description]
    questions = {"work_format": QUESTIONS["work_format"]} if vacancy.format_only else QUESTIONS
    results = []
    for piece in pieces:
        result = agent(
            {
                "state": f"Название вакансии: {name}\nОписание вакансии: {piece}",
                "questions": questions,
            }
        )
        if result["usage"]["state_truncated"]:
            raise ValueError("Input was truncated")
        results.append(result["answers"])
    formats = [r["work_format"]["choice"] for r in results]
    work_format = next((f for f in ("гибрид", "удалённо", "офис") if f in formats), "не указано")
    output = {
        "work_format": work_format,
        "model": MODEL,
        "seconds": time.perf_counter() - started,
        "description_tokens": len(ids),
        "parts": results,
    }
    if not vacancy.format_only:
        probabilities = {
            key: sum(r["grade"]["probabilities"][key] for r in results) / len(results)
            for key in QUESTIONS["grade"]["criteria"]
        }
        output["grade"] = max(probabilities, key=probabilities.get)
    return output


if __name__ == "__main__":
    uvicorn.run(app, host="127.0.0.1", port=18087)
