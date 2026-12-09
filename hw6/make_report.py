import html
import json
import os
from pathlib import Path
from xml.sax.saxutils import escape

from reportlab.lib import colors
from reportlab.lib.pagesizes import A4
from reportlab.lib.styles import ParagraphStyle
from reportlab.pdfbase import pdfmetrics
from reportlab.pdfbase.ttfonts import TTFont
from reportlab.platypus import (
    HRFlowable,
    PageBreak,
    Paragraph,
    Preformatted,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

ROOT = Path(__file__).resolve().parent
ART = ROOT / "artifacts"
WIDTH = A4[0] - 64
PALETTE = {
    "background": "#0A101D",
    "panel": "#0F1929",
    "header": "#1C2940",
    "border": "#293B55",
    "text": "#EDF1FA",
    "cyan": "#79DCFF",
    "muted": "#B8C5DC",
}
COLORS = {name: colors.HexColor(value) for name, value in PALETTE.items()}


def read(name):
    return json.loads((ART / f"{name}.json").read_text(encoding="utf-8"))


def text(value):
    result = str(value)
    if any(char in result for char in ";\u2010\u2011\u2012\u2013\u2014\u2015"):
        raise ValueError(f"Invalid punctuation: {result}")
    return result


def number(value, decimals=0):
    if value is None:
        return "нет"
    return f"{value:,.{decimals}f}".replace(",", " ").replace(".", ",")


def register_fonts():
    directory = Path(os.environ.get("WINDIR", "C:/Windows")) / "Fonts"
    names = {"Text": "times.ttf", "Bold": "timesbd.ttf", "Mono": "consola.ttf"}
    if not (directory / "times.ttf").exists():
        directory = Path("/usr/share/fonts/truetype/dejavu")
        names = {
            "Text": "DejaVuSerif.ttf",
            "Bold": "DejaVuSerif-Bold.ttf",
            "Mono": "DejaVuSansMono.ttf",
        }
    for name, filename in names.items():
        pdfmetrics.registerFont(TTFont(name, str(directory / filename)))
    pdfmetrics.registerFontFamily(
        "Text", normal="Text", bold="Bold", italic="Text", boldItalic="Bold"
    )


class Report:
    def __init__(self):
        self.story = []
        self.html = [
            '<!doctype html><html lang="ru"><meta charset="utf-8">',
            "<title>ДЗ 6. PySpark и Iceberg</title>",
            '<link rel="stylesheet" href="report.css"><body>',
        ]
        self.styles = {}
        for name, font, size, leading, color in [
            ("body", "Text", 11.5, 15.6, "text"),
            ("small", "Text", 9.4, 12.5, "muted"),
            ("title", "Bold", 22, 26, "text"),
            ("heading", "Bold", 14, 18, "cyan"),
            ("cover", "Bold", 29, 33, "text"),
            ("code", "Mono", 8, 11, "text"),
        ]:
            self.styles[name] = ParagraphStyle(
                name,
                fontName=font,
                fontSize=size,
                leading=leading,
                textColor=COLORS[color],
                spaceAfter=12,
                keepWithNext=name in {"title", "heading"},
            )

    def paragraph(self, value, style="body"):
        value = text(value)
        self.story.append(Paragraph(escape(value), self.styles[style]))
        self.html.append(f'<p class="{style}">{html.escape(value)}</p>')

    def section(self, title):
        self.story.append(PageBreak())
        self.paragraph(title, "title")

    def heading(self, title):
        self.paragraph(title, "heading")

    def output(self, value):
        value = text(value)
        self.story.append(Preformatted(value, self.styles["code"]))
        self.html.append(f"<pre>{html.escape(value)}</pre>")

    def table(self, headers, rows, widths, size=9.5):
        style = ParagraphStyle(
            "cell",
            fontName="Text",
            fontSize=size,
            leading=size + 3,
            textColor=COLORS["text"],
        )
        data = [
            [Paragraph(escape(text(v)), style) for v in row] for row in [headers, *rows]
        ]
        table = Table(data, colWidths=widths, repeatRows=1, hAlign="LEFT")
        table.setStyle(
            TableStyle(
                [
                    ("BACKGROUND", (0, 0), (-1, -1), COLORS["panel"]),
                    ("BACKGROUND", (0, 0), (-1, 0), COLORS["header"]),
                    ("BOX", (0, 0), (-1, -1), 0.7, COLORS["border"]),
                    ("LINEBELOW", (0, 0), (-1, 0), 0.7, COLORS["cyan"]),
                    ("LINEBELOW", (0, 1), (-1, -1), 0.35, COLORS["border"]),
                    ("VALIGN", (0, 0), (-1, -1), "TOP"),
                    ("LEFTPADDING", (0, 0), (-1, -1), 7),
                    ("RIGHTPADDING", (0, 0), (-1, -1), 7),
                    ("TOPPADDING", (0, 0), (-1, -1), 6),
                    ("BOTTOMPADDING", (0, 0), (-1, -1), 6),
                ]
            )
        )
        self.story.extend([table, Spacer(1, 10)])
        self.html.append("<table>")
        for i, row in enumerate([headers, *rows]):
            tag = "th" if i == 0 else "td"
            cells = "".join(f"<{tag}>{html.escape(text(v))}</{tag}>" for v in row)
            self.html.append(f"<tr>{cells}</tr>")
        self.html.append("</table>")

    def save(self):
        target = ROOT / "output/pdf/Dubovik_Nikita_variant8_hw6.pdf"
        target.parent.mkdir(parents=True, exist_ok=True)
        document = SimpleDocTemplate(
            str(target),
            pagesize=A4,
            leftMargin=32,
            rightMargin=32,
            topMargin=48,
            bottomMargin=42,
            title="PySpark и Iceberg",
            author="Дубовик Никита",
        )
        document.build(self.story, onFirstPage=background, onLaterPages=background)
        (ROOT / "report.html").write_text(
            "\n".join([*self.html, "</body></html>"]), encoding="utf-8", newline="\n"
        )
        print(target)


def background(canvas, document):
    canvas.saveState()
    canvas.setFillColor(COLORS["background"])
    canvas.rect(0, 0, *A4, fill=1, stroke=0)
    canvas.setStrokeColor(COLORS["border"])
    canvas.setLineWidth(0.45)
    canvas.circle(A4[0] + 8, A4[1] + 8, 115, stroke=1, fill=0)
    canvas.circle(-35, -32, 114, stroke=1, fill=0)
    if document.page > 1:
        canvas.setFont("Text", 10)
        canvas.setFillColor(COLORS["cyan"])
        canvas.drawString(32, A4[1] - 23, "FRONTEND")
        canvas.setStrokeColor(COLORS["cyan"])
        canvas.setLineWidth(1.6)
        canvas.line(32, A4[1] - 32, A4[0] - 100, A4[1] - 32)
        canvas.setStrokeColor(colors.HexColor("#A78BFA"))
        canvas.line(A4[0] - 100, A4[1] - 32, A4[0] - 32, A4[1] - 32)
    canvas.setFillColor(colors.HexColor("#7285A2"))
    canvas.setFont("Text", 9)
    canvas.drawString(32, 22, "Инженерия данных")
    canvas.drawRightString(A4[0] - 32, 22, str(document.page))
    canvas.restoreState()


def main():
    register_fonts()
    report = Report()
    content = json.loads((ROOT / "report_text.json").read_text(encoding="utf-8"))
    p, h, table = report.paragraph, report.heading, report.table

    def section(key):
        report.section(content[key]["title"])
        for paragraph in content[key]["paragraphs"]:
            p(paragraph)

    report.story.append(Spacer(1, 142))
    p("ДОМАШНЕЕ ЗАДАНИЕ 6", "heading")
    p("Медианные зарплаты Frontend-разработчиков", "cover")
    report.story.append(
        HRFlowable(
            width=130, thickness=3, color=COLORS["cyan"], hAlign="LEFT", spaceAfter=30
        )
    )
    p("PySpark, Apache Iceberg и SQLite")
    p("Выполнил Дубовик Никита")
    p("Индивидуальный вариант 8", "small")
    p(f"Дата выполнения: {read('run')['as_of']}", "small")
    section("data")
    report.output("SHA-256\n" + read("source")["sha256"])
    run = read("run")
    table(
        ["Таблица", "Строк", "Содержание"],
        [
            ["bronze.vacancies", number(run["bronze_rows"]), "Все ИТ-вакансии"],
            ["silver.frontend", number(run["silver_rows"]), "Frontend, вариант 8"],
            [
                "gold.skill_salaries",
                number(run["gold_groups"]),
                "Навыки, пары и тройки",
            ],
        ],
        [180, 90, WIDTH - 270],
    )
    section("silver")
    table(
        ["Месяц", "Вакансий", "С зарплатой"],
        [
            [r["month"], number(r["vacancies"]), number(r["salary_count"])]
            for r in read("silver_months")
        ],
        [WIDTH / 3] * 3,
    )
    section("quality")
    reasons = [
        ("required_fields", "Пустые source, ID и название мешают учёту"),
        ("publication_date", "Ошибочная или будущая дата искажает месяцы"),
        ("salary_bounds", "Нечисловые, неположительные и обратные границы"),
        ("salary_unit", "Неизвестный gross или курс мешает сравнению сумм"),
        ("salary_range", "Чистая сумма вне 10 000-2 000 000 RUB"),
        ("skills_structure", "Пустые и повторные навыки искажают сочетания"),
        ("duplicate_identity", "Повтор source/ID увеличивает число вакансий"),
    ]
    failed = read("quality")["failed_rows"]
    table(
        ["Проверка", "Что выявляет", "Строк"],
        [[key, reason, str(failed[key])] for key, reason in reasons],
        [115, WIDTH - 160, 45],
        size=9,
    )
    h("Зарплаты вне диапазона")
    table(
        ["ID", "Валюта", "gross", "Чистая сумма, RUB"],
        [
            [
                r["vacancy_id"],
                r["currency"],
                r["gross"],
                number(r["salary_net_candidate"], 2),
            ]
            for r in read("salary_anomalies")
        ],
        [100, 80, 80, WIDTH - 260],
    )
    for k, title in [
        (1, "Отдельные навыки"),
        (2, "Пары навыков"),
        (3, "Тройки навыков"),
    ]:
        report.section(title)
        p(content["gold"][str(k)])
        for threshold in [30, 10]:
            h(f"Топ-10 при пороге {threshold} зарплат")
            rows = [r for r in read(f"top10_threshold{threshold}") if r["k"] == k]
            table(
                ["Навыки", "Вакансий", "Зарплат", "Медиана, RUB"],
                [
                    [
                        r["skills"],
                        number(r["vacancies"]),
                        number(r["salary_count"]),
                        number(r["median_salary"], 2),
                    ]
                    for r in rows
                ],
                [WIDTH - 200, 60, 55, 85],
                size=9,
            )
    section("comparison")
    h("Примеры сверки")
    compared = [r for r in read("hw3_top10_comparison") if r["rank"] <= 3]
    table(
        ["Стек", "Зарплат ДЗ 3", "Медиана ДЗ 3", "Новая медиана"],
        [
            [
                r["skills"],
                number(r["hw3_count"]),
                number(r["hw3_median"], 2),
                number(r["median_salary"], 2),
            ]
            for r in compared
        ],
        [WIDTH - 230, 65, 80, 85],
        size=9,
    )
    section("snapshots")
    h("Вывод истории таблицы, время UTC")
    report.output(
        "\n".join(
            f"{r['made_current_at']}\n"
            f"  snapshot_id = {r['snapshot_id']}\n"
            f"  parent_id   = {r['parent_id']}"
            for r in read("history")
        )
    )
    report.output(
        "\n".join(
            f"{r['name']:<5} {r['type']:<6} {r['snapshot_id']}" for r in read("refs")
        )
    )
    table(
        ["Размер", "Групп", "Медиан при 30", "При 10", "Добавлено"],
        [
            [
                str(r["k"]),
                number(r["groups"]),
                number(r["medians_at_30"]),
                number(r["medians_at_10"]),
                number(r["newly_available_medians"]),
            ]
            for r in read("version_summary")
        ],
        [70, 105, 135, 105, WIDTH - 415],
    )
    section("ml")
    ml = read("ml_metrics")
    table(
        ["Часть", "Вакансий", "Frontend"],
        [
            ["Обучение", number(ml["train_rows"]), number(ml["train_positive"])],
            ["Проверка", number(ml["test_rows"]), number(ml["test_positive"])],
        ],
        [WIDTH / 3] * 3,
    )
    table(
        ["Метрика", "Значение", "Метрика", "Значение"],
        [
            [
                "Precision",
                number(ml["precision"], 4),
                "Recall",
                number(ml["recall"], 4),
            ],
            [
                "F1 класса Frontend",
                number(ml["positive_f1"], 4),
                "PR-AUC",
                number(ml["pr_auc"], 4),
            ],
            [
                "ROC-AUC",
                number(ml["roc_auc"], 4),
                "Accuracy",
                number(ml["accuracy"], 4),
            ],
        ],
        [170, 95, 170, WIDTH - 435],
    )
    table(
        ["Фактический класс", "Предсказан Frontend", "Предсказан другой"],
        [
            ["Frontend", number(ml["tp"]), number(ml["fn"])],
            ["Другой", number(ml["fp"]), number(ml["tn"])],
        ],
        [175, 180, WIDTH - 355],
    )
    section("checks")
    report.output((ART / "quality_checks.txt").read_text(encoding="utf-8"))
    verification = read("archive_verification")
    report.output(
        "\n".join(
            f"{key} = {verification[key]}"
            for key in ["bronze_rows", "silver_rows", "gold_rows", "snapshots"]
        )
    )
    h("Команды из каталога hw6")
    report.output(
        "pip install -r requirements-lock.txt\n"
        "python -m unittest -v test_pipeline\n"
        "ruff check .\nruff format --check .\nty check .\n"
        "python pipeline.py --csv /path/it_vacancies_2024.csv\n"
        "python make_report.py\npython restore_catalog.py lake"
    )
    h("Источники")
    p(
        "ДЗ 3: github.com/aidiors/Data-engineering, коммит "
        "f1abea89658dd42f1613faf291a28b0caa8e5432. Курсы валют: "
        "www.cbr.ru/development/SXML/. Ставки НДФЛ 2024 года: "
        "«Налоговые вести Красноярского края», № 7, июль 2024, с. 4.",
        "small",
    )
    report.save()


if __name__ == "__main__":
    main()
