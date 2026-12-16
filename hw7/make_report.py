import importlib.util

from reportlab.lib.pagesizes import A4
from reportlab.platypus import HRFlowable, SimpleDocTemplate, Spacer

from common import ROOT, read

spec = importlib.util.spec_from_file_location("hw6_report", ROOT.parent / "hw6/make_report.py")
template = importlib.util.module_from_spec(spec)
spec.loader.exec_module(template)
WIDTH = template.WIDTH


class Report(template.Report):
    def save(self):
        target = ROOT / "output/pdf/Dubovik_Nikita_hw7.pdf"
        target.parent.mkdir(parents=True, exist_ok=True)
        document = SimpleDocTemplate(
            str(target),
            pagesize=A4,
            leftMargin=32,
            rightMargin=32,
            topMargin=48,
            bottomMargin=42,
            title="Потоковая обработка вакансий",
            author="Дубовик Никита",
        )
        document.build(
            self.story, onFirstPage=template.background, onLaterPages=template.background
        )
        print(target)


def main():
    template.register_fonts()
    report = Report()
    p, h, table = report.paragraph, report.heading, report.table
    n = template.number
    selection = read("selection.json")
    experiment = read("experiment_summary.json")
    run = read("run.json")
    restart = read("restart.json")
    mode = "нарезка на части" if experiment["selected_mode"] == "chunks" else "целое описание"
    report.story.append(Spacer(1, 142))
    p("ДОМАШНЕЕ ЗАДАНИЕ 7", "heading")
    p("Потоковая обработка вакансий разработчиков интерфейсов", "cover")
    report.story.append(
        HRFlowable(
            width=130, thickness=3, color=template.COLORS["cyan"], hAlign="LEFT", spaceAfter=30
        )
    )
    p("Apache Kafka, FRIDA-Decisions и Apache Iceberg")
    p("Выполнил Дубовик Никита")
    p("Дата выполнения: 16.12.2026", "small")

    report.section("Данные и схема конвейера")
    p(
        f"Взял {n(selection['silver_rows'])} вакансий из silver.frontend, полученной в ДЗ 6. В этой таблице не было поля description с описанием вакансии. Добавил описания из bronze.vacancies по паре source и vacancy_id."
    )
    p(
        f"Отсортировал вакансии по published_date и числовому vacancy_id по убыванию. Из записей с полностью одинаковым описанием оставил первую. После удаления повторов осталось {n(selection['unique_descriptions'])} записей. Для обработки взял первые 150 вакансий, опубликованных с 12 по 14 сентября 2024 года."
    )
    p(
        "Написал три программы. Отправитель producer.py передаёт вакансии по одной в топик vacancies. Сервис decision.py читает их в составе группы hw7-decision, обращается к отдельно запущенной модели через backend.py и отправляет ответы в топик answers. Приёмник sink.py читает ответы в составе группы hw7-sink и записывает их в таблицу streaming.answers. Использовал каталог hw6/lake/catalog.db, файлы новой таблицы находятся рядом с таблицами ДЗ 6 в hw6/lake/warehouse."
    )
    table(
        ["Топик", "Поля JSON"],
        [
            ["vacancies", "vacancy_id, name, description, sent_at"],
            ["answers", "vacancy_id, grade, work_format, model, answered_at"],
        ],
        [90, WIDTH - 90],
    )
    p(
        "Запустил Kafka 4.1.1 в одном контейнере в режиме KRaft. В каждом топике один раздел и одна копия данных. Время в сообщениях записывается в формате ISO 8601 с часовым поясом UTC. Схемы сообщений сохранил в папке schemas. Отправитель и приёмники проверяют состав полей и допустимые значения."
    )
    h("Подтверждение сообщений")
    p(
        "Отключил автоматическое сохранение позиции чтения. Сервис модели сохраняет ответ и позицию следующего входного сообщения одной транзакцией Kafka. Приёмник читает только завершённые транзакции и подтверждает обработку после записи в Iceberg. При повторном чтении он пропускает уже записанный vacancy_id. В этом запуске с таблицей работает один приёмник."
    )

    report.section("Выбор модели и проверка длинных текстов")
    p(
        "Выбрал ai-forever/FRIDA-Decisions с 823 млн параметров. Запустил её на процессоре через ONNX INT8 с четырьмя потоками. Этот вариант не требует видеокарты. Версии кода и весов указал в model.json, настройки вопросов сохранил в artifacts/backend.json."
    )
    p(
        "Сначала попробовал Laya Multilingual с 322 млн параметров. На выбранных вакансиях она путала офисный и смешанный форматы работы, поэтому заменил её на FRIDA. Ответы Laya сохранил в laya_experiment.json. Дальше приведены результаты FRIDA."
    )
    p(
        "До запуска обработки выбрал 20 самых длинных описаний из подготовленных 150 вакансий. Длину считал по числу символов. Для каждой вакансии сравнил ответ о формате работы по целому описанию и по его частям. Перед обращением к модели убирал разметку HTML. FRIDA обучена на текстах до 512 токенов, то есть единиц, на которые модель разбивает текст. Для целого описания увеличил предел state_max до 8192 и проверял, что текст не обрезан. Описание делил на части по 384 токена с перекрытием 64. В каждую часть добавлял название вакансии. Порядок двух способов обработки чередовал. Пробный запрос перед измерением времени не учитывал."
    )
    p(
        "Ответы по частям объединял с приоритетом: гибрид, удалённо, офис, не указано. Уровень специалиста определял по средним вероятностям четырёх вариантов ответа. Если уровень прямо не назван, модель выбирает один из четырёх вариантов по требованиям задания."
    )
    table(
        ["Показатель", "Результат"],
        [
            ["Изменился формат после нарезки", f"{experiment['changed']} из 20"],
            ["Время целых текстов, с", n(experiment["whole_seconds"], 2)],
            ["Время частей, с", n(experiment["chunks_seconds"], 2)],
            ["Отношение времени частей к целому", n(experiment["time_ratio"], 2)],
            ["Согласовано с разбором текста, целиком", f"{experiment['whole_accepted']} из 20"],
            ["Согласовано с разбором текста, части", f"{experiment['chunks_accepted']} из 20"],
        ],
        [WIDTH - 160, 160],
    )
    p(
        f"Для дальнейшей обработки выбрал способ «{mode}», поскольку он дал больше ответов, согласующихся с условиями вакансий. Измерял время запроса к модели вместе с разбиением текста на токены и объединением ответов. Загрузку модели в это время не включал."
    )
    p(
        "Модель и её запуск на процессоре: https://huggingface.co/ai-forever/FRIDA-Decisions",
        "small",
    )

    report.section("Результаты эксперимента на 20 вакансиях")
    references = {r["vacancy_id"]: r for r in read("format_reference.json")}
    rows = read("experiment.json")
    table(
        ["ID", "Токенов", "Целиком", "По частям", "Допустимый ответ"],
        [
            [
                r["vacancy_id"],
                r["whole"]["description_tokens"],
                r["whole"]["work_format"],
                r["chunks"]["work_format"],
                ", ".join(references[r["vacancy_id"]]["accepted"]),
            ]
            for r in rows
        ],
        [68, 51, 82, 82, WIDTH - 283],
        size=9,
    )
    p(
        "Для проверки прочитал условия этих вакансий и сохранил основания в format_reference.json. При выборе между удалённой работой и гибридом оба ответа допустимы. Если указан только комфортный офис, без режима посещений, допустимы офис и не указано. Число согласованных ответов относится только к этим двадцати вакансиям.",
        "small",
    )
    p(
        "В вакансии 107244776 стажировка удалённая, дальнейшая работа офисная. В 106817546 слово «гибридная» относится к кодовой базе TS/JS, формат работы не указан. Полные вероятности каждой части сохранены в experiment.json.",
        "small",
    )

    report.section("Скорость, отставание обработки и остановка")
    p(
        "Запуск выполнил в Windows с Python 3.12 и Kafka в Docker Desktop. Использовал процессор Intel Core i7-10700K, для модели выделил четыре потока. Модель работала в отдельном процессе. Искусственную задержку при обработке вакансий не добавлял. Скорость и отставание измерял примерно каждые пять секунд. Журнал измерений сохранил в metrics.json и execution.jsonl."
    )
    table(
        ["Метрика", "Значение"],
        [
            ["Обработано вакансий", "150"],
            ["Полное время с остановкой, с", n(run["elapsed_seconds"], 2)],
            ["Скорость с остановкой, вакансий/мин", n(run["vacancies_per_minute_wall"], 2)],
            ["Скорость без паузы, вакансий/мин", n(run["vacancies_per_minute_active"], 2)],
            ["Наибольшее отставание группы", run["max_group_lag"]],
            ["Наибольшее отставание записи в Iceberg", run["max_pipeline_lag"]],
            [
                "Итоговое отставание группы и записи в Iceberg",
                f"{run['final_group_lag']} и {run['final_pipeline_lag']}",
            ],
        ],
        [WIDTH - 150, 150],
    )
    p(
        "Отставание группы считал как разницу между позицией конца топика vacancies и сохранённой позицией чтения группы hw7-decision. Отставание записи в Iceberg считал как число отправленных вакансий минус число записанных ответов. Эти значения могут различаться, пока ответ уже сохранён в Kafka, но ещё не записан в таблицу. Вывод kafka-consumer-groups.sh сохранил в lag_stopped.txt и lag_finished.txt."
    )
    h("Проверка остановки")
    p(
        f"После записи {restart['rows_at_kill']} ответов принудительно завершил процесс decision.py и подождал {n(restart['pause_seconds'], 2)} с. Сохранённая позиция чтения в момент остановки была {restart['committed_at_kill']}, перед повторным запуском осталась {restart['committed_before_restart']}. Во время паузы в Iceberg было {restart['rows_before_restart']} строк."
    )
    p(
        f"После повторного запуска сервис начал чтение с позиции {restart['first_offset_after_restart']}. Она совпала с сохранённой позицией группы. Журналы до и после остановки сохранил в decision_before.jsonl и decision_after.jsonl. Все 150 вакансий дошли до таблицы."
    )

    report.save()


if __name__ == "__main__":
    main()
