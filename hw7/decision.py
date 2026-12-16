import requests
from confluent_kafka import TopicPartition

from common import (
    BACKEND,
    DECISION_GROUP,
    consumer,
    decode,
    encode,
    event,
    now,
    producer,
    read,
)


def main():
    client = consumer(DECISION_GROUP, "vacancies")
    output = producer(transactional=True)
    output.init_transactions(60)
    mode = read("experiment_summary.json")["selected_mode"]
    session = requests.Session()
    try:
        while True:
            message = client.poll(1)
            if message is None:
                continue
            vacancy = decode("vacancies", message)
            event("inference_start", vacancy_id=vacancy["vacancy_id"], offset=message.offset())
            response = session.post(
                BACKEND + "/decide",
                json={"name": vacancy["name"], "description": vacancy["description"], "mode": mode},
                timeout=600,
            )
            response.raise_for_status()
            result = response.json()
            value = {
                "vacancy_id": vacancy["vacancy_id"],
                "grade": result["grade"],
                "work_format": result["work_format"],
                "model": result["model"],
                "answered_at": now(),
            }
            output.begin_transaction()
            try:
                output.produce(
                    "answers", key=str(value["vacancy_id"]), value=encode("answers", value)
                )
                output.send_offsets_to_transaction(
                    [TopicPartition(message.topic(), message.partition(), message.offset() + 1)],
                    client.consumer_group_metadata(),
                    60,
                )
                output.commit_transaction(60)
            except BaseException:
                output.abort_transaction(60)
                raise
            event(
                "answered",
                vacancy_id=value["vacancy_id"],
                offset=message.offset(),
                seconds=result["seconds"],
                grade=value["grade"],
                work_format=value["work_format"],
            )
    finally:
        client.close()


if __name__ == "__main__":
    main()
