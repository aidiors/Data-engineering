from common import ART, dump, encode, event, now, producer, read


def main():
    client = producer()
    sent = []

    def delivered(error, message):
        if error:
            raise RuntimeError(error)
        event("delivered", topic=message.topic(), offset=message.offset())

    for row in read("vacancies.json"):
        value = {key: row[key] for key in ("vacancy_id", "name", "description")}
        value["sent_at"] = now()
        client.produce(
            "vacancies",
            key=str(value["vacancy_id"]),
            value=encode("vacancies", value),
            on_delivery=delivered,
        )
        client.poll(0)
        sent.append(value["vacancy_id"])
    if client.flush(60):
        raise TimeoutError("Undelivered vacancies")
    dump(ART / "sent.json", {"at": now(), "count": len(sent), "ids": sent})
    event("producer_finished", count=len(sent))


if __name__ == "__main__":
    main()
