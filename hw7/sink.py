import pyarrow as pa

from common import ANSWER_SCHEMA, SINK_GROUP, TABLE, catalog, consumer, decode, event


def main():
    cat = catalog()
    cat.create_namespace_if_not_exists("streaming")
    table = cat.create_table_if_not_exists(TABLE, schema=ANSWER_SCHEMA)
    saved = set(table.scan(selected_fields=("vacancy_id",)).to_arrow()["vacancy_id"].to_pylist())
    client = consumer(SINK_GROUP, "answers")
    try:
        while True:
            message = client.poll(1)
            if message is None:
                continue
            value = decode("answers", message)
            inserted = value["vacancy_id"] not in saved
            if inserted:
                table.append(pa.Table.from_pylist([value], schema=ANSWER_SCHEMA))
                saved.add(value["vacancy_id"])
            client.commit(message=message, asynchronous=False)
            event(
                "persisted",
                vacancy_id=value["vacancy_id"],
                offset=message.offset(),
                inserted=inserted,
                rows=len(saved),
            )
    finally:
        client.close()


if __name__ == "__main__":
    main()
