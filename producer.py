import json
import random
import time
import uuid
from collections import Counter
from datetime import datetime, timezone
from typing import Any

from botocore.exceptions import ClientError

from config import (
    KINESIS_STREAM_NAME,
    kinesis_client,
)

MAX_RETRIES = 3

PRODUCTS = [
    ("Laptop", 55000),
    ("Monitor", 18000),
    ("Keyboard", 1500),
    ("Mouse", 700),
    ("Headphones", 3000),
]

CITIES = [
    "Indore",
    "Bhopal",
    "Pune",
    "Mumbai",
    "Khandwa",
]


def create_sales_event(
    order_number: int,
) -> dict[str, Any]:
    product, price = random.choice(PRODUCTS)
    quantity = random.randint(1, 3)

    return {
        "event_id": str(uuid.uuid4()),
        "event_type": "order_created",
        "order_id": f"ORD{order_number:04d}",
        "customer_id": (
            f"C{random.randint(101, 999)}"
        ),
        "product": product,
        "quantity": quantity,
        "price": price,
        "total_amount": quantity * price,
        "city": random.choice(CITIES),
        "event_time": datetime.now(
            timezone.utc
        ).isoformat(),
    }


def convert_to_kinesis_record(
    event: dict[str, Any],
) -> dict[str, Any]:
    return {
        "Data": json.dumps(
            event,
            separators=(",", ":"),
        ).encode("utf-8"),
        "PartitionKey": event["order_id"],
    }


def display_event(
    event: dict[str, Any],
) -> None:
    print(f"Event ID: {event['event_id']}")
    print(f"Order ID: {event['order_id']}")
    print(
        f"Customer ID: "
        f"{event['customer_id']}"
    )
    print(f"Product: {event['product']}")
    print(f"Quantity: {event['quantity']}")
    print(f"Price: {event['price']}")
    print(
        f"Total amount: "
        f"{event['total_amount']}"
    )
    print(f"City: {event['city']}")
    print(f"Event time: {event['event_time']}")


def send_single_record(
    event: dict[str, Any],
) -> str:
    response = kinesis_client.put_record(
        StreamName=KINESIS_STREAM_NAME,
        Data=json.dumps(
            event,
            separators=(",", ":"),
        ).encode("utf-8"),
        PartitionKey=event["order_id"],
    )

    shard_id = response["ShardId"]

    print("\nSingle record sent")
    print("=" * 70)

    display_event(event)

    print(
        f"Partition key: "
        f"{event['order_id']}"
    )
    print(f"Shard ID: {shard_id}")
    print(
        f"Sequence number: "
        f"{response['SequenceNumber']}"
    )

    return shard_id


def send_batch(
    events: list[dict[str, Any]],
) -> tuple[
    Counter[str],
    list[dict[str, Any]],
]:
    pending_events = events.copy()

    shard_distribution: Counter[str] = Counter()

    for attempt in range(1, MAX_RETRIES + 1):
        records = [
            convert_to_kinesis_record(event)
            for event in pending_events
        ]

        response = kinesis_client.put_records(
            StreamName=KINESIS_STREAM_NAME,
            Records=records,
        )

        failed_count = response[
            "FailedRecordCount"
        ]

        successful_count = (
            len(records) - failed_count
        )

        print("\nBatch attempt")
        print("=" * 70)
        print(f"Attempt: {attempt}")
        print(
            f"Records submitted: "
            f"{len(records)}"
        )
        print(
            f"Successful records: "
            f"{successful_count}"
        )
        print(
            f"Failed records: "
            f"{failed_count}"
        )

        failed_events: list[
            dict[str, Any]
        ] = []

        for index, result in enumerate(
            response["Records"]
        ):
            event = pending_events[index]

            if "ErrorCode" in result:
                failed_events.append(event)

                print(
                    f"\nFailed: "
                    f"{event['order_id']}"
                )
                print(
                    f"Error code: "
                    f"{result['ErrorCode']}"
                )
                print(
                    f"Error message: "
                    f"{result.get(
                        'ErrorMessage',
                        'No error message',
                    )}"
                )

            else:
                shard_id = result["ShardId"]

                shard_distribution[
                    shard_id
                ] += 1

                print(
                    f"\nSuccess: "
                    f"{event['order_id']}"
                )
                print(
                    f"Partition key: "
                    f"{event['order_id']}"
                )
                print(
                    f"Shard ID: {shard_id}"
                )
                print(
                    f"Sequence number: "
                    f"{result['SequenceNumber']}"
                )

        if not failed_events:
            print(
                "\nAll batch records were "
                "sent successfully."
            )

            return (
                shard_distribution,
                [],
            )

        pending_events = failed_events

        if attempt < MAX_RETRIES:
            delay = (
                2 ** (attempt - 1)
                + random.uniform(0, 1)
            )

            print(
                f"\nWaiting {delay:.2f} seconds "
                "before retrying failed records..."
            )

            time.sleep(delay)

    print(
        f"\nUnable to send "
        f"{len(pending_events)} record(s) "
        f"after {MAX_RETRIES} attempts."
    )

    for event in pending_events:
        print(
            f"Unsent event: "
            f"{event['event_id']} | "
            f"Order: {event['order_id']}"
        )

    return (
        shard_distribution,
        pending_events,
    )


def display_shard_distribution(
    distribution: Counter[str],
) -> None:
    print("\nFinal shard distribution")
    print("=" * 70)

    if not distribution:
        print(
            "No records were successfully sent."
        )
        return

    total_records = sum(
        distribution.values()
    )

    for shard_id, record_count in sorted(
        distribution.items()
    ):
        percentage = (
            record_count / total_records
        ) * 100

        print(
            f"{shard_id}: "
            f"{record_count} record(s) "
            f"({percentage:.2f}%)"
        )

    print(f"\nTotal records: {total_records}")


def main() -> None:
    try:
        print("Kinesis producer started")
        print("=" * 70)
        print(
            f"Target stream: "
            f"{KINESIS_STREAM_NAME}"
        )

        complete_distribution: Counter[
            str
        ] = Counter()

        # Send one event using put_record().
        single_event = create_sales_event(
            order_number=1
        )

        single_shard_id = send_single_record(
            single_event
        )

        complete_distribution[
            single_shard_id
        ] += 1

        # Send nine events using put_records().
        batch_events = [
            create_sales_event(
                order_number=number
            )
            for number in range(2, 11)
        ]

        (
            batch_distribution,
            unsent_events,
        ) = send_batch(batch_events)

        complete_distribution.update(
            batch_distribution
        )

        display_shard_distribution(
            complete_distribution
        )

        print("\nProducer summary")
        print("=" * 70)
        print("Events generated: 10")
        print(
            f"Events successfully sent: "
            f"{sum(
                complete_distribution.values()
            )}"
        )
        print(
            f"Events not sent: "
            f"{len(unsent_events)}"
        )

        if not unsent_events:
            print(
                "Producer execution completed "
                "successfully."
            )
        else:
            print(
                "Producer completed with "
                "unsent records."
            )

    except ClientError as error:
        error_code = (
            error.response["Error"]["Code"]
        )

        error_message = (
            error.response["Error"]["Message"]
        )

        print("\nKinesis operation failed")
        print(f"Error code: {error_code}")
        print(f"Message: {error_message}")

        if error_code == (
            "ResourceNotFoundException"
        ):
            print(
                "The Kinesis stream does not "
                "exist. Run create_resources.py "
                "before running producer.py."
            )

        elif error_code == (
            "ProvisionedThroughputExceededException"
        ):
            print(
                "The stream write capacity was "
                "exceeded. Reduce the sending rate "
                "or increase the number of shards."
            )

        elif error_code in {
            "AccessDeniedException",
            "UnrecognizedClientException",
        }:
            print(
                "Check the local Moto endpoint "
                "and dummy credentials in config.py."
            )

    except ConnectionError:
        print(
            "\nCould not connect to Moto Server."
        )
        print(
            "Start Moto using: "
            "uv run moto_server "
            "-H 127.0.0.1 -p 5000"
        )

    except Exception as error:
        print(f"\nUnexpected error: {error}")


if __name__ == "__main__":
    main()