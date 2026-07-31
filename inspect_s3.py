import gzip
import json
from collections import defaultdict
from typing import Any

from botocore.exceptions import ClientError

from config import (
    S3_BUCKET_NAME,
    S3_ERROR_PREFIX,
    S3_RAW_PREFIX,
    s3_client,
)


def list_objects(
    prefix: str,
) -> list[dict[str, Any]]:
    paginator = s3_client.get_paginator(
        "list_objects_v2"
    )

    objects: list[dict[str, Any]] = []

    for page in paginator.paginate(
        Bucket=S3_BUCKET_NAME,
        Prefix=f"{prefix}/",
    ):
        objects.extend(
            page.get("Contents", [])
        )

    return objects


def display_object_list(
    objects: list[dict[str, Any]],
    title: str,
) -> None:
    print(f"\n{title}")
    print("=" * 70)

    if not objects:
        print("No objects found.")
        return

    sorted_objects = sorted(
        objects,
        key=lambda item: item["LastModified"],
    )

    for item in sorted_objects:
        print(f"Key: {item['Key']}")
        print(f"Size: {item['Size']} bytes")
        print(
            f"Last modified: "
            f"{item['LastModified']}"
        )
        print("-" * 70)


def get_latest_object(
    objects: list[dict[str, Any]],
) -> dict[str, Any] | None:
    if not objects:
        return None

    return max(
        objects,
        key=lambda item: item["LastModified"],
    )


def download_object(
    object_key: str,
) -> tuple[bytes, dict[str, Any]]:
    response = s3_client.get_object(
        Bucket=S3_BUCKET_NAME,
        Key=object_key,
    )

    object_data = response["Body"].read()

    metadata = {
        "content_type": response.get(
            "ContentType"
        ),
        "content_encoding": response.get(
            "ContentEncoding"
        ),
        "metadata": response.get(
            "Metadata",
            {},
        ),
    }

    return object_data, metadata


def decompress_json_lines(
    compressed_data: bytes,
) -> str:
    decompressed_data = gzip.decompress(
        compressed_data
    )

    return decompressed_data.decode("utf-8")


def parse_json_lines(
    json_lines: str,
) -> list[dict[str, Any]]:
    events: list[dict[str, Any]] = []

    for line_number, line in enumerate(
        json_lines.splitlines(),
        start=1,
    ):
        cleaned_line = line.strip()

        if not cleaned_line:
            continue

        try:
            event = json.loads(cleaned_line)

            if not isinstance(event, dict):
                print(
                    f"Skipping line {line_number}: "
                    "the value is not a JSON object."
                )
                continue

            events.append(event)

        except json.JSONDecodeError as error:
            print(
                f"Invalid JSON on line "
                f"{line_number}: {error}"
            )

    return events


def display_sales_events(
    events: list[dict[str, Any]],
) -> None:
    print("\nSales records")
    print("=" * 70)

    if not events:
        print("No valid sales records found.")
        return

    for index, event in enumerate(
        events,
        start=1,
    ):
        print(f"\nRecord {index}")
        print("-" * 50)
        print(f"Event ID: {event.get('event_id')}")
        print(
            f"Event type: "
            f"{event.get('event_type')}"
        )
        print(f"Order ID: {event.get('order_id')}")
        print(
            f"Customer ID: "
            f"{event.get('customer_id')}"
        )
        print(f"Product: {event.get('product')}")
        print(f"Quantity: {event.get('quantity')}")
        print(f"Price: {event.get('price')}")
        print(
            f"Total amount: "
            f"{event.get('total_amount')}"
        )
        print(f"City: {event.get('city')}")
        print(
            f"Event time: "
            f"{event.get('event_time')}"
        )


def display_sales_summary(
    events: list[dict[str, Any]],
) -> None:
    if not events:
        return

    total_sales = 0.0
    city_sales: dict[str, float] = defaultdict(
        float
    )
    product_quantities: dict[str, int] = (
        defaultdict(int)
    )

    for event in events:
        total_amount = event.get(
            "total_amount",
            0,
        )

        quantity = event.get(
            "quantity",
            0,
        )

        city = event.get(
            "city",
            "Unknown",
        )

        product = event.get(
            "product",
            "Unknown",
        )

        if isinstance(total_amount, (int, float)):
            total_sales += float(total_amount)
            city_sales[city] += float(total_amount)

        if isinstance(quantity, int):
            product_quantities[product] += quantity

    print("\nSales summary")
    print("=" * 70)
    print(f"Records inspected: {len(events)}")
    print(f"Total sales: ₹{total_sales:,.2f}")

    print("\nSales by city")

    for city, amount in sorted(
        city_sales.items(),
        key=lambda item: item[1],
        reverse=True,
    ):
        print(f"- {city}: ₹{amount:,.2f}")

    print("\nQuantity by product")

    for product, quantity in sorted(
        product_quantities.items(),
        key=lambda item: item[1],
        reverse=True,
    ):
        print(f"- {product}: {quantity}")


def inspect_latest_raw_object() -> None:
    raw_objects = list_objects(
        prefix=S3_RAW_PREFIX
    )

    display_object_list(
        objects=raw_objects,
        title="Raw S3 objects",
    )

    latest_object = get_latest_object(
        raw_objects
    )

    if latest_object is None:
        print(
            "\nNo raw objects are available. "
            "Run consumer.py and producer.py first."
        )
        return

    latest_key = latest_object["Key"]

    print("\nInspecting latest object")
    print("=" * 70)
    print(f"Bucket: {S3_BUCKET_NAME}")
    print(f"Key: {latest_key}")

    object_data, object_details = (
        download_object(latest_key)
    )

    print(
        f"Content type: "
        f"{object_details['content_type']}"
    )
    print(
        f"Content encoding: "
        f"{object_details['content_encoding']}"
    )
    print(
        f"Custom metadata: "
        f"{object_details['metadata']}"
    )
    print(
        f"Compressed size: "
        f"{len(object_data)} bytes"
    )

    json_lines = decompress_json_lines(
        object_data
    )

    print(
        f"Decompressed size: "
        f"{len(json_lines.encode('utf-8'))} bytes"
    )

    events = parse_json_lines(json_lines)

    display_sales_events(events)
    display_sales_summary(events)


def list_error_objects() -> None:
    error_objects = list_objects(
        prefix=S3_ERROR_PREFIX
    )

    display_object_list(
        objects=error_objects,
        title="Error S3 objects",
    )


def main() -> None:
    try:
        print(f"S3 bucket: {S3_BUCKET_NAME}")

        inspect_latest_raw_object()
        list_error_objects()

    except ClientError as error:
        error_code = error.response["Error"]["Code"]
        error_message = (
            error.response["Error"]["Message"]
        )

        print("\nS3 operation failed")
        print(f"Error code: {error_code}")
        print(f"Message: {error_message}")

        if error_code in {
            "403",
            "AccessDenied",
        }:
            print(
                "Check the IAM policy and the "
                "kinesis-learning AWS profile."
            )

        elif error_code in {
            "404",
            "NoSuchBucket",
        }:
            print(
                "Check S3_BUCKET_NAME in the "
                ".env file."
            )

    except gzip.BadGzipFile:
        print(
            "\nThe latest raw object is not a "
            "valid GZIP file."
        )

    except UnicodeDecodeError:
        print(
            "\nThe decompressed object does not "
            "contain valid UTF-8 text."
        )

    except Exception as error:
        print(f"\nUnexpected error: {error}")


if __name__ == "__main__":
    main()