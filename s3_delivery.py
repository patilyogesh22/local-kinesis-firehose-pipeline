import gzip
import json
import uuid
from datetime import datetime, timezone
from typing import Any

from botocore.exceptions import ClientError

from config import (
    S3_BUCKET_NAME,
    S3_ERROR_PREFIX,
    S3_RAW_PREFIX,
    s3_client,
)


def convert_events_to_json_lines(
    events: list[dict[str, Any]],
) -> bytes:
    json_lines = "\n".join(
        json.dumps(event, separators=(",", ":"))
        for event in events
    )

    # Add a final newline to create valid JSON Lines output.
    json_lines += "\n"

    return json_lines.encode("utf-8")


def compress_events(
    events: list[dict[str, Any]],
) -> bytes:
    json_lines_data = convert_events_to_json_lines(
        events
    )

    return gzip.compress(json_lines_data)


def create_raw_object_key() -> str:
    current_time = datetime.now(timezone.utc)
    unique_id = uuid.uuid4().hex

    return (
        f"{S3_RAW_PREFIX}/"
        f"year={current_time:%Y}/"
        f"month={current_time:%m}/"
        f"day={current_time:%d}/"
        f"hour={current_time:%H}/"
        f"sales-{current_time:%Y%m%d-%H%M%S}-"
        f"{unique_id}.jsonl.gz"
    )


def create_error_object_key(
    error_type: str,
) -> str:
    current_time = datetime.now(timezone.utc)
    unique_id = uuid.uuid4().hex

    return (
        f"{S3_ERROR_PREFIX}/"
        f"error_type={error_type}/"
        f"year={current_time:%Y}/"
        f"month={current_time:%m}/"
        f"day={current_time:%d}/"
        f"hour={current_time:%H}/"
        f"failed-{current_time:%Y%m%d-%H%M%S}-"
        f"{unique_id}.jsonl"
    )


def upload_events(
    events: list[dict[str, Any]],
) -> str | None:
    if not events:
        print("No events are available for S3 delivery.")
        return None

    object_key = create_raw_object_key()
    compressed_data = compress_events(events)

    try:
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=object_key,
            Body=compressed_data,
            ContentType="application/x-ndjson",
            ContentEncoding="gzip",
            Metadata={
                "record-count": str(len(events)),
                "delivery-source": "local-firehose-simulator",
            },
        )

        original_size = len(
            convert_events_to_json_lines(events)
        )

        compressed_size = len(compressed_data)

        print("\nS3 delivery completed")
        print(f"Bucket: {S3_BUCKET_NAME}")
        print(f"Object key: {object_key}")
        print(f"Records uploaded: {len(events)}")
        print(f"Original size: {original_size} bytes")
        print(f"Compressed size: {compressed_size} bytes")

        return object_key

    except ClientError as error:
        error_code = error.response["Error"]["Code"]
        error_message = error.response["Error"]["Message"]

        print("\nS3 delivery failed")
        print(f"Error code: {error_code}")
        print(f"Message: {error_message}")

        raise


def upload_failed_record(
    record: dict[str, Any],
    error_message: str,
    error_type: str = "processing_failed",
) -> str | None:
    error_event = {
        "failed_record": record,
        "error_type": error_type,
        "error_message": error_message,
        "failed_at": datetime.now(
            timezone.utc
        ).isoformat(),
    }

    object_key = create_error_object_key(
        error_type=error_type
    )

    error_data = (
        json.dumps(
            error_event,
            separators=(",", ":"),
        )
        + "\n"
    ).encode("utf-8")

    try:
        s3_client.put_object(
            Bucket=S3_BUCKET_NAME,
            Key=object_key,
            Body=error_data,
            ContentType="application/x-ndjson",
            Metadata={
                "delivery-source": "local-firehose-simulator",
                "error-type": error_type,
            },
        )

        print("\nFailed record uploaded")
        print(f"Bucket: {S3_BUCKET_NAME}")
        print(f"Error key: {object_key}")

        return object_key

    except ClientError as error:
        print("\nUnable to upload failed record")
        print(
            f"Error: "
            f"{error.response['Error']['Code']} - "
            f"{error.response['Error']['Message']}"
        )

        return None


def verify_s3_access() -> bool:
    try:
        s3_client.head_bucket(
            Bucket=S3_BUCKET_NAME
        )

        print("S3 connection successful.")
        print(f"Bucket is accessible: {S3_BUCKET_NAME}")

        return True

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        print("Unable to access the S3 bucket.")
        print(f"Bucket: {S3_BUCKET_NAME}")
        print(f"Error code: {error_code}")

        if error_code in {"403", "AccessDenied"}:
            print(
                "Check the IAM policy attached to the "
                "kinesis-learning-user."
            )

        elif error_code in {
            "404",
            "NoSuchBucket",
        }:
            print(
                "Check whether the bucket exists and "
                "the name in .env is correct."
            )

        return False


def main() -> None:
    verify_s3_access()


if __name__ == "__main__":
    main()