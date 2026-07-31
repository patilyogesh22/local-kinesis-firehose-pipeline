import json
import threading
import time
from pathlib import Path
from typing import Any

from botocore.exceptions import ClientError

from buffer import FirehoseBuffer
from config import (
    KINESIS_STREAM_NAME,
    kinesis_client,
)
from s3_delivery import upload_failed_record

POLL_INTERVAL_SECONDS = 1
GET_RECORDS_LIMIT = 100

CHECKPOINT_DIRECTORY = Path("checkpoints")
CHECKPOINT_FILE = (
    CHECKPOINT_DIRECTORY / "kinesis_checkpoints.json"
)

REQUIRED_FIELDS = {
    "event_id",
    "event_type",
    "order_id",
    "customer_id",
    "product",
    "quantity",
    "price",
    "total_amount",
    "city",
    "event_time",
}


class CheckpointStore:
    def __init__(
        self,
        checkpoint_file: Path = CHECKPOINT_FILE,
    ) -> None:
        self.checkpoint_file = checkpoint_file
        self._lock = threading.Lock()

        self.checkpoint_file.parent.mkdir(
            parents=True,
            exist_ok=True,
        )

    def _load_without_lock(self) -> dict[str, str]:
        if not self.checkpoint_file.exists():
            return {}

        try:
            with self.checkpoint_file.open(
                mode="r",
                encoding="utf-8",
            ) as file:
                data = json.load(file)

            return {
                str(shard_id): str(sequence_number)
                for shard_id, sequence_number
                in data.items()
            }

        except (
            json.JSONDecodeError,
            OSError,
        ) as error:
            print(
                f"Unable to load checkpoints: {error}"
            )

            return {}

    def get(
        self,
        shard_id: str,
    ) -> str | None:
        with self._lock:
            checkpoints = self._load_without_lock()

            return checkpoints.get(shard_id)

    def save(
        self,
        shard_id: str,
        sequence_number: str,
    ) -> None:
        with self._lock:
            checkpoints = self._load_without_lock()

            checkpoints[shard_id] = sequence_number

            temporary_file = (
                self.checkpoint_file.with_suffix(".tmp")
            )

            with temporary_file.open(
                mode="w",
                encoding="utf-8",
            ) as file:
                json.dump(
                    checkpoints,
                    file,
                    indent=4,
                )

            temporary_file.replace(
                self.checkpoint_file
            )


class KinesisConsumer:
    def __init__(self) -> None:
        self.buffer = FirehoseBuffer()
        self.checkpoints = CheckpointStore()

        self.stop_event = threading.Event()
        self.worker_threads: list[
            threading.Thread
        ] = []

    def get_shards(self) -> list[dict[str, Any]]:
        paginator = kinesis_client.get_paginator(
            "list_shards"
        )

        shards: list[dict[str, Any]] = []

        for page in paginator.paginate(
            StreamName=KINESIS_STREAM_NAME
        ):
            shards.extend(page["Shards"])

        return shards

    def create_shard_iterator(
        self,
        shard_id: str,
    ) -> str:
        checkpoint = self.checkpoints.get(
            shard_id
        )

        if checkpoint is not None:
            print(
                f"Resuming {shard_id} after "
                f"sequence number {checkpoint}"
            )

            response = (
                kinesis_client.get_shard_iterator(
                    StreamName=KINESIS_STREAM_NAME,
                    ShardId=shard_id,
                    ShardIteratorType=(
                        "AFTER_SEQUENCE_NUMBER"
                    ),
                    StartingSequenceNumber=checkpoint,
                )
            )

        else:
            print(
                f"No checkpoint found for {shard_id}. "
                "Starting from the oldest record."
            )

            response = (
                kinesis_client.get_shard_iterator(
                    StreamName=KINESIS_STREAM_NAME,
                    ShardId=shard_id,
                    ShardIteratorType="TRIM_HORIZON",
                )
            )

        return response["ShardIterator"]

    def decode_record(
        self,
        record: dict[str, Any],
    ) -> dict[str, Any]:
        raw_data = record["Data"]

        if isinstance(raw_data, bytes):
            decoded_data = raw_data.decode("utf-8")
        else:
            decoded_data = str(raw_data)

        event = json.loads(decoded_data)

        if not isinstance(event, dict):
            raise ValueError(
                "The record payload must be a JSON object."
            )

        return event

    def validate_event(
        self,
        event: dict[str, Any],
    ) -> None:
        missing_fields = (
            REQUIRED_FIELDS - event.keys()
        )

        if missing_fields:
            raise ValueError(
                "Missing required fields: "
                f"{sorted(missing_fields)}"
            )

        if event["event_type"] != "order_created":
            raise ValueError(
                "Unsupported event type: "
                f"{event['event_type']}"
            )

        if not isinstance(event["quantity"], int):
            raise ValueError(
                "quantity must be an integer."
            )

        if event["quantity"] <= 0:
            raise ValueError(
                "quantity must be greater than zero."
            )

        if not isinstance(
            event["price"],
            (int, float),
        ):
            raise ValueError(
                "price must be numeric."
            )

        if event["price"] < 0:
            raise ValueError(
                "price cannot be negative."
            )

        expected_total = (
            event["quantity"] * event["price"]
        )

        if event["total_amount"] != expected_total:
            raise ValueError(
                "total_amount does not match "
                "quantity multiplied by price."
            )

    def process_record(
        self,
        shard_id: str,
        record: dict[str, Any],
    ) -> bool:
        sequence_number = record["SequenceNumber"]

        try:
            event = self.decode_record(record)
            self.validate_event(event)

            print("\nValid Kinesis event received")
            print("-" * 50)
            print(f"Shard: {shard_id}")
            print(
                f"Sequence number: "
                f"{sequence_number}"
            )
            print(f"Event ID: {event['event_id']}")
            print(f"Order ID: {event['order_id']}")
            print(f"Product: {event['product']}")
            print(
                f"Total amount: "
                f"{event['total_amount']}"
            )

            self.buffer.add_record(event)

            self.checkpoints.save(
                shard_id=shard_id,
                sequence_number=sequence_number,
            )

            print(
                f"Checkpoint saved: "
                f"{sequence_number}"
            )

            return True

        except (
            UnicodeDecodeError,
            json.JSONDecodeError,
            ValueError,
        ) as error:
            print("\nInvalid Kinesis record")
            print(f"Shard: {shard_id}")
            print(
                f"Sequence number: "
                f"{sequence_number}"
            )
            print(f"Reason: {error}")

            failed_record = {
                "partition_key": record.get(
                    "PartitionKey"
                ),
                "sequence_number": sequence_number,
                "raw_data": self._safe_raw_data(
                    record.get("Data")
                ),
            }

            error_key = upload_failed_record(
                record=failed_record,
                error_message=str(error),
                error_type="validation_failed",
            )

            if error_key is not None:
                self.checkpoints.save(
                    shard_id=shard_id,
                    sequence_number=sequence_number,
                )

                print(
                    "Invalid record stored in the "
                    "S3 error prefix."
                )
                print(
                    f"Checkpoint saved: "
                    f"{sequence_number}"
                )

                return True

            print(
                "The invalid record could not be "
                "stored in S3."
            )

            return False

        except Exception as error:
            print("\nUnexpected processing failure")
            print(f"Shard: {shard_id}")
            print(
                f"Sequence number: "
                f"{sequence_number}"
            )
            print(f"Error: {error}")

            return False

    @staticmethod
    def _safe_raw_data(
        raw_data: Any,
    ) -> str:
        if isinstance(raw_data, bytes):
            return raw_data.decode(
                "utf-8",
                errors="replace",
            )

        return str(raw_data)

    def consume_shard(
        self,
        shard_id: str,
    ) -> None:
        try:
            shard_iterator = (
                self.create_shard_iterator(
                    shard_id
                )
            )

            print(f"Listening to shard: {shard_id}")

            while (
                not self.stop_event.is_set()
                and shard_iterator
            ):
                try:
                    response = (
                        kinesis_client.get_records(
                            ShardIterator=(
                                shard_iterator
                            ),
                            Limit=GET_RECORDS_LIMIT,
                        )
                    )

                    records = response["Records"]

                    shard_iterator = response.get(
                        "NextShardIterator"
                    )

                    if records:
                        print(
                            f"\nReceived "
                            f"{len(records)} record(s) "
                            f"from {shard_id}"
                        )

                        for record in records:
                            if self.stop_event.is_set():
                                break

                            success = (
                                self.process_record(
                                    shard_id,
                                    record,
                                )
                            )

                            if not success:
                                print(
                                    "Processing stopped "
                                    "for this shard so the "
                                    "record can be retried."
                                )

                                return

                    self.stop_event.wait(
                        POLL_INTERVAL_SECONDS
                    )

                except ClientError as error:
                    error_code = (
                        error.response["Error"]["Code"]
                    )

                    if error_code == (
                        "ExpiredIteratorException"
                    ):
                        print(
                            f"Iterator expired for "
                            f"{shard_id}. Recreating it."
                        )

                        shard_iterator = (
                            self.create_shard_iterator(
                                shard_id
                            )
                        )

                    elif error_code == (
                        "ProvisionedThroughputExceededException"
                    ):
                        print(
                            f"Read throughput exceeded "
                            f"for {shard_id}. Retrying."
                        )

                        self.stop_event.wait(2)

                    else:
                        raise

        except Exception as error:
            print(
                f"\nConsumer worker failed for "
                f"{shard_id}: {error}"
            )

            self.stop_event.set()

    def start_workers(self) -> None:
        shards = self.get_shards()

        if not shards:
            print("No Kinesis shards were found.")
            return

        print(f"Stream: {KINESIS_STREAM_NAME}")
        print(f"Shards found: {len(shards)}")

        for shard in shards:
            shard_id = shard["ShardId"]

            worker = threading.Thread(
                target=self.consume_shard,
                args=(shard_id,),
                name=f"consumer-{shard_id}",
            )

            worker.start()
            self.worker_threads.append(worker)

        print(
            "Consumer is running. "
            "Press Ctrl+C to stop."
        )

    def wait_for_workers(self) -> None:
        while not self.stop_event.is_set():
            alive_workers = [
                worker
                for worker in self.worker_threads
                if worker.is_alive()
            ]

            if not alive_workers:
                break

            time.sleep(1)

    def stop(self) -> None:
        print("\nStopping Kinesis consumer...")

        self.stop_event.set()

        for worker in self.worker_threads:
            worker.join(timeout=5)

        self.buffer.close()

        print("Kinesis consumer stopped safely.")


def main() -> None:
    consumer: KinesisConsumer | None = None

    try:
        consumer = KinesisConsumer()
        consumer.start_workers()
        consumer.wait_for_workers()

    except ClientError as error:
        error_code = error.response["Error"]["Code"]
        error_message = (
            error.response["Error"]["Message"]
        )

        print("\nKinesis operation failed")
        print(f"Error code: {error_code}")
        print(f"Message: {error_message}")

        if error_code == "ResourceNotFoundException":
            print(
                "Run create_resources.py before "
                "starting the consumer."
            )

    except KeyboardInterrupt:
        print("\nShutdown requested by user.")

    except Exception as error:
        print(f"\nConsumer failed: {error}")

    finally:
        if consumer is not None:
            consumer.stop()


if __name__ == "__main__":
    main()