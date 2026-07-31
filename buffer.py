import threading
import time
from typing import Any

from config import (
    BUFFER_INTERVAL_SECONDS,
    BUFFER_MAX_RECORDS,
)
from s3_delivery import upload_events


class FirehoseBuffer:
    def __init__(
        self,
        max_records: int = BUFFER_MAX_RECORDS,
        interval_seconds: int = BUFFER_INTERVAL_SECONDS,
    ) -> None:
        if max_records <= 0:
            raise ValueError(
                "max_records must be greater than zero."
            )

        if interval_seconds <= 0:
            raise ValueError(
                "interval_seconds must be greater than zero."
            )

        self.max_records = max_records
        self.interval_seconds = interval_seconds

        self._records: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        self._stop_event = threading.Event()
        self._last_flush_time = time.monotonic()

        self._monitor_thread = threading.Thread(
            target=self._monitor_buffer,
            name="firehose-buffer-monitor",
            daemon=True,
        )

        self._monitor_thread.start()

        print("\nLocal Firehose buffer started")
        print(f"Maximum records: {self.max_records}")
        print(
            f"Buffer interval: "
            f"{self.interval_seconds} seconds"
        )

    def add_record(
        self,
        record: dict[str, Any],
    ) -> None:
        should_flush = False

        with self._lock:
            self._records.append(record)
            current_size = len(self._records)

            print(
                f"Record added to buffer: "
                f"{record.get('event_id', 'unknown')}"
            )
            print(
                f"Current buffer size: "
                f"{current_size}/{self.max_records}"
            )

            if current_size >= self.max_records:
                should_flush = True

        if should_flush:
            self.flush(reason="record limit reached")

    def _monitor_buffer(self) -> None:
        while not self._stop_event.wait(timeout=1):
            should_flush = False

            with self._lock:
                has_records = bool(self._records)

                elapsed_time = (
                    time.monotonic()
                    - self._last_flush_time
                )

                if (
                    has_records
                    and elapsed_time
                    >= self.interval_seconds
                ):
                    should_flush = True

            if should_flush:
                self.flush(reason="time interval reached")

    def _take_buffer_snapshot(
        self,
    ) -> list[dict[str, Any]]:
        with self._lock:
            if not self._records:
                return []

            records_to_upload = self._records.copy()
            self._records.clear()

            return records_to_upload

    def _restore_failed_records(
        self,
        failed_records: list[dict[str, Any]],
    ) -> None:
        with self._lock:
            # Failed records are put before newer records so
            # that they are retried first.
            self._records = (
                failed_records + self._records
            )

    def flush(
        self,
        reason: str = "manual flush",
    ) -> bool:
        records_to_upload = (
            self._take_buffer_snapshot()
        )

        if not records_to_upload:
            return True

        print("\nFlushing local Firehose buffer")
        print(f"Reason: {reason}")
        print(
            f"Records being delivered: "
            f"{len(records_to_upload)}"
        )

        try:
            object_key = upload_events(
                records_to_upload
            )

            if object_key is None:
                raise RuntimeError(
                    "S3 delivery did not return an object key."
                )

            with self._lock:
                self._last_flush_time = time.monotonic()

            print("Buffer flushed successfully.")
            print(f"Delivered object: {object_key}")

            return True

        except Exception as error:
            print("\nBuffer delivery failed")
            print(f"Error: {error}")
            print(
                "The records were returned to the buffer."
            )

            self._restore_failed_records(
                records_to_upload
            )

            with self._lock:
                self._last_flush_time = time.monotonic()

            return False

    def pending_record_count(self) -> int:
        with self._lock:
            return len(self._records)

    def close(self) -> None:
        print("\nStopping local Firehose buffer...")

        self._stop_event.set()
        self._monitor_thread.join(timeout=5)

        pending_count = self.pending_record_count()

        if pending_count > 0:
            print(
                f"Flushing {pending_count} "
                f"remaining record(s)."
            )

            success = self.flush(
                reason="buffer shutdown"
            )

            if not success:
                print(
                    "Some records remain undelivered "
                    "because the final upload failed."
                )
        else:
            print("No pending records remain.")

        print("Local Firehose buffer stopped.")

    def __enter__(self):
        return self

    def __exit__(
        self,
        exception_type,
        exception_value,
        traceback,
    ) -> None:
        self.close()

if __name__ == "__main__":
    from datetime import datetime, timezone

    test_records = [
        {
            "event_id": f"TEST-{number}",
            "event_type": "order_created",
            "order_id": f"ORD-TEST-{number}",
            "customer_id": f"C-TEST-{number}",
            "product": "Test Product",
            "quantity": 1,
            "price": 100,
            "total_amount": 100,
            "city": "Indore",
            "event_time": datetime.now(
                timezone.utc
            ).isoformat(),
        }
        for number in range(1, 6)
    ]

    firehose_buffer = FirehoseBuffer()

    try:
        for test_record in test_records:
            firehose_buffer.add_record(
                test_record
            )

    finally:
        firehose_buffer.close()