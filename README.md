# Local Kinesis–Firehose Streaming Pipeline

A cost-conscious learning project that demonstrates an end-to-end AWS-style streaming data pipeline. Amazon Kinesis Data Streams and Amazon Data Firehose are simulated locally, while processed sales data is stored in a real Amazon S3 bucket.

## Architecture

```mermaid
graph TD
    A["Python Sales Producer"]
    B["Local Kinesis Data Streams (Moto)"]
    C["Multi-Shard Python Consumer"]
    D["Local Firehose-Style Buffer"]
    E["GZIP and JSON Lines Processing"]
    F["Amazon S3"]
    G["S3 Inspection and Sales Summary"]

    A --> B
    B --> C
    C --> D
    D --> E
    E --> F
    F --> G
```
## What the project demonstrates

- A two-shard Kinesis data stream running locally with Moto
- Individual and batch ingestion with `put_record()` and `put_records()`
- Partition-key-based record distribution
- Concurrent consumption with one worker per shard
- Shard iterators, sequence numbers, continuous polling, and checkpoints
- Record validation and failed-record routing
- Firehose-style count- and time-based buffering
- JSON Lines generation and GZIP compression
- Date-partitioned delivery to a real S3 bucket
- Inspection and aggregation of delivered sales events
- Retry handling with exponential backoff and jitter

## Local versus real services

| Component | Implementation |
|---|---|
| Kinesis Data Streams | Local Moto server |
| Kinesis shards | Two simulated shards |
| Data Firehose API | Local Moto server |
| Firehose buffering | `buffer.py` |
| Firehose S3 delivery | `s3_delivery.py` |
| Object storage | Real Amazon S3 |
| Monitoring | Python logs and terminal output |

Moto is used for learning AWS APIs. It does not reproduce real AWS capacity, scaling, latency, IAM enforcement, CloudWatch metrics, or every managed Firehose feature.

## Project structure

```text
local_streaming_project/
├── config.py
├── create_resources.py
├── producer.py
├── consumer.py
├── buffer.py
├── s3_delivery.py
├── inspect_s3.py
├── delete_local_resources.py
├── .env
├── .gitignore
├── checkpoints/
│   └── kinesis_checkpoints.json
├── pyproject.toml
└── uv.lock
```

## File responsibilities

- `config.py`: Loads configuration and creates local Kinesis, local Firehose, and real S3 clients.
- `create_resources.py`: Creates the two-shard Moto Kinesis stream and Moto Firehose delivery stream.
- `producer.py`: Generates sales events and sends them through individual and batch Kinesis operations.
- `consumer.py`: Reads both shards concurrently, validates events, manages checkpoints, and passes valid records to the buffer.
- `buffer.py`: Simulates Firehose buffering and flushes records by count, time interval, or shutdown.
- `s3_delivery.py`: Converts events to JSON Lines, compresses them with GZIP, and uploads them to Amazon S3.
- `inspect_s3.py`: Lists, downloads, decompresses, and summarizes delivered sales data.
- `delete_local_resources.py`: Deletes local Moto resources without deleting the real S3 bucket.

## Prerequisites

- Python 3.11 or later
- [uv](https://docs.astral.sh/uv/)
- AWS CLI v2
- An AWS account with access to a private S3 learning bucket
- A restricted IAM user or temporary AWS credentials

Do not use AWS root access keys and do not commit credentials to Git.

## Installation

Clone the repository and enter its directory:

```powershell
git clone https://github.com/YOUR_USERNAME/local-kinesis-firehose-pipeline.git
cd local-kinesis-firehose-pipeline
```

Install the dependencies:

```powershell
uv sync
```

If starting without the lock file, install them with:

```powershell
uv add boto3 "moto[server]" python-dotenv
```

## AWS profile

Configure a named AWS CLI profile for the restricted S3 user:

```powershell
aws configure --profile kinesis-learning
```

Verify the identity:

```powershell
aws sts get-caller-identity --profile kinesis-learning
```

The IAM identity should have access only to the learning bucket. Recommended permissions are:

- `s3:ListBucket`
- `s3:PutObject`
- `s3:GetObject`
- `s3:DeleteObject`

## Environment configuration

Create a local `.env` file:

```env
MOTO_ENDPOINT=http://127.0.0.1:5000

AWS_REGION=ap-south-1
AWS_PROFILE=kinesis-learning

KINESIS_STREAM_NAME=sales-stream
FIREHOSE_STREAM_NAME=sales-delivery-stream

S3_BUCKET_NAME=your-private-learning-bucket
S3_RAW_PREFIX=raw
S3_ERROR_PREFIX=errors

BUFFER_MAX_RECORDS=5
BUFFER_INTERVAL_SECONDS=15
```

The `.env` file is ignored by Git. Never add access keys or secret keys to it.

## Two-shard configuration

`create_resources.py` creates the stream with:

```python
kinesis_client.create_stream(
    StreamName=KINESIS_STREAM_NAME,
    ShardCount=2,
)
```

The producer uses `order_id` as the partition key. Kinesis hashes the key and maps the record to one of the two shards. Distribution is not guaranteed to be exactly 50/50.

The consumer automatically creates one worker for each shard:

```text
Shard 1 → Consumer worker 1
Shard 2 → Consumer worker 2
```

Both workers share the thread-safe Firehose-style buffer.

## Running the project

Use three PowerShell terminals.

### Terminal 1: Start Moto

```powershell
uv run moto_server -H 127.0.0.1 -p 5000
```

Keep this terminal running.

### Terminal 2: Create resources and start the consumer

```powershell
uv run python create_resources.py
uv run python consumer.py
```

Expected consumer output includes:

```text
Shards found: 2
Listening to shardId-000000000000
Listening to shardId-000000000001
```

### Terminal 3: Run the producer

```powershell
uv run python producer.py
```

The producer generates ten events, sends one with `put_record()`, and sends nine with `put_records()`. It prints the final shard distribution.

## Buffering and S3 delivery

The local buffer flushes when the first of these conditions occurs:

- Five records are buffered
- Fifteen seconds have passed
- The consumer shuts down gracefully

Delivered objects use this layout:

```text
s3://your-private-learning-bucket/
├── raw/
│   └── year=YYYY/
│       └── month=MM/
│           └── day=DD/
│               └── hour=HH/
│                   └── sales-<timestamp>-<uuid>.jsonl.gz
└── errors/
    └── error_type=validation_failed/
        └── year=YYYY/month=MM/day=DD/hour=HH/
```

The number of S3 objects is controlled by buffer flushes, not by the number of Kinesis shards.

## Inspecting delivered data

Run:

```powershell
uv run python inspect_s3.py
```

The script:

1. Lists objects under `raw/`
2. Selects the latest object
3. Downloads and decompresses it
4. Parses its JSON Lines
5. Displays sales records
6. Calculates total sales, city totals, and product quantities
7. Lists objects under `errors/`

You can also list objects using AWS CLI:

```powershell
aws s3 ls s3://your-private-learning-bucket/raw/ `
  --recursive `
  --profile kinesis-learning
```

## Checkpointing

The consumer stores a sequence-number checkpoint for every shard:

```text
checkpoints/kinesis_checkpoints.json
```

When no checkpoint exists, consumption starts with `TRIM_HORIZON`. When a checkpoint exists, it resumes with `AFTER_SEQUENCE_NUMBER`.

The current learning implementation checkpoints after a record enters the in-memory buffer. A sudden process or machine failure before an S3 flush could therefore lose a buffered record. A production implementation should use durable buffering or checkpoint only after destination acknowledgement.

## Cleanup

Stop the consumer with `Ctrl+C` so pending records are flushed. Then delete the local Moto resources:

```powershell
uv run python delete_local_resources.py
```

Stop Moto with `Ctrl+C`.

The cleanup script intentionally does not delete the real S3 bucket or its objects.

To delete only test objects under `raw/`:

```powershell
aws s3 rm s3://your-private-learning-bucket/raw/ `
  --recursive `
  --profile kinesis-learning
```

This command is destructive. Run it only when the test data is no longer required.

## Security and cost precautions

- Keep the S3 bucket private.
- Use a least-privilege IAM identity instead of the root user.
- Never commit `.env`, AWS credentials, or checkpoint files.
- Enable AWS Free Tier usage alerts and a zero-spend budget.
- Keep test data small.
- Avoid S3 versioning, replication, Transfer Acceleration, and customer-managed KMS keys for this learning project unless specifically required.
- Remove test objects when they are no longer needed.

Amazon S3 is not unlimited free storage. Usage may be covered by applicable Free Tier benefits or promotional credits, depending on the account.

## Example event

```json
{
  "event_id": "32b18e9b-a12a-41aa-a959-07d77ce55afb",
  "event_type": "order_created",
  "order_id": "ORD0001",
  "customer_id": "C501",
  "product": "Laptop",
  "quantity": 1,
  "price": 55000,
  "total_amount": 55000,
  "city": "Indore",
  "event_time": "2026-07-31T10:30:00+00:00"
}
```

## Future improvements

- Durable local buffering before checkpoint advancement
- Event-ID-based deduplication
- Automated tests with pytest
- Structured application logging
- Dead-letter queue simulation
- PySpark processing of the S3 raw zone
- Conversion from JSON Lines to Parquet
- Glue Data Catalog and Athena integration
- Infrastructure as Code
- A small real-AWS Kinesis-to-Firehose validation environment

## License

This project is intended for educational use. Add an open-source license before distributing or accepting contributions.
