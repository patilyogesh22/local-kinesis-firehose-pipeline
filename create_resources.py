from botocore.exceptions import ClientError

from config import (
    FIREHOSE_STREAM_NAME,
    KINESIS_STREAM_NAME,
    S3_BUCKET_NAME,
    firehose_client,
    kinesis_client,
)


def create_kinesis_stream() -> None:
    try:
        kinesis_client.create_stream(
            StreamName=KINESIS_STREAM_NAME,
            ShardCount=2,
        )

        print(
            f"Kinesis stream created: "
            f"{KINESIS_STREAM_NAME}"
        )

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code == "ResourceInUseException":
            print(
                f"Kinesis stream already exists: "
                f"{KINESIS_STREAM_NAME}"
            )
        else:
            raise


def create_firehose_stream() -> None:
    try:
        firehose_client.create_delivery_stream(
            DeliveryStreamName=FIREHOSE_STREAM_NAME,
            DeliveryStreamType="DirectPut",
            ExtendedS3DestinationConfiguration={
                "RoleARN": (
                    "arn:aws:iam::123456789012:"
                    "role/local-firehose-role"
                ),
                "BucketARN": (
                    f"arn:aws:s3:::{S3_BUCKET_NAME}"
                ),
                "Prefix": "raw/",
                "ErrorOutputPrefix": "errors/",
                "BufferingHints": {
                    "SizeInMBs": 1,
                    "IntervalInSeconds": 60,
                },
                "CompressionFormat": "UNCOMPRESSED",
            },
        )

        print(
            f"Local Firehose stream created: "
            f"{FIREHOSE_STREAM_NAME}"
        )

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code == "ResourceInUseException":
            print(
                f"Firehose stream already exists: "
                f"{FIREHOSE_STREAM_NAME}"
            )
        else:
            raise


def main() -> None:
    create_kinesis_stream()
    create_firehose_stream()


if __name__ == "__main__":
    main()