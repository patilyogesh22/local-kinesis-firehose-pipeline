import os

import boto3
from dotenv import load_dotenv

load_dotenv()

MOTO_ENDPOINT = os.getenv(
    "MOTO_ENDPOINT",
    "http://127.0.0.1:5000",
)

AWS_REGION = os.getenv(
    "AWS_REGION",
    "ap-south-1",
)

AWS_PROFILE = os.getenv(
    "AWS_PROFILE",
    "kinesis-learning",
)

KINESIS_STREAM_NAME = os.getenv(
    "KINESIS_STREAM_NAME",
    "sales-stream",
)

FIREHOSE_STREAM_NAME = os.getenv(
    "FIREHOSE_STREAM_NAME",
    "sales-delivery-stream",
)

S3_BUCKET_NAME = os.environ["S3_BUCKET_NAME"]

S3_RAW_PREFIX = os.getenv(
    "S3_RAW_PREFIX",
    "raw",
)

S3_ERROR_PREFIX = os.getenv(
    "S3_ERROR_PREFIX",
    "errors",
)

BUFFER_MAX_RECORDS = int(
    os.getenv("BUFFER_MAX_RECORDS", "5")
)

BUFFER_INTERVAL_SECONDS = int(
    os.getenv("BUFFER_INTERVAL_SECONDS", "15")
)


def create_local_kinesis_client():
    return boto3.client(
        service_name="kinesis",
        region_name=AWS_REGION,
        endpoint_url=MOTO_ENDPOINT,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def create_local_firehose_client():
    return boto3.client(
        service_name="firehose",
        region_name=AWS_REGION,
        endpoint_url=MOTO_ENDPOINT,
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    )


def create_real_s3_client():
    session = boto3.Session(
        profile_name=AWS_PROFILE,
        region_name=AWS_REGION,
    )

    return session.client("s3")


kinesis_client = create_local_kinesis_client()
firehose_client = create_local_firehose_client()
s3_client = create_real_s3_client()