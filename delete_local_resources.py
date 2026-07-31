from botocore.exceptions import ClientError

from config import (
    FIREHOSE_STREAM_NAME,
    KINESIS_STREAM_NAME,
    firehose_client,
    kinesis_client,
)


def delete_firehose_stream() -> bool:
    try:
        firehose_client.delete_delivery_stream(
            DeliveryStreamName=(
                FIREHOSE_STREAM_NAME
            ),
            AllowForceDelete=True,
        )

        print(
            "Local Firehose delivery stream "
            "deleted successfully."
        )
        print(
            f"Delivery stream: "
            f"{FIREHOSE_STREAM_NAME}"
        )

        return True

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code == "ResourceNotFoundException":
            print(
                "Local Firehose delivery stream "
                "does not exist."
            )
            print(
                f"Delivery stream: "
                f"{FIREHOSE_STREAM_NAME}"
            )

            return True

        print(
            "Unable to delete the local "
            "Firehose delivery stream."
        )
        print(f"Error code: {error_code}")
        print(
            f"Message: "
            f"{error.response['Error']['Message']}"
        )

        return False


def delete_kinesis_stream() -> bool:
    try:
        kinesis_client.delete_stream(
            StreamName=KINESIS_STREAM_NAME,
            EnforceConsumerDeletion=True,
        )

        print(
            "\nLocal Kinesis stream "
            "deleted successfully."
        )
        print(
            f"Kinesis stream: "
            f"{KINESIS_STREAM_NAME}"
        )

        return True

    except ClientError as error:
        error_code = error.response["Error"]["Code"]

        if error_code == "ResourceNotFoundException":
            print(
                "\nLocal Kinesis stream "
                "does not exist."
            )
            print(
                f"Kinesis stream: "
                f"{KINESIS_STREAM_NAME}"
            )

            return True

        print(
            "\nUnable to delete the local "
            "Kinesis stream."
        )
        print(f"Error code: {error_code}")
        print(
            f"Message: "
            f"{error.response['Error']['Message']}"
        )

        return False


def verify_local_resources() -> None:
    print("\nVerification")
    print("=" * 60)

    try:
        firehose_client.describe_delivery_stream(
            DeliveryStreamName=(
                FIREHOSE_STREAM_NAME
            )
        )

        print(
            "Firehose stream still exists: "
            f"{FIREHOSE_STREAM_NAME}"
        )

    except ClientError as error:
        if (
            error.response["Error"]["Code"]
            == "ResourceNotFoundException"
        ):
            print(
                "Firehose stream confirmed deleted."
            )
        else:
            print(
                "Unable to verify Firehose deletion: "
                f"{error}"
            )

    try:
        kinesis_client.describe_stream_summary(
            StreamName=KINESIS_STREAM_NAME
        )

        print(
            "Kinesis stream still exists: "
            f"{KINESIS_STREAM_NAME}"
        )

    except ClientError as error:
        if (
            error.response["Error"]["Code"]
            == "ResourceNotFoundException"
        ):
            print(
                "Kinesis stream confirmed deleted."
            )
        else:
            print(
                "Unable to verify Kinesis deletion: "
                f"{error}"
            )


def main() -> None:
    print("Deleting local streaming resources")
    print("=" * 60)
    print(
        f"Firehose stream: "
        f"{FIREHOSE_STREAM_NAME}"
    )
    print(
        f"Kinesis stream: "
        f"{KINESIS_STREAM_NAME}"
    )
    print(
        "\nThe real S3 bucket and its objects "
        "will not be deleted."
    )

    firehose_deleted = delete_firehose_stream()
    kinesis_deleted = delete_kinesis_stream()

    if firehose_deleted and kinesis_deleted:
        print(
            "\nLocal resource deletion completed."
        )
    else:
        print(
            "\nOne or more local resources could "
            "not be deleted."
        )

    verify_local_resources()


if __name__ == "__main__":
    main()