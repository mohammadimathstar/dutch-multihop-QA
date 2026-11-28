
import boto3
import yaml
from pathlib import Path


def load_config():
    config_path = Path("config/config.yaml")

    with open(config_path, "r", encoding="utf-8") as f:
        return yaml.safe_load(f)


class S3Client:

    def __init__(self, config):
        aws_config = config["aws"]
        s3_config = config["s3"]

        session = boto3.Session(
            profile_name=aws_config["profile"],
            region_name=aws_config["region"]
        )

        self.client = session.client("s3")
        self.bucket = s3_config["bucket"]
        self.input = s3_config["input"]
        self.output_prefix = s3_config["output"]["base_prefix"]

    def check_file(self, key):
        """Check whether an S3 object exists and retrieve its size."""

        response = self.client.head_object(
            Bucket=self.bucket,
            Key=key
        )

        return {
            "key": key,
            "size_gb": round(
                response["ContentLength"] / (1024 ** 3), 2
            ),
            "last_modified": response["LastModified"].isoformat()
        }

    def upload_file(self, local_path, s3_key):
        """Upload a local file to S3."""

        self.client.upload_file(
            str(local_path),
            self.bucket,
            s3_key
        )

    def download_file(self, s3_key, local_path):
        """Download an S3 object to local storage."""

        Path(local_path).parent.mkdir(
            parents=True, exist_ok=True
        )

        self.client.download_file(
            self.bucket,
            s3_key,
            str(local_path)
        )
