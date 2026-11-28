
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from src.s3_client import load_config, S3Client


def main():
    config = load_config()
    s3 = S3Client(config)

    print("\nChecking S3 objects...\n")

    for name, key in s3.input.items():
        try:
            result = s3.check_file(key)

            print(f"SUCCESS: {name}")
            print(f"  Key: {result['key']}")
            print(f"  Size: {result['size_gb']} GB")
            print(f"  Modified: {result['last_modified']}")

        except Exception as e:
            print(f"ERROR: {name}: {e}")


if __name__ == "__main__":
    main()
