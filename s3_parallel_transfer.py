import boto3
from boto3.s3.transfer import TransferConfig
from botocore.exceptions import ClientError, NoCredentialsError
from concurrent.futures import ThreadPoolExecutor, as_completed
from io import BytesIO
import threading
import os

#### SOURCE AND DESTINTATION ####
BUCKET_SOURCE=' '
PREFIX_SOURCE=' '
BUCEKT_DEST=' '
PREFIX_DEST=' '
SOURCE_PROFILE=' '   # from ~/.aws/config
DEST_PROFILE=' '   # from ~/.aws/config

# ── Transfer config: tune these to your network/instance ──────────────────────
TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=16 * 1024 * 1024,       # 16 MB — files above this use multipart
    multipart_chunksize=16 * 1024 * 1024,        # 16 MB chunks
    max_concurrency=10,                           # threads per file for multipart
    use_threads=True,
)
MAX_WORKERS = max(1, os.cpu_count()-3)       # Edit if needed


def _copy_object(s3_source, s3_dest, bucket_source, bucket_dest,
                 source_key, dest_key, counter, lock):
    """Each call creates and owns its own buffer — no sharing across threads."""
    buffer = BytesIO()                                    # ← owned by this call only
    try:
        s3_source.download_fileobj(bucket_source, source_key, buffer,
                                   Config=TRANSFER_CONFIG)
        size = buffer.tell()                              # capture size before seek
        buffer.seek(0)
        s3_dest.upload_fileobj(buffer, bucket_dest, dest_key,
                               Config=TRANSFER_CONFIG)
    finally:
        buffer.close()                                    # explicit close after both ops

    with lock:
        counter["done"] += 1
        counter["bytes"] += size
    return source_key, dest_key, size


def download_and_upload_s3(
    bucket_source, key_prefix_source,
    bucket_dest, key_prefix_dest,
    source_profile, dest_profile,
    max_workers=MAX_WORKERS,
):
    try:
        thread_local = threading.local()

        def get_clients():
            if not hasattr(thread_local, "clients"):
                thread_local.clients = (
                    boto3.Session(profile_name=source_profile).client("s3"),
                    boto3.Session(profile_name=dest_profile).client("s3"),
                )
            return thread_local.clients

        # List all objects upfront
        print("Listing objects...")
        list_client = boto3.Session(profile_name=source_profile).client("s3")
        paginator = list_client.get_paginator("list_objects_v2")
        objects = [
            obj
            for page in paginator.paginate(Bucket=bucket_source, Prefix=key_prefix_source)
            for obj in page.get("Contents", [])
            if not obj["Key"].endswith("/")
        ]

        if not objects:
            print("No objects found.")
            return

        total_bytes = sum(o["Size"] for o in objects)
        print(f"Found {len(objects)} files ({total_bytes / 1024**3:.2f} GB). Starting transfer...\n")

        counter = {"done": 0, "bytes": 0, "failed": 0}
        lock = threading.Lock()

        def transfer(obj):
            source_key = obj["Key"]
            relative_path = source_key[len(key_prefix_source):]
            dest_key = key_prefix_dest + relative_path
            src, dst = get_clients()
            return _copy_object(src, dst, bucket_source, bucket_dest,
                                source_key, dest_key, counter, lock)

        with ThreadPoolExecutor(max_workers=max_workers) as pool:
            futures = {pool.submit(transfer, obj): obj for obj in objects}
            for future in as_completed(futures):
                try:
                    src_key, dst_key, size = future.result()
                    with lock:
                        done = counter["done"]
                        total_mb = counter["bytes"] / 1024**2
                    print(f"[{done}/{len(objects)}] ✓ {src_key}  ({size / 1024**2:.1f} MB | {total_mb:.1f} MB total)")
                except Exception as e:
                    failed_key = futures[future]["Key"]
                    with lock:
                        counter["failed"] += 1
                    print(f"  ✗ FAILED: {failed_key} — {e}")

        print(f"\nDone. {counter['done']} succeeded, {counter['failed']} failed — "
              f"{counter['bytes'] / 1024**3:.2f} GB transferred.")

    except NoCredentialsError:
        print("Error: run `aws sso login --profile <name>` first.")
    except ClientError as e:
        print(f"AWS error: {e.response['Error']['Message']}")
    except Exception as e:
        print(f"Unexpected error: {e}")
        raise


# Example usage
download_and_upload_s3(
    bucket_source=BUCKET_SOURCE,
    key_prefix_source=PREFIX_SOURCE,
    bucket_dest=BUCEKT_DEST,
    key_prefix_dest=PREFIX_DEST,
    source_profile=SOURCE_PROFILE,   # from ~/.aws/config
    dest_profile=DEST_PROFILE,        # from ~/.aws/config
    max_workers=MAX_WORKERS   
)