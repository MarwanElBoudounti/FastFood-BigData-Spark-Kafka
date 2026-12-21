#!/usr/bin/env python3
"""Mini-client 'mc' compatible (MinIO ne distribue plus les binaires mc).
Commandes : alias set | mb | ls [-r] | cp | rm [-r] | --version
Utilise boto3 (API S3) : meme syntaxe que mc (ex: mc ls --recursive local/lake/)."""
import json, os, sys
from datetime import datetime, timezone

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

CFG = os.path.expanduser("~/.mc_shim.json")


def load():
    try:
        return json.load(open(CFG))
    except Exception:
        return {}


def client(alias):
    cfg = load().get(alias)
    if not cfg:
        die(f"alias inconnu `{alias}` (faire : mc alias set {alias} URL KEY SECRET)")
    return boto3.client(
        "s3", endpoint_url=cfg["url"], aws_access_key_id=cfg["key"],
        aws_secret_access_key=cfg["secret"], region_name="us-east-1",
        config=Config(signature_version="s3v4", s3={"addressing_style": "path"},
                      retries={"max_attempts": 1}, connect_timeout=3, read_timeout=30))


def die(msg):
    print(f"mc: <ERROR> {msg}", file=sys.stderr)
    sys.exit(1)


def split(target):
    parts = target.split("/", 2)
    alias = parts[0]
    bucket = parts[1] if len(parts) > 1 else ""
    key = parts[2] if len(parts) > 2 else ""
    return alias, bucket, key


def human(n):
    for unit in ("B", "KiB", "MiB", "GiB"):
        if n < 1024 or unit == "GiB":
            return f"{n:.0f}{unit}" if unit == "B" else f"{n:.1f}{unit}"
        n /= 1024


def line(ts, size, name):
    print(f"[{ts.strftime('%Y-%m-%d %H:%M:%S UTC')}] {human(size):>7} STANDARD {name}")


def split_args(args):
    flags = [a for a in args if a.startswith("-")]
    pos = [a for a in args if not a.startswith("-")]
    return flags, pos


def cmd_alias(args):
    if len(args) < 5 or args[0] != "set":
        die("usage : mc alias set NAME URL ACCESS_KEY SECRET_KEY")
    _, name, url, key, secret = args[:5]
    cfg = load()
    cfg[name] = {"url": url, "key": key, "secret": secret}
    json.dump(cfg, open(CFG, "w"))
    try:
        client(name).list_buckets()  # echoue tant que MinIO n'est pas pret
    except Exception as e:
        cfg.pop(name, None)
        json.dump(cfg, open(CFG, "w"))
        die(f"connexion impossible : {e}")
    print(f"Added `{name}` successfully.")


def cmd_mb(args):
    flags, pos = split_args(args)
    alias, bucket, _ = split(pos[0])
    try:
        client(alias).create_bucket(Bucket=bucket)
        print(f"Bucket created successfully `{alias}/{bucket}`.")
    except ClientError as e:
        if "--ignore-existing" in flags and e.response["Error"]["Code"] in (
                "BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            print(f"Bucket `{alias}/{bucket}` already exists.")
        else:
            die(str(e))


def cmd_ls(args):
    flags, pos = split_args(args)
    rec = "-r" in flags or "--recursive" in flags
    alias, bucket, prefix = split(pos[0])
    s3 = client(alias)
    now = datetime.now(timezone.utc)
    if not bucket:
        for b in s3.list_buckets()["Buckets"]:
            print(f"[{b['CreationDate'].strftime('%Y-%m-%d %H:%M:%S UTC')}]     0B {b['Name']}/")
        return
    if prefix and not prefix.endswith("/"):
        try:
            h = s3.head_object(Bucket=bucket, Key=prefix)
            line(h["LastModified"], h["ContentLength"], prefix.split("/")[-1])
            return
        except ClientError:
            prefix += "/"
    kw = {"Bucket": bucket, "Prefix": prefix}
    if not rec:
        kw["Delimiter"] = "/"
    for page in s3.get_paginator("list_objects_v2").paginate(**kw):
        for cp in page.get("CommonPrefixes", []):
            line(now, 0, cp["Prefix"][len(prefix):])
        for o in page.get("Contents", []):
            line(o["LastModified"], o["Size"], o["Key"][len(prefix):])


def cmd_cp(args):
    _, pos = split_args(args)
    src, dst = pos[0], pos[1]
    aliases = load()
    s_remote = src.split("/")[0] in aliases
    d_remote = dst.split("/")[0] in aliases
    if not s_remote and d_remote:
        alias, bucket, key = split(dst)
        if not key or key.endswith("/"):
            key += os.path.basename(src)
        client(alias).upload_file(src, bucket, key)
        print(f"`{src}` -> `{alias}/{bucket}/{key}`")
    elif s_remote and not d_remote:
        alias, bucket, key = split(src)
        if os.path.isdir(dst):
            dst = os.path.join(dst, os.path.basename(key))
        client(alias).download_file(bucket, key, dst)
        print(f"`{alias}/{bucket}/{key}` -> `{dst}`")
    else:
        die("cp : une seule des deux cibles doit etre distante (alias/bucket/cle)")


def cmd_rm(args):
    flags, pos = split_args(args)
    alias, bucket, key = split(pos[0])
    s3 = client(alias)
    if "-r" in flags or "--recursive" in flags:
        for page in s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=key):
            for o in page.get("Contents", []):
                s3.delete_object(Bucket=bucket, Key=o["Key"])
                print(f"Removed `{alias}/{bucket}/{o['Key']}`.")
    else:
        s3.delete_object(Bucket=bucket, Key=key)
        print(f"Removed `{alias}/{bucket}/{key}`.")


def main():
    if len(sys.argv) < 2 or sys.argv[1] in ("--version", "version"):
        print("mc (client compatible boto3) - commandes : alias set, mb, ls, cp, rm")
        return
    cmd, args = sys.argv[1], sys.argv[2:]
    fn = {"alias": cmd_alias, "mb": cmd_mb, "ls": cmd_ls, "cp": cmd_cp, "rm": cmd_rm}.get(cmd)
    if not fn:
        die(f"commande non supportee : {cmd}")
    try:
        fn(args)
    except SystemExit:
        raise
    except Exception as e:
        die(str(e))


if __name__ == "__main__":
    main()
