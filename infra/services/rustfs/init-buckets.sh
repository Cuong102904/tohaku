#!/bin/sh
# Idempotent: create the lake and landing buckets on RustFS (S3). Runs inside curlimages/curl.
set -eu
S3=${TOHAKU_S3_ENDPOINT:-http://rustfs:9000}
REGION=us-east-1
creds=/run/secrets/rustfs-root
key=$(sed -n 's/^access-key=//p' "$creds")
secret=$(sed -n 's/^secret-key=//p' "$creds")
[ -n "$key" ] && [ -n "$secret" ] || { echo "rustfs-root must contain access-key= and secret-key= lines" >&2; exit 1; }

for bucket in tohaku-lake tohaku-landing; do
  # 200 = created; 409 = bucket already exists (owned by us), both are success.
  code=$(curl -sS -o /dev/null -w '%{http_code}' -X PUT "$S3/$bucket" \
    --aws-sigv4 "aws:amz:$REGION:s3" --user "$key:$secret")
  case $code in
    200|409) echo "bucket $bucket ready (http $code)" ;;
    *) echo "bucket $bucket: unexpected http $code" >&2; exit 1 ;;
  esac
done
