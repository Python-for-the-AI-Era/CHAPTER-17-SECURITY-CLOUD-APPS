import boto3
from botocore.exceptions import ClientError

# ── Client vs Resource ────────────────────────────────────
# client: low-level, maps 1:1 to API. resource: higher-level OO wrapper
s3_client   = boto3.client("s3", region_name="eu-west-1")
s3_resource = boto3.resource("s3")

# ── S3 ────────────────────────────────────────────────────
# Upload
s3_client.upload_file("local.txt", "my-bucket", "path/remote.txt",
    ExtraArgs={"ContentType": "text/plain", "ServerSideEncryption": "AES256"})
s3_client.put_object(Bucket="my-bucket", Key="data.json",
    Body=json_bytes, ContentType="application/json")

# Download
s3_client.download_file("my-bucket", "path/file.txt", "local.txt")
obj = s3_client.get_object(Bucket="my-bucket", Key="data.json")
content = obj["Body"].read()

# Presigned URLs
url = s3_client.generate_presigned_url(
    "get_object", Params={"Bucket": "my-bucket", "Key": "file.pdf"},
    ExpiresIn=3600)
upload_url = s3_client.generate_presigned_url(
    "put_object", Params={"Bucket": "my-bucket", "Key": "upload.pdf",
                          "ContentType": "application/pdf"}, ExpiresIn=300)

# Multipart — for files > 100MB
from boto3.s3.transfer import TransferConfig
config = TransferConfig(multipart_threshold=100*1024*1024, max_concurrency=10)
s3_client.upload_file("bigfile.zip", "my-bucket", "bigfile.zip", Config=config)

# List + paginate
paginator = s3_client.get_paginator("list_objects_v2")
for page in paginator.paginate(Bucket="my-bucket", Prefix="data/"):
    for obj in page.get("Contents", []):
        obj["Key"], obj["Size"], obj["LastModified"]

# ── DynamoDB ─────────────────────────────────────────────
dynamo = boto3.resource("dynamodb")
table  = dynamo.Table("vaultryn-events")

table.put_item(Item={"user_id": "u123", "timestamp": ts, "type": "sos"})
resp = table.get_item(Key={"user_id": "u123", "timestamp": ts})
item = resp.get("Item")

table.update_item(
    Key={"user_id": "u123"},
    UpdateExpression="SET #s = :status",
    ExpressionAttributeNames={"#s": "status"},
    ExpressionAttributeValues={":status": "resolved"},
)

from boto3.dynamodb.conditions import Key, Attr
resp = table.query(
    KeyConditionExpression=Key("user_id").eq("u123") & Key("timestamp").between(ts1, ts2),
    FilterExpression=Attr("type").eq("sos"),
    ScanIndexForward=False,    # newest first
    Limit=50,
)

# ── SQS ───────────────────────────────────────────────────
sqs = boto3.client("sqs")
sqs.send_message(QueueUrl=QUEUE_URL, MessageBody=json.dumps(payload),
    MessageGroupId="group1", MessageDeduplicationId=str(uuid4()))
msgs = sqs.receive_message(QueueUrl=QUEUE_URL, MaxNumberOfMessages=10,
    WaitTimeSeconds=20)  # long polling
sqs.delete_message(QueueUrl=QUEUE_URL, ReceiptHandle=msg["ReceiptHandle"])

# ── Lambda ────────────────────────────────────────────────
lam = boto3.client("lambda")
resp = lam.invoke(FunctionName="vaultryn-processor", InvocationType="Event",
    Payload=json.dumps({"user_id": user_id}).encode())  # Event = async