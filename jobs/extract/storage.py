import boto3
import json

class Storage():
    
    def __init__(self, s3_bucket):
        self.s3 = boto3.client("s3")
        self.s3_bucket = s3_bucket

    def upload_json_to_s3(self, key, data):
        self.s3.put_object(
            Bucket=self.s3_bucket,
            Key=key,
            Body=json.dumps(data).encode("utf-8"),
            ContentType="application.json"
        )   