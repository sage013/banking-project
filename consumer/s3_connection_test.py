import boto3

session = boto3.Session(
    region_name="ap-south-1"
)

s3 = session.client("s3")

response = s3.list_buckets()

for bucket in response["Buckets"]:
    print(bucket["Name"])

bucket_name = "banking-data-lake-607987766915"

s3.put_object(
    Bucket=bucket_name,
    Key="test/connection_test.txt",
    Body="Hello from our banking data engineering project!"
)

print("Test file uploaded successfully!")