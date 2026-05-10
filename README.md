# CHAPTER 17 — SECURITY, CLOUD & APPS

A comprehensive collection of Python examples covering security best practices, cloud services integration, and application development with Streamlit, Airflow, and Docker.

## 📁 Project Structure

```
CHAPTER 17 — SECURITY, CLOUD & APPS/
├── security_complete.py      # Security patterns, cryptography, and authentication
├── boto3_complete.py         # AWS services integration with Boto3
├── apps_complete.py         # Streamlit, Airflow, and Docker applications
└── README.md                # This file
```

## 🚀 Features

### Security
- **Cryptography**: Hashing, encryption, and digital signatures
- **Authentication**: JWT tokens, OAuth2, and session management
- **Security Best Practices**: Password handling, input validation, and secure coding

### Cloud Services
- **AWS Integration**: S3, EC2, Lambda, and other AWS services
- **Docker**: Container management and orchestration
- **Workflow Orchestration**: Airflow DAGs and task scheduling

### Applications
- **Streamlit**: Interactive data applications and dashboards
- **Workflow Automation**: Airflow for ETL and data pipelines
- **Containerization**: Docker for application deployment

## 📋 Usage Examples

### Security Patterns (`security_complete.py`)
```python
import hashlib, hmac, secrets
from cryptography.fernet import Fernet
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import rsa, padding
from cryptography.hazmat.backends import default_backend
import jwt
from passlib.context import CryptContext
import secrets

# Password hashing with bcrypt
pwd_context = CryptContext(schemes=["bcrypt"], deprecated="auto")
hashed_password = pwd_context.hash("secure_password")
pwd_context.verify("secure_password", hashed_password)

# JWT tokens
payload = {"user_id": 42, "exp": datetime.utcnow() + timedelta(hours=24)}
token = jwt.encode(payload, SECRET_KEY, algorithm="HS256")
decoded = jwt.decode(token, SECRET_KEY, algorithms=["HS256"])

# Symmetric encryption (Fernet)
key = Fernet.generate_key()
cipher = Fernet(key)
encrypted = cipher.encrypt(b"sensitive data")
decrypted = cipher.decrypt(encrypted)

# Asymmetric encryption (RSA)
private_key = rsa.generate_private_key(
    public_exponent=65537,
    key_size=2048,
    backend=default_backend()
)
public_key = private_key.public_key()

# Encrypt with public key
encrypted = public_key.encrypt(
    b"sensitive data",
    padding.OAEP(
        mgf=padding.MGF1(algorithm=hashes.SHA256()),
        algorithm=hashes.SHA256(),
        label=None
    )
)

# Decrypt with private key
decrypted = private_key.decrypt(
    encrypted,
    padding.OAEP(
        mgf=padding.MGF1(algorithm=hashes.SHA256()),
        algorithm=hashes.SHA256(),
        label=None
    )
)

# Secure random generation
token = secrets.token_urlsafe(32)
secure_random = secrets.randbits(256)

# HMAC for message authentication
message = b"important message"
signature = hmac.new(SECRET_KEY.encode(), message, hashlib.sha256).hexdigest()
```

### AWS Services (`boto3_complete.py`)
```python
import boto3
from botocore.exceptions import ClientError, NoCredentialsError

# S3 operations
s3 = boto3.client('s3', region_name='us-east-1')

# Upload file
s3.upload_file(
    'local_file.txt',
    'my-bucket',
    'remote_file.txt',
    ExtraArgs={'Metadata': {'author': 'vaultryn'}}
)

# Download file
s3.download_file('my-bucket', 'remote_file.txt', 'local_file.txt')

# List objects with pagination
paginator = s3.get_paginator('list_objects_v2')
for page in paginator.paginate(Bucket='my-bucket'):
    for obj in page.get('Contents', []):
        print(obj['Key'], obj['Size'])

# Presigned URL (secure temporary access)
url = s3.generate_presigned_url(
    'get_object',
    Params={'Bucket': 'my-bucket', 'Key': 'file.txt'},
    ExpiresIn=3600
)

# EC2 operations
ec2 = boto3.client('ec2', region_name='us-east-1')

# Launch instance
response = ec2.run_instances(
    ImageId='ami-12345678',
    MinCount=1,
    MaxCount=1,
    InstanceType='t2.micro',
    KeyName='my-key-pair',
    SecurityGroupIds=['sg-12345678'],
    UserData='''
#!/bin/bash
apt-get update -y
apt-get install -y python3
'''
)

# Lambda functions
lambda_client = boto3.client('lambda')

# Create function
response = lambda_client.create_function(
    FunctionName='my-function',
    Runtime='python3.11',
    Role='arn:aws:iam::123456789012:role/lambda-role',
    Handler='app.handler',
    Code={'ZipFile': open('function.zip', 'rb').read()},
    Timeout=30
)

# Invoke function
response = lambda_client.invoke(
    FunctionName='my-function',
    InvocationType='RequestResponse',
    Payload=json.dumps({'key': 'value'})
)

# DynamoDB
dynamodb = boto3.resource('dynamodb', region_name='us-east-1')
table = dynamodb.Table('users-table')

# Put item
table.put_item(
    Item={
        'user_id': 42,
        'email': 'user@example.com',
        'created_at': datetime.utcnow().isoformat()
    }
)

# Query with index
response = table.query(
    IndexName='email-index',
    KeyConditionExpression=Key('email').eq('user@example.com')
)
```

### Applications (`apps_complete.py`)
```python
import streamlit as st
import pandas as pd
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.dates import days_ago
import docker

# Streamlit app
st.set_page_config(page_title="Vaultryn Dashboard", layout="wide")

# State management
if "count" not in st.session_state:
    st.session_state.count = 0

# Widgets
city = st.selectbox("City", ["Lagos", "Abuja", "Kano"])
date_range = st.date_input("Date range", [start_date, end_date])
threshold = st.slider("Threshold", 0, 100, 50)
uploaded = st.file_uploader("Upload CSV", type=["csv"])

# Caching expensive operations
@st.cache_data(ttl=300)
def load_data():
    return pd.read_sql("SELECT * FROM events", engine)

@st.cache_resource
def get_model():
    return load_ml_model()

df = load_data()
st.dataframe(df, use_container_width=True)
st.line_chart(df.set_index("date")["revenue"])

# Airflow DAG
with DAG("vaultryn_etl", 
         start_date=days_ago(1), 
         schedule="@daily",
         catchup=False, 
         tags=["vaultryn"]) as dag:

    def extract(**context):
        df = pd.read_csv("/data/events.csv")
        context["ti"].xcom_push(key="rows", value=len(df))

    def transform(**context):
        rows = context["ti"].xcom_pull(task_ids="extract", key="rows")
        # Transform logic here
        return f"Processed {rows} rows"

    def load(**context):
        # Load to database
        pass

    extract_task = PythonOperator(task_id="extract", python_callable=extract)
    transform_task = PythonOperator(task_id="transform", python_callable=transform)
    load_task = PythonOperator(task_id="load", python_callable=load)

    extract_task >> transform_task >> load_task

# Docker operations
import docker
client = docker.from_env()

# Run container
container = client.containers.run(
    "python:3.12-slim",
    command="python -c 'print(\"Hello from Docker!\")'",
    remove=True,
    stdout=True
)

# Build image
image, build_logs = client.images.build(path=".", tag="vaultryn:latest")

# Run detached container with ports
container = client.containers.run(
    "nginx:latest",
    detach=True,
    ports={"80/tcp": 8080},
    volumes={"/local/html": {"bind": "/usr/share/nginx/html", "mode": "ro"}}
)

# Container management
container.reload()
container.logs()
container.stop()
container.remove()
```

## 🛠️ Requirements

### Security
- **cryptography**: `pip install cryptography`
- **PyJWT**: `pip install PyJWT`
- **passlib**: `pip install passlib[bcrypt]`
- **secrets**: Built-in Python module

### Cloud Services
- **boto3**: `pip install boto3`
- **botocore**: `pip install botocore`

### Applications
- **streamlit**: `pip install streamlit`
- **apache-airflow**: `pip install apache-airflow`
- **docker**: `pip install docker`
- **pandas**: `pip install pandas`

## 📚 Learning Objectives

This codebase demonstrates:

1. **Security Fundamentals**: Encryption, hashing, and secure coding practices
2. **Cloud Integration**: AWS services management and automation
3. **Application Development**: Interactive apps and workflow orchestration
4. **Containerization**: Docker for application deployment
5. **Authentication**: JWT tokens and session management
6. **Data Protection**: Encryption and secure data handling
7. **Workflow Automation**: Airflow DAGs and task scheduling

## 🔧 Getting Started

1. Install core dependencies:
   ```bash
   pip install cryptography PyJWT passlib[bcrypt] boto3
   pip install streamlit apache-airflow docker pandas
   ```

2. Configure AWS credentials:
   ```bash
   aws configure
   # Enter AWS Access Key ID and Secret Access Key
   ```

3. Run Streamlit app:
   ```bash
   streamlit run apps_complete.py
   ```

4. Start Airflow:
   ```bash
   airflow db init
   airflow webserver -p 8080
   airflow scheduler
   ```

## 📖 Best Practices Covered

- **Security**: Proper encryption, secure random generation, and authentication
- **Cloud Management**: Resource tagging, cost optimization, and security groups
- **Application Design**: State management, caching, and responsive layouts
- **Container Security**: Minimal base images and non-root users
- **Error Handling**: Proper exception handling and logging
- **Resource Management**: Proper cleanup and resource disposal

## 🚀 Advanced Topics

- **Zero Trust Security**: Multi-factor authentication and least privilege
- **Serverless Architecture**: Lambda functions and API Gateway
- **Microservices**: Docker Compose and service orchestration
- **Data Pipelines**: Complex Airflow DAGs with branching
- **Monitoring**: CloudWatch metrics and application monitoring
- **CI/CD**: Automated deployment and testing pipelines

## 🛡️ Security Considerations

- **Key Management**: Use AWS KMS or similar for key storage
- **Access Control**: Implement proper IAM policies and roles
- **Network Security**: Use VPCs and security groups
- **Data Encryption**: Encrypt data at rest and in transit
- **Audit Logging**: Log all security-relevant events
- **Regular Updates**: Keep dependencies and systems updated

## 🌩️ Cloud Services Covered

### AWS Services
- **S3**: Object storage and file management
- **EC2**: Virtual machines and compute resources
- **Lambda**: Serverless functions and event processing
- **DynamoDB**: NoSQL database and key-value storage
- **IAM**: Identity and access management

### Container Services
- **Docker**: Container management and orchestration
- **Container Registry**: Image storage and distribution
- **Container Security**: Scanning and vulnerability assessment

## 🤝 Contributing

This is an educational repository. Feel free to:
- Add more security patterns and examples
- Improve cloud integration examples
- Add more application frameworks
- Update documentation with additional services
- Share security best practices

---

*Part of a larger educational series on Python security, cloud services, and application development.*

