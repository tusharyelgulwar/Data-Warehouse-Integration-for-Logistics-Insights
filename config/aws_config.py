"""
AWS S3 configuration for cloud data transfer and storage
"""

import os
import boto3
from botocore.exceptions import ClientError, NoCredentialsError
from typing import Optional, Dict, Any

class AWSConfig:
    """AWS S3 configuration and operations"""
    
    def __init__(self):
        self.aws_access_key_id = os.getenv('AWS_ACCESS_KEY_ID')
        self.aws_secret_access_key = os.getenv('AWS_SECRET_ACCESS_KEY')
        self.aws_region = os.getenv('AWS_DEFAULT_REGION', 'us-east-1')
        self.s3_bucket_name = os.getenv('S3_BUCKET_NAME', 'logistics-data-warehouse')
        self.s3_data_prefix = os.getenv('S3_DATA_PREFIX', 'etl-data')
        
        # Initialize S3 client
        try:
            self.s3_client = boto3.client(
                's3',
                aws_access_key_id=self.aws_access_key_id,
                aws_secret_access_key=self.aws_secret_access_key,
                region_name=self.aws_region
            )
            
            self.s3_resource = boto3.resource(
                's3',
                aws_access_key_id=self.aws_access_key_id,
                aws_secret_access_key=self.aws_secret_access_key,
                region_name=self.aws_region
            )
            
            self.bucket = self.s3_resource.Bucket(self.s3_bucket_name)
            
        except NoCredentialsError:
            print("AWS credentials not found. Please configure AWS credentials.")
            self.s3_client = None
            self.s3_resource = None
            self.bucket = None
    
    def test_connection(self) -> bool:
        """Test AWS S3 connection"""
        if not self.s3_client:
            return False
        
        try:
            self.s3_client.head_bucket(Bucket=self.s3_bucket_name)
            return True
        except ClientError as e:
            error_code = int(e.response['Error']['Code'])
            if error_code == 404:
                print(f"Bucket '{self.s3_bucket_name}' does not exist")
            elif error_code == 403:
                print(f"Access denied to bucket '{self.s3_bucket_name}'")
            else:
                print(f"Error accessing bucket: {str(e)}")
            return False
    
    def upload_file(self, local_file_path: str, s3_key: str, 
                   metadata: Optional[Dict[str, str]] = None) -> bool:
        """Upload file to S3"""
        if not self.s3_client:
            return False
        
        try:
            extra_args = {}
            if metadata:
                extra_args['Metadata'] = metadata
            
            self.s3_client.upload_file(
                local_file_path,
                self.s3_bucket_name,
                s3_key,
                ExtraArgs=extra_args
            )
            print(f"Successfully uploaded {local_file_path} to s3://{self.s3_bucket_name}/{s3_key}")
            return True
            
        except ClientError as e:
            print(f"Error uploading file: {str(e)}")
            return False
    
    def download_file(self, s3_key: str, local_file_path: str) -> bool:
        """Download file from S3"""
        if not self.s3_client:
            return False
        
        try:
            self.s3_client.download_file(
                self.s3_bucket_name,
                s3_key,
                local_file_path
            )
            print(f"Successfully downloaded s3://{self.s3_bucket_name}/{s3_key} to {local_file_path}")
            return True
            
        except ClientError as e:
            print(f"Error downloading file: {str(e)}")
            return False
    
    def list_files(self, prefix: str = None) -> list:
        """List files in S3 bucket with optional prefix"""
        if not self.s3_client:
            return []
        
        try:
            if prefix:
                response = self.s3_client.list_objects_v2(
                    Bucket=self.s3_bucket_name,
                    Prefix=prefix
                )
            else:
                response = self.s3_client.list_objects_v2(
                    Bucket=self.s3_bucket_name
                )
            
            files = []
            if 'Contents' in response:
                for obj in response['Contents']:
                    files.append({
                        'key': obj['Key'],
                        'size': obj['Size'],
                        'last_modified': obj['LastModified']
                    })
            
            return files
            
        except ClientError as e:
            print(f"Error listing files: {str(e)}")
            return []
    
    def delete_file(self, s3_key: str) -> bool:
        """Delete file from S3"""
        if not self.s3_client:
            return False
        
        try:
            self.s3_client.delete_object(
                Bucket=self.s3_bucket_name,
                Key=s3_key
            )
            print(f"Successfully deleted s3://{self.s3_bucket_name}/{s3_key}")
            return True
            
        except ClientError as e:
            print(f"Error deleting file: {str(e)}")
            return False
    
    def get_s3_path(self, data_type: str, timestamp: str = None) -> str:
        """Generate S3 path for data files"""
        if timestamp:
            return f"{self.s3_data_prefix}/{data_type}/{timestamp}/"
        else:
            return f"{self.s3_data_prefix}/{data_type}/"

# S3 folder structure for different data types
S3_FOLDER_STRUCTURE = {
    'raw_data': 'raw-data',
    'processed_data': 'processed-data',
    'error_logs': 'error-logs',
    'backup_data': 'backup-data',
    'exports': 'exports'
}





