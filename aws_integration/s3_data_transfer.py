"""
AWS S3 Data Transfer Module
Handles cloud data transfer and backup operations
"""

import os
import pandas as pd
import boto3
import gzip
import json
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from loguru import logger
from botocore.exceptions import ClientError, NoCredentialsError
from config.aws_config import AWSConfig
from config.database_config import DatabaseConfig

class S3DataTransfer:
    """AWS S3 data transfer and backup operations"""
    
    def __init__(self):
        self.aws_config = AWSConfig()
        self.db_config = DatabaseConfig()
        self.s3_client = self.aws_config.s3_client
        self.bucket_name = self.aws_config.s3_bucket_name
        
        # S3 folder structure
        self.folders = {
            'raw_data': 'raw-data',
            'processed_data': 'processed-data',
            'archive_data': 'archive-data',
            'backup_data': 'backup-data',
            'exports': 'exports',
            'error_logs': 'error-logs'
        }
    
    def upload_dataframe_to_s3(self, df: pd.DataFrame, s3_key: str, 
                              compression: str = 'gzip') -> bool:
        """Upload pandas DataFrame to S3"""
        logger.info(f"Uploading DataFrame to S3: {s3_key}")
        
        try:
            # Convert DataFrame to CSV
            csv_buffer = df.to_csv(index=False)
            
            # Apply compression if specified
            if compression == 'gzip':
                csv_buffer = gzip.compress(csv_buffer.encode('utf-8'))
                s3_key = f"{s3_key}.gz"
            elif compression == 'bzip2':
                import bz2
                csv_buffer = bz2.compress(csv_buffer.encode('utf-8'))
                s3_key = f"{s3_key}.bz2"
            else:
                csv_buffer = csv_buffer.encode('utf-8')
            
            # Upload to S3
            self.s3_client.put_object(
                Bucket=self.bucket_name,
                Key=s3_key,
                Body=csv_buffer,
                Metadata={
                    'upload_timestamp': datetime.now().isoformat(),
                    'record_count': str(len(df)),
                    'columns': ','.join(df.columns.tolist())
                }
            )
            
            logger.info(f"Successfully uploaded {len(df)} records to s3://{self.bucket_name}/{s3_key}")
            return True
            
        except Exception as e:
            logger.error(f"Error uploading DataFrame to S3: {str(e)}")
            return False
    
    def download_dataframe_from_s3(self, s3_key: str, 
                                  compression: str = None) -> Optional[pd.DataFrame]:
        """Download pandas DataFrame from S3"""
        logger.info(f"Downloading DataFrame from S3: {s3_key}")
        
        try:
            # Download from S3
            response = self.s3_client.get_object(Bucket=self.bucket_name, Key=s3_key)
            data = response['Body'].read()
            
            # Handle compression
            if s3_key.endswith('.gz') or compression == 'gzip':
                data = gzip.decompress(data)
            elif s3_key.endswith('.bz2') or compression == 'bzip2':
                import bz2
                data = bz2.decompress(data)
            
            # Convert to DataFrame
            df = pd.read_csv(io.BytesIO(data))
            
            logger.info(f"Successfully downloaded {len(df)} records from S3")
            return df
            
        except Exception as e:
            logger.error(f"Error downloading DataFrame from S3: {str(e)}")
            return None
    
    def backup_staging_data(self, table_name: str, batch_id: str) -> bool:
        """Backup staging table data to S3"""
        logger.info(f"Backing up staging table {table_name} to S3")
        
        try:
            # Query staging table
            query = f"""
            SELECT * FROM staging.{table_name} 
            WHERE batch_id = '{batch_id}'
            """
            
            df = pd.read_sql(query, self.db_config.get_sqlalchemy_engine())
            
            if df.empty:
                logger.warning(f"No data found for batch {batch_id} in {table_name}")
                return True
            
            # Generate S3 key
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            s3_key = f"{self.folders['backup_data']}/{table_name}/{timestamp}/{batch_id}.csv"
            
            # Upload to S3
            success = self.upload_dataframe_to_s3(df, s3_key, compression='gzip')
            
            if success:
                logger.info(f"Successfully backed up {len(df)} records to S3")
                return True
            else:
                return False
                
        except Exception as e:
            logger.error(f"Error backing up staging data: {str(e)}")
            return False
    
    def archive_processed_data(self, table_name: str, date_range: Tuple[datetime, datetime]) -> bool:
        """Archive processed data to S3"""
        logger.info(f"Archiving processed data from {table_name}")
        
        try:
            start_date, end_date = date_range
            
            # Query processed data
            query = f"""
            SELECT * FROM staging.{table_name} 
            WHERE created_date >= '{start_date}' AND created_date <= '{end_date}'
            """
            
            df = pd.read_sql(query, self.db_config.get_sqlalchemy_engine())
            
            if df.empty:
                logger.warning(f"No data found for date range in {table_name}")
                return True
            
            # Generate S3 key
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            s3_key = f"{self.folders['archive_data']}/{table_name}/{timestamp}/archive_{start_date.strftime('%Y%m%d')}_{end_date.strftime('%Y%m%d')}.csv"
            
            # Upload to S3
            success = self.upload_dataframe_to_s3(df, s3_key, compression='gzip')
            
            if success:
                logger.info(f"Successfully archived {len(df)} records to S3")
                return True
            else:
                return False
                
        except Exception as e:
            logger.error(f"Error archiving processed data: {str(e)}")
            return False
    
    def export_data_warehouse_snapshot(self, snapshot_type: str = 'full') -> bool:
        """Export data warehouse snapshot to S3"""
        logger.info(f"Exporting {snapshot_type} data warehouse snapshot to S3")
        
        try:
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            engine = self.db_config.get_sqlalchemy_engine()
            
            # Define tables to export
            if snapshot_type == 'full':
                tables = [
                    ('dim.dim_customer', 'customers'),
                    ('dim.dim_product', 'products'),
                    ('dim.dim_carrier', 'carriers'),
                    ('dim.dim_location', 'locations'),
                    ('fact.fact_shipments', 'shipments'),
                    ('fact.fact_orders', 'orders'),
                    ('fact.fact_inventory', 'inventory')
                ]
            elif snapshot_type == 'dimensions':
                tables = [
                    ('dim.dim_customer', 'customers'),
                    ('dim.dim_product', 'products'),
                    ('dim.dim_carrier', 'carriers'),
                    ('dim.dim_location', 'locations')
                ]
            else:  # facts only
                tables = [
                    ('fact.fact_shipments', 'shipments'),
                    ('fact.fact_orders', 'orders'),
                    ('fact.fact_inventory', 'inventory')
                ]
            
            export_results = {}
            
            for table_name, export_name in tables:
                try:
                    # Query table data
                    query = f"SELECT * FROM {table_name}"
                    df = pd.read_sql(query, engine)
                    
                    if not df.empty:
                        # Generate S3 key
                        s3_key = f"{self.folders['exports']}/{snapshot_type}/{timestamp}/{export_name}.csv"
                        
                        # Upload to S3
                        success = self.upload_dataframe_to_s3(df, s3_key, compression='gzip')
                        export_results[export_name] = {
                            'success': success,
                            'record_count': len(df),
                            's3_key': s3_key
                        }
                        
                        if success:
                            logger.info(f"Exported {len(df)} records from {table_name}")
                        else:
                            logger.error(f"Failed to export {table_name}")
                    else:
                        logger.warning(f"No data found in {table_name}")
                        export_results[export_name] = {
                            'success': False,
                            'record_count': 0,
                            'error': 'No data found'
                        }
                        
                except Exception as e:
                    logger.error(f"Error exporting {table_name}: {str(e)}")
                    export_results[export_name] = {
                        'success': False,
                        'record_count': 0,
                        'error': str(e)
                    }
            
            # Create export manifest
            manifest = {
                'export_timestamp': timestamp,
                'snapshot_type': snapshot_type,
                'tables': export_results,
                'total_tables': len(tables),
                'successful_exports': sum(1 for r in export_results.values() if r['success']),
                'total_records': sum(r['record_count'] for r in export_results.values())
            }
            
            # Upload manifest to S3
            manifest_key = f"{self.folders['exports']}/{snapshot_type}/{timestamp}/export_manifest.json"
            self.s3_client.put_object(
                Bucket=self.bucket_name,
                Key=manifest_key,
                Body=json.dumps(manifest, indent=2),
                ContentType='application/json'
            )
            
            logger.info(f"Export completed. Manifest saved to {manifest_key}")
            return True
            
        except Exception as e:
            logger.error(f"Error exporting data warehouse snapshot: {str(e)}")
            return False
    
    def sync_incremental_data(self, source_system: str, last_sync: datetime) -> bool:
        """Sync incremental data from source systems to S3"""
        logger.info(f"Syncing incremental data from {source_system} since {last_sync}")
        
        try:
            # Query incremental data based on source system
            if source_system.lower() == 'tms':
                query = f"""
                SELECT * FROM staging.tms_shipments 
                WHERE updated_date > '{last_sync}'
                ORDER BY updated_date
                """
                table_name = 'tms_shipments'
            elif source_system.lower() == 'erp':
                query = f"""
                SELECT * FROM staging.erp_orders 
                WHERE updated_date > '{last_sync}'
                ORDER BY updated_date
                """
                table_name = 'erp_orders'
            elif source_system.lower() == 'crm':
                query = f"""
                SELECT * FROM staging.crm_customers 
                WHERE updated_date > '{last_sync}'
                ORDER BY updated_date
                """
                table_name = 'crm_customers'
            else:
                logger.error(f"Unknown source system: {source_system}")
                return False
            
            df = pd.read_sql(query, self.db_config.get_sqlalchemy_engine())
            
            if df.empty:
                logger.info(f"No incremental data found for {source_system}")
                return True
            
            # Generate S3 key for incremental sync
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            s3_key = f"{self.folders['raw_data']}/{source_system.lower()}/incremental/{timestamp}/{table_name}_incremental.csv"
            
            # Upload to S3
            success = self.upload_dataframe_to_s3(df, s3_key, compression='gzip')
            
            if success:
                logger.info(f"Successfully synced {len(df)} incremental records to S3")
                return True
            else:
                return False
                
        except Exception as e:
            logger.error(f"Error syncing incremental data: {str(e)}")
            return False
    
    def backup_error_logs(self, batch_id: str = None) -> bool:
        """Backup error logs to S3"""
        logger.info("Backing up error logs to S3")
        
        try:
            # Query error logs
            if batch_id:
                query = f"""
                SELECT * FROM etl.etl_error_log 
                WHERE batch_id = '{batch_id}'
                ORDER BY created_date
                """
            else:
                query = """
                SELECT * FROM etl.etl_error_log 
                WHERE created_date >= DATEADD(day, -7, GETDATE())
                ORDER BY created_date
                """
            
            df = pd.read_sql(query, self.db_config.get_sqlalchemy_engine())
            
            if df.empty:
                logger.info("No error logs found")
                return True
            
            # Generate S3 key
            timestamp = datetime.now().strftime('%Y%m%d_%H%M%S')
            s3_key = f"{self.folders['error_logs']}/{timestamp}/error_logs.csv"
            
            # Upload to S3
            success = self.upload_dataframe_to_s3(df, s3_key, compression='gzip')
            
            if success:
                logger.info(f"Successfully backed up {len(df)} error log records to S3")
                return True
            else:
                return False
                
        except Exception as e:
            logger.error(f"Error backing up error logs: {str(e)}")
            return False
    
    def list_s3_files(self, prefix: str = None, max_files: int = 100) -> List[Dict[str, Any]]:
        """List files in S3 bucket"""
        try:
            kwargs = {'Bucket': self.bucket_name, 'MaxKeys': max_files}
            if prefix:
                kwargs['Prefix'] = prefix
            
            response = self.s3_client.list_objects_v2(**kwargs)
            
            files = []
            if 'Contents' in response:
                for obj in response['Contents']:
                    files.append({
                        'key': obj['Key'],
                        'size': obj['Size'],
                        'last_modified': obj['LastModified'],
                        'etag': obj['ETag']
                    })
            
            return files
            
        except Exception as e:
            logger.error(f"Error listing S3 files: {str(e)}")
            return []
    
    def cleanup_old_s3_files(self, retention_days: int = 90) -> bool:
        """Clean up old files in S3"""
        logger.info(f"Cleaning up S3 files older than {retention_days} days")
        
        try:
            cutoff_date = datetime.now() - timedelta(days=retention_days)
            
            # List all files
            files = self.list_s3_files()
            
            files_to_delete = []
            for file_info in files:
                if file_info['last_modified'].replace(tzinfo=None) < cutoff_date:
                    files_to_delete.append(file_info['key'])
            
            # Delete old files
            if files_to_delete:
                for file_key in files_to_delete:
                    try:
                        self.s3_client.delete_object(Bucket=self.bucket_name, Key=file_key)
                        logger.info(f"Deleted old file: {file_key}")
                    except Exception as e:
                        logger.error(f"Error deleting file {file_key}: {str(e)}")
                
                logger.info(f"Cleaned up {len(files_to_delete)} old files")
            else:
                logger.info("No old files found to clean up")
            
            return True
            
        except Exception as e:
            logger.error(f"Error cleaning up S3 files: {str(e)}")
            return False
    
    def get_s3_storage_metrics(self) -> Dict[str, Any]:
        """Get S3 storage metrics"""
        try:
            metrics = {
                'bucket_name': self.bucket_name,
                'total_files': 0,
                'total_size_bytes': 0,
                'folders': {}
            }
            
            # Get metrics for each folder
            for folder_name, folder_path in self.folders.items():
                files = self.list_s3_files(prefix=folder_path + '/')
                
                folder_size = sum(file_info['size'] for file_info in files)
                
                metrics['folders'][folder_name] = {
                    'file_count': len(files),
                    'total_size_bytes': folder_size,
                    'total_size_mb': folder_size / (1024 * 1024)
                }
                
                metrics['total_files'] += len(files)
                metrics['total_size_bytes'] += folder_size
            
            # Convert total size to MB and GB
            metrics['total_size_mb'] = metrics['total_size_bytes'] / (1024 * 1024)
            metrics['total_size_gb'] = metrics['total_size_bytes'] / (1024 * 1024 * 1024)
            
            return metrics
            
        except Exception as e:
            logger.error(f"Error getting S3 storage metrics: {str(e)}")
            return {}
    
    def restore_from_backup(self, backup_key: str, target_table: str) -> bool:
        """Restore data from S3 backup"""
        logger.info(f"Restoring {target_table} from backup: {backup_key}")
        
        try:
            # Download backup from S3
            df = self.download_dataframe_from_s3(backup_key)
            
            if df is None or df.empty:
                logger.error("No data found in backup")
                return False
            
            # Load data into target table
            engine = self.db_config.get_sqlalchemy_engine()
            df.to_sql(target_table, engine, schema='staging', 
                     if_exists='append', index=False, method='multi')
            
            logger.info(f"Successfully restored {len(df)} records to {target_table}")
            return True
            
        except Exception as e:
            logger.error(f"Error restoring from backup: {str(e)}")
            return False

class S3DataTransferOrchestrator:
    """Orchestrator for S3 data transfer operations"""
    
    def __init__(self):
        self.s3_transfer = S3DataTransfer()
    
    def run_daily_backup(self) -> Dict[str, Any]:
        """Run daily backup operations"""
        logger.info("Starting daily backup operations")
        
        results = {
            'timestamp': datetime.now().isoformat(),
            'operations': {},
            'success': True
        }
        
        try:
            # Backup error logs
            results['operations']['error_logs'] = self.s3_transfer.backup_error_logs()
            
            # Export incremental data
            last_sync = datetime.now() - timedelta(days=1)
            
            for source_system in ['TMS', 'ERP', 'CRM']:
                results['operations'][f'{source_system.lower()}_incremental'] = \
                    self.s3_transfer.sync_incremental_data(source_system, last_sync)
            
            # Clean up old files
            results['operations']['cleanup'] = self.s3_transfer.cleanup_old_s3_files()
            
            # Check if all operations succeeded
            results['success'] = all(results['operations'].values())
            
            logger.info(f"Daily backup completed. Success: {results['success']}")
            
        except Exception as e:
            logger.error(f"Daily backup failed: {str(e)}")
            results['success'] = False
            results['error'] = str(e)
        
        return results
    
    def run_weekly_export(self) -> Dict[str, Any]:
        """Run weekly full export"""
        logger.info("Starting weekly export operations")
        
        results = {
            'timestamp': datetime.now().isoformat(),
            'export_type': 'full',
            'success': False
        }
        
        try:
            success = self.s3_transfer.export_data_warehouse_snapshot('full')
            results['success'] = success
            
            if success:
                logger.info("Weekly export completed successfully")
            else:
                logger.error("Weekly export failed")
                
        except Exception as e:
            logger.error(f"Weekly export failed: {str(e)}")
            results['error'] = str(e)
        
        return results
    
    def run_monthly_archive(self) -> Dict[str, Any]:
        """Run monthly archive operations"""
        logger.info("Starting monthly archive operations")
        
        results = {
            'timestamp': datetime.now().isoformat(),
            'operations': {},
            'success': True
        }
        
        try:
            # Archive last month's staging data
            end_date = datetime.now().replace(day=1) - timedelta(days=1)
            start_date = end_date.replace(day=1)
            
            staging_tables = ['tms_shipments', 'erp_orders', 'crm_customers']
            
            for table in staging_tables:
                results['operations'][f'archive_{table}'] = \
                    self.s3_transfer.archive_processed_data(table, (start_date, end_date))
            
            # Export full snapshot
            results['operations']['full_export'] = \
                self.s3_transfer.export_data_warehouse_snapshot('full')
            
            # Check if all operations succeeded
            results['success'] = all(results['operations'].values())
            
            logger.info(f"Monthly archive completed. Success: {results['success']}")
            
        except Exception as e:
            logger.error(f"Monthly archive failed: {str(e)}")
            results['success'] = False
            results['error'] = str(e)
        
        return results





