"""
ETL Orchestrator for Data Warehouse Integration
Main controller for the ETL pipeline
"""

import os
import sys
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from loguru import logger
import pandas as pd
from concurrent.futures import ThreadPoolExecutor, as_completed
import time

# Add project root to path
sys.path.append(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from etl.data_extractor import DataExtractor
from etl.data_transformer import DataTransformer
from etl.data_loader import DataLoader
from config.aws_config import AWSConfig
from config.database_config import DatabaseConfig

class ETLOrchestrator:
    """Main ETL pipeline orchestrator"""
    
    def __init__(self):
        self.extractor = DataExtractor()
        self.transformer = DataTransformer()
        self.loader = DataLoader()
        self.aws_config = AWSConfig()
        self.db_config = DatabaseConfig()
        
        # Configuration
        self.max_workers = int(os.getenv('MAX_WORKERS', 4))
        self.batch_size = int(os.getenv('BATCH_SIZE', 10000))
        self.data_retention_days = int(os.getenv('DATA_RETENTION_DAYS', 90))
        
        # Setup logging
        self._setup_logging()
        
        # ETL pipeline configuration
        self.pipeline_config = {
            'tms_shipments': {
                'extract_method': 'extract_tms_shipments',
                'staging_table': 'tms_shipments',
                'dimension_tables': ['dim_customer', 'dim_carrier'],
                'fact_table': 'fact_shipments',
                'incremental': True
            },
            'tms_routes': {
                'extract_method': 'extract_tms_routes',
                'staging_table': 'tms_routes',
                'dimension_tables': ['dim_carrier'],
                'fact_table': None,
                'incremental': False
            },
            'erp_orders': {
                'extract_method': 'extract_erp_orders',
                'staging_table': 'erp_orders',
                'dimension_tables': ['dim_customer', 'dim_product'],
                'fact_table': 'fact_orders',
                'incremental': True
            },
            'erp_inventory': {
                'extract_method': 'extract_erp_inventory',
                'staging_table': 'erp_inventory',
                'dimension_tables': ['dim_product'],
                'fact_table': 'fact_inventory',
                'incremental': True
            },
            'crm_customers': {
                'extract_method': 'extract_crm_customers',
                'staging_table': 'crm_customers',
                'dimension_tables': ['dim_customer'],
                'fact_table': None,
                'incremental': False
            },
            'crm_contacts': {
                'extract_method': 'extract_crm_contacts',
                'staging_table': 'crm_contacts',
                'dimension_tables': [],
                'fact_table': None,
                'incremental': False
            }
        }
    
    def _setup_logging(self):
        """Setup logging configuration"""
        log_level = os.getenv('LOG_LEVEL', 'INFO')
        
        # Remove default logger
        logger.remove()
        
        # Add console logger
        logger.add(
            sys.stdout,
            format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan>:<cyan>{function}</cyan>:<cyan>{line}</cyan> - <level>{message}</level>",
            level=log_level
        )
        
        # Add file logger
        logger.add(
            "logs/etl_{time:YYYY-MM-DD}.log",
            rotation="1 day",
            retention="30 days",
            format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name}:{function}:{line} - {message}",
            level=log_level
        )
    
    def run_full_etl(self, start_date: datetime = None, end_date: datetime = None) -> Dict[str, Any]:
        """Run complete ETL pipeline"""
        logger.info("Starting full ETL pipeline")
        
        if not start_date:
            start_date = datetime.now() - timedelta(days=30)
        if not end_date:
            end_date = datetime.now()
        
        batch_id = f"FULL_ETL_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        # Initialize ETL log
        self.loader.update_etl_log(batch_id, 'Running')
        
        results = {
            'batch_id': batch_id,
            'start_time': datetime.now(),
            'pipeline_results': {},
            'total_records_processed': 0,
            'total_errors': 0,
            'status': 'Running'
        }
        
        try:
            # Create date dimension if needed
            self.loader.create_date_dimension(start_date, end_date)
            
            # Run ETL for each data source
            for source_name, config in self.pipeline_config.items():
                logger.info(f"Processing {source_name}")
                
                source_result = self._process_data_source(
                    source_name, config, start_date, end_date, batch_id
                )
                
                results['pipeline_results'][source_name] = source_result
                results['total_records_processed'] += source_result.get('records_processed', 0)
                results['total_errors'] += source_result.get('errors', 0)
            
            # Cleanup old data
            self.loader.cleanup_old_data(self.data_retention_days)
            
            # Update final status
            results['status'] = 'Completed'
            results['end_time'] = datetime.now()
            results['duration_minutes'] = (results['end_time'] - results['start_time']).total_seconds() / 60
            
            self.loader.update_etl_log(
                batch_id, 'Completed', 
                results['total_records_processed'], 
                results['total_errors']
            )
            
            logger.info(f"Full ETL pipeline completed successfully. Processed {results['total_records_processed']} records")
            
        except Exception as e:
            logger.error(f"ETL pipeline failed: {str(e)}")
            results['status'] = 'Failed'
            results['error_message'] = str(e)
            results['end_time'] = datetime.now()
            
            self.loader.update_etl_log(
                batch_id, 'Failed', 
                results['total_records_processed'], 
                results['total_errors'], 
                str(e)
            )
            
            raise
        
        finally:
            # Close connections
            self.extractor.close_connections()
            self.loader.close_connection()
        
        return results
    
    def run_incremental_etl(self) -> Dict[str, Any]:
        """Run incremental ETL pipeline"""
        logger.info("Starting incremental ETL pipeline")
        
        batch_id = f"INC_ETL_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        # Initialize ETL log
        self.loader.update_etl_log(batch_id, 'Running')
        
        results = {
            'batch_id': batch_id,
            'start_time': datetime.now(),
            'pipeline_results': {},
            'total_records_processed': 0,
            'total_errors': 0,
            'status': 'Running'
        }
        
        try:
            # Get last extraction timestamps
            last_extractions = self._get_last_extraction_timestamps()
            
            # Run incremental ETL for each source
            for source_name, config in self.pipeline_config.items():
                if config['incremental']:
                    logger.info(f"Processing incremental {source_name}")
                    
                    last_extraction = last_extractions.get(source_name, datetime.now() - timedelta(days=1))
                    
                    source_result = self._process_data_source(
                        source_name, config, last_extraction, datetime.now(), batch_id
                    )
                    
                    results['pipeline_results'][source_name] = source_result
                    results['total_records_processed'] += source_result.get('records_processed', 0)
                    results['total_errors'] += source_result.get('errors', 0)
            
            # Update final status
            results['status'] = 'Completed'
            results['end_time'] = datetime.now()
            results['duration_minutes'] = (results['end_time'] - results['start_time']).total_seconds() / 60
            
            self.loader.update_etl_log(
                batch_id, 'Completed', 
                results['total_records_processed'], 
                results['total_errors']
            )
            
            logger.info(f"Incremental ETL pipeline completed successfully. Processed {results['total_records_processed']} records")
            
        except Exception as e:
            logger.error(f"Incremental ETL pipeline failed: {str(e)}")
            results['status'] = 'Failed'
            results['error_message'] = str(e)
            results['end_time'] = datetime.now()
            
            self.loader.update_etl_log(
                batch_id, 'Failed', 
                results['total_records_processed'], 
                results['total_errors'], 
                str(e)
            )
            
            raise
        
        finally:
            # Close connections
            self.extractor.close_connections()
            self.loader.close_connection()
        
        return results
    
    def _process_data_source(self, source_name: str, config: Dict[str, Any], 
                           start_date: datetime, end_date: datetime, batch_id: str) -> Dict[str, Any]:
        """Process a single data source"""
        source_result = {
            'source_name': source_name,
            'records_processed': 0,
            'errors': 0,
            'staging_records': 0,
            'dimension_records': 0,
            'fact_records': 0,
            'start_time': datetime.now()
        }
        
        try:
            # Extract data
            extract_method = getattr(self.extractor, config['extract_method'])
            df = extract_method(start_date, end_date)
            
            if df.empty:
                logger.info(f"No data extracted for {source_name}")
                return source_result
            
            # Transform data
            df_transformed, validation_errors = self.transformer.process_dataframe(df, source_name)
            
            if validation_errors:
                logger.warning(f"Validation errors for {source_name}: {validation_errors}")
                source_result['errors'] += len(validation_errors)
            
            # Load to staging
            success, staging_count = self.loader.load_staging_data(
                df_transformed, config['staging_table'], batch_id
            )
            
            if not success:
                raise Exception(f"Failed to load staging data for {source_name}")
            
            source_result['staging_records'] = staging_count
            
            # Load dimensions
            dimension_records = 0
            for dim_table in config['dimension_tables']:
                if dim_table == 'dim_customer' and 'customer_id' in df_transformed.columns:
                    dim_result = self.loader.load_dimension_customer(df_transformed)
                    dimension_records += dim_result.get('total_processed', 0)
                
                elif dim_table == 'dim_product' and 'product_id' in df_transformed.columns:
                    dim_result = self.loader.load_dimension_product(df_transformed)
                    dimension_records += dim_result.get('total_processed', 0)
            
            source_result['dimension_records'] = dimension_records
            
            # Load facts
            if config['fact_table']:
                if config['fact_table'] == 'fact_shipments':
                    fact_records = self.loader.load_fact_shipments(df_transformed)
                elif config['fact_table'] == 'fact_orders':
                    fact_records = self.loader.load_fact_orders(df_transformed)
                else:
                    fact_records = 0
                
                source_result['fact_records'] = fact_records
            
            source_result['records_processed'] = staging_count
            source_result['end_time'] = datetime.now()
            source_result['duration_minutes'] = (source_result['end_time'] - source_result['start_time']).total_seconds() / 60
            
            logger.info(f"Successfully processed {source_name}: {staging_count} staging, {dimension_records} dimensions, {source_result['fact_records']} facts")
            
        except Exception as e:
            logger.error(f"Error processing {source_name}: {str(e)}")
            source_result['errors'] += 1
            source_result['error_message'] = str(e)
            source_result['end_time'] = datetime.now()
            raise
        
        return source_result
    
    def _get_last_extraction_timestamps(self) -> Dict[str, datetime]:
        """Get last extraction timestamps for incremental processing"""
        try:
            query = """
            SELECT 
                source_system,
                MAX(updated_date) as last_extraction
            FROM (
                SELECT source_system, updated_date FROM staging.tms_shipments
                UNION ALL
                SELECT source_system, updated_date FROM staging.erp_orders
                UNION ALL
                SELECT source_system, updated_date FROM staging.erp_inventory
            ) combined
            GROUP BY source_system
            """
            
            df = pd.read_sql(query, self.loader.engine)
            
            last_extractions = {}
            for _, row in df.iterrows():
                source_system = row['source_system'].lower()
                if source_system == 'tms':
                    last_extractions['tms_shipments'] = row['last_extraction']
                elif source_system == 'erp':
                    last_extractions['erp_orders'] = row['last_extraction']
                    last_extractions['erp_inventory'] = row['last_extraction']
            
            return last_extractions
            
        except Exception as e:
            logger.warning(f"Could not get last extraction timestamps: {str(e)}")
            return {}
    
    def run_parallel_etl(self, sources: List[str] = None) -> Dict[str, Any]:
        """Run ETL for multiple sources in parallel"""
        if not sources:
            sources = list(self.pipeline_config.keys())
        
        logger.info(f"Starting parallel ETL for sources: {sources}")
        
        batch_id = f"PARALLEL_ETL_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
        
        results = {
            'batch_id': batch_id,
            'start_time': datetime.now(),
            'pipeline_results': {},
            'total_records_processed': 0,
            'total_errors': 0,
            'status': 'Running'
        }
        
        try:
            with ThreadPoolExecutor(max_workers=self.max_workers) as executor:
                # Submit tasks
                future_to_source = {}
                for source_name in sources:
                    config = self.pipeline_config[source_name]
                    future = executor.submit(
                        self._process_data_source,
                        source_name, config, 
                        datetime.now() - timedelta(days=1), 
                        datetime.now(), 
                        batch_id
                    )
                    future_to_source[future] = source_name
                
                # Collect results
                for future in as_completed(future_to_source):
                    source_name = future_to_source[future]
                    try:
                        source_result = future.result()
                        results['pipeline_results'][source_name] = source_result
                        results['total_records_processed'] += source_result.get('records_processed', 0)
                        results['total_errors'] += source_result.get('errors', 0)
                    except Exception as e:
                        logger.error(f"Error in parallel processing for {source_name}: {str(e)}")
                        results['pipeline_results'][source_name] = {
                            'source_name': source_name,
                            'error': str(e),
                            'records_processed': 0,
                            'errors': 1
                        }
                        results['total_errors'] += 1
            
            results['status'] = 'Completed'
            results['end_time'] = datetime.now()
            results['duration_minutes'] = (results['end_time'] - results['start_time']).total_seconds() / 60
            
            logger.info(f"Parallel ETL completed. Processed {results['total_records_processed']} records")
            
        except Exception as e:
            logger.error(f"Parallel ETL failed: {str(e)}")
            results['status'] = 'Failed'
            results['error_message'] = str(e)
            results['end_time'] = datetime.now()
            raise
        
        return results
    
    def get_etl_status(self) -> Dict[str, Any]:
        """Get current ETL status and statistics"""
        try:
            stats = self.loader.get_etl_statistics()
            
            # Get recent batch status
            recent_batches_query = """
            SELECT TOP 10 
                batch_id,
                batch_start_time,
                batch_end_time,
                status,
                records_processed,
                records_failed,
                DATEDIFF(MINUTE, batch_start_time, batch_end_time) as duration_minutes
            FROM etl.etl_batch_log
            ORDER BY batch_start_time DESC
            """
            
            recent_batches = pd.read_sql(recent_batches_query, self.loader.engine)
            
            return {
                'statistics': stats,
                'recent_batches': recent_batches.to_dict('records')
            }
            
        except Exception as e:
            logger.error(f"Error getting ETL status: {str(e)}")
            return {}
    
    def validate_data_quality(self) -> Dict[str, Any]:
        """Validate data quality across all tables"""
        logger.info("Starting data quality validation")
        
        quality_results = {}
        
        try:
            # Check staging tables
            staging_tables = ['tms_shipments', 'erp_orders', 'crm_customers']
            
            for table in staging_tables:
                query = f"""
                SELECT 
                    COUNT(*) as total_records,
                    COUNT(DISTINCT batch_id) as batch_count,
                    MIN(created_date) as earliest_record,
                    MAX(created_date) as latest_record
                FROM staging.{table}
                WHERE created_date >= DATEADD(day, -7, GETDATE())
                """
                
                df = pd.read_sql(query, self.loader.engine)
                quality_results[f'staging_{table}'] = df.iloc[0].to_dict()
            
            # Check dimension tables
            dimension_tables = ['dim_customer', 'dim_product', 'dim_carrier']
            
            for table in dimension_tables:
                query = f"""
                SELECT 
                    COUNT(*) as total_records,
                    SUM(CASE WHEN current_flag = 1 THEN 1 ELSE 0 END) as current_records,
                    COUNT(DISTINCT customer_id) as unique_entities
                FROM dim.{table}
                """
                
                df = pd.read_sql(query, self.loader.engine)
                quality_results[f'dimension_{table}'] = df.iloc[0].to_dict()
            
            # Check fact tables
            fact_tables = ['fact_shipments', 'fact_orders']
            
            for table in fact_tables:
                query = f"""
                SELECT 
                    COUNT(*) as total_records,
                    MIN(created_date) as earliest_record,
                    MAX(created_date) as latest_record
                FROM fact.{table}
                WHERE created_date >= DATEADD(day, -30, GETDATE())
                """
                
                df = pd.read_sql(query, self.loader.engine)
                quality_results[f'fact_{table}'] = df.iloc[0].to_dict()
            
            logger.info("Data quality validation completed")
            
        except Exception as e:
            logger.error(f"Error during data quality validation: {str(e)}")
            quality_results['error'] = str(e)
        
        return quality_results

def main():
    """Main function for running ETL pipeline"""
    import argparse
    
    parser = argparse.ArgumentParser(description='ETL Pipeline for Data Warehouse')
    parser.add_argument('--mode', choices=['full', 'incremental', 'parallel'], 
                       default='incremental', help='ETL mode to run')
    parser.add_argument('--sources', nargs='+', help='Specific sources to process')
    parser.add_argument('--start-date', type=str, help='Start date (YYYY-MM-DD)')
    parser.add_argument('--end-date', type=str, help='End date (YYYY-MM-DD)')
    
    args = parser.parse_args()
    
    # Initialize orchestrator
    orchestrator = ETLOrchestrator()
    
    try:
        if args.mode == 'full':
            start_date = datetime.strptime(args.start_date, '%Y-%m-%d') if args.start_date else None
            end_date = datetime.strptime(args.end_date, '%Y-%m-%d') if args.end_date else None
            results = orchestrator.run_full_etl(start_date, end_date)
        
        elif args.mode == 'incremental':
            results = orchestrator.run_incremental_etl()
        
        elif args.mode == 'parallel':
            results = orchestrator.run_parallel_etl(args.sources)
        
        print(f"ETL completed successfully: {results}")
        
    except Exception as e:
        print(f"ETL failed: {str(e)}")
        sys.exit(1)

if __name__ == "__main__":
    main()





