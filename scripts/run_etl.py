#!/usr/bin/env python3
"""
ETL Execution Script for Data Warehouse Integration
Provides command-line interface for running ETL operations
"""

import os
import sys
import argparse
import schedule
import time
from datetime import datetime, timedelta
from pathlib import Path
from loguru import logger

# Add project root to path
project_root = Path(__file__).parent.parent
sys.path.append(str(project_root))

from etl.etl_orchestrator import ETLOrchestrator
from aws_integration.s3_data_transfer import S3DataTransferOrchestrator

class ETLRunner:
    """ETL execution runner with scheduling capabilities"""
    
    def __init__(self):
        self.orchestrator = ETLOrchestrator()
        self.s3_orchestrator = S3DataTransferOrchestrator()
        
        # Setup logging
        self._setup_logging()
    
    def _setup_logging(self):
        """Setup ETL execution logging"""
        logger.remove()
        logger.add(
            sys.stdout,
            format="<green>{time:YYYY-MM-DD HH:mm:ss}</green> | <level>{level: <8}</level> | <cyan>{name}</cyan> - <level>{message}</level>",
            level="INFO"
        )
        logger.add(
            "logs/etl_execution_{time:YYYY-MM-DD}.log",
            rotation="1 day",
            retention="30 days",
            format="{time:YYYY-MM-DD HH:mm:ss} | {level: <8} | {name} - {message}",
            level="DEBUG"
        )
    
    def run_full_etl(self, start_date: str = None, end_date: str = None) -> bool:
        """Run full ETL pipeline"""
        logger.info("Starting full ETL pipeline execution")
        
        try:
            # Parse dates
            if start_date:
                start_dt = datetime.strptime(start_date, '%Y-%m-%d')
            else:
                start_dt = datetime.now() - timedelta(days=30)
            
            if end_date:
                end_dt = datetime.strptime(end_date, '%Y-%m-%d')
            else:
                end_dt = datetime.now()
            
            # Run ETL
            results = self.orchestrator.run_full_etl(start_dt, end_dt)
            
            # Log results
            self._log_etl_results(results)
            
            return results['status'] == 'Completed'
            
        except Exception as e:
            logger.error(f"Full ETL execution failed: {str(e)}")
            return False
    
    def run_incremental_etl(self) -> bool:
        """Run incremental ETL pipeline"""
        logger.info("Starting incremental ETL pipeline execution")
        
        try:
            # Run incremental ETL
            results = self.orchestrator.run_incremental_etl()
            
            # Log results
            self._log_etl_results(results)
            
            return results['status'] == 'Completed'
            
        except Exception as e:
            logger.error(f"Incremental ETL execution failed: {str(e)}")
            return False
    
    def run_parallel_etl(self, sources: list = None) -> bool:
        """Run parallel ETL for specific sources"""
        logger.info("Starting parallel ETL pipeline execution")
        
        try:
            # Run parallel ETL
            results = self.orchestrator.run_parallel_etl(sources)
            
            # Log results
            self._log_etl_results(results)
            
            return results['status'] == 'Completed'
            
        except Exception as e:
            logger.error(f"Parallel ETL execution failed: {str(e)}")
            return False
    
    def run_data_quality_check(self) -> bool:
        """Run data quality validation"""
        logger.info("Starting data quality check")
        
        try:
            # Run data quality validation
            quality_results = self.orchestrator.validate_data_quality()
            
            # Log quality results
            self._log_quality_results(quality_results)
            
            return len(quality_results.get('error', [])) == 0
            
        except Exception as e:
            logger.error(f"Data quality check failed: {str(e)}")
            return False
    
    def run_s3_backup(self) -> bool:
        """Run S3 backup operations"""
        logger.info("Starting S3 backup operations")
        
        try:
            # Run daily backup
            backup_results = self.s3_orchestrator.run_daily_backup()
            
            # Log backup results
            self._log_backup_results(backup_results)
            
            return backup_results['success']
            
        except Exception as e:
            logger.error(f"S3 backup failed: {str(e)}")
            return False
    
    def run_s3_export(self) -> bool:
        """Run S3 export operations"""
        logger.info("Starting S3 export operations")
        
        try:
            # Run weekly export
            export_results = self.s3_orchestrator.run_weekly_export()
            
            # Log export results
            logger.info(f"Export completed: {export_results['success']}")
            
            return export_results['success']
            
        except Exception as e:
            logger.error(f"S3 export failed: {str(e)}")
            return False
    
    def run_s3_archive(self) -> bool:
        """Run S3 archive operations"""
        logger.info("Starting S3 archive operations")
        
        try:
            # Run monthly archive
            archive_results = self.s3_orchestrator.run_monthly_archive()
            
            # Log archive results
            logger.info(f"Archive completed: {archive_results['success']}")
            
            return archive_results['success']
            
        except Exception as e:
            logger.error(f"S3 archive failed: {str(e)}")
            return False
    
    def get_etl_status(self) -> dict:
        """Get current ETL status"""
        try:
            status = self.orchestrator.get_etl_status()
            return status
        except Exception as e:
            logger.error(f"Failed to get ETL status: {str(e)}")
            return {}
    
    def _log_etl_results(self, results: dict):
        """Log ETL execution results"""
        logger.info("ETL Execution Results:")
        logger.info(f"  Batch ID: {results.get('batch_id', 'N/A')}")
        logger.info(f"  Status: {results.get('status', 'N/A')}")
        logger.info(f"  Start Time: {results.get('start_time', 'N/A')}")
        logger.info(f"  End Time: {results.get('end_time', 'N/A')}")
        logger.info(f"  Duration: {results.get('duration_minutes', 0):.2f} minutes")
        logger.info(f"  Records Processed: {results.get('total_records_processed', 0)}")
        logger.info(f"  Errors: {results.get('total_errors', 0)}")
        
        if results.get('pipeline_results'):
            logger.info("  Pipeline Results:")
            for source, source_results in results['pipeline_results'].items():
                logger.info(f"    {source}: {source_results.get('records_processed', 0)} records")
        
        if results.get('error_message'):
            logger.error(f"  Error: {results['error_message']}")
    
    def _log_quality_results(self, results: dict):
        """Log data quality results"""
        logger.info("Data Quality Results:")
        
        for table, metrics in results.items():
            if isinstance(metrics, dict) and 'total_records' in metrics:
                logger.info(f"  {table}:")
                logger.info(f"    Total Records: {metrics.get('total_records', 0)}")
                logger.info(f"    Null Percentage: {metrics.get('null_percentage', 0):.2f}%")
                logger.info(f"    Duplicate Records: {metrics.get('duplicate_records', 0)}")
    
    def _log_backup_results(self, results: dict):
        """Log backup results"""
        logger.info("Backup Results:")
        logger.info(f"  Success: {results.get('success', False)}")
        logger.info(f"  Operations:")
        
        for operation, success in results.get('operations', {}).items():
            status = "✓" if success else "✗"
            logger.info(f"    {status} {operation}")
    
    def schedule_etl_jobs(self):
        """Schedule recurring ETL jobs"""
        logger.info("Setting up ETL job scheduling...")
        
        # Schedule incremental ETL every hour
        schedule.every().hour.do(self.run_incremental_etl)
        
        # Schedule data quality check every 6 hours
        schedule.every(6).hours.do(self.run_data_quality_check)
        
        # Schedule daily backup at 2 AM
        schedule.every().day.at("02:00").do(self.run_s3_backup)
        
        # Schedule weekly export on Sunday at 3 AM
        schedule.every().sunday.at("03:00").do(self.run_s3_export)
        
        # Schedule monthly archive on 1st of month at 4 AM
        schedule.every().month.do(self.run_s3_archive)
        
        logger.info("ETL job scheduling completed")
        logger.info("Scheduled jobs:")
        logger.info("  - Incremental ETL: Every hour")
        logger.info("  - Data Quality Check: Every 6 hours")
        logger.info("  - Daily Backup: Daily at 2:00 AM")
        logger.info("  - Weekly Export: Sunday at 3:00 AM")
        logger.info("  - Monthly Archive: 1st of month at 4:00 AM")
    
    def run_scheduler(self):
        """Run the ETL scheduler"""
        logger.info("Starting ETL scheduler...")
        
        self.schedule_etl_jobs()
        
        try:
            while True:
                schedule.run_pending()
                time.sleep(60)  # Check every minute
        except KeyboardInterrupt:
            logger.info("ETL scheduler stopped by user")
        except Exception as e:
            logger.error(f"ETL scheduler failed: {str(e)}")

def main():
    """Main ETL execution function"""
    parser = argparse.ArgumentParser(description='ETL Execution Script')
    
    subparsers = parser.add_subparsers(dest='command', help='Available commands')
    
    # Full ETL command
    full_parser = subparsers.add_parser('full', help='Run full ETL pipeline')
    full_parser.add_argument('--start-date', type=str, help='Start date (YYYY-MM-DD)')
    full_parser.add_argument('--end-date', type=str, help='End date (YYYY-MM-DD)')
    
    # Incremental ETL command
    inc_parser = subparsers.add_parser('incremental', help='Run incremental ETL pipeline')
    
    # Parallel ETL command
    parallel_parser = subparsers.add_parser('parallel', help='Run parallel ETL pipeline')
    parallel_parser.add_argument('--sources', nargs='+', 
                               choices=['tms_shipments', 'erp_orders', 'crm_customers'],
                               help='Sources to process')
    
    # Data quality command
    quality_parser = subparsers.add_parser('quality', help='Run data quality check')
    
    # S3 operations
    s3_parser = subparsers.add_parser('s3', help='S3 operations')
    s3_subparsers = s3_parser.add_subparsers(dest='s3_operation', help='S3 operations')
    
    s3_subparsers.add_parser('backup', help='Run S3 backup')
    s3_subparsers.add_parser('export', help='Run S3 export')
    s3_subparsers.add_parser('archive', help='Run S3 archive')
    
    # Status command
    status_parser = subparsers.add_parser('status', help='Get ETL status')
    
    # Scheduler command
    schedule_parser = subparsers.add_parser('schedule', help='Run ETL scheduler')
    
    args = parser.parse_args()
    
    if not args.command:
        parser.print_help()
        return
    
    # Create ETL runner
    runner = ETLRunner()
    
    success = False
    
    try:
        if args.command == 'full':
            success = runner.run_full_etl(args.start_date, args.end_date)
        
        elif args.command == 'incremental':
            success = runner.run_incremental_etl()
        
        elif args.command == 'parallel':
            success = runner.run_parallel_etl(args.sources)
        
        elif args.command == 'quality':
            success = runner.run_data_quality_check()
        
        elif args.command == 's3':
            if args.s3_operation == 'backup':
                success = runner.run_s3_backup()
            elif args.s3_operation == 'export':
                success = runner.run_s3_export()
            elif args.s3_operation == 'archive':
                success = runner.run_s3_archive()
            else:
                logger.error("Invalid S3 operation")
                return
        
        elif args.command == 'status':
            status = runner.get_etl_status()
            logger.info("ETL Status:")
            logger.info(f"  Statistics: {status.get('statistics', {})}")
            logger.info(f"  Recent Batches: {len(status.get('recent_batches', []))}")
            success = True
        
        elif args.command == 'schedule':
            runner.run_scheduler()
            success = True
        
        else:
            logger.error(f"Unknown command: {args.command}")
            return
    
    except Exception as e:
        logger.error(f"Command execution failed: {str(e)}")
        success = False
    
    # Exit with appropriate code
    sys.exit(0 if success else 1)

if __name__ == "__main__":
    main()





