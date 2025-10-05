"""
Data Loader for ETL Pipeline
Handles loading transformed data into SQL Server data warehouse
"""

import pandas as pd
import numpy as np
from sqlalchemy import create_engine, text
from sqlalchemy.exc import SQLAlchemyError
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from config.database_config import DatabaseConfig
from loguru import logger
import os

class DataLoader:
    """Load transformed data into data warehouse"""
    
    def __init__(self):
        self.db_config = DatabaseConfig()
        self.engine = self.db_config.get_sqlalchemy_engine()
        self.batch_size = int(os.getenv('BATCH_SIZE', 10000))
        
    def create_date_dimension(self, start_date: datetime = None, end_date: datetime = None):
        """Create date dimension table"""
        logger.info("Creating date dimension")
        
        if not start_date:
            start_date = datetime(2020, 1, 1)
        if not end_date:
            end_date = datetime(2030, 12, 31)
        
        date_range = pd.date_range(start=start_date, end=end_date, freq='D')
        
        date_df = pd.DataFrame({
            'full_date': date_range,
            'year': date_range.year,
            'quarter': date_range.quarter,
            'month': date_range.month,
            'day': date_range.day,
            'day_of_week': date_range.dayofweek,
            'day_name': date_range.strftime('%A'),
            'month_name': date_range.strftime('%B'),
            'quarter_name': date_range.apply(lambda x: f"Q{x.quarter}"),
            'is_weekend': date_range.dayofweek.isin([5, 6]),
            'is_holiday': False,  # Would need holiday calendar
            'fiscal_year': date_range.year,
            'fiscal_quarter': date_range.quarter
        })
        
        # Create date_key
        date_df['date_key'] = date_df['full_date'].apply(
            lambda x: int(x.strftime('%Y%m%d'))
        )
        
        # Reorder columns
        date_df = date_df[['date_key', 'full_date', 'year', 'quarter', 'month', 'day',
                          'day_of_week', 'day_name', 'month_name', 'quarter_name',
                          'is_weekend', 'is_holiday', 'fiscal_year', 'fiscal_quarter']]
        
        try:
            # Clear existing data
            with self.engine.connect() as conn:
                conn.execute(text("DELETE FROM dim.dim_date"))
                conn.commit()
            
            # Load new data
            date_df.to_sql('dim_date', self.engine, schema='dim', 
                          if_exists='append', index=False, method='multi')
            
            logger.info(f"Date dimension created with {len(date_df)} records")
            
        except SQLAlchemyError as e:
            logger.error(f"Error creating date dimension: {str(e)}")
            raise
    
    def load_staging_data(self, df: pd.DataFrame, table_name: str, 
                         batch_id: str) -> Tuple[bool, int]:
        """Load data into staging tables"""
        logger.info(f"Loading {len(df)} records into staging.{table_name}")
        
        try:
            # Add batch metadata
            df['batch_id'] = batch_id
            df['created_date'] = datetime.now()
            df['updated_date'] = datetime.now()
            
            # Load data in batches
            total_loaded = 0
            for i in range(0, len(df), self.batch_size):
                batch_df = df.iloc[i:i + self.batch_size]
                
                batch_df.to_sql(
                    table_name, 
                    self.engine, 
                    schema='staging',
                    if_exists='append', 
                    index=False,
                    method='multi'
                )
                
                total_loaded += len(batch_df)
                logger.info(f"Loaded batch {i//self.batch_size + 1}: {len(batch_df)} records")
            
            logger.info(f"Successfully loaded {total_loaded} records into staging.{table_name}")
            return True, total_loaded
            
        except SQLAlchemyError as e:
            logger.error(f"Error loading staging data: {str(e)}")
            return False, 0
    
    def load_dimension_customer(self, df: pd.DataFrame) -> Dict[str, int]:
        """Load customer dimension using SCD Type 2"""
        logger.info("Loading customer dimension")
        
        try:
            # Prepare customer data
            customer_df = df[['customer_id', 'customer_name', 'customer_type', 
                            'industry', 'region', 'country', 'city', 'postal_code']].copy()
            
            customer_df['effective_date'] = datetime.now().date()
            customer_df['expiration_date'] = None
            customer_df['current_flag'] = True
            customer_df['is_active'] = True
            
            # Get existing customers
            existing_customers_query = """
            SELECT customer_id, customer_key, customer_name, industry, region, country
            FROM dim.dim_customer 
            WHERE current_flag = 1
            """
            
            existing_df = pd.read_sql(existing_customers_query, self.engine)
            
            # Identify changes
            merged_df = customer_df.merge(
                existing_df, 
                on='customer_id', 
                how='left', 
                suffixes=('_new', '_existing')
            )
            
            # New customers
            new_customers = merged_df[merged_df['customer_key'].isnull()]
            new_customers = new_customers[['customer_id', 'customer_name_new', 'customer_type',
                                         'industry', 'region', 'country', 'city', 'postal_code',
                                         'effective_date', 'expiration_date', 'current_flag', 'is_active']]
            new_customers.columns = ['customer_id', 'customer_name', 'customer_type',
                                   'industry', 'region', 'country', 'city', 'postal_code',
                                   'effective_date', 'expiration_date', 'current_flag', 'is_active']
            
            # Changed customers
            changed_customers = merged_df[
                (merged_df['customer_key'].notnull()) & 
                (
                    (merged_df['customer_name_new'] != merged_df['customer_name_existing']) |
                    (merged_df['industry'] != merged_df['industry']) |
                    (merged_df['region'] != merged_df['region']) |
                    (merged_df['country'] != merged_df['country'])
                )
            ]
            
            # Close existing records
            if not changed_customers.empty:
                with self.engine.connect() as conn:
                    for _, row in changed_customers.iterrows():
                        conn.execute(text("""
                            UPDATE dim.dim_customer 
                            SET expiration_date = :exp_date, current_flag = 0
                            WHERE customer_key = :customer_key
                        """), {
                            'exp_date': datetime.now().date(),
                            'customer_key': row['customer_key']
                        })
                    conn.commit()
            
            # Insert new and changed records
            all_new_records = pd.concat([new_customers, changed_customers[['customer_id', 'customer_name_new', 
                                                                          'customer_type', 'industry', 'region', 
                                                                          'country', 'city', 'postal_code',
                                                                          'effective_date', 'expiration_date', 
                                                                          'current_flag', 'is_active']]], 
                                       ignore_index=True)
            
            if not all_new_records.empty:
                all_new_records.columns = ['customer_id', 'customer_name', 'customer_type',
                                         'industry', 'region', 'country', 'city', 'postal_code',
                                         'effective_date', 'expiration_date', 'current_flag', 'is_active']
                
                all_new_records['source_system'] = 'ETL'
                all_new_records['created_date'] = datetime.now()
                all_new_records['updated_date'] = datetime.now()
                
                all_new_records.to_sql('dim_customer', self.engine, schema='dim',
                                     if_exists='append', index=False, method='multi')
            
            return {
                'new_customers': len(new_customers),
                'changed_customers': len(changed_customers),
                'total_processed': len(all_new_records)
            }
            
        except SQLAlchemyError as e:
            logger.error(f"Error loading customer dimension: {str(e)}")
            raise
    
    def load_dimension_product(self, df: pd.DataFrame) -> Dict[str, int]:
        """Load product dimension using SCD Type 2"""
        logger.info("Loading product dimension")
        
        try:
            # Prepare product data
            product_df = df[['product_id', 'product_name', 'product_category', 
                           'product_subcategory', 'brand']].copy()
            
            product_df['effective_date'] = datetime.now().date()
            product_df['expiration_date'] = None
            product_df['current_flag'] = True
            product_df['is_active'] = True
            
            # Get existing products
            existing_products_query = """
            SELECT product_id, product_key, product_name, product_category, brand
            FROM dim.dim_product 
            WHERE current_flag = 1
            """
            
            existing_df = pd.read_sql(existing_products_query, self.engine)
            
            # Identify changes
            merged_df = product_df.merge(
                existing_df, 
                on='product_id', 
                how='left', 
                suffixes=('_new', '_existing')
            )
            
            # New products
            new_products = merged_df[merged_df['product_key'].isnull()]
            new_products = new_products[['product_id', 'product_name', 'product_category',
                                       'product_subcategory', 'brand', 'effective_date',
                                       'expiration_date', 'current_flag', 'is_active']]
            
            # Changed products
            changed_products = merged_df[
                (merged_df['product_key'].notnull()) & 
                (
                    (merged_df['product_name'] != merged_df['product_name_existing']) |
                    (merged_df['product_category'] != merged_df['product_category']) |
                    (merged_df['brand'] != merged_df['brand'])
                )
            ]
            
            # Close existing records
            if not changed_products.empty:
                with self.engine.connect() as conn:
                    for _, row in changed_products.iterrows():
                        conn.execute(text("""
                            UPDATE dim.dim_product 
                            SET expiration_date = :exp_date, current_flag = 0
                            WHERE product_key = :product_key
                        """), {
                            'exp_date': datetime.now().date(),
                            'product_key': row['product_key']
                        })
                    conn.commit()
            
            # Insert new and changed records
            all_new_records = pd.concat([new_products, changed_products[['product_id', 'product_name', 
                                                                        'product_category', 'product_subcategory',
                                                                        'brand', 'effective_date', 'expiration_date', 
                                                                        'current_flag', 'is_active']]], 
                                       ignore_index=True)
            
            if not all_new_records.empty:
                all_new_records['source_system'] = 'ETL'
                all_new_records['created_date'] = datetime.now()
                all_new_records['updated_date'] = datetime.now()
                
                all_new_records.to_sql('dim_product', self.engine, schema='dim',
                                     if_exists='append', index=False, method='multi')
            
            return {
                'new_products': len(new_products),
                'changed_products': len(changed_products),
                'total_processed': len(all_new_records)
            }
            
        except SQLAlchemyError as e:
            logger.error(f"Error loading product dimension: {str(e)}")
            raise
    
    def load_fact_shipments(self, df: pd.DataFrame) -> int:
        """Load shipment fact table"""
        logger.info("Loading shipment fact table")
        
        try:
            # Get dimension keys
            customer_keys_query = """
            SELECT customer_id, customer_key 
            FROM dim.dim_customer 
            WHERE current_flag = 1
            """
            customer_keys_df = pd.read_sql(customer_keys_query, self.engine)
            
            carrier_keys_query = """
            SELECT carrier_id, carrier_key 
            FROM dim.dim_carrier 
            WHERE current_flag = 1
            """
            carrier_keys_df = pd.read_sql(carrier_keys_query, self.engine)
            
            # Prepare fact data
            fact_df = df.merge(customer_keys_df, on='customer_id', how='left')
            fact_df = fact_df.merge(carrier_keys_df, on='carrier_id', how='left')
            
            # Create date keys
            fact_df['date_key'] = pd.to_datetime(fact_df['created_date']).dt.strftime('%Y%m%d').astype(int)
            fact_df['pickup_date_key'] = pd.to_datetime(fact_df['pickup_date']).dt.strftime('%Y%m%d').astype(int)
            fact_df['delivery_date_key'] = pd.to_datetime(fact_df['delivery_date']).dt.strftime('%Y%m%d').astype(int)
            
            # Select fact columns
            fact_columns = [
                'shipment_id', 'date_key', 'pickup_date_key', 'delivery_date_key',
                'customer_key', 'carrier_key', 'tracking_number', 'status',
                'weight', 'volume', 'cost', 'distance_miles', 'transit_days',
                'on_time_delivery'
            ]
            
            fact_data = fact_df[fact_columns].copy()
            
            # Load fact data
            fact_data.to_sql('fact_shipments', self.engine, schema='fact',
                           if_exists='append', index=False, method='multi')
            
            logger.info(f"Loaded {len(fact_data)} shipment fact records")
            return len(fact_data)
            
        except SQLAlchemyError as e:
            logger.error(f"Error loading shipment facts: {str(e)}")
            raise
    
    def load_fact_orders(self, df: pd.DataFrame) -> int:
        """Load order fact table"""
        logger.info("Loading order fact table")
        
        try:
            # Get dimension keys
            customer_keys_query = """
            SELECT customer_id, customer_key 
            FROM dim.dim_customer 
            WHERE current_flag = 1
            """
            customer_keys_df = pd.read_sql(customer_keys_query, self.engine)
            
            product_keys_query = """
            SELECT product_id, product_key 
            FROM dim.dim_product 
            WHERE current_flag = 1
            """
            product_keys_df = pd.read_sql(product_keys_query, self.engine)
            
            # Prepare fact data
            fact_df = df.merge(customer_keys_df, on='customer_id', how='left')
            fact_df = fact_df.merge(product_keys_df, on='product_id', how='left')
            
            # Create date keys
            fact_df['date_key'] = pd.to_datetime(fact_df['created_date']).dt.strftime('%Y%m%d').astype(int)
            fact_df['order_date_key'] = pd.to_datetime(fact_df['order_date']).dt.strftime('%Y%m%d').astype(int)
            fact_df['required_date_key'] = pd.to_datetime(fact_df['required_date']).dt.strftime('%Y%m%d').astype(int)
            fact_df['shipped_date_key'] = pd.to_datetime(fact_df['shipped_date']).dt.strftime('%Y%m%d').astype(int)
            
            # Select fact columns
            fact_columns = [
                'order_id', 'date_key', 'order_date_key', 'required_date_key',
                'shipped_date_key', 'customer_key', 'product_key', 'status',
                'quantity', 'unit_price', 'total_amount', 'currency'
            ]
            
            fact_data = fact_df[fact_columns].copy()
            
            # Load fact data
            fact_data.to_sql('fact_orders', self.engine, schema='fact',
                           if_exists='append', index=False, method='multi')
            
            logger.info(f"Loaded {len(fact_data)} order fact records")
            return len(fact_data)
            
        except SQLAlchemyError as e:
            logger.error(f"Error loading order facts: {str(e)}")
            raise
    
    def update_etl_log(self, batch_id: str, status: str, records_processed: int = 0,
                      records_failed: int = 0, error_message: str = None):
        """Update ETL batch log"""
        try:
            with self.engine.connect() as conn:
                if status == 'Running':
                    conn.execute(text("""
                        INSERT INTO etl.etl_batch_log 
                        (batch_id, batch_start_time, status, records_processed, records_failed)
                        VALUES (:batch_id, :start_time, :status, :processed, :failed)
                    """), {
                        'batch_id': batch_id,
                        'start_time': datetime.now(),
                        'status': status,
                        'processed': records_processed,
                        'failed': records_failed
                    })
                else:
                    conn.execute(text("""
                        UPDATE etl.etl_batch_log 
                        SET batch_end_time = :end_time, status = :status, 
                            records_processed = :processed, records_failed = :failed,
                            error_message = :error_msg
                        WHERE batch_id = :batch_id
                    """), {
                        'end_time': datetime.now(),
                        'status': status,
                        'processed': records_processed,
                        'failed': records_failed,
                        'error_msg': error_message,
                        'batch_id': batch_id
                    })
                conn.commit()
                
        except SQLAlchemyError as e:
            logger.error(f"Error updating ETL log: {str(e)}")
    
    def get_etl_statistics(self) -> Dict[str, Any]:
        """Get ETL processing statistics"""
        try:
            stats_query = """
            SELECT 
                COUNT(*) as total_batches,
                SUM(CASE WHEN status = 'Completed' THEN 1 ELSE 0 END) as successful_batches,
                SUM(CASE WHEN status = 'Failed' THEN 1 ELSE 0 END) as failed_batches,
                SUM(records_processed) as total_records_processed,
                SUM(records_failed) as total_records_failed,
                AVG(DATEDIFF(MINUTE, batch_start_time, batch_end_time)) as avg_processing_time_minutes
            FROM etl.etl_batch_log
            WHERE batch_start_time >= DATEADD(day, -30, GETDATE())
            """
            
            stats_df = pd.read_sql(stats_query, self.engine)
            return stats_df.iloc[0].to_dict()
            
        except SQLAlchemyError as e:
            logger.error(f"Error getting ETL statistics: {str(e)}")
            return {}
    
    def cleanup_old_data(self, retention_days: int = 90):
        """Clean up old staging and log data"""
        logger.info(f"Cleaning up data older than {retention_days} days")
        
        try:
            with self.engine.connect() as conn:
                # Clean up staging tables
                staging_tables = ['tms_shipments', 'tms_routes', 'erp_orders', 
                                'erp_inventory', 'crm_customers', 'crm_contacts']
                
                for table in staging_tables:
                    conn.execute(text(f"""
                        DELETE FROM staging.{table} 
                        WHERE created_date < DATEADD(day, -{retention_days}, GETDATE())
                    """))
                
                # Clean up ETL logs
                conn.execute(text(f"""
                    DELETE FROM etl.etl_batch_log 
                    WHERE batch_start_time < DATEADD(day, -{retention_days}, GETDATE())
                """))
                
                conn.execute(text(f"""
                    DELETE FROM etl.etl_error_log 
                    WHERE created_date < DATEADD(day, -{retention_days}, GETDATE())
                """))
                
                conn.commit()
                
            logger.info("Data cleanup completed")
            
        except SQLAlchemyError as e:
            logger.error(f"Error during data cleanup: {str(e)}")
    
    def close_connection(self):
        """Close database connection"""
        if self.engine:
            self.engine.dispose()
            logger.info("Database connection closed")





