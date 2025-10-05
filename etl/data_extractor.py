"""
Data Extractor for ETL Pipeline
Handles data extraction from TMS, ERP, and CRM systems
"""

import pandas as pd
import pyodbc
import logging
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any
from config.database_config import DatabaseConfig, SOURCE_SYSTEMS
from loguru import logger

class DataExtractor:
    """Extract data from source systems (TMS, ERP, CRM)"""
    
    def __init__(self):
        self.db_config = DatabaseConfig()
        self.connection_pool = {}
        
    def get_source_connection(self, system_name: str) -> pyodbc.Connection:
        """Get connection to source system"""
        if system_name not in SOURCE_SYSTEMS:
            raise ValueError(f"Unknown source system: {system_name}")
        
        if system_name not in self.connection_pool:
            config = SOURCE_SYSTEMS[system_name]
            
            conn_str = (
                f"DRIVER={{{config['driver']}}};"
                f"SERVER={config['server']};"
                f"DATABASE={config['database']};"
                f"UID={config['username']};"
                f"PWD={config['password']};"
                f"Encrypt=yes;"
                f"TrustServerCertificate=yes"
            )
            
            self.connection_pool[system_name] = pyodbc.connect(conn_str)
        
        return self.connection_pool[system_name]
    
    def extract_tms_shipments(self, start_date: datetime = None, 
                            end_date: datetime = None) -> pd.DataFrame:
        """Extract shipment data from TMS system"""
        logger.info("Extracting TMS shipments data")
        
        if not start_date:
            start_date = datetime.now() - timedelta(days=30)
        if not end_date:
            end_date = datetime.now()
        
        query = """
        SELECT 
            shipment_id,
            carrier_id,
            origin_location,
            destination_location,
            pickup_date,
            delivery_date,
            status,
            tracking_number,
            weight,
            volume,
            cost,
            customer_id,
            created_date,
            updated_date
        FROM shipments 
        WHERE updated_date >= ? AND updated_date <= ?
        """
        
        try:
            conn = self.get_source_connection('TMS')
            df = pd.read_sql(query, conn, params=[start_date, end_date])
            df['source_system'] = 'TMS'
            df['batch_id'] = f"TMS_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} TMS shipment records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting TMS shipments: {str(e)}")
            raise
    
    def extract_tms_routes(self) -> pd.DataFrame:
        """Extract route data from TMS system"""
        logger.info("Extracting TMS routes data")
        
        query = """
        SELECT 
            route_id,
            route_name,
            origin_location,
            destination_location,
            distance_miles,
            estimated_duration_hours,
            carrier_id,
            created_date,
            updated_date
        FROM routes 
        WHERE is_active = 1
        """
        
        try:
            conn = self.get_source_connection('TMS')
            df = pd.read_sql(query, conn)
            df['source_system'] = 'TMS'
            df['batch_id'] = f"TMS_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} TMS route records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting TMS routes: {str(e)}")
            raise
    
    def extract_erp_orders(self, start_date: datetime = None, 
                          end_date: datetime = None) -> pd.DataFrame:
        """Extract order data from ERP system"""
        logger.info("Extracting ERP orders data")
        
        if not start_date:
            start_date = datetime.now() - timedelta(days=30)
        if not end_date:
            end_date = datetime.now()
        
        query = """
        SELECT 
            o.order_id,
            o.customer_id,
            o.order_date,
            o.required_date,
            o.shipped_date,
            o.status,
            o.total_amount,
            o.currency,
            o.sales_rep_id,
            o.warehouse_id,
            o.created_date,
            o.updated_date,
            od.product_id,
            od.quantity,
            od.unit_price
        FROM orders o
        LEFT JOIN order_details od ON o.order_id = od.order_id
        WHERE o.updated_date >= ? AND o.updated_date <= ?
        """
        
        try:
            conn = self.get_source_connection('ERP')
            df = pd.read_sql(query, conn, params=[start_date, end_date])
            df['source_system'] = 'ERP'
            df['batch_id'] = f"ERP_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} ERP order records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting ERP orders: {str(e)}")
            raise
    
    def extract_erp_inventory(self) -> pd.DataFrame:
        """Extract inventory data from ERP system"""
        logger.info("Extracting ERP inventory data")
        
        query = """
        SELECT 
            i.product_id,
            i.warehouse_id,
            i.quantity_on_hand,
            i.quantity_reserved,
            i.quantity_available,
            i.unit_cost,
            i.last_updated,
            p.product_name,
            p.category,
            w.warehouse_name,
            w.location
        FROM inventory i
        JOIN products p ON i.product_id = p.product_id
        JOIN warehouses w ON i.warehouse_id = w.warehouse_id
        WHERE i.last_updated >= DATEADD(day, -7, GETDATE())
        """
        
        try:
            conn = self.get_source_connection('ERP')
            df = pd.read_sql(query, conn)
            df['source_system'] = 'ERP'
            df['batch_id'] = f"ERP_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} ERP inventory records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting ERP inventory: {str(e)}")
            raise
    
    def extract_crm_customers(self) -> pd.DataFrame:
        """Extract customer data from CRM system"""
        logger.info("Extracting CRM customers data")
        
        query = """
        SELECT 
            c.customer_id,
            c.customer_name,
            c.customer_type,
            c.industry,
            c.region,
            c.country,
            c.city,
            c.postal_code,
            c.phone,
            c.email,
            c.created_date,
            c.updated_date,
            c.is_active
        FROM customers c
        WHERE c.is_active = 1
        """
        
        try:
            conn = self.get_source_connection('CRM')
            df = pd.read_sql(query, conn)
            df['source_system'] = 'CRM'
            df['batch_id'] = f"CRM_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} CRM customer records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting CRM customers: {str(e)}")
            raise
    
    def extract_crm_contacts(self) -> pd.DataFrame:
        """Extract contact data from CRM system"""
        logger.info("Extracting CRM contacts data")
        
        query = """
        SELECT 
            ct.contact_id,
            ct.customer_id,
            ct.first_name,
            ct.last_name,
            ct.title,
            ct.email,
            ct.phone,
            ct.is_primary,
            ct.created_date,
            ct.updated_date,
            ct.is_active
        FROM contacts ct
        WHERE ct.is_active = 1
        """
        
        try:
            conn = self.get_source_connection('CRM')
            df = pd.read_sql(query, conn)
            df['source_system'] = 'CRM'
            df['batch_id'] = f"CRM_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} CRM contact records")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting CRM contacts: {str(e)}")
            raise
    
    def extract_incremental_data(self, source_system: str, 
                               table_name: str, 
                               last_extraction: datetime) -> pd.DataFrame:
        """Extract incremental data based on last extraction timestamp"""
        logger.info(f"Extracting incremental data from {source_system}.{table_name}")
        
        # This is a generic method that can be customized per source system
        # Implementation would depend on specific source system capabilities
        
        query = f"""
        SELECT * FROM {table_name}
        WHERE updated_date > ?
        ORDER BY updated_date
        """
        
        try:
            conn = self.get_source_connection(source_system)
            df = pd.read_sql(query, conn, params=[last_extraction])
            df['source_system'] = source_system
            df['batch_id'] = f"{source_system}_{datetime.now().strftime('%Y%m%d_%H%M%S')}"
            
            logger.info(f"Extracted {len(df)} incremental records from {source_system}.{table_name}")
            return df
            
        except Exception as e:
            logger.error(f"Error extracting incremental data: {str(e)}")
            raise
    
    def close_connections(self):
        """Close all database connections"""
        for system_name, conn in self.connection_pool.items():
            try:
                conn.close()
                logger.info(f"Closed connection to {system_name}")
            except Exception as e:
                logger.warning(f"Error closing connection to {system_name}: {str(e)}")
        
        self.connection_pool.clear()
    
    def __enter__(self):
        return self
    
    def __exit__(self, exc_type, exc_val, exc_tb):
        self.close_connections()





