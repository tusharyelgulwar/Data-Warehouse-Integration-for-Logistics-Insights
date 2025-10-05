"""
Database configuration for Data Warehouse Integration
Supports SQL Server, Azure SQL Database, and connection pooling
"""

import os
from typing import Dict, Any
from sqlalchemy import create_engine
from sqlalchemy.pool import QueuePool
import pyodbc

class DatabaseConfig:
    """Centralized database configuration management"""
    
    def __init__(self):
        self.sql_server_config = {
            'server': os.getenv('SQL_SERVER_HOST', 'localhost'),
            'database': os.getenv('SQL_SERVER_DB', 'LogisticsDataWarehouse'),
            'username': os.getenv('SQL_SERVER_USER'),
            'password': os.getenv('SQL_SERVER_PASSWORD'),
            'driver': 'ODBC Driver 17 for SQL Server',
            'trusted_connection': os.getenv('SQL_TRUSTED_CONNECTION', 'no').lower() == 'yes',
            'encrypt': os.getenv('SQL_ENCRYPT', 'yes').lower() == 'yes',
            'trust_server_certificate': os.getenv('SQL_TRUST_CERT', 'yes').lower() == 'yes'
        }
        
        self.azure_sql_config = {
            'server': os.getenv('AZURE_SQL_SERVER'),
            'database': os.getenv('AZURE_SQL_DATABASE'),
            'username': os.getenv('AZURE_SQL_USER'),
            'password': os.getenv('AZURE_SQL_PASSWORD'),
            'driver': 'ODBC Driver 17 for SQL Server',
            'encrypt': 'yes',
            'trust_server_certificate': 'no'
        }
    
    def get_sql_server_connection_string(self) -> str:
        """Generate SQL Server connection string"""
        config = self.sql_server_config
        
        if config['trusted_connection']:
            conn_str = (
                f"DRIVER={{{config['driver']}}};"
                f"SERVER={config['server']};"
                f"DATABASE={config['database']};"
                f"Trusted_Connection=yes;"
                f"Encrypt={config['encrypt']};"
                f"TrustServerCertificate={config['trust_server_certificate']}"
            )
        else:
            conn_str = (
                f"DRIVER={{{config['driver']}}};"
                f"SERVER={config['server']};"
                f"DATABASE={config['database']};"
                f"UID={config['username']};"
                f"PWD={config['password']};"
                f"Encrypt={config['encrypt']};"
                f"TrustServerCertificate={config['trust_server_certificate']}"
            )
        
        return conn_str
    
    def get_azure_sql_connection_string(self) -> str:
        """Generate Azure SQL connection string"""
        config = self.azure_sql_config
        conn_str = (
            f"DRIVER={{{config['driver']}}};"
            f"SERVER={config['server']}.database.windows.net;"
            f"DATABASE={config['database']};"
            f"UID={config['username']};"
            f"PWD={config['password']};"
            f"Encrypt={config['encrypt']};"
            f"TrustServerCertificate={config['trust_server_certificate']}"
        )
        return conn_str
    
    def get_sqlalchemy_engine(self, connection_type: str = 'sql_server') -> Any:
        """Create SQLAlchemy engine with connection pooling"""
        if connection_type == 'azure_sql':
            conn_str = self.get_azure_sql_connection_string()
        else:
            conn_str = self.get_sql_server_connection_string()
        
        # Convert to SQLAlchemy URL format
        sqlalchemy_url = f"mssql+pyodbc:///?odbc_connect={conn_str}"
        
        engine = create_engine(
            sqlalchemy_url,
            poolclass=QueuePool,
            pool_size=10,
            max_overflow=20,
            pool_pre_ping=True,
            pool_recycle=3600,
            echo=False
        )
        
        return engine
    
    def test_connection(self, connection_type: str = 'sql_server') -> bool:
        """Test database connection"""
        try:
            if connection_type == 'azure_sql':
                conn_str = self.get_azure_sql_connection_string()
            else:
                conn_str = self.get_sql_server_connection_string()
            
            conn = pyodbc.connect(conn_str)
            cursor = conn.cursor()
            cursor.execute("SELECT 1")
            result = cursor.fetchone()
            cursor.close()
            conn.close()
            
            return result[0] == 1
        except Exception as e:
            print(f"Connection test failed: {str(e)}")
            return False

# Source system configurations
SOURCE_SYSTEMS = {
    'TMS': {
        'server': os.getenv('TMS_SERVER', 'localhost'),
        'database': os.getenv('TMS_DATABASE', 'TMS'),
        'username': os.getenv('TMS_USER'),
        'password': os.getenv('TMS_PASSWORD'),
        'driver': 'ODBC Driver 17 for SQL Server'
    },
    'ERP': {
        'server': os.getenv('ERP_SERVER', 'localhost'),
        'database': os.getenv('ERP_DATABASE', 'ERP'),
        'username': os.getenv('ERP_USER'),
        'password': os.getenv('ERP_PASSWORD'),
        'driver': 'ODBC Driver 17 for SQL Server'
    },
    'CRM': {
        'server': os.getenv('CRM_SERVER', 'localhost'),
        'database': os.getenv('CRM_DATABASE', 'CRM'),
        'username': os.getenv('CRM_USER'),
        'password': os.getenv('CRM_PASSWORD'),
        'driver': 'ODBC Driver 17 for SQL Server'
    }
}





