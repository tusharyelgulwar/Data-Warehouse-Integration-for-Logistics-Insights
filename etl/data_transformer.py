"""
Data Transformer for ETL Pipeline
Handles data cleansing, validation, and transformation
"""

import pandas as pd
import numpy as np
import re
from datetime import datetime, timedelta
from typing import Dict, List, Optional, Any, Tuple
from loguru import logger
import warnings
warnings.filterwarnings('ignore')

class DataTransformer:
    """Transform and cleanse data from source systems"""
    
    def __init__(self):
        self.validation_rules = self._initialize_validation_rules()
        self.cleansing_rules = self._initialize_cleansing_rules()
        self.transformation_rules = self._initialize_transformation_rules()
    
    def _initialize_validation_rules(self) -> Dict[str, Dict]:
        """Initialize data validation rules"""
        return {
            'tms_shipments': {
                'shipment_id': {'required': True, 'type': 'string', 'max_length': 50},
                'carrier_id': {'required': True, 'type': 'string', 'max_length': 50},
                'weight': {'required': False, 'type': 'numeric', 'min_value': 0, 'max_value': 100000},
                'volume': {'required': False, 'type': 'numeric', 'min_value': 0, 'max_value': 10000},
                'cost': {'required': False, 'type': 'numeric', 'min_value': 0, 'max_value': 1000000},
                'pickup_date': {'required': False, 'type': 'datetime'},
                'delivery_date': {'required': False, 'type': 'datetime'}
            },
            'erp_orders': {
                'order_id': {'required': True, 'type': 'string', 'max_length': 50},
                'customer_id': {'required': True, 'type': 'string', 'max_length': 50},
                'total_amount': {'required': False, 'type': 'numeric', 'min_value': 0, 'max_value': 10000000},
                'order_date': {'required': True, 'type': 'datetime'},
                'quantity': {'required': False, 'type': 'numeric', 'min_value': 0, 'max_value': 100000}
            },
            'crm_customers': {
                'customer_id': {'required': True, 'type': 'string', 'max_length': 50},
                'customer_name': {'required': True, 'type': 'string', 'max_length': 200},
                'email': {'required': False, 'type': 'email'},
                'phone': {'required': False, 'type': 'phone'}
            }
        }
    
    def _initialize_cleansing_rules(self) -> Dict[str, Dict]:
        """Initialize data cleansing rules"""
        return {
            'string_cleansing': {
                'trim_whitespace': True,
                'remove_extra_spaces': True,
                'standardize_case': 'title',  # title, upper, lower, none
                'remove_special_chars': False
            },
            'numeric_cleansing': {
                'handle_negative_values': 'zero',  # zero, null, keep
                'handle_zero_values': 'keep',  # null, keep
                'round_decimals': 2
            },
            'datetime_cleansing': {
                'handle_future_dates': 'flag',  # flag, null, keep
                'handle_old_dates': 'keep',  # flag, null, keep
                'timezone_standardization': 'UTC'
            }
        }
    
    def _initialize_transformation_rules(self) -> Dict[str, Dict]:
        """Initialize data transformation rules"""
        return {
            'address_standardization': True,
            'phone_number_formatting': True,
            'email_validation': True,
            'currency_standardization': 'USD',
            'unit_conversion': {
                'weight': 'kg',
                'volume': 'cubic_meters',
                'distance': 'miles'
            }
        }
    
    def validate_dataframe(self, df: pd.DataFrame, table_name: str) -> Tuple[pd.DataFrame, List[str]]:
        """Validate dataframe against defined rules"""
        logger.info(f"Validating {table_name} data")
        
        if table_name not in self.validation_rules:
            logger.warning(f"No validation rules defined for {table_name}")
            return df, []
        
        validation_errors = []
        rules = self.validation_rules[table_name]
        
        for column, rule in rules.items():
            if column not in df.columns:
                if rule.get('required', False):
                    validation_errors.append(f"Required column '{column}' missing in {table_name}")
                continue
            
            # Check required fields
            if rule.get('required', False):
                null_count = df[column].isnull().sum()
                if null_count > 0:
                    validation_errors.append(f"Column '{column}' has {null_count} null values (required field)")
            
            # Type validation
            if rule.get('type') == 'string':
                non_string_count = df[column].apply(lambda x: not isinstance(x, str) if pd.notnull(x) else False).sum()
                if non_string_count > 0:
                    validation_errors.append(f"Column '{column}' has {non_string_count} non-string values")
            
            elif rule.get('type') == 'numeric':
                non_numeric_count = pd.to_numeric(df[column], errors='coerce').isnull().sum()
                if non_numeric_count > 0:
                    validation_errors.append(f"Column '{column}' has {non_numeric_count} non-numeric values")
            
            elif rule.get('type') == 'datetime':
                non_datetime_count = pd.to_datetime(df[column], errors='coerce').isnull().sum()
                if non_datetime_count > 0:
                    validation_errors.append(f"Column '{column}' has {non_datetime_count} invalid datetime values")
            
            elif rule.get('type') == 'email':
                email_pattern = r'^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$'
                invalid_emails = df[column].apply(
                    lambda x: not bool(re.match(email_pattern, str(x))) if pd.notnull(x) and str(x) != '' else False
                ).sum()
                if invalid_emails > 0:
                    validation_errors.append(f"Column '{column}' has {invalid_emails} invalid email addresses")
            
            # Length validation
            if rule.get('max_length'):
                max_length = rule['max_length']
                too_long_count = df[column].astype(str).str.len().apply(lambda x: x > max_length if pd.notnull(x) else False).sum()
                if too_long_count > 0:
                    validation_errors.append(f"Column '{column}' has {too_long_count} values exceeding max length {max_length}")
            
            # Range validation
            if rule.get('min_value') is not None or rule.get('max_value') is not None:
                numeric_col = pd.to_numeric(df[column], errors='coerce')
                if rule.get('min_value') is not None:
                    below_min = (numeric_col < rule['min_value']).sum()
                    if below_min > 0:
                        validation_errors.append(f"Column '{column}' has {below_min} values below minimum {rule['min_value']}")
                
                if rule.get('max_value') is not None:
                    above_max = (numeric_col > rule['max_value']).sum()
                    if above_max > 0:
                        validation_errors.append(f"Column '{column}' has {above_max} values above maximum {rule['max_value']}")
        
        logger.info(f"Validation completed for {table_name}: {len(validation_errors)} errors found")
        return df, validation_errors
    
    def cleanse_dataframe(self, df: pd.DataFrame, table_name: str) -> pd.DataFrame:
        """Cleanse dataframe according to defined rules"""
        logger.info(f"Cleansing {table_name} data")
        
        df_cleansed = df.copy()
        
        # String cleansing
        string_cols = df_cleansed.select_dtypes(include=['object']).columns
        for col in string_cols:
            if self.cleansing_rules['string_cleansing']['trim_whitespace']:
                df_cleansed[col] = df_cleansed[col].astype(str).str.strip()
            
            if self.cleansing_rules['string_cleansing']['remove_extra_spaces']:
                df_cleansed[col] = df_cleansed[col].str.replace(r'\s+', ' ', regex=True)
            
            case_rule = self.cleansing_rules['string_cleansing']['standardize_case']
            if case_rule == 'title':
                df_cleansed[col] = df_cleansed[col].str.title()
            elif case_rule == 'upper':
                df_cleansed[col] = df_cleansed[col].str.upper()
            elif case_rule == 'lower':
                df_cleansed[col] = df_cleansed[col].str.lower()
            
            # Replace 'nan' strings with actual NaN
            df_cleansed[col] = df_cleansed[col].replace('nan', np.nan)
            df_cleansed[col] = df_cleansed[col].replace('', np.nan)
        
        # Numeric cleansing
        numeric_cols = df_cleansed.select_dtypes(include=[np.number]).columns
        for col in numeric_cols:
            if self.cleansing_rules['numeric_cleansing']['handle_negative_values'] == 'zero':
                df_cleansed.loc[df_cleansed[col] < 0, col] = 0
            elif self.cleansing_rules['numeric_cleansing']['handle_negative_values'] == 'null':
                df_cleansed.loc[df_cleansed[col] < 0, col] = np.nan
            
            # Round decimals
            decimal_places = self.cleansing_rules['numeric_cleansing']['round_decimals']
            df_cleansed[col] = df_cleansed[col].round(decimal_places)
        
        # Datetime cleansing
        datetime_cols = df_cleansed.select_dtypes(include=['datetime64']).columns
        for col in datetime_cols:
            # Handle future dates
            future_dates = df_cleansed[col] > datetime.now() + timedelta(days=1)
            if future_dates.any():
                if self.cleansing_rules['datetime_cleansing']['handle_future_dates'] == 'null':
                    df_cleansed.loc[future_dates, col] = np.nan
                elif self.cleansing_rules['datetime_cleansing']['handle_future_dates'] == 'flag':
                    df_cleansed[f'{col}_future_flag'] = future_dates
        
        logger.info(f"Data cleansing completed for {table_name}")
        return df_cleansed
    
    def transform_dataframe(self, df: pd.DataFrame, table_name: str) -> pd.DataFrame:
        """Transform dataframe according to business rules"""
        logger.info(f"Transforming {table_name} data")
        
        df_transformed = df.copy()
        
        # Address standardization
        if self.transformation_rules['address_standardization']:
            df_transformed = self._standardize_addresses(df_transformed)
        
        # Phone number formatting
        if self.transformation_rules['phone_number_formatting']:
            df_transformed = self._format_phone_numbers(df_transformed)
        
        # Email validation and standardization
        if self.transformation_rules['email_validation']:
            df_transformed = self._standardize_emails(df_transformed)
        
        # Currency standardization
        currency_cols = ['cost', 'total_amount', 'unit_price', 'unit_cost']
        for col in currency_cols:
            if col in df_transformed.columns:
                df_transformed = self._standardize_currency(df_transformed, col)
        
        # Unit conversions
        if 'weight' in df_transformed.columns:
            df_transformed = self._convert_units(df_transformed, 'weight', 'kg')
        
        if 'volume' in df_transformed.columns:
            df_transformed = self._convert_units(df_transformed, 'volume', 'cubic_meters')
        
        # Add calculated fields
        df_transformed = self._add_calculated_fields(df_transformed, table_name)
        
        logger.info(f"Data transformation completed for {table_name}")
        return df_transformed
    
    def _standardize_addresses(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardize address fields"""
        address_columns = ['origin_location', 'destination_location', 'city', 'address_line1']
        
        for col in address_columns:
            if col in df.columns:
                df[col] = df[col].str.title()
                # Standardize common abbreviations
                df[col] = df[col].str.replace(r'\bSt\b', 'Street', regex=True)
                df[col] = df[col].str.replace(r'\bAve\b', 'Avenue', regex=True)
                df[col] = df[col].str.replace(r'\bRd\b', 'Road', regex=True)
                df[col] = df[col].str.replace(r'\bBlvd\b', 'Boulevard', regex=True)
        
        return df
    
    def _format_phone_numbers(self, df: pd.DataFrame) -> pd.DataFrame:
        """Format phone numbers to standard format"""
        phone_columns = ['phone']
        
        for col in phone_columns:
            if col in df.columns:
                # Remove all non-digit characters
                df[col] = df[col].astype(str).str.replace(r'[^\d]', '', regex=True)
                # Format as (XXX) XXX-XXXX for US numbers
                df[col] = df[col].apply(
                    lambda x: f"({x[:3]}) {x[3:6]}-{x[6:10]}" 
                    if pd.notnull(x) and len(x) == 10 else x
                )
        
        return df
    
    def _standardize_emails(self, df: pd.DataFrame) -> pd.DataFrame:
        """Standardize email addresses"""
        email_columns = ['email']
        
        for col in email_columns:
            if col in df.columns:
                df[col] = df[col].astype(str).str.lower().str.strip()
        
        return df
    
    def _standardize_currency(self, df: pd.DataFrame, column: str) -> pd.DataFrame:
        """Standardize currency values"""
        if column in df.columns:
            # Convert to numeric, handling currency symbols
            df[column] = df[column].astype(str).str.replace(r'[$,\s]', '', regex=True)
            df[column] = pd.to_numeric(df[column], errors='coerce')
        
        return df
    
    def _convert_units(self, df: pd.DataFrame, column: str, target_unit: str) -> pd.DataFrame:
        """Convert units to standard units"""
        if column in df.columns:
            # This is a simplified conversion - in real implementation,
            # you'd need to know the source unit and apply appropriate conversion factors
            conversion_factors = {
                'kg': 1.0,  # Assuming input is already in kg
                'cubic_meters': 1.0  # Assuming input is already in cubic meters
            }
            
            if target_unit in conversion_factors:
                df[f'{column}_standardized'] = df[column] * conversion_factors[target_unit]
        
        return df
    
    def _add_calculated_fields(self, df: pd.DataFrame, table_name: str) -> pd.DataFrame:
        """Add calculated fields based on business rules"""
        
        if table_name == 'tms_shipments':
            # Calculate transit days
            if 'pickup_date' in df.columns and 'delivery_date' in df.columns:
                df['transit_days'] = (
                    pd.to_datetime(df['delivery_date']) - pd.to_datetime(df['pickup_date'])
                ).dt.days
            
            # Calculate on-time delivery flag
            if 'delivery_date' in df.columns:
                # This would need actual promised delivery dates from source
                df['on_time_delivery'] = True  # Placeholder
        
        elif table_name == 'erp_orders':
            # Calculate order value
            if 'quantity' in df.columns and 'unit_price' in df.columns:
                df['calculated_total'] = df['quantity'] * df['unit_price']
            
            # Add order status categories
            if 'status' in df.columns:
                status_mapping = {
                    'pending': 'Open',
                    'processing': 'Open',
                    'shipped': 'Shipped',
                    'delivered': 'Delivered',
                    'cancelled': 'Cancelled'
                }
                df['status_category'] = df['status'].map(status_mapping).fillna('Other')
        
        elif table_name == 'crm_customers':
            # Add customer segment based on industry
            if 'industry' in df.columns:
                industry_segments = {
                    'Manufacturing': 'Enterprise',
                    'Retail': 'Commercial',
                    'Healthcare': 'Enterprise',
                    'Technology': 'Enterprise',
                    'Finance': 'Enterprise'
                }
                df['customer_segment'] = df['industry'].map(industry_segments).fillna('Other')
        
        return df
    
    def process_dataframe(self, df: pd.DataFrame, table_name: str) -> Tuple[pd.DataFrame, List[str]]:
        """Complete data processing pipeline: validate, cleanse, transform"""
        logger.info(f"Starting data processing for {table_name}")
        
        # Validate
        df_validated, validation_errors = self.validate_dataframe(df, table_name)
        
        # Cleanse
        df_cleansed = self.cleanse_dataframe(df_validated, table_name)
        
        # Transform
        df_transformed = self.transform_dataframe(df_cleansed, table_name)
        
        logger.info(f"Data processing completed for {table_name}")
        return df_transformed, validation_errors
    
    def get_data_quality_metrics(self, df: pd.DataFrame, table_name: str) -> Dict[str, Any]:
        """Calculate data quality metrics"""
        metrics = {
            'table_name': table_name,
            'total_records': len(df),
            'total_columns': len(df.columns),
            'null_percentage': (df.isnull().sum().sum() / (len(df) * len(df.columns))) * 100,
            'duplicate_records': df.duplicated().sum(),
            'column_quality': {}
        }
        
        for col in df.columns:
            col_metrics = {
                'null_count': df[col].isnull().sum(),
                'null_percentage': (df[col].isnull().sum() / len(df)) * 100,
                'unique_count': df[col].nunique(),
                'data_type': str(df[col].dtype)
            }
            
            if df[col].dtype in ['int64', 'float64']:
                col_metrics.update({
                    'min_value': df[col].min(),
                    'max_value': df[col].max(),
                    'mean_value': df[col].mean(),
                    'std_value': df[col].std()
                })
            
            metrics['column_quality'][col] = col_metrics
        
        return metrics





