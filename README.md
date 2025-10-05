# Data Warehouse Integration for Logistics Insights

A comprehensive ETL pipeline that integrates data from TMS, ERP, and CRM systems into a centralized SQL Server data warehouse. Built with Python, Azure Data Factory, AWS S3, and Power BI for unified reporting and analytics.

## 🏗️ Architecture Overview

```
┌─────────────────┐    ┌─────────────────┐    ┌─────────────────┐
│   Source        │    │   Source        │    │   Source        │
│   Systems       │    │   Systems       │    │   Systems       │
│                 │    │                 │    │                 │
│   TMS           │    │   ERP           │    │   CRM           │
│   (Shipments)   │    │   (Orders)      │    │   (Customers)   │
└─────────┬───────┘    └─────────┬───────┘    └─────────┬───────┘
          │                      │                      │
          └──────────────────────┼──────────────────────┘
                                 │
                    ┌─────────────┴─────────────┐
                    │                           │
                    ▼                           ▼
          ┌─────────────────┐         ┌─────────────────┐
          │   ETL Pipeline  │         │  Azure Data     │
          │   (Python)      │         │  Factory        │
          │                 │         │                 │
          │  • Extract      │         │  • Orchestration│
          │  • Transform    │         │  • Data Flow    │
          │  • Load         │         │  • Monitoring   │
          └─────────┬───────┘         └─────────┬───────┘
                    │                           │
                    └─────────────┬─────────────┘
                                  ▼
                    ┌─────────────────────────────┐
                    │    SQL Server Data          │
                    │    Warehouse                │
                    │                             │
                    │  • Staging Tables          │
                    │  • Dimension Tables         │
                    │  • Fact Tables              │
                    │  • Data Marts               │
                    └─────────┬───────────────────┘
                              │
                    ┌─────────┴───────────────────┐
                    │                             │
                    ▼                             ▼
          ┌─────────────────┐         ┌─────────────────┐
          │   AWS S3        │         │   Power BI      │
          │   (Cloud        │         │   (Analytics    │
          │    Storage)     │         │    & Reports)   │
          │                 │         │                 │
          │  • Backup       │         │  • Dashboards   │
          │  • Archive      │         │  • Data Model   │
          │  • Export       │         │  • KPI Reports  │
          └─────────────────┘         └─────────────────┘
```

## 🚀 Key Features

### Data Integration
- **Multi-Source Integration**: Seamlessly integrates TMS, ERP, and CRM systems
- **Real-time & Batch Processing**: Supports both real-time and batch data processing
- **Incremental Loading**: Efficient incremental data loading with change detection
- **Data Quality**: Comprehensive data validation, cleansing, and quality checks

### Technology Stack
- **Database**: SQL Server with optimized star schema design
- **ETL Pipeline**: Python with Pandas for data transformation
- **Cloud Integration**: Azure Data Factory for orchestration
- **Cloud Storage**: AWS S3 for backup, archive, and data export
- **Analytics**: Power BI with optimized data model and DAX measures

### Performance & Scalability
- **Connection Pooling**: Optimized database connection management
- **Parallel Processing**: Multi-threaded ETL operations
- **Batch Processing**: Configurable batch sizes for optimal performance
- **Cloud Scaling**: Leverages cloud services for scalability

## 📁 Project Structure

```
Data Warehouse Integration for Logistics Insights/
├── config/                          # Configuration files
│   ├── database_config.py           # Database connection configuration
│   └── aws_config.py                # AWS S3 configuration
├── etl/                             # ETL pipeline modules
│   ├── data_extractor.py            # Data extraction from source systems
│   ├── data_transformer.py          # Data transformation and cleansing
│   ├── data_loader.py               # Data loading to data warehouse
│   └── etl_orchestrator.py          # Main ETL orchestrator
├── sql/                             # SQL scripts
│   └── database_schema.sql          # Data warehouse schema
├── azure_data_factory/              # Azure Data Factory configurations
│   ├── pipeline_config.json         # Pipeline configuration
│   ├── linked_services.json         # Linked services configuration
│   ├── datasets.json                # Dataset definitions
│   └── data_flow_transformation.json # Data flow transformations
├── powerbi/                         # Power BI configurations
│   ├── data_model_dax.json          # Data model and DAX measures
│   └── power_bi_queries.sql         # Optimized queries for Power BI
├── aws_integration/                 # AWS S3 integration
│   └── s3_data_transfer.py          # S3 data transfer operations
├── scripts/                         # Deployment and utility scripts
│   ├── deploy.py                    # Deployment script
│   ├── setup_environment.py         # Environment setup
│   └── run_etl.py                   # ETL execution script
├── logs/                            # Log files directory
├── tests/                           # Unit tests
├── requirements.txt                 # Python dependencies
├── env.example                      # Environment variables template
└── README.md                        # This file
```

## 🛠️ Installation & Setup

### Prerequisites
- Python 3.8+
- SQL Server 2019+
- Azure Data Factory
- AWS S3 Account
- Power BI Premium or Pro

### 1. Clone the Repository
```bash
git clone <repository-url>
cd "Data Warehouse Integration for Logistics Insights"
```

### 2. Install Python Dependencies
```bash
pip install -r requirements.txt
```

### 3. Environment Configuration
```bash
# Copy environment template
cp env.example .env

# Edit .env with your configuration
# Database connections, AWS credentials, Azure settings
```

### 4. Database Setup
```bash
# Run database schema creation
python scripts/setup_database.py
```

### 5. Azure Data Factory Setup
```bash
# Deploy ADF configurations
python scripts/deploy_adf.py
```

## 🚀 Usage

### Running ETL Pipeline

#### Full ETL (Initial Load)
```bash
python etl/etl_orchestrator.py --mode full --start-date 2024-01-01 --end-date 2024-01-31
```

#### Incremental ETL (Daily)
```bash
python etl/etl_orchestrator.py --mode incremental
```

#### Parallel ETL (Multiple Sources)
```bash
python etl/etl_orchestrator.py --mode parallel --sources tms_shipments erp_orders
```

### AWS S3 Operations

#### Daily Backup
```bash
python aws_integration/s3_data_transfer.py --operation daily_backup
```

#### Weekly Export
```bash
python aws_integration/s3_data_transfer.py --operation weekly_export
```

#### Data Restoration
```bash
python aws_integration/s3_data_transfer.py --operation restore --backup-key "backup-data/tms_shipments/20240101_120000/batch_001.csv.gz"
```

### Power BI Integration

1. **Connect to Data Warehouse**: Use SQL Server connection string
2. **Import Data Model**: Load the DAX model from `powerbi/data_model_dax.json`
3. **Configure Refresh**: Set up scheduled refresh for real-time insights

## 📊 Data Model

### Star Schema Design
- **Fact Tables**: `fact_shipments`, `fact_orders`, `fact_inventory`
- **Dimension Tables**: `dim_customer`, `dim_product`, `dim_carrier`, `dim_location`, `dim_date`
- **Staging Tables**: Landing zone for raw data from source systems

### Key Metrics
- **Logistics Performance**: On-time delivery rates, transit times, carrier performance
- **Sales Analytics**: Revenue trends, customer segmentation, product performance
- **Inventory Management**: Stock levels, turnover rates, stockout risks

## 🔧 Configuration

### Environment Variables
```bash
# Database Configuration
SQL_SERVER_HOST=your-sql-server
SQL_SERVER_DB=LogisticsDataWarehouse
SQL_SERVER_USER=your-username
SQL_SERVER_PASSWORD=your-password

# AWS Configuration
AWS_ACCESS_KEY_ID=your-access-key
AWS_SECRET_ACCESS_KEY=your-secret-key
S3_BUCKET_NAME=logistics-data-warehouse

# Azure Data Factory
AZURE_TENANT_ID=your-tenant-id
AZURE_CLIENT_ID=your-client-id
AZURE_CLIENT_SECRET=your-client-secret
```

### ETL Configuration
```python
# Batch processing settings
BATCH_SIZE = 10000
MAX_WORKERS = 4
DATA_RETENTION_DAYS = 90

# Data quality thresholds
MIN_DATA_QUALITY_SCORE = 0.95
MAX_ERROR_RATE = 0.05
```

## 📈 Performance Optimization

### Database Optimization
- **Indexing Strategy**: Optimized indexes on fact and dimension tables
- **Partitioning**: Date-based partitioning for large fact tables
- **Query Optimization**: Optimized queries for Power BI performance

### ETL Optimization
- **Parallel Processing**: Multi-threaded data processing
- **Connection Pooling**: Efficient database connection management
- **Batch Processing**: Configurable batch sizes for optimal throughput

### Cloud Optimization
- **S3 Lifecycle Policies**: Automated data archival and cleanup
- **Data Compression**: Gzip compression for storage efficiency
- **Incremental Sync**: Only process changed data

## 🔍 Monitoring & Logging

### ETL Monitoring
- **Batch Logging**: Comprehensive batch execution logs
- **Error Tracking**: Detailed error logging and alerting
- **Performance Metrics**: Processing time and throughput monitoring

### Data Quality Monitoring
- **Validation Rules**: Automated data validation
- **Quality Metrics**: Data completeness and accuracy tracking
- **Alert System**: Proactive alerting for data quality issues

### Cloud Monitoring
- **S3 Metrics**: Storage usage and access patterns
- **Azure Monitor**: ADF pipeline monitoring and alerting
- **Cost Optimization**: Resource usage and cost tracking

## 🧪 Testing

### Unit Tests
```bash
python -m pytest tests/ -v
```

### Integration Tests
```bash
python -m pytest tests/integration/ -v
```

### Data Quality Tests
```bash
python tests/data_quality_tests.py
```

## 📋 Maintenance

### Daily Tasks
- Monitor ETL pipeline execution
- Check data quality metrics
- Review error logs and alerts

### Weekly Tasks
- Run full data warehouse export to S3
- Review performance metrics
- Update documentation

### Monthly Tasks
- Archive old staging data
- Review and optimize queries
- Update data quality rules

## 🤝 Contributing

1. Fork the repository
2. Create a feature branch
3. Make your changes
4. Add tests for new functionality
5. Submit a pull request

## 📄 License

This project is licensed under the MIT License - see the LICENSE file for details.

## 🆘 Support

For support and questions:
- Create an issue in the repository
- Contact the development team
- Check the documentation wiki

## 🔄 Version History

- **v1.0.0**: Initial release with basic ETL pipeline
- **v1.1.0**: Added Azure Data Factory integration
- **v1.2.0**: Enhanced Power BI data model
- **v1.3.0**: Added AWS S3 cloud integration
- **v2.0.0**: Full integration with performance optimizations

---

**Built with ❤️ for efficient logistics data management and insights**





