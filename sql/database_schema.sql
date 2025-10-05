-- Data Warehouse Schema for Logistics Insights
-- Optimized for analytical queries and reporting

USE LogisticsDataWarehouse;
GO

-- Create schemas for organization
CREATE SCHEMA IF NOT EXISTS staging;
CREATE SCHEMA IF NOT EXISTS dim;
CREATE SCHEMA IF NOT EXISTS fact;
CREATE SCHEMA IF NOT EXISTS marts;
GO

-- =============================================
-- STAGING TABLES (Landing zone for raw data)
-- =============================================

-- TMS Staging Tables
CREATE TABLE staging.tms_shipments (
    shipment_id NVARCHAR(50) NOT NULL,
    carrier_id NVARCHAR(50),
    origin_location NVARCHAR(100),
    destination_location NVARCHAR(100),
    pickup_date DATETIME2,
    delivery_date DATETIME2,
    status NVARCHAR(50),
    tracking_number NVARCHAR(100),
    weight DECIMAL(10,2),
    volume DECIMAL(10,2),
    cost DECIMAL(12,2),
    customer_id NVARCHAR(50),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'TMS',
    batch_id NVARCHAR(50)
);

CREATE TABLE staging.tms_routes (
    route_id NVARCHAR(50) NOT NULL,
    route_name NVARCHAR(100),
    origin_location NVARCHAR(100),
    destination_location NVARCHAR(100),
    distance_miles DECIMAL(10,2),
    estimated_duration_hours DECIMAL(8,2),
    carrier_id NVARCHAR(50),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'TMS',
    batch_id NVARCHAR(50)
);

-- ERP Staging Tables
CREATE TABLE staging.erp_orders (
    order_id NVARCHAR(50) NOT NULL,
    customer_id NVARCHAR(50),
    order_date DATETIME2,
    required_date DATETIME2,
    shipped_date DATETIME2,
    status NVARCHAR(50),
    total_amount DECIMAL(12,2),
    currency NVARCHAR(3),
    sales_rep_id NVARCHAR(50),
    warehouse_id NVARCHAR(50),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'ERP',
    batch_id NVARCHAR(50)
);

CREATE TABLE staging.erp_inventory (
    product_id NVARCHAR(50) NOT NULL,
    warehouse_id NVARCHAR(50),
    quantity_on_hand INT,
    quantity_reserved INT,
    quantity_available INT,
    unit_cost DECIMAL(10,4),
    last_updated DATETIME2,
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'ERP',
    batch_id NVARCHAR(50)
);

-- CRM Staging Tables
CREATE TABLE staging.crm_customers (
    customer_id NVARCHAR(50) NOT NULL,
    customer_name NVARCHAR(200),
    customer_type NVARCHAR(50),
    industry NVARCHAR(100),
    region NVARCHAR(100),
    country NVARCHAR(50),
    city NVARCHAR(100),
    postal_code NVARCHAR(20),
    phone NVARCHAR(20),
    email NVARCHAR(100),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'CRM',
    batch_id NVARCHAR(50)
);

CREATE TABLE staging.crm_contacts (
    contact_id NVARCHAR(50) NOT NULL,
    customer_id NVARCHAR(50),
    first_name NVARCHAR(100),
    last_name NVARCHAR(100),
    title NVARCHAR(100),
    email NVARCHAR(100),
    phone NVARCHAR(20),
    is_primary BIT DEFAULT 0,
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    source_system NVARCHAR(20) DEFAULT 'CRM',
    batch_id NVARCHAR(50)
);

-- =============================================
-- DIMENSION TABLES (Master data)
-- =============================================

-- Date Dimension
CREATE TABLE dim.dim_date (
    date_key INT NOT NULL PRIMARY KEY,
    full_date DATE NOT NULL,
    year INT NOT NULL,
    quarter INT NOT NULL,
    month INT NOT NULL,
    day INT NOT NULL,
    day_of_week INT NOT NULL,
    day_name NVARCHAR(10) NOT NULL,
    month_name NVARCHAR(10) NOT NULL,
    quarter_name NVARCHAR(10) NOT NULL,
    is_weekend BIT NOT NULL,
    is_holiday BIT NOT NULL DEFAULT 0,
    fiscal_year INT,
    fiscal_quarter INT
);

-- Customer Dimension
CREATE TABLE dim.dim_customer (
    customer_key INT IDENTITY(1,1) PRIMARY KEY,
    customer_id NVARCHAR(50) NOT NULL,
    customer_name NVARCHAR(200) NOT NULL,
    customer_type NVARCHAR(50),
    industry NVARCHAR(100),
    region NVARCHAR(100),
    country NVARCHAR(50),
    city NVARCHAR(100),
    postal_code NVARCHAR(20),
    is_active BIT DEFAULT 1,
    effective_date DATE NOT NULL,
    expiration_date DATE,
    current_flag BIT DEFAULT 1,
    source_system NVARCHAR(20),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE()
);

-- Product Dimension
CREATE TABLE dim.dim_product (
    product_key INT IDENTITY(1,1) PRIMARY KEY,
    product_id NVARCHAR(50) NOT NULL,
    product_name NVARCHAR(200),
    product_category NVARCHAR(100),
    product_subcategory NVARCHAR(100),
    brand NVARCHAR(100),
    unit_of_measure NVARCHAR(20),
    weight_per_unit DECIMAL(10,4),
    volume_per_unit DECIMAL(10,4),
    is_active BIT DEFAULT 1,
    effective_date DATE NOT NULL,
    expiration_date DATE,
    current_flag BIT DEFAULT 1,
    source_system NVARCHAR(20),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE()
);

-- Location Dimension
CREATE TABLE dim.dim_location (
    location_key INT IDENTITY(1,1) PRIMARY KEY,
    location_id NVARCHAR(50) NOT NULL,
    location_name NVARCHAR(200),
    location_type NVARCHAR(50), -- Warehouse, Store, DC, etc.
    address_line1 NVARCHAR(200),
    address_line2 NVARCHAR(200),
    city NVARCHAR(100),
    state_province NVARCHAR(100),
    country NVARCHAR(50),
    postal_code NVARCHAR(20),
    latitude DECIMAL(10,8),
    longitude DECIMAL(11,8),
    timezone NVARCHAR(50),
    is_active BIT DEFAULT 1,
    effective_date DATE NOT NULL,
    expiration_date DATE,
    current_flag BIT DEFAULT 1,
    source_system NVARCHAR(20),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE()
);

-- Carrier Dimension
CREATE TABLE dim.dim_carrier (
    carrier_key INT IDENTITY(1,1) PRIMARY KEY,
    carrier_id NVARCHAR(50) NOT NULL,
    carrier_name NVARCHAR(200),
    carrier_type NVARCHAR(50),
    service_level NVARCHAR(50),
    contact_person NVARCHAR(100),
    phone NVARCHAR(20),
    email NVARCHAR(100),
    is_active BIT DEFAULT 1,
    effective_date DATE NOT NULL,
    expiration_date DATE,
    current_flag BIT DEFAULT 1,
    source_system NVARCHAR(20),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE()
);

-- =============================================
-- FACT TABLES (Transactional data)
-- =============================================

-- Shipment Fact Table
CREATE TABLE fact.fact_shipments (
    shipment_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    shipment_id NVARCHAR(50) NOT NULL,
    date_key INT NOT NULL,
    pickup_date_key INT,
    delivery_date_key INT,
    customer_key INT NOT NULL,
    carrier_key INT NOT NULL,
    origin_location_key INT NOT NULL,
    destination_location_key INT NOT NULL,
    order_key INT,
    tracking_number NVARCHAR(100),
    status NVARCHAR(50),
    weight DECIMAL(10,2),
    volume DECIMAL(10,2),
    cost DECIMAL(12,2),
    distance_miles DECIMAL(10,2),
    transit_days INT,
    on_time_delivery BIT,
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    
    FOREIGN KEY (date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (pickup_date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (delivery_date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (customer_key) REFERENCES dim.dim_customer(customer_key),
    FOREIGN KEY (carrier_key) REFERENCES dim.dim_carrier(carrier_key),
    FOREIGN KEY (origin_location_key) REFERENCES dim.dim_location(location_key),
    FOREIGN KEY (destination_location_key) REFERENCES dim.dim_location(location_key)
);

-- Order Fact Table
CREATE TABLE fact.fact_orders (
    order_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    order_id NVARCHAR(50) NOT NULL,
    date_key INT NOT NULL,
    order_date_key INT NOT NULL,
    required_date_key INT,
    shipped_date_key INT,
    customer_key INT NOT NULL,
    location_key INT,
    product_key INT,
    sales_rep_key INT,
    status NVARCHAR(50),
    quantity INT,
    unit_price DECIMAL(10,4),
    total_amount DECIMAL(12,2),
    currency NVARCHAR(3),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    
    FOREIGN KEY (date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (order_date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (required_date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (shipped_date_key) REFERENCES dim.dim_date(date_key),
    FOREIGN KEY (customer_key) REFERENCES dim.dim_customer(customer_key),
    FOREIGN KEY (location_key) REFERENCES dim.dim_location(location_key),
    FOREIGN KEY (product_key) REFERENCES dim.dim_product(product_key)
);

-- Inventory Fact Table
CREATE TABLE fact.fact_inventory (
    inventory_key BIGINT IDENTITY(1,1) PRIMARY KEY,
    product_key INT NOT NULL,
    location_key INT NOT NULL,
    date_key INT NOT NULL,
    quantity_on_hand INT,
    quantity_reserved INT,
    quantity_available INT,
    unit_cost DECIMAL(10,4),
    total_value DECIMAL(12,2),
    days_of_supply INT,
    stockout_risk NVARCHAR(20),
    created_date DATETIME2 DEFAULT GETDATE(),
    updated_date DATETIME2 DEFAULT GETDATE(),
    
    FOREIGN KEY (product_key) REFERENCES dim.dim_product(product_key),
    FOREIGN KEY (location_key) REFERENCES dim.dim_location(location_key),
    FOREIGN KEY (date_key) REFERENCES dim.dim_date(date_key)
);

-- =============================================
-- DATA MARTS (Business-specific views)
-- =============================================

-- Sales Performance Mart
CREATE VIEW marts.sales_performance AS
SELECT 
    d.full_date,
    d.year,
    d.quarter,
    d.month,
    c.customer_name,
    c.industry,
    c.region,
    p.product_name,
    p.product_category,
    l.location_name,
    COUNT(fo.order_key) as order_count,
    SUM(fo.quantity) as total_quantity,
    SUM(fo.total_amount) as total_sales,
    AVG(fo.total_amount) as avg_order_value
FROM fact.fact_orders fo
JOIN dim.dim_date d ON fo.date_key = d.date_key
JOIN dim.dim_customer c ON fo.customer_key = c.customer_key
JOIN dim.dim_product p ON fo.product_key = p.product_key
JOIN dim.dim_location l ON fo.location_key = l.location_key
WHERE c.current_flag = 1
GROUP BY d.full_date, d.year, d.quarter, d.month, c.customer_name, 
         c.industry, c.region, p.product_name, p.product_category, l.location_name;

-- Logistics Performance Mart
CREATE VIEW marts.logistics_performance AS
SELECT 
    d.full_date,
    d.year,
    d.quarter,
    d.month,
    c.customer_name,
    car.carrier_name,
    ol.location_name as origin,
    dl.location_name as destination,
    COUNT(fs.shipment_key) as shipment_count,
    SUM(fs.weight) as total_weight,
    SUM(fs.volume) as total_volume,
    SUM(fs.cost) as total_cost,
    AVG(fs.distance_miles) as avg_distance,
    AVG(fs.transit_days) as avg_transit_days,
    AVG(CASE WHEN fs.on_time_delivery = 1 THEN 1.0 ELSE 0.0 END) as on_time_percentage
FROM fact.fact_shipments fs
JOIN dim.dim_date d ON fs.date_key = d.date_key
JOIN dim.dim_customer c ON fs.customer_key = c.customer_key
JOIN dim.dim_carrier car ON fs.carrier_key = car.carrier_key
JOIN dim.dim_location ol ON fs.origin_location_key = ol.location_key
JOIN dim.dim_location dl ON fs.destination_location_key = dl.location_key
WHERE c.current_flag = 1 AND car.current_flag = 1
GROUP BY d.full_date, d.year, d.quarter, d.month, c.customer_name, 
         car.carrier_name, ol.location_name, dl.location_name;

-- =============================================
-- INDEXES FOR PERFORMANCE
-- =============================================

-- Staging table indexes
CREATE INDEX IX_staging_tms_shipments_batch_id ON staging.tms_shipments(batch_id);
CREATE INDEX IX_staging_erp_orders_batch_id ON staging.erp_orders(batch_id);
CREATE INDEX IX_staging_crm_customers_batch_id ON staging.crm_customers(batch_id);

-- Dimension table indexes
CREATE INDEX IX_dim_customer_customer_id ON dim.dim_customer(customer_id);
CREATE INDEX IX_dim_customer_current_flag ON dim.dim_customer(current_flag);
CREATE INDEX IX_dim_product_product_id ON dim.dim_product(product_id);
CREATE INDEX IX_dim_product_current_flag ON dim.dim_product(current_flag);
CREATE INDEX IX_dim_location_location_id ON dim.dim_location(location_id);
CREATE INDEX IX_dim_carrier_carrier_id ON dim.dim_carrier(carrier_id);

-- Fact table indexes
CREATE INDEX IX_fact_shipments_date_key ON fact.fact_shipments(date_key);
CREATE INDEX IX_fact_shipments_customer_key ON fact.fact_shipments(customer_key);
CREATE INDEX IX_fact_shipments_carrier_key ON fact.fact_shipments(carrier_key);
CREATE INDEX IX_fact_orders_date_key ON fact.fact_orders(date_key);
CREATE INDEX IX_fact_orders_customer_key ON fact.fact_orders(customer_key);
CREATE INDEX IX_fact_inventory_date_key ON fact.fact_inventory(date_key);

-- =============================================
-- ETL CONTROL TABLES
-- =============================================

CREATE TABLE etl.etl_batch_log (
    batch_id NVARCHAR(50) PRIMARY KEY,
    batch_start_time DATETIME2 NOT NULL,
    batch_end_time DATETIME2,
    status NVARCHAR(20) NOT NULL, -- Running, Completed, Failed
    source_system NVARCHAR(20),
    records_processed INT DEFAULT 0,
    records_failed INT DEFAULT 0,
    error_message NVARCHAR(MAX),
    created_date DATETIME2 DEFAULT GETDATE()
);

CREATE TABLE etl.etl_error_log (
    error_id BIGINT IDENTITY(1,1) PRIMARY KEY,
    batch_id NVARCHAR(50),
    source_table NVARCHAR(100),
    error_type NVARCHAR(50),
    error_message NVARCHAR(MAX),
    error_data NVARCHAR(MAX),
    created_date DATETIME2 DEFAULT GETDATE()
);





