-- Power BI Optimized Queries for Logistics Data Warehouse
-- These queries are designed for optimal performance in Power BI

-- =============================================
-- SALES PERFORMANCE QUERIES
-- =============================================

-- Monthly Sales Performance
SELECT 
    d.year,
    d.month,
    d.month_name,
    c.customer_name,
    c.industry,
    c.region,
    p.product_name,
    p.product_category,
    COUNT(DISTINCT fo.order_key) as order_count,
    SUM(fo.quantity) as total_quantity,
    SUM(fo.total_amount) as total_sales,
    AVG(fo.total_amount) as avg_order_value,
    COUNT(DISTINCT fo.customer_key) as unique_customers
FROM fact.fact_orders fo
JOIN dim.dim_date d ON fo.date_key = d.date_key
JOIN dim.dim_customer c ON fo.customer_key = c.customer_key
JOIN dim.dim_product p ON fo.product_key = p.product_key
WHERE d.full_date >= DATEADD(month, -12, GETDATE())
    AND c.current_flag = 1
    AND p.current_flag = 1
GROUP BY d.year, d.month, d.month_name, c.customer_name, c.industry, c.region, 
         p.product_name, p.product_category
ORDER BY d.year DESC, d.month DESC, total_sales DESC;

-- Customer Performance Analysis
SELECT 
    c.customer_name,
    c.industry,
    c.region,
    c.customer_segment,
    COUNT(DISTINCT fo.order_key) as total_orders,
    SUM(fo.total_amount) as total_revenue,
    AVG(fo.total_amount) as avg_order_value,
    MIN(fo.order_date_key) as first_order_date,
    MAX(fo.order_date_key) as last_order_date,
    COUNT(DISTINCT p.product_key) as products_ordered
FROM fact.fact_orders fo
JOIN dim.dim_customer c ON fo.customer_key = c.customer_key
JOIN dim.dim_product p ON fo.product_key = p.product_key
WHERE c.current_flag = 1
GROUP BY c.customer_name, c.industry, c.region, c.customer_segment
HAVING SUM(fo.total_amount) > 10000
ORDER BY total_revenue DESC;

-- Product Performance Analysis
SELECT 
    p.product_name,
    p.product_category,
    p.brand,
    COUNT(DISTINCT fo.order_key) as order_count,
    SUM(fo.quantity) as total_quantity,
    SUM(fo.total_amount) as total_revenue,
    AVG(fo.unit_price) as avg_unit_price,
    COUNT(DISTINCT fo.customer_key) as unique_customers
FROM fact.fact_orders fo
JOIN dim.dim_product p ON fo.product_key = p.product_key
WHERE p.current_flag = 1
GROUP BY p.product_name, p.product_category, p.brand
ORDER BY total_revenue DESC;

-- =============================================
-- LOGISTICS PERFORMANCE QUERIES
-- =============================================

-- Carrier Performance Analysis
SELECT 
    car.carrier_name,
    car.carrier_type,
    car.service_level,
    COUNT(fs.shipment_key) as total_shipments,
    SUM(fs.weight) as total_weight,
    SUM(fs.volume) as total_volume,
    SUM(fs.cost) as total_cost,
    AVG(fs.distance_miles) as avg_distance,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    AVG(fs.cost) as avg_cost_per_shipment
FROM fact.fact_shipments fs
JOIN dim.dim_carrier car ON fs.carrier_key = car.carrier_key
WHERE car.current_flag = 1
GROUP BY car.carrier_name, car.carrier_type, car.service_level
ORDER BY on_time_percentage DESC, total_shipments DESC;

-- Route Performance Analysis
SELECT 
    ol.location_name as origin,
    dl.location_name as destination,
    COUNT(fs.shipment_key) as shipment_count,
    AVG(fs.distance_miles) as avg_distance,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    AVG(fs.cost) as avg_cost_per_shipment,
    SUM(fs.cost) as total_route_cost
FROM fact.fact_shipments fs
JOIN dim.dim_location ol ON fs.origin_location_key = ol.location_key
JOIN dim.dim_location dl ON fs.destination_location_key = dl.location_key
WHERE ol.current_flag = 1 AND dl.current_flag = 1
GROUP BY ol.location_name, dl.location_name
HAVING COUNT(fs.shipment_key) >= 10
ORDER BY shipment_count DESC;

-- Monthly Logistics Performance
SELECT 
    d.year,
    d.month,
    d.month_name,
    COUNT(fs.shipment_key) as total_shipments,
    SUM(fs.weight) as total_weight,
    SUM(fs.volume) as total_volume,
    SUM(fs.cost) as total_cost,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    COUNT(DISTINCT fs.customer_key) as unique_customers,
    COUNT(DISTINCT fs.carrier_key) as active_carriers
FROM fact.fact_shipments fs
JOIN dim.dim_date d ON fs.date_key = d.date_key
WHERE d.full_date >= DATEADD(month, -12, GETDATE())
GROUP BY d.year, d.month, d.month_name
ORDER BY d.year DESC, d.month DESC;

-- Customer Logistics Performance
SELECT 
    c.customer_name,
    c.industry,
    c.region,
    COUNT(fs.shipment_key) as total_shipments,
    SUM(fs.weight) as total_weight,
    SUM(fs.cost) as total_shipping_cost,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    AVG(fs.cost) as avg_cost_per_shipment,
    COUNT(DISTINCT fs.carrier_key) as carriers_used
FROM fact.fact_shipments fs
JOIN dim.dim_customer c ON fs.customer_key = c.customer_key
WHERE c.current_flag = 1
GROUP BY c.customer_name, c.industry, c.region
HAVING COUNT(fs.shipment_key) >= 5
ORDER BY total_shipping_cost DESC;

-- =============================================
-- INVENTORY PERFORMANCE QUERIES
-- =============================================

-- Inventory Levels by Location
SELECT 
    l.location_name,
    l.location_type,
    l.city,
    l.state_province,
    p.product_name,
    p.product_category,
    fi.quantity_on_hand,
    fi.quantity_available,
    fi.unit_cost,
    fi.total_value,
    fi.days_of_supply,
    fi.stockout_risk,
    fi.date_key
FROM fact.fact_inventory fi
JOIN dim.dim_location l ON fi.location_key = l.location_key
JOIN dim.dim_product p ON fi.product_key = p.product_key
JOIN dim.dim_date d ON fi.date_key = d.date_key
WHERE l.current_flag = 1 
    AND p.current_flag = 1
    AND d.full_date >= DATEADD(day, -7, GETDATE())
ORDER BY fi.total_value DESC;

-- Inventory Value Analysis
SELECT 
    p.product_category,
    l.location_type,
    SUM(fi.quantity_on_hand) as total_quantity,
    SUM(fi.total_value) as total_value,
    AVG(fi.days_of_supply) as avg_days_of_supply,
    COUNT(CASE WHEN fi.stockout_risk = 'High' THEN 1 END) as high_risk_items,
    COUNT(CASE WHEN fi.stockout_risk = 'Medium' THEN 1 END) as medium_risk_items,
    COUNT(CASE WHEN fi.stockout_risk = 'Low' THEN 1 END) as low_risk_items
FROM fact.fact_inventory fi
JOIN dim.dim_product p ON fi.product_key = p.product_key
JOIN dim.dim_location l ON fi.location_key = l.location_key
JOIN dim.dim_date d ON fi.date_key = d.date_key
WHERE p.current_flag = 1 
    AND l.current_flag = 1
    AND d.full_date >= DATEADD(day, -7, GETDATE())
GROUP BY p.product_category, l.location_type
ORDER BY total_value DESC;

-- Stockout Risk Analysis
SELECT 
    p.product_name,
    p.product_category,
    l.location_name,
    fi.quantity_available,
    fi.days_of_supply,
    fi.stockout_risk,
    fi.unit_cost,
    fi.total_value,
    CASE 
        WHEN fi.stockout_risk = 'High' THEN 'Critical'
        WHEN fi.stockout_risk = 'Medium' THEN 'Warning'
        ELSE 'Normal'
    END as risk_level
FROM fact.fact_inventory fi
JOIN dim.dim_product p ON fi.product_key = p.product_key
JOIN dim.dim_location l ON fi.location_key = l.location_key
JOIN dim.dim_date d ON fi.date_key = d.date_key
WHERE p.current_flag = 1 
    AND l.current_flag = 1
    AND d.full_date >= DATEADD(day, -7, GETDATE())
    AND fi.stockout_risk IN ('High', 'Medium')
ORDER BY 
    CASE fi.stockout_risk 
        WHEN 'High' THEN 1 
        WHEN 'Medium' THEN 2 
        ELSE 3 
    END,
    fi.total_value DESC;

-- =============================================
-- EXECUTIVE DASHBOARD QUERIES
-- =============================================

-- KPI Summary (Current Month)
SELECT 
    'Current Month' as period,
    COUNT(DISTINCT fo.order_key) as total_orders,
    SUM(fo.total_amount) as total_revenue,
    COUNT(DISTINCT fs.shipment_key) as total_shipments,
    SUM(fs.cost) as total_shipping_cost,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    SUM(fi.total_value) as total_inventory_value
FROM fact.fact_orders fo
FULL OUTER JOIN fact.fact_shipments fs ON 1=1
FULL OUTER JOIN fact.fact_inventory fi ON 1=1
JOIN dim.dim_date d_orders ON fo.date_key = d_orders.date_key
JOIN dim.dim_date d_shipments ON fs.date_key = d_shipments.date_key
JOIN dim.dim_date d_inventory ON fi.date_key = d_inventory.date_key
WHERE d_orders.year = YEAR(GETDATE()) 
    AND d_orders.month = MONTH(GETDATE())
    AND d_shipments.year = YEAR(GETDATE()) 
    AND d_shipments.month = MONTH(GETDATE())
    AND d_inventory.year = YEAR(GETDATE()) 
    AND d_inventory.month = MONTH(GETDATE());

-- Year-over-Year Comparison
SELECT 
    d.year,
    COUNT(DISTINCT fo.order_key) as total_orders,
    SUM(fo.total_amount) as total_revenue,
    COUNT(DISTINCT fs.shipment_key) as total_shipments,
    SUM(fs.cost) as total_shipping_cost,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage
FROM fact.fact_orders fo
FULL OUTER JOIN fact.fact_shipments fs ON 1=1
JOIN dim.dim_date d ON COALESCE(fo.date_key, fs.date_key) = d.date_key
WHERE d.year IN (YEAR(GETDATE()), YEAR(GETDATE()) - 1)
GROUP BY d.year
ORDER BY d.year DESC;

-- Top Customers by Revenue and Shipping Volume
SELECT 
    c.customer_name,
    c.industry,
    c.region,
    COUNT(DISTINCT fo.order_key) as total_orders,
    SUM(fo.total_amount) as total_revenue,
    COUNT(DISTINCT fs.shipment_key) as total_shipments,
    SUM(fs.cost) as total_shipping_cost,
    RANK() OVER (ORDER BY SUM(fo.total_amount) DESC) as revenue_rank,
    RANK() OVER (ORDER BY COUNT(DISTINCT fs.shipment_key) DESC) as shipping_rank
FROM dim.dim_customer c
LEFT JOIN fact.fact_orders fo ON c.customer_key = fo.customer_key
LEFT JOIN fact.fact_shipments fs ON c.customer_key = fs.customer_key
WHERE c.current_flag = 1
GROUP BY c.customer_name, c.industry, c.region
HAVING SUM(fo.total_amount) > 0 OR COUNT(DISTINCT fs.shipment_key) > 0
ORDER BY total_revenue DESC;

-- =============================================
-- OPTIMIZED VIEWS FOR POWER BI
-- =============================================

-- Create optimized view for sales performance
CREATE VIEW marts.vw_sales_performance_optimized AS
SELECT 
    d.date_key,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    d.quarter_name,
    c.customer_key,
    c.customer_name,
    c.industry,
    c.region,
    c.customer_segment,
    p.product_key,
    p.product_name,
    p.product_category,
    p.brand,
    l.location_key,
    l.location_name,
    l.city,
    l.state_province,
    COUNT(DISTINCT fo.order_key) as order_count,
    SUM(fo.quantity) as total_quantity,
    SUM(fo.total_amount) as total_revenue,
    AVG(fo.total_amount) as avg_order_value,
    MIN(fo.order_date_key) as first_order_date,
    MAX(fo.order_date_key) as last_order_date
FROM fact.fact_orders fo
JOIN dim.dim_date d ON fo.date_key = d.date_key
JOIN dim.dim_customer c ON fo.customer_key = c.customer_key
JOIN dim.dim_product p ON fo.product_key = p.product_key
JOIN dim.dim_location l ON fo.location_key = l.location_key
WHERE c.current_flag = 1 
    AND p.current_flag = 1
    AND l.current_flag = 1
GROUP BY d.date_key, d.year, d.quarter, d.month, d.month_name, d.quarter_name,
         c.customer_key, c.customer_name, c.industry, c.region, c.customer_segment,
         p.product_key, p.product_name, p.product_category, p.brand,
         l.location_key, l.location_name, l.city, l.state_province;

-- Create optimized view for logistics performance
CREATE VIEW marts.vw_logistics_performance_optimized AS
SELECT 
    d.date_key,
    d.year,
    d.quarter,
    d.month,
    d.month_name,
    d.quarter_name,
    c.customer_key,
    c.customer_name,
    c.industry,
    c.region,
    car.carrier_key,
    car.carrier_name,
    car.carrier_type,
    car.service_level,
    ol.location_key as origin_location_key,
    ol.location_name as origin_location,
    ol.city as origin_city,
    ol.state_province as origin_state,
    dl.location_key as destination_location_key,
    dl.location_name as destination_location,
    dl.city as destination_city,
    dl.state_province as destination_state,
    COUNT(fs.shipment_key) as shipment_count,
    SUM(fs.weight) as total_weight,
    SUM(fs.volume) as total_volume,
    SUM(fs.cost) as total_cost,
    AVG(fs.distance_miles) as avg_distance,
    AVG(fs.transit_days) as avg_transit_days,
    SUM(CASE WHEN fs.on_time_delivery = 1 THEN 1 ELSE 0 END) * 100.0 / COUNT(fs.shipment_key) as on_time_percentage,
    AVG(fs.cost) as avg_cost_per_shipment
FROM fact.fact_shipments fs
JOIN dim.dim_date d ON fs.date_key = d.date_key
JOIN dim.dim_customer c ON fs.customer_key = c.customer_key
JOIN dim.dim_carrier car ON fs.carrier_key = car.carrier_key
JOIN dim.dim_location ol ON fs.origin_location_key = ol.location_key
JOIN dim.dim_location dl ON fs.destination_location_key = dl.location_key
WHERE c.current_flag = 1 
    AND car.current_flag = 1
    AND ol.current_flag = 1
    AND dl.current_flag = 1
GROUP BY d.date_key, d.year, d.quarter, d.month, d.month_name, d.quarter_name,
         c.customer_key, c.customer_name, c.industry, c.region,
         car.carrier_key, car.carrier_name, car.carrier_type, car.service_level,
         ol.location_key, ol.location_name, ol.city, ol.state_province,
         dl.location_key, dl.location_name, dl.city, dl.state_province;





