# app.py - Flask Backend for E-Commerce ETL Pipeline
import os
from flask import request
from etl.extract import extract
from etl.transform import transform
from etl.load import load
from flask import request, redirect
from flask import jsonify



from flask import Flask, render_template, jsonify, request, send_file
from flask_cors import CORS
import pandas as pd
import numpy as np
from datetime import datetime, timedelta
import sqlite3
import json
import io
import csv

app = Flask(__name__)
CORS(app)

UPLOAD_FOLDER = "uploads"
app.config["UPLOAD_FOLDER"] = UPLOAD_FOLDER



# Database initialization
def init_db():
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    
    # Create source orders table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS source_orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT,
            product TEXT,
            quantity INTEGER,
            price REAL,
            order_date TEXT,
            status TEXT,
            created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Create warehouse fact table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS fact_orders (
            order_id TEXT PRIMARY KEY,
            customer_id TEXT,
            product TEXT,
            quantity INTEGER,
            price REAL,
            total_amount REAL,
            order_date TEXT,
            year INTEGER,
            month INTEGER,
            day INTEGER,
            status TEXT,
            etl_timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    # Create dimension tables
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS dim_customers (
            customer_id TEXT PRIMARY KEY,
            total_orders INTEGER,
            total_spent REAL,
            first_order_date TEXT,
            last_order_date TEXT
        )
    ''')
    
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS dim_products (
            product_name TEXT PRIMARY KEY,
            total_quantity_sold INTEGER,
            total_revenue REAL,
            avg_price REAL
        )
    ''')
    
    # Create ETL logs table
    cursor.execute('''
        CREATE TABLE IF NOT EXISTS etl_logs (
            log_id INTEGER PRIMARY KEY AUTOINCREMENT,
            stage TEXT,
            message TEXT,
            log_type TEXT,
            timestamp TIMESTAMP DEFAULT CURRENT_TIMESTAMP
        )
    ''')
    
    conn.commit()
    conn.close()

# Seed sample data
def seed_sample_data():
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    
    # Check if data already exists
    cursor.execute('SELECT COUNT(*) FROM source_orders')
    if cursor.fetchone()[0] > 0:
        conn.close()
        return
    
    # Sample data
    sample_orders = [
        ('ORD001', 'C001', 'Laptop', 1, 1200, '2024-01-05', 'completed'),
        ('ORD002', 'C002', 'Mouse', 2, 25, '2024-01-05', 'completed'),
        ('ORD003', 'C003', 'Keyboard', 1, 75, '2024-01-06', 'pending'),
        ('ORD004', 'C001', 'Monitor', 2, 300, '2024-01-06', 'completed'),
        ('ORD005', 'C004', 'Headphones', 1, 150, '2024-01-07', 'completed'),
        ('ORD006', 'C002', 'Webcam', 1, 80, '2024-01-07', 'completed'),
        ('ORD007', 'C005', 'Laptop', 1, 1200, '2024-01-08', 'completed'),
        ('ORD008', 'C003', 'Mouse', 3, 25, '2024-01-08', 'cancelled'),
        ('ORD009', 'C006', 'Keyboard', 2, 75, '2024-01-09', 'completed'),
        ('ORD010', 'C004', 'Monitor', 1, 300, '2024-01-09', 'completed'),
    ]
    
    cursor.executemany('''
        INSERT INTO source_orders (order_id, customer_id, product, quantity, price, order_date, status)
        VALUES (?, ?, ?, ?, ?, ?, ?)
    ''', sample_orders)
    
    conn.commit()
    conn.close()

# ETL Functions

def extract_data():
    """Extract phase - Pull data from source"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    df = pd.read_sql_query('SELECT * FROM source_orders', conn)
    conn.close()
    
    log_etl_event('EXTRACT', f'Retrieved {len(df)} orders from source', 'info')
    return df

def transform_data(df):
    """Transform phase - Clean and enrich data"""
    log_etl_event('TRANSFORM', 'Starting data transformation', 'info')
    
    # Remove duplicates
    initial_count = len(df)
    df = df.drop_duplicates(subset=['order_id'])
    if len(df) < initial_count:
        log_etl_event('TRANSFORM', f'Removed {initial_count - len(df)} duplicates', 'info')
    
    # Handle missing values
    df = df.dropna()
    log_etl_event('TRANSFORM', 'Removed null values', 'info')
    
    # Calculate total amount
    df['total_amount'] = df['quantity'] * df['price']
    log_etl_event('TRANSFORM', 'Calculated total_amount', 'info')
    
    # Extract date components
    df['order_date'] = pd.to_datetime(df['order_date'])
    df['year'] = df['order_date'].dt.year
    df['month'] = df['order_date'].dt.month
    df['day'] = df['order_date'].dt.day
    df['order_date'] = df['order_date'].dt.strftime('%Y-%m-%d')
    log_etl_event('TRANSFORM', 'Parsed date dimensions', 'info')
    
    # Standardize status values
    df['status'] = df['status'].str.lower().str.strip()
    log_etl_event('TRANSFORM', 'Standardized status values', 'info')
    
    log_etl_event('TRANSFORM', f'Transformation complete - {len(df)} records ready', 'success')
    return df

def load_data(df):
    """Load phase - Insert into data warehouse"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    
    log_etl_event('LOAD', 'Starting load to warehouse', 'info')
    
    # Clear existing data
    cursor.execute('DELETE FROM fact_orders')
    log_etl_event('LOAD', 'Cleared staging tables', 'info')
    
    # Load fact table
    df.to_sql('fact_orders', conn, if_exists='replace', index=False)
    log_etl_event('LOAD', f'Loaded {len(df)} records to fact_orders', 'info')
    
    # Update dimension tables
    update_dimension_tables(df, cursor)
    
    conn.commit()
    conn.close()
    
    log_etl_event('LOAD', 'Data warehouse load complete', 'success')

def update_dimension_tables(df, cursor):
    """Update dimension tables with aggregated data"""
    
    # Update customer dimension
    customer_agg = df[df['status'] == 'completed'].groupby('customer_id').agg({
        'order_id': 'count',
        'total_amount': 'sum',
        'order_date': ['min', 'max']
    }).reset_index()
    
    customer_agg.columns = ['customer_id', 'total_orders', 'total_spent', 'first_order_date', 'last_order_date']
    
    cursor.execute('DELETE FROM dim_customers')
    for _, row in customer_agg.iterrows():
        cursor.execute('''
            INSERT INTO dim_customers (customer_id, total_orders, total_spent, first_order_date, last_order_date)
            VALUES (?, ?, ?, ?, ?)
        ''', tuple(row))
    
    log_etl_event('LOAD', 'Updated dim_customers', 'info')
    
    # Update product dimension
    product_agg = df[df['status'] == 'completed'].groupby('product').agg({
        'quantity': 'sum',
        'total_amount': 'sum',
        'price': 'mean'
    }).reset_index()
    
    product_agg.columns = ['product_name', 'total_quantity_sold', 'total_revenue', 'avg_price']
    
    cursor.execute('DELETE FROM dim_products')
    for _, row in product_agg.iterrows():
        cursor.execute('''
            INSERT INTO dim_products (product_name, total_quantity_sold, total_revenue, avg_price)
            VALUES (?, ?, ?, ?)
        ''', tuple(row))
    
    log_etl_event('LOAD', 'Updated dim_products', 'info')

def log_etl_event(stage, message, log_type):
    """Log ETL events to database"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    cursor.execute('''
        INSERT INTO etl_logs (stage, message, log_type)
        VALUES (?, ?, ?)
    ''', (stage, message, log_type))
    conn.commit()
    conn.close()

# API Routes

@app.route('/')
def index():
    return render_template('index.html')

@app.route('/api/run-etl', methods=['POST'])
def run_etl():
    """Execute complete ETL pipeline"""
    try:
        # Clear previous logs
        conn = sqlite3.connect('ecommerce_warehouse.db')
        cursor = conn.cursor()
        cursor.execute('DELETE FROM etl_logs')
        conn.commit()
        conn.close()
        
        log_etl_event('PIPELINE', 'Starting ETL Pipeline', 'info')
        
        # Extract
        df = extract_data()
        
        # Transform
        df = transform_data(df)
        
        # Load
        load_data(df)
        
        log_etl_event('PIPELINE', 'ETL Pipeline completed successfully', 'success')
        
        return jsonify({
            'success': True,
            'message': 'ETL pipeline executed successfully',
            'records_processed': len(df)
        })
    except Exception as e:
        log_etl_event('PIPELINE', f'Error: {str(e)}', 'error')
        return jsonify({
            'success': False,
            'error': str(e)
        }), 500

@app.route('/api/logs', methods=['GET'])
def get_logs():
    """Retrieve ETL execution logs"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    cursor.execute('SELECT stage, message, log_type, timestamp FROM etl_logs ORDER BY timestamp ASC')
    logs = cursor.fetchall()
    conn.close()
    
    return jsonify({
        'logs': [
            {
                'stage': log[0],
                'message': log[1],
                'type': log[2],
                'timestamp': log[3]
            } for log in logs
        ]
    })

@app.route("/api/warehouse-data")
def warehouse_data():
    conn = sqlite3.connect("database/ecommerce.db")
    cursor = conn.cursor()

    cursor.execute("""
        SELECT 
            o.order_id,
            c.name,
            p.name,
            o.quantity,
            p.price,
            o.total_amount,
            o.order_date
        FROM fact_orders o
        JOIN dim_customers c ON o.customer_id = c.customer_id
        JOIN dim_products p ON o.product_id = p.product_id
        ORDER BY o.order_date DESC
    """)

    rows = cursor.fetchall()
    conn.close()

    data = []
    for r in rows:
        data.append({
            "order_id": r[0],
            "customer_id": r[1],
            "product": r[2],
            "quantity": r[3],
            "price": r[4],
            "total_amount": r[5],
            "order_date": r[6],
            "status": "completed"
        })

    return jsonify({"data": data})






@app.route('/api/source-data', methods=['GET'])
def get_source_data():
    """Retrieve source data"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    df = pd.read_sql_query('SELECT * FROM source_orders ORDER BY order_date DESC', conn)
    conn.close()
    
    return jsonify({
        'data': df.to_dict('records')
    })

@app.route("/api/metrics")
def get_metrics():
    conn = sqlite3.connect("database/ecommerce.db")
    cursor = conn.cursor()

    cursor.execute("SELECT COUNT(*) FROM fact_orders")
    total_orders = cursor.fetchone()[0]

    cursor.execute("SELECT SUM(total_amount) FROM fact_orders")
    total_revenue = cursor.fetchone()[0] or 0

    cursor.execute("SELECT AVG(total_amount) FROM fact_orders")
    avg_order_value = cursor.fetchone()[0] or 0

    cursor.execute("""
        SELECT p.name, SUM(o.quantity) as count
        FROM fact_orders o
        JOIN dim_products p ON o.product_id = p.product_id
        GROUP BY p.name
        ORDER BY count DESC
        LIMIT 5
    """)
    top_products = [
        {"name": r[0], "count": r[1]} for r in cursor.fetchall()
    ]

    conn.close()

    return jsonify({
        "total_orders": total_orders,
        "total_revenue": round(total_revenue, 2),
        "avg_order_value": round(avg_order_value, 2),
        "top_products": top_products
    })



@app.route("/api/analytics/revenue-by-product")
def revenue_by_product():
    conn = sqlite3.connect("database/ecommerce.db")
    cursor = conn.cursor()

    cursor.execute("""
        SELECT p.name, SUM(o.total_amount)
        FROM fact_orders o
        JOIN dim_products p ON o.product_id = p.product_id
        GROUP BY p.name
        ORDER BY SUM(o.total_amount) DESC
    """)

    data = [{"product": r[0], "revenue": r[1]} for r in cursor.fetchall()]
    conn.close()

    return jsonify({"data": data})



@app.route("/api/analytics/status-distribution")
def status_distribution():
    conn = sqlite3.connect("database/ecommerce.db")
    cursor = conn.cursor()

    cursor.execute("""
        SELECT 'completed', COUNT(*) FROM fact_orders
    """)

    count = cursor.fetchone()[1]
    conn.close()

    return jsonify({
        "data": [
            {"status": "completed", "count": count}
        ]
    })



@app.route('/api/export-csv', methods=['GET'])
def export_csv():
    """Export warehouse data as CSV"""
    conn = sqlite3.connect('ecommerce_warehouse.db')
    df = pd.read_sql_query('SELECT * FROM fact_orders', conn)
    conn.close()
    
    # Create CSV in memory
    output = io.StringIO()
    df.to_csv(output, index=False)
    output.seek(0)
    
    return send_file(
        io.BytesIO(output.getvalue().encode()),
        mimetype='text/csv',
        as_attachment=True,
        download_name='warehouse_data.csv'
    )

@app.route('/api/add-order', methods=['POST'])
def add_order():
    """Add new order to source system"""
    data = request.json
    
    conn = sqlite3.connect('ecommerce_warehouse.db')
    cursor = conn.cursor()
    
    try:
        cursor.execute('''
            INSERT INTO source_orders (order_id, customer_id, product, quantity, price, order_date, status)
            VALUES (?, ?, ?, ?, ?, ?, ?)
        ''', (
            data['order_id'],
            data['customer_id'],
            data['product'],
            data['quantity'],
            data['price'],
            data['order_date'],
            data['status']
        ))
        conn.commit()
        conn.close()
        
        return jsonify({
            'success': True,
            'message': 'Order added successfully'
        })
    except Exception as e:
        conn.close()
        return jsonify({
            'success': False,
            'error': str(e)
        }), 500


@app.route("/upload", methods=["POST"])
def upload_files():
    customers = request.files.get("customers")
    products = request.files.get("products")
    orders = request.files.get("orders")

    if not customers or not products or not orders:
        return jsonify({"error": "All three CSV files are required"}), 400

    customers.save(os.path.join(app.config["UPLOAD_FOLDER"], "customers.csv"))
    products.save(os.path.join(app.config["UPLOAD_FOLDER"], "products.csv"))
    orders.save(os.path.join(app.config["UPLOAD_FOLDER"], "orders.csv"))

    result = run_etl_pipeline()
    return jsonify(result)









def run_etl_pipeline():
    customers, products, orders = extract()
    customers, products, orders = transform(customers, products, orders)
    load(customers, products, orders)

    return {
        "customers_loaded": len(customers),
        "products_loaded": len(products),
        "orders_loaded": len(orders),
        "status": "ETL completed successfully"
    }







if __name__ == "__main__":
    init_db()
    seed_sample_data()
    app.run(debug=True, host="0.0.0.0", port=5000)


    