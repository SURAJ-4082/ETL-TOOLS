import sqlite3

def load(customers, products, orders):
    conn = sqlite3.connect("database/ecommerce.db")

    customers.to_sql("dim_customers", conn, if_exists="replace", index=False)
    products.to_sql("dim_products", conn, if_exists="replace", index=False)
    orders.to_sql("fact_orders", conn, if_exists="replace", index=False)

    conn.close()

import sqlite3

def load(customers, products, orders):
    conn = sqlite3.connect("database/ecommerce.db")
    customers.to_sql("dim_customers", conn, if_exists="replace", index=False)
    products.to_sql("dim_products", conn, if_exists="replace", index=False)
    orders.to_sql("fact_orders", conn, if_exists="replace", index=False)
    conn.close()

