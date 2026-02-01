def transform(customers, products, orders):
    orders["order_date"] = orders["order_date"].astype("datetime64[ns]")
    orders = orders.merge(products, on="product_id", how="left")
    orders["total_amount"] = orders["price"] * orders["quantity"]
    return customers, products, orders



def transform(customers, products, orders):
    customers = customers.rename(columns={
        "cust_id": "customer_id",
        "full_name": "name",
        "mail": "email",
        "location": "city"
    })

    products = products.rename(columns={
        "prod_code": "product_id",
        "prod_name": "name",
        "prod_type": "category",
        "cost": "price"
    })

    orders = orders.rename(columns={
        "ord_id": "order_id",
        "cust_ref": "customer_id",
        "prod_ref": "product_id",
        "qty": "quantity",
        "date_of_order": "order_date"
    })

    orders["order_date"] = orders["order_date"].astype("datetime64[ns]")
    orders = orders.merge(products, on="product_id", how="left")
    orders["total_amount"] = orders["price"] * orders["quantity"]

    return customers, products, orders
