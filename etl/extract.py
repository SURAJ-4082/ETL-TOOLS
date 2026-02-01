import pandas as pd

def extract():
    customers = pd.read_csv("uploads/customers.csv")
    products = pd.read_csv("uploads/products.csv")
    orders = pd.read_csv("uploads/orders.csv")
    return customers, products, orders
