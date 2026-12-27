"""Generate a realistic sample raw sales CSV with intentional data quality issues
so the PySpark / AWS Glue ETL pipeline has meaningful cleaning steps to demonstrate.
"""

import csv
import os
import random
from datetime import date, timedelta

random.seed(42)

PRODUCTS = [
    ("P1001", "Wireless Noise-Cancelling Headphones", "Electronics", 149.99),
    ("P1002", "Mechanical Keyboard", "Electronics", 89.50),
    ("P1003", "4K USB-C Monitor", "Electronics", 349.00),
    ("P1004", "Ergonomic Office Chair", "Furniture", 279.00),
    ("P1005", "Standing Desk Converter", "Furniture", 189.99),
    ("P1006", "Stainless Steel Water Bottle", "Home & Kitchen", 24.99),
    ("P1007", "Pour-Over Coffee Maker", "Home & Kitchen", 54.00),
    ("P1008", "Running Shoes", "Apparel", 119.95),
    ("P1009", "Insulated Jacket", "Apparel", 159.00),
    ("P1010", "Backpack 30L", "Accessories", 74.50),
]

REGIONS = ["North", "South", "East", "West"]
REGION_VARIANTS = {
    "North": ["North", "north", " NORTH ", "North"],
    "South": ["South", "south ", "SOUTH", "South"],
    "East": ["East", " east", "EAST", "East"],
    "West": ["West", "west", "WEST ", "West"],
}

CUSTOMERS = [
    ("C001", "Aarav Patel"),
    ("C002", "Maya Sharma"),
    ("C003", "Liam O'Connor"),
    ("C004", "Sofia Rodriguez"),
    ("C005", "Noah Kim"),
    ("C006", "Priya Nair"),
    ("C007", "Ethan Brooks"),
    ("C008", "Zoe Chen"),
    ("C009", "Lucas Silva"),
    ("C010", "Hannah Müller"),
    ("C011", "Omar Hassan"),
    ("C012", "Chloe Dubois"),
    ("C013", "Rohan Gupta"),
    ("C014", "Emily Davis"),
    ("C015", "Mateo Lopez"),
]

STATUSES = ["COMPLETED", "completed", "COMPLETED", "COMPLETED", "CANCELLED", "RETURNED"]


def main(num_rows: int = 250, output_path: str = "data/raw_sales.csv") -> None:
    os.makedirs(os.path.dirname(output_path), exist_ok=True)

    start_date = date(2025, 1, 1)
    end_date = date(2025, 12, 31)
    date_span = (end_date - start_date).days

    rows = []
    for i in range(1, num_rows + 1):
        order_id = f"ORD-{10000 + i}"
        order_date = start_date + timedelta(days=random.randint(0, date_span))
        cust_id, cust_name = random.choice(CUSTOMERS)
        prod_id, prod_name, category, base_price = random.choice(PRODUCTS)
        region = random.choice(REGIONS)
        region_raw = random.choice(REGION_VARIANTS[region])
        category_raw = category if random.random() > 0.15 else f" {category.lower()} "
        status = random.choice(STATUSES)
        quantity = random.randint(1, 5)
        discount_pct = random.choice([0, 0, 5, 10, 15, 20])
        unit_price = round(base_price * random.uniform(0.95, 1.05), 2)

        # Inject realistic data quality issues (~8% of rows)
        cust_name_raw = cust_name
        discount_raw = str(discount_pct)
        price_raw = f"{unit_price:.2f}"
        date_raw = order_date.isoformat()

        r = random.random()
        if r < 0.03:
            cust_name_raw = ""  # missing customer name
        elif r < 0.06:
            discount_raw = ""  # missing discount
        elif r < 0.08:
            quantity = 0  # invalid quantity
        elif r < 0.095:
            price_raw = "-10.00"  # invalid negative price
        elif r < 0.11:
            date_raw = "INVALID_DATE"  # bad date

        row = {
            "order_id": order_id,
            "order_date": date_raw,
            "customer_id": cust_id,
            "customer_name": cust_name_raw,
            "product_id": prod_id,
            "product_name": prod_name,
            "category": category_raw,
            "region": region_raw,
            "quantity": quantity,
            "unit_price": price_raw,
            "discount_pct": discount_raw,
            "status": status,
        }
        rows.append(row)

    # Inject 10 duplicate order records
    duplicates = random.sample(rows[:100], 10)
    rows.extend(duplicates)
    random.shuffle(rows)

    fieldnames = [
        "order_id",
        "order_date",
        "customer_id",
        "customer_name",
        "product_id",
        "product_name",
        "category",
        "region",
        "quantity",
        "unit_price",
        "discount_pct",
        "status",
    ]

    with open(output_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=fieldnames)
        writer.writeheader()
        writer.writerows(rows)

    print(f"Wrote {len(rows)} rows (including 10 duplicates) to {output_path}")


if __name__ == "__main__":
    main()
