"""Deterministic synthetic data generator for Databricks Serverless testing without PostgreSQL."""

from __future__ import annotations

import random
from datetime import datetime, timedelta
from typing import Any

from data_platform_ingestion.config import TableConfig


def _superstore_rows(table_name: str, run_date: str) -> tuple[list[tuple[Any, ...]], list[tuple[str, str]]]:
    """Return deterministic (rows, [(col_name, spark_type), ...]) for Superstore tables."""
    base_dt = datetime.strptime(run_date, "%Y-%m-%d")

    branches_data = [
        (1, "Marmara", "Istanbul", "Kadikoy", "Istanbul-Kadikoy", 40.9909, 29.0293),
        (2, "Marmara", "Istanbul", "Besiktas", "Istanbul-Besiktas", 41.0422, 29.0083),
        (3, "Central Anatolia", "Ankara", "Cankaya", "Ankara-Cankaya", 39.9180, 32.8627),
        (4, "Aegean", "Izmir", "Konak", "Izmir-Konak", 38.4192, 27.1287),
        (5, "Mediterranean", "Antalya", "Muratpasa", "Antalya-Muratpasa", 36.8841, 30.7056),
        (6, "Marmara", "Bursa", "Nilufer", "Bursa-Nilufer", 40.2140, 28.9850),
    ]

    categories_data = [
        (101, "Food", 1, "Beverages", 11, "Coffee", 111, "Ground Coffee", 1111, "ArabicaCo", "ITM-0101", "Premium Ground Coffee 500g"),
        (102, "Food", 1, "Beverages", 11, "Tea", 112, "Black Tea", 1121, "AnatoliaTea", "ITM-0102", "Ceylon Black Tea 1kg"),
        (103, "Food", 1, "Snacks", 12, "Chocolate", 121, "Dark Chocolate", 1211, "CacaoLux", "ITM-0103", "70% Dark Chocolate Bar"),
        (104, "Food", 1, "Dairy", 13, "Cheese", 131, "Aged Cheese", 1311, "DairyBest", "ITM-0104", "Aged Cheddar 400g"),
        (105, "Electronics", 2, "Accessories", 21, "Audio", 211, "Earbuds", 2111, "SoundWave", "ITM-0105", "Wireless Earbuds Pro"),
        (106, "Electronics", 2, "Accessories", 21, "Cables", 212, "USB-C", 2121, "VoltLink", "ITM-0106", "Braided USB-C Cable 2m"),
        (107, "Home", 3, "Kitchen", 31, "Cookware", 311, "Pans", 3111, "ChefCraft", "ITM-0107", "Non-Stick Skillet 28cm"),
        (108, "Home", 3, "Cleaning", 32, "Laundry", 321, "Detergent", 3211, "PureWash", "ITM-0108", "Liquid Detergent 3L"),
        (109, "Personal Care", 4, "Skincare", 41, "Moisturizer", 411, "Face Cream", 4111, "DermaGlow", "ITM-0109", "Daily Hydrating Cream"),
        (110, "Personal Care", 4, "Haircare", 42, "Shampoo", 421, "Daily Shampoo", 4211, "SilkHair", "ITM-0110", "Botanical Shampoo 500ml"),
    ]

    first_names = ["Ahmet", "Elif", "Mehmet", "Zeynep", "Can", "Selin", "Burak", "Deniz", "Emre", "Ayse"]
    last_names = ["Yilmaz", "Kaya", "Demir", "Celik", "Sahin", "Yildiz", "Aydin", "Ozdemir", "Arslan", "Dogan"]
    customers_data = []
    for i in range(1, 31):
        b = branches_data[(i - 1) % len(branches_data)]
        full_name = f"{first_names[(i - 1) % len(first_names)]} {last_names[(i * 3) % len(last_names)]}"
        birth_year = 1975 + (i % 25)
        birth_month = (i % 12) + 1
        birth_day = (i % 27) + 1
        customers_data.append(
            (
                1000 + i,
                f"user_{1000 + i}",
                full_name,
                "ACTIVE",
                "M" if i % 2 == 0 else "F",
                f"{birth_year:04d}-{birth_month:02d}-{birth_day:02d}",
                b[1],
                b[2],
                b[3],
                f"District-{(i % 5) + 1}",
                f"{10 + i} Main Street, {b[3]}, {b[2]}",
            )
        )

    rng = random.Random(42)
    orders_data = []
    order_details_data = []
    detail_id = 1
    unit_prices = {
        101: 14.50,
        102: 11.00,
        103: 4.25,
        104: 8.75,
        105: 59.90,
        106: 12.99,
        107: 34.50,
        108: 16.00,
        109: 22.50,
        110: 9.80,
    }

    for idx in range(1, 101):
        order_id = 50000 + idx
        cust = customers_data[rng.randrange(len(customers_data))]
        branch = branches_data[rng.randrange(len(branches_data))]
        order_dt = base_dt - timedelta(days=rng.randint(0, 14), hours=rng.randint(0, 23), minutes=rng.randint(0, 59))

        n_items = rng.randint(1, 4)
        chosen_items = rng.sample(categories_data, k=n_items)
        basket_total = 0.0
        for item in chosen_items:
            item_id = item[0]
            item_code = item[10]
            amount = float(rng.randint(1, 5))
            unit_price = unit_prices[item_id]
            total_price = round(amount * unit_price, 2)
            basket_total = round(basket_total + total_price, 2)
            order_details_data.append(
                (order_id, detail_id, amount, unit_price, total_price, item_id, item_code)
            )
            detail_id += 1

        orders_data.append(
            (
                order_id,
                branch[0],
                order_dt.strftime("%Y-%m-%d %H:%M:%S"),
                cust[0],
                cust[2],
                basket_total,
            )
        )

    schemas: dict[str, tuple[list[tuple[Any, ...]], list[tuple[str, str]]]] = {
        "branches": (
            branches_data,
            [
                ("branch_id", "int"),
                ("region", "string"),
                ("city", "string"),
                ("town", "string"),
                ("branch_town", "string"),
                ("lat", "double"),
                ("lon", "double"),
            ],
        ),
        "categories": (
            categories_data,
            [
                ("item_id", "int"),
                ("category_1", "string"),
                ("category_1_id", "int"),
                ("category_2", "string"),
                ("category_2_id", "int"),
                ("category_3", "string"),
                ("category_3_id", "int"),
                ("category_4", "string"),
                ("category_4_id", "int"),
                ("brand", "string"),
                ("item_code", "string"),
                ("item_name", "string"),
            ],
        ),
        "customers": (
            customers_data,
            [
                ("user_id", "int"),
                ("username", "string"),
                ("name_surname", "string"),
                ("status", "string"),
                ("user_gender", "string"),
                ("user_birth_date", "string"),
                ("region", "string"),
                ("city", "string"),
                ("town", "string"),
                ("district", "string"),
                ("address_text", "string"),
            ],
        ),
        "orders": (
            orders_data,
            [
                ("order_id", "int"),
                ("branch_id", "int"),
                ("order_date", "string"),
                ("user_id", "int"),
                ("name_surname", "string"),
                ("total_basket", "double"),
            ],
        ),
        "order_details": (
            order_details_data,
            [
                ("order_id", "int"),
                ("order_detail_id", "int"),
                ("amount", "double"),
                ("unit_price", "double"),
                ("total_price", "double"),
                ("item_id", "int"),
                ("item_code", "string"),
            ],
        ),
    }
    if table_name not in schemas:
        raise KeyError(f"Unsupported mock table '{table_name}' for domain 'superstore'.")
    return schemas[table_name]


def _olist_rows(table_name: str, run_date: str) -> tuple[list[tuple[Any, ...]], list[tuple[str, str]]]:
    """Return deterministic (rows, [(col_name, spark_type), ...]) for Olist tables."""
    base_dt = datetime.strptime(run_date, "%Y-%m-%d")

    locations = [
        ("01310", -23.5614, -46.6559, "sao paulo", "SP"),
        ("20040", -22.9068, -43.1729, "rio de janeiro", "RJ"),
        ("30130", -19.9167, -43.9345, "belo horizonte", "MG"),
        ("80010", -25.4284, -49.2733, "curitiba", "PR"),
        ("90010", -30.0346, -51.2177, "porto alegre", "RS"),
        ("40020", -12.9714, -38.5014, "salvador", "BA"),
    ]

    geolocation_data = [
        (zip_code, lat, lng, city, state)
        for zip_code, lat, lng, city, state in locations
    ] + [
        (zip_code, lat + 0.002, lng - 0.002, city, state)
        for zip_code, lat, lng, city, state in locations[:3]
    ]

    translations_data = [
        ("informatica_acessorios", "computers_accessories"),
        ("beleza_saude", "health_beauty"),
        ("esporte_lazer", "sports_leisure"),
        ("moveis_decoracao", "furniture_decor"),
        ("cama_mesa_banho", "bed_bath_table"),
        ("relogios_presentes", "watches_gifts"),
    ]

    products_data = [
        (
            f"prod_{i:04d}",
            translations_data[(i - 1) % len(translations_data)][0],
            40 + (i % 15),
            250 + i * 10,
            (i % 4) + 1,
            300 + i * 50,
            20 + (i % 10),
            10 + (i % 8),
            15 + (i % 10),
        )
        for i in range(1, 21)
    ]

    sellers_data = [
        (
            f"seller_{i:03d}",
            locations[(i - 1) % len(locations)][0],
            locations[(i - 1) % len(locations)][3],
            locations[(i - 1) % len(locations)][4],
        )
        for i in range(1, 11)
    ]

    customers_data = [
        (
            f"cust_{i:04d}",
            f"uniq_{(i % 25) + 1:04d}",
            locations[(i - 1) % len(locations)][0],
            locations[(i - 1) % len(locations)][3],
            locations[(i - 1) % len(locations)][4],
        )
        for i in range(1, 51)
    ]

    rng = random.Random(101)
    statuses = ["delivered", "delivered", "delivered", "delivered", "shipped", "invoiced"]
    payment_types = ["credit_card", "boleto", "voucher", "debit_card"]

    orders_data = []
    order_items_data = []
    order_payments_data = []
    order_reviews_data = []

    for i in range(1, 81):
        order_id = f"ord_{i:05d}"
        cust = customers_data[rng.randrange(len(customers_data))]
        status = statuses[rng.randrange(len(statuses))]
        purchase_dt = base_dt - timedelta(days=rng.randint(1, 20), hours=rng.randint(0, 23))
        approved_dt = purchase_dt + timedelta(hours=2)
        carrier_dt = purchase_dt + timedelta(days=2)
        delivered_dt = purchase_dt + timedelta(days=5)
        estimated_dt = purchase_dt + timedelta(days=10)

        orders_data.append(
            (
                order_id,
                cust[0],
                status,
                purchase_dt.strftime("%Y-%m-%d %H:%M:%S"),
                approved_dt.strftime("%Y-%m-%d %H:%M:%S"),
                carrier_dt.strftime("%Y-%m-%d %H:%M:%S"),
                delivered_dt.strftime("%Y-%m-%d %H:%M:%S") if status == "delivered" else None,
                estimated_dt.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )

        n_items = rng.randint(1, 3)
        order_total = 0.0
        for item_seq in range(1, n_items + 1):
            prod = products_data[rng.randrange(len(products_data))]
            seller = sellers_data[rng.randrange(len(sellers_data))]
            price = round(rng.uniform(25.0, 350.0), 2)
            freight = round(rng.uniform(10.0, 45.0), 2)
            order_total = round(order_total + price + freight, 2)
            shipping_limit = purchase_dt + timedelta(days=4)
            order_items_data.append(
                (
                    order_id,
                    item_seq,
                    prod[0],
                    seller[0],
                    shipping_limit.strftime("%Y-%m-%d %H:%M:%S"),
                    price,
                    freight,
                )
            )

        pay_type = payment_types[rng.randrange(len(payment_types))]
        installments = rng.randint(1, 6) if pay_type == "credit_card" else 1
        order_payments_data.append((order_id, 1, pay_type, installments, order_total))

        review_dt = delivered_dt + timedelta(days=1)
        answer_dt = review_dt + timedelta(hours=12)
        score = rng.choice([3, 4, 4, 5, 5, 5])
        order_reviews_data.append(
            (
                f"rev_{i:05d}",
                order_id,
                score,
                "Great product" if score >= 4 else "Okay",
                "Delivered on time and well packaged.",
                review_dt.strftime("%Y-%m-%d %H:%M:%S"),
                answer_dt.strftime("%Y-%m-%d %H:%M:%S"),
            )
        )

    schemas: dict[str, tuple[list[tuple[Any, ...]], list[tuple[str, str]]]] = {
        "customers": (
            customers_data,
            [
                ("customer_id", "string"),
                ("customer_unique_id", "string"),
                ("customer_zip_code_prefix", "string"),
                ("customer_city", "string"),
                ("customer_state", "string"),
            ],
        ),
        "geolocation": (
            geolocation_data,
            [
                ("geolocation_zip_code_prefix", "string"),
                ("geolocation_lat", "double"),
                ("geolocation_lng", "double"),
                ("geolocation_city", "string"),
                ("geolocation_state", "string"),
            ],
        ),
        "order_items": (
            order_items_data,
            [
                ("order_id", "string"),
                ("order_item_id", "int"),
                ("product_id", "string"),
                ("seller_id", "string"),
                ("shipping_limit_date", "string"),
                ("price", "double"),
                ("freight_value", "double"),
            ],
        ),
        "order_payments": (
            order_payments_data,
            [
                ("order_id", "string"),
                ("payment_sequential", "int"),
                ("payment_type", "string"),
                ("payment_installments", "int"),
                ("payment_value", "double"),
            ],
        ),
        "order_reviews": (
            order_reviews_data,
            [
                ("review_id", "string"),
                ("order_id", "string"),
                ("review_score", "int"),
                ("review_comment_title", "string"),
                ("review_comment_message", "string"),
                ("review_creation_date", "string"),
                ("review_answer_timestamp", "string"),
            ],
        ),
        "orders": (
            orders_data,
            [
                ("order_id", "string"),
                ("customer_id", "string"),
                ("order_status", "string"),
                ("order_purchase_timestamp", "string"),
                ("order_approved_at", "string"),
                ("order_delivered_carrier_date", "string"),
                ("order_delivered_customer_date", "string"),
                ("order_estimated_delivery_date", "string"),
            ],
        ),
        "product_category_name_translation": (
            translations_data,
            [
                ("product_category_name", "string"),
                ("product_category_name_english", "string"),
            ],
        ),
        "products": (
            products_data,
            [
                ("product_id", "string"),
                ("product_category_name", "string"),
                ("product_name_lenght", "int"),
                ("product_description_lenght", "int"),
                ("product_photos_qty", "int"),
                ("product_weight_g", "int"),
                ("product_length_cm", "int"),
                ("product_height_cm", "int"),
                ("product_width_cm", "int"),
            ],
        ),
        "sellers": (
            sellers_data,
            [
                ("seller_id", "string"),
                ("seller_zip_code_prefix", "string"),
                ("seller_city", "string"),
                ("seller_state", "string"),
            ],
        ),
    }
    if table_name not in schemas:
        raise KeyError(f"Unsupported mock table '{table_name}' for domain 'olist'.")
    return schemas[table_name]


def generate_mock_rows(
    domain: str, table_name: str, run_date: str
) -> tuple[list[tuple[Any, ...]], list[tuple[str, str]]]:
    """Generate deterministic mock rows and column definitions for a domain table."""
    if domain == "superstore":
        return _superstore_rows(table_name, run_date)
    if domain == "olist":
        return _olist_rows(table_name, run_date)
    raise ValueError(f"Unsupported mock domain '{domain}'. Expected 'superstore' or 'olist'.")


class MockReader:
    """Create a Spark DataFrame populated with deterministic synthetic data."""

    def __init__(
        self,
        spark: Any,
        domain: str,
        table_config: TableConfig,
        run_date: str,
    ) -> None:
        self.spark = spark
        self.domain = domain
        self.table_config = table_config
        self.run_date = run_date

    def load(self) -> Any:
        from pyspark.sql.types import (  # type: ignore[import-not-found]
            DoubleType,
            IntegerType,
            StringType,
            StructField,
            StructType,
        )

        type_map = {
            "int": IntegerType(),
            "double": DoubleType(),
            "string": StringType(),
        }

        rows, columns = generate_mock_rows(
            domain=self.domain,
            table_name=self.table_config.name,
            run_date=self.run_date,
        )
        schema = StructType(
            [StructField(name, type_map[dtype], True) for name, dtype in columns]
        )
        return self.spark.createDataFrame(rows, schema=schema)
