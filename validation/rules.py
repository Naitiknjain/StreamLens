"""
Validation rules per entity (replaces Task 3's weather VALIDATION_RULES).

Rule keys
─────────
key        columns that uniquely identify a record (duplicate check)
required   must not be null
integer    must be a whole number (bools, 3.9 or "abc" are type errors)
numeric    must be a number
text       must be a string when present
non_blank  must contain non-whitespace text
formats    column -> regex the value must match
ranges     column -> {"min", "max", "min_inclusive"}
references column -> (entity, column) that must hold a *valid* matching record
"""

import re

EMAIL_PATTERN = re.compile(r"^[^@\s]+@[^@\s]+\.[^@\s]+$")

# Absolute tolerance used when comparing monetary totals (source rounds to cents).
AMOUNT_TOLERANCE = 0.05

ENTITY_RULES = {
    "products": {
        "key": ["product_id"],
        "required": ["product_id", "title", "category", "price", "discount_percentage",
                     "rating", "stock"],
        "integer": ["product_id", "stock", "minimum_order_quantity", "review_count"],
        "numeric": ["price", "discount_percentage", "rating"],
        "text": ["sku", "title", "description", "category", "brand", "availability_status"],
        "non_blank": ["title", "category"],
        "formats": {},
        "ranges": {
            "product_id": {"min": 1},
            "price": {"min": 0, "min_inclusive": False},
            "discount_percentage": {"min": 0, "max": 100},
            "rating": {"min": 0, "max": 5},
            "stock": {"min": 0},
            "minimum_order_quantity": {"min": 1},
        },
        "references": {},
    },
    "customers": {
        "key": ["customer_id"],
        "required": ["customer_id", "first_name", "last_name", "email"],
        "integer": ["customer_id", "age"],
        "numeric": ["latitude", "longitude"],
        "text": ["first_name", "last_name", "username", "email", "phone", "gender", "role",
                 "street", "city", "state", "state_code", "postal_code", "country",
                 "company_name", "department", "job_title"],
        "non_blank": ["first_name", "last_name", "email"],
        "formats": {"email": EMAIL_PATTERN},
        "ranges": {
            "customer_id": {"min": 1},
            "age": {"min": 0, "max": 120},
            "latitude": {"min": -90, "max": 90},
            "longitude": {"min": -180, "max": 180},
        },
        "references": {},
    },
    "order_items": {
        "key": ["order_id", "line_number"],
        "required": ["order_id", "line_number", "product_id", "quantity", "unit_price",
                     "discount_percentage", "line_gross", "line_net"],
        "integer": ["order_id", "line_number", "product_id", "quantity"],
        "numeric": ["unit_price", "discount_percentage", "line_gross", "line_net"],
        "text": ["product_title"],
        "non_blank": [],
        "formats": {},
        "ranges": {
            "quantity": {"min": 1},
            "unit_price": {"min": 0},
            "discount_percentage": {"min": 0, "max": 100},
            "line_gross": {"min": 0},
            "line_net": {"min": 0},
        },
        "references": {"product_id": ("products", "product_id")},
    },
    "orders": {
        "key": ["order_id"],
        "required": ["order_id", "customer_id", "total_products", "total_quantity",
                     "gross_amount", "net_amount"],
        "integer": ["order_id", "customer_id", "total_products", "total_quantity"],
        "numeric": ["gross_amount", "net_amount"],
        "text": [],
        "non_blank": [],
        "formats": {},
        "ranges": {
            "order_id": {"min": 1},
            "total_products": {"min": 1},
            "total_quantity": {"min": 1},
            "gross_amount": {"min": 0},
            "net_amount": {"min": 0},
        },
        "references": {"customer_id": ("customers", "customer_id")},
    },
}

# Parents are validated before children so references can be checked against
# the set of records that actually passed validation.
VALIDATION_ORDER = ["products", "customers", "order_items", "orders"]
