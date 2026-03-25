"""Source assets — some sensitive, some not.

Sensitivity is declared at the point of origin using `sensitivity/*` tags
and column-level `TableColumn.tags`. Downstream components inherit these.

Column schemas are defined as module-level constants so that downstream
components can import them at definition time for tag inheritance.
"""

import dagster as dg


# ── Column schemas (importable by downstream components) ─────────────────────

CUSTOMERS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("customer_id", type="int"),
        dg.TableColumn(
            "email",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
        dg.TableColumn(
            "full_name",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
        dg.TableColumn(
            "address",
            type="string",
            tags={
                "sensitivity/pii": "true",
                "sensitivity/level": "high",
                "sensitivity/regulation.gdpr": "true",
            },
        ),
        dg.TableColumn("signup_date", type="date"),
    ]
)

PATIENTS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("patient_id", type="int"),
        dg.TableColumn(
            "ssn",
            type="string",
            tags={
                "sensitivity/pii": "true",
                "sensitivity/level": "critical",
                "sensitivity/regulation.hipaa": "true",
            },
        ),
        dg.TableColumn(
            "diagnosis_code",
            type="string",
            tags={
                "sensitivity/level": "critical",
                "sensitivity/regulation.hipaa": "true",
            },
        ),
        dg.TableColumn("admission_date", type="date"),
    ]
)

PRODUCTS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("product_id", type="int"),
        dg.TableColumn("name", type="string"),
        dg.TableColumn("category", type="string"),
        dg.TableColumn("price", type="float"),
    ]
)

PAGE_VIEWS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("event_id", type="int"),
        dg.TableColumn("page_url", type="string"),
        dg.TableColumn("timestamp", type="datetime"),
        dg.TableColumn("session_id", type="string"),
    ]
)

# Registry: asset key string -> TableSchema, for downstream components
COLUMN_SCHEMAS: dict[str, dg.TableSchema] = {
    "raw_customers": CUSTOMERS_SCHEMA,
    "raw_patients": PATIENTS_SCHEMA,
    "raw_products": PRODUCTS_SCHEMA,
    "raw_page_views": PAGE_VIEWS_SCHEMA,
}


# ── Sensitive source assets ──────────────────────────────────────────────────

@dg.asset(
    group_name="sources",
    tags={
        "sensitivity/pii": "true",
        "sensitivity/level": "high",
        "sensitivity/regulation.gdpr": "true",
    },
)
def raw_customers() -> dg.MaterializeResult:
    """Customer records with names, emails, and addresses."""
    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(1500),
            "dagster/column_schema": CUSTOMERS_SCHEMA,
        },
    )


@dg.asset(
    group_name="sources",
    tags={
        "sensitivity/pii": "true",
        "sensitivity/level": "critical",
        "sensitivity/regulation.hipaa": "true",
    },
)
def raw_patients() -> dg.MaterializeResult:
    """Patient health records — HIPAA regulated."""
    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(800),
            "dagster/column_schema": PATIENTS_SCHEMA,
        },
    )


# ── Non-sensitive source assets ──────────────────────────────────────────────

@dg.asset(group_name="sources")
def raw_products() -> dg.MaterializeResult:
    """Product catalog — no sensitive data."""
    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(5000),
            "dagster/column_schema": PRODUCTS_SCHEMA,
        },
    )


@dg.asset(group_name="sources")
def raw_page_views() -> dg.MaterializeResult:
    """Anonymous page view events — no sensitive data."""
    return dg.MaterializeResult(
        metadata={
            "row_count": dg.MetadataValue.int(100000),
            "dagster/column_schema": PAGE_VIEWS_SCHEMA,
        },
    )
