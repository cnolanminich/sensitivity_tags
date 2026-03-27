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

# ── Intermediate column schemas (for deep column-level chains) ───────────────
# These represent the output schemas of component-generated assets at each level.
# Column tags are pre-computed to match what ColumnTagInheritor would inherit,
# enabling downstream components to look them up.

# Level 1: customer_profiles inherits email, full_name tags from raw_customers
CUSTOMER_PROFILES_SCHEMA = dg.TableSchema(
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
        dg.TableColumn("signup_date", type="date"),
    ]
)

# Level 1: anonymized_customers keeps only non-sensitive columns
ANONYMIZED_CUSTOMERS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("customer_id", type="int"),
        dg.TableColumn("signup_date", type="date"),
        dg.TableColumn("email_domain", type="string"),
    ]
)

# Level 1: patient_product_usage inherits ssn tags from raw_patients
PATIENT_PRODUCT_USAGE_SCHEMA = dg.TableSchema(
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
        dg.TableColumn("product_id", type="int"),
        dg.TableColumn("name", type="string"),
    ]
)

# Level 2: enriched_profiles inherits email, full_name from customer_profiles
ENRICHED_PROFILES_SCHEMA = dg.TableSchema(
    columns=[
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
        dg.TableColumn("signup_date", type="date"),
        dg.TableColumn("loyalty_tier", type="string"),
    ]
)

# Level 2: clinical_products inherits ssn from patient_product_usage
CLINICAL_PRODUCTS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "ssn",
            type="string",
            tags={
                "sensitivity/pii": "true",
                "sensitivity/level": "critical",
                "sensitivity/regulation.hipaa": "true",
            },
        ),
        dg.TableColumn("product_id", type="int"),
        dg.TableColumn("treatment_flag", type="boolean"),
    ]
)

# Level 3: customer_health_view merges enriched_profiles + clinical_products
CUSTOMER_HEALTH_VIEW_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "email",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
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
            "full_name",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
        dg.TableColumn("treatment_flag", type="boolean"),
    ]
)

# Level 3: clean_product_summary from anonymized_customers (stays clean)
CLEAN_PRODUCT_SUMMARY_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("customer_id", type="int"),
        dg.TableColumn("email_domain", type="string"),
        dg.TableColumn("purchase_count", type="int"),
    ]
)

# Level 4: risk_assessment from customer_health_view
RISK_ASSESSMENT_SCHEMA = dg.TableSchema(
    columns=[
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
            "email",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
        dg.TableColumn("risk_score", type="float"),
    ]
)

# Level 4: marketing_segments from clean_product_summary + enriched_profiles
MARKETING_SEGMENTS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "email",
            type="string",
            tags={"sensitivity/pii": "true", "sensitivity/level": "high"},
        ),
        dg.TableColumn("email_domain", type="string"),
        dg.TableColumn("segment_id", type="int"),
    ]
)

# Level 5: final_compliance_report from risk_assessment
FINAL_COMPLIANCE_REPORT_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "ssn",
            type="string",
            tags={
                "sensitivity/pii": "true",
                "sensitivity/level": "critical",
                "sensitivity/regulation.hipaa": "true",
            },
        ),
        dg.TableColumn("risk_score", type="float"),
        dg.TableColumn("review_status", type="string"),
    ]
)

# Level 5: public_dashboard from clean_product_summary (stays clean)
PUBLIC_DASHBOARD_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("customer_id", type="int"),
        dg.TableColumn("purchase_count", type="int"),
        dg.TableColumn("trend_score", type="float"),
    ]
)


# Registry: asset key string -> TableSchema, for downstream components
COLUMN_SCHEMAS: dict[str, dg.TableSchema] = {
    # Sources
    "raw_customers": CUSTOMERS_SCHEMA,
    "raw_patients": PATIENTS_SCHEMA,
    "raw_products": PRODUCTS_SCHEMA,
    "raw_page_views": PAGE_VIEWS_SCHEMA,
    # Level 1
    "customer_profiles": CUSTOMER_PROFILES_SCHEMA,
    "anonymized_customers": ANONYMIZED_CUSTOMERS_SCHEMA,
    "patient_product_usage": PATIENT_PRODUCT_USAGE_SCHEMA,
    # Level 2
    "enriched_profiles": ENRICHED_PROFILES_SCHEMA,
    "clinical_products": CLINICAL_PRODUCTS_SCHEMA,
    # Level 3
    "customer_health_view": CUSTOMER_HEALTH_VIEW_SCHEMA,
    "clean_product_summary": CLEAN_PRODUCT_SUMMARY_SCHEMA,
    # Level 4
    "risk_assessment": RISK_ASSESSMENT_SCHEMA,
    "marketing_segments": MARKETING_SEGMENTS_SCHEMA,
    # Level 5
    "final_compliance_report": FINAL_COMPLIANCE_REPORT_SCHEMA,
    "public_dashboard": PUBLIC_DASHBOARD_SCHEMA,
}


# ── Sensitive source assets ──────────────────────────────────────────────────

@dg.asset(
    group_name="sources",
    tags={
        "sensitivity/pii": "true",
        "sensitivity/level": "high",
        "sensitivity/regulation.gdpr": "true",
    },
    metadata={"dagster/column_schema": CUSTOMERS_SCHEMA},
)
def raw_customers() -> dg.MaterializeResult:
    """Customer records with names, emails, and addresses."""
    return dg.MaterializeResult(
        metadata={"row_count": dg.MetadataValue.int(1500)},
    )


@dg.asset(
    group_name="sources",
    tags={
        "sensitivity/pii": "true",
        "sensitivity/level": "critical",
        "sensitivity/regulation.hipaa": "true",
    },
    metadata={"dagster/column_schema": PATIENTS_SCHEMA},
)
def raw_patients() -> dg.MaterializeResult:
    """Patient health records — HIPAA regulated."""
    return dg.MaterializeResult(
        metadata={"row_count": dg.MetadataValue.int(800)},
    )


# ── Non-sensitive source assets ──────────────────────────────────────────────

@dg.asset(
    group_name="sources",
    metadata={"dagster/column_schema": PRODUCTS_SCHEMA},
)
def raw_products() -> dg.MaterializeResult:
    """Product catalog — no sensitive data."""
    return dg.MaterializeResult(
        metadata={"row_count": dg.MetadataValue.int(5000)},
    )


@dg.asset(
    group_name="sources",
    metadata={"dagster/column_schema": PAGE_VIEWS_SCHEMA},
)
def raw_page_views() -> dg.MaterializeResult:
    """Anonymous page view events — no sensitive data."""
    return dg.MaterializeResult(
        metadata={"row_count": dg.MetadataValue.int(100000)},
    )


# ── Asset-level sensitivity tag registry (for deep asset-level chains) ───────
# Pre-computed inherited tags for each asset, enabling AssetTagInheritor to
# look up any upstream asset's sensitivity tags regardless of depth.

_SENSITIVE_HIGH_GDPR: dict[str, str] = {
    "sensitivity/pii": "true",
    "sensitivity/level": "high",
    "sensitivity/regulation.gdpr": "true",
}

_SENSITIVE_CRITICAL_HIPAA_GDPR: dict[str, str] = {
    "sensitivity/pii": "true",
    "sensitivity/level": "critical",
    "sensitivity/regulation.hipaa": "true",
    "sensitivity/regulation.gdpr": "true",
}

_CLEAN: dict[str, str] = {}

ASSET_TAGS: dict[str, dict[str, str]] = {
    # Sources
    "raw_customers": _SENSITIVE_HIGH_GDPR,
    "raw_patients": {
        "sensitivity/pii": "true",
        "sensitivity/level": "critical",
        "sensitivity/regulation.hipaa": "true",
    },
    "raw_products": _CLEAN,
    "raw_page_views": _CLEAN,
    # Asset-level L1
    "customer_orders": _SENSITIVE_CRITICAL_HIPAA_GDPR,   # raw_customers + raw_patients
    "product_analytics": _CLEAN,                          # raw_products + raw_page_views
    "customer_browsing": _SENSITIVE_HIGH_GDPR,            # raw_customers + raw_page_views
    # Asset-level L2
    "customer_health_profile": _SENSITIVE_CRITICAL_HIPAA_GDPR,  # customer_orders
    "enriched_browsing": _SENSITIVE_HIGH_GDPR,                   # customer_browsing + product_analytics
    # Asset-level L3
    "customer_risk_score": _SENSITIVE_CRITICAL_HIPAA_GDPR,  # customer_health_profile + enriched_browsing
    "product_trends": _CLEAN,                                # product_analytics
    # Asset-level L4
    "compliance_report": _SENSITIVE_CRITICAL_HIPAA_GDPR,  # customer_risk_score
    "targeted_offers": _SENSITIVE_HIGH_GDPR,               # product_trends + enriched_browsing
    # Asset-level L5
    "executive_dashboard": _SENSITIVE_CRITICAL_HIPAA_GDPR,  # compliance_report + targeted_offers
    "public_product_metrics": _CLEAN,                        # product_trends
}
