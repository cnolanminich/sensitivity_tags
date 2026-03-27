"""Plain asset hierarchy mirroring column_level_demo — no tag propagation.

Same dependency structure and column schemas, but downstream assets are
defined as plain Python assets with no sensitivity tag inheritance. Column
schemas are declared via dagster/column_schema metadata, but column tags
are never propagated from upstream sources. This serves as a comparison
baseline to show what the graph looks like without ColumnTagInheritor.
"""

import dagster as dg

from sensitivity_tags.defs.defs.sources import (
    CUSTOMERS_SCHEMA,
    PATIENTS_SCHEMA,
    PAGE_VIEWS_SCHEMA,
    PRODUCTS_SCHEMA,
)


def _schema(*columns: tuple[str, str]) -> dg.TableSchema:
    """Build a TableSchema with no tags on any column."""
    return dg.TableSchema(
        columns=[dg.TableColumn(name=name, type=typ) for name, typ in columns]
    )


# ── Level 1 ──────────────────────────────────────────────────────────────────

@dg.asset(
    group_name="no_propagation",
    deps=["raw_customers"],
    description="L1 — Customer profiles. email and full_name come from raw_customers but carry no sensitivity tags.",
    metadata={"dagster/column_schema": _schema(
        ("customer_id", "int"),
        ("email", "string"),
        ("full_name", "string"),
        ("signup_date", "date"),
    )},
)
def np_customer_profiles() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["raw_customers"],
    description="L1 — Anonymized customer data. Only non-sensitive columns kept.",
    metadata={"dagster/column_schema": _schema(
        ("customer_id", "int"),
        ("signup_date", "date"),
        ("email_domain", "string"),
    )},
)
def np_anonymized_customers() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["raw_patients", "raw_products"],
    description="L1 — Joins patient + product data. ssn comes from raw_patients but carries no sensitivity tags.",
    metadata={"dagster/column_schema": _schema(
        ("patient_id", "int"),
        ("ssn", "string"),
        ("product_id", "int"),
        ("name", "string"),
    )},
)
def np_patient_product_usage() -> None: ...


# ── Level 2 ──────────────────────────────────────────────────────────────────

@dg.asset(
    group_name="no_propagation",
    deps=["np_customer_profiles"],
    description="L2 — Enriched profiles. email and full_name carry no sensitivity tags despite originating from raw_customers.",
    metadata={"dagster/column_schema": _schema(
        ("email", "string"),
        ("full_name", "string"),
        ("signup_date", "date"),
        ("loyalty_tier", "string"),
    )},
)
def np_enriched_profiles() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["np_patient_product_usage"],
    description="L2 — Clinical product assignments. ssn carries no sensitivity tags despite originating from raw_patients.",
    metadata={"dagster/column_schema": _schema(
        ("ssn", "string"),
        ("product_id", "int"),
        ("treatment_flag", "boolean"),
    )},
)
def np_clinical_products() -> None: ...


# ── Level 3 ──────────────────────────────────────────────────────────────────

@dg.asset(
    group_name="no_propagation",
    deps=["np_enriched_profiles", "np_clinical_products"],
    description="L3 — Unified health view. ssn, email, full_name all present but no sensitivity tags propagated.",
    metadata={"dagster/column_schema": _schema(
        ("email", "string"),
        ("ssn", "string"),
        ("full_name", "string"),
        ("treatment_flag", "boolean"),
    )},
)
def np_customer_health_view() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["np_anonymized_customers"],
    description="L3 — Product summary from anonymized data. All columns clean.",
    metadata={"dagster/column_schema": _schema(
        ("customer_id", "int"),
        ("email_domain", "string"),
        ("purchase_count", "int"),
    )},
)
def np_clean_product_summary() -> None: ...


# ── Level 4 ──────────────────────────────────────────────────────────────────

@dg.asset(
    group_name="no_propagation",
    deps=["np_customer_health_view"],
    description="L4 — Risk assessment. ssn and email present but no sensitivity tags propagated.",
    metadata={"dagster/column_schema": _schema(
        ("ssn", "string"),
        ("email", "string"),
        ("risk_score", "float"),
    )},
)
def np_risk_assessment() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["np_clean_product_summary", "np_enriched_profiles"],
    description="L4 — Marketing segments. email from enriched_profiles but no sensitivity tags propagated.",
    metadata={"dagster/column_schema": _schema(
        ("email", "string"),
        ("email_domain", "string"),
        ("segment_id", "int"),
    )},
)
def np_marketing_segments() -> None: ...


# ── Level 5 ──────────────────────────────────────────────────────────────────

@dg.asset(
    group_name="no_propagation",
    deps=["np_risk_assessment"],
    description="L5 — Final compliance report. ssn is 5 levels from raw_patients but has no sensitivity tags.",
    metadata={"dagster/column_schema": _schema(
        ("ssn", "string"),
        ("risk_score", "float"),
        ("review_status", "string"),
    )},
)
def np_final_compliance_report() -> None: ...


@dg.asset(
    group_name="no_propagation",
    deps=["np_clean_product_summary"],
    description="L5 — Public dashboard. Clean chain throughout.",
    metadata={"dagster/column_schema": _schema(
        ("customer_id", "int"),
        ("purchase_count", "int"),
        ("trend_score", "float"),
    )},
)
def np_public_dashboard() -> None: ...
