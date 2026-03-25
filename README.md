# Sensitivity Tag Propagation

## The Problem

Data teams need to track which assets contain sensitive data — PII, HIPAA-regulated fields, GDPR-covered columns — and ensure that sensitivity classification flows downstream automatically. When `raw_customers.email` is tagged as PII at the source, every downstream asset that includes that column should inherit that classification without manual bookkeeping.

Without automation, sensitivity tracking breaks down quickly: someone adds a new downstream table, forgets to tag it, and suddenly PII is flowing through assets that compliance tools think are clean.

## How Dagster Solves It

Dagster's **tags** and **components** make sensitivity propagation a first-class concern in your data platform:

- **Tags on assets** (`sensitivity/pii`, `sensitivity/level`, `sensitivity/regulation.gdpr`) are structured key-value metadata that travel with the asset through the Dagster UI, API, and CLI. You can filter, select, and schedule based on tags.

- **Tags on columns** (`TableColumn.tags`) bring the same capability to individual fields. A table can have 20 columns where only 3 are PII — column tags make that distinction visible.

- **Components** are reusable building blocks that generate Dagster definitions from YAML config. A component's `build_defs()` method runs at definition load time, which means it can inspect upstream asset specs, read their tags, and propagate them onto downstream assets *before anything executes*. This is compile-time tag inheritance, not runtime.

- **Tag-based selection** lets you build jobs like "materialize everything tagged `sensitivity/pii=true`" or schedules like "audit all HIPAA assets weekly" — and those selections automatically pick up new assets as they're added.

## This Demo

### Sources (`defs/sources.py`)

Four source assets — two sensitive, two clean:

| Asset | Tags | Sensitive Columns |
|---|---|---|
| `raw_customers` | PII, high, GDPR | `email`, `full_name`, `address` |
| `raw_patients` | PII, critical, HIPAA | `ssn`, `diagnosis_code` |
| `raw_products` | *(none)* | *(none)* |
| `raw_page_views` | *(none)* | *(none)* |

Column schemas are defined as module-level constants so downstream components can read them at definition time without materializing anything.

### Asset-Level Inheritance (`AssetTagInheritor`)

This component loads upstream asset specs via `context.build_defs()` at definition time, collects all `sensitivity/*` tags, and merges them onto the downstream asset. When upstreams disagree on `sensitivity/level`, the highest wins (critical > high > medium > low).

| Downstream | Deps | Result |
|---|---|---|
| `customer_orders` | `raw_customers` + `raw_patients` | critical, PII, GDPR + HIPAA |
| `customer_browsing` | `raw_customers` + `raw_page_views` | high, PII, GDPR |
| `product_analytics` | `raw_products` + `raw_page_views` | *(none)* |

### Column-Level Inheritance (`ColumnTagInheritor`)

This component matches downstream columns to upstream columns **by name**. If `email` appears in both the upstream schema and the downstream column list, the downstream `email` column inherits the upstream's sensitivity tags. The component then derives asset-level tags from the column tags — the asset inherits the maximum sensitivity across all its columns.

| Downstream | Sensitive Columns Kept | Result |
|---|---|---|
| `customer_profiles` | `email`, `full_name` | high, PII |
| `anonymized_customers` | *(none)* | *(no tags)* |
| `patient_product_usage` | `ssn` | critical, PII, HIPAA |

The key insight: `anonymized_customers` depends on `raw_customers` (a PII source), but because it only keeps `customer_id`, `signup_date`, and `email_domain` — none of which match sensitive upstream column names — it correctly inherits **zero** sensitivity tags.

## Project Structure

```
src/sensitivity_tags/
├── components/
│   ├── asset_tag_inheritor.py    # Inherits asset-level sensitivity tags from upstream specs
│   └── column_tag_inheritor.py   # Inherits column-level sensitivity tags by name match
└── defs/
    ├── asset_level_demo/
    │   └── defs.yaml             # 3 AssetTagInheritor instances
    ├── column_level_demo/
    │   └── defs.yaml             # 3 ColumnTagInheritor instances
    └── defs/
        └── sources.py            # 4 source assets with sensitivity tags + column schemas
```

## Running Locally

```bash
uv sync
uv run dg dev
```

Open http://localhost:3000 to explore the asset graph and inspect tags on each asset.
