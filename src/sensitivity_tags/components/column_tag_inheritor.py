"""Component that inherits column-level sensitivity tags from upstream dependencies.

At definition load time, this component looks up the column schemas of its
upstream deps (from the COLUMN_SCHEMAS registry in sources.py). For each column
in this asset that shares a name with an upstream column, it copies the upstream
column's sensitivity tags. It also derives asset-level tags from the resulting
column schema (the asset inherits the max sensitivity of its columns).

Supports deep dependency chains: the COLUMN_SCHEMAS registry in sources.py
contains schemas for all levels, allowing tag propagation through N levels.
"""

from pathlib import Path

import dagster as dg

_LEVEL_RANK = {"low": 0, "medium": 1, "high": 2, "critical": 3}


class ColumnDef(dg.Model, dg.Resolvable):
    """A column in the downstream asset, defined in YAML."""

    name: str
    type: str = "string"
    description: str = ""


class ColumnTagInheritor(dg.Component, dg.Model, dg.Resolvable):
    """Asset that inherits column-level sensitivity tags from upstream columns by name match."""

    spec: dg.ResolvedAssetSpec
    columns: list[ColumnDef]

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        from sensitivity_tags.defs.defs.sources import COLUMN_SCHEMAS

        # Build a map of column_name -> sensitivity tags from all upstream deps
        upstream_column_tags: dict[str, dict[str, str]] = {}
        for dep in self.spec.deps or []:
            dep_key = dep.asset_key if isinstance(dep, dg.AssetDep) else dep
            schema = COLUMN_SCHEMAS.get(dep_key.to_user_string())
            if not schema:
                continue
            for col in schema.columns:
                sens_tags = {k: v for k, v in (col.tags or {}).items() if k.startswith("sensitivity/")}
                if sens_tags:
                    _merge_column_tags(upstream_column_tags, col.name, sens_tags)

        # Build output columns: inherit tags for matching names
        output_columns: list[dg.TableColumn] = []
        for col_def in self.columns:
            inherited = upstream_column_tags.get(col_def.name, {})
            output_columns.append(
                dg.TableColumn(
                    name=col_def.name,
                    type=col_def.type,
                    description=col_def.description,
                    tags=inherited,
                )
            )

        schema = dg.TableSchema(columns=output_columns)

        # Derive asset-level tags from the column tags
        asset_tags = _derive_asset_tags_from_columns(output_columns)
        merged_tags = {**asset_tags, **(self.spec.tags or {})}
        merged_metadata = {**(self.spec.metadata or {}), "dagster/column_schema": schema}
        spec = self.spec.replace_attributes(tags=merged_tags, metadata=merged_metadata)

        asset_name = spec.key.to_user_string().replace("/", "_")

        @dg.multi_asset(specs=[spec], name=f"col_tag_{asset_name}")
        def _asset(context: dg.AssetExecutionContext):
            sensitive_cols = {c.name: dict(c.tags) for c in output_columns if c.tags}
            context.log.info(f"Materializing {spec.key}")
            if sensitive_cols:
                context.log.info(f"Columns with inherited sensitivity: {sensitive_cols}")
            else:
                context.log.info("No sensitive columns inherited")

            return dg.MaterializeResult(
                metadata={
                    "dagster/column_schema": schema,
                    "inherited_column_tags": dg.MetadataValue.json(sensitive_cols),
                },
            )

        return dg.Definitions(assets=[_asset])


def _merge_column_tags(
    target: dict[str, dict[str, str]],
    col_name: str,
    new_tags: dict[str, str],
) -> None:
    """Merge sensitivity tags for a column, taking highest level on conflict."""
    existing = target.get(col_name, {})
    for k, v in new_tags.items():
        if k == "sensitivity/level":
            ex = existing.get(k)
            if ex is None or _LEVEL_RANK.get(v, -1) > _LEVEL_RANK.get(ex, -1):
                existing[k] = v
        else:
            existing[k] = v
    target[col_name] = existing


def _derive_asset_tags_from_columns(columns: list[dg.TableColumn]) -> dict[str, str]:
    """Promote the maximum column sensitivity to asset-level tags."""
    tags: dict[str, str] = {}
    max_rank = -1

    for col in columns:
        if not col.tags:
            continue
        if col.tags.get("sensitivity/pii") == "true":
            tags["sensitivity/pii"] = "true"
        level = col.tags.get("sensitivity/level", "")
        rank = _LEVEL_RANK.get(level, -1)
        if rank > max_rank:
            max_rank = rank
            tags["sensitivity/level"] = level
        # Propagate any regulation tags (e.g., sensitivity/regulation.hipaa)
        for k, v in col.tags.items():
            if k.startswith("sensitivity/regulation."):
                tags[k] = v

    return tags
