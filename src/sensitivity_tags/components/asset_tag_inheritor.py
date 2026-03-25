"""Component that inherits asset-level sensitivity tags from upstream dependencies.

At definition load time, this component resolves its upstream deps, collects
any `sensitivity/*` tags from those upstream asset specs, and merges them onto
its own asset spec. If multiple upstreams disagree on sensitivity/level, the
highest level wins (critical > high > medium > low).
"""

from pathlib import Path

import dagster as dg

_LEVEL_RANK = {"low": 0, "medium": 1, "high": 2, "critical": 3}


class AssetTagInheritor(dg.Component, dg.Model, dg.Resolvable):
    """Asset that auto-inherits sensitivity/* tags from its upstream dependencies."""

    spec: dg.ResolvedAssetSpec
    sources_path: str = "defs/sources.py"

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Load the upstream source definitions so we can read their tags
        source_defs = context.build_defs(Path(self.sources_path))
        upstream_specs = {s.key: s for s in source_defs.get_all_asset_specs()}

        inherited_tags = _collect_sensitivity_tags(self.spec, upstream_specs)

        # Merge: tags declared on this spec take precedence
        merged_tags = {**inherited_tags, **(self.spec.tags or {})}
        spec = self.spec.replace_attributes(tags=merged_tags)

        asset_name = spec.key.to_user_string().replace("/", "_")

        @dg.multi_asset(specs=[spec], name=f"asset_tag_{asset_name}")
        def _asset(context: dg.AssetExecutionContext):
            context.log.info(f"Materializing {spec.key}")
            if inherited_tags:
                context.log.info(f"Inherited sensitivity tags: {inherited_tags}")

        return dg.Definitions(assets=[_asset])


def _collect_sensitivity_tags(
    spec: dg.AssetSpec,
    upstream_specs: dict[dg.AssetKey, dg.AssetSpec],
) -> dict[str, str]:
    """Merge sensitivity/* tags from all upstream deps, taking the highest level."""
    tags: dict[str, str] = {}

    for dep in spec.deps or []:
        dep_key = dep.asset_key if isinstance(dep, dg.AssetDep) else dep
        upstream = upstream_specs.get(dep_key)
        if not upstream or not upstream.tags:
            continue
        for k, v in upstream.tags.items():
            if not k.startswith("sensitivity/"):
                continue
            if k == "sensitivity/level":
                existing = tags.get(k)
                if existing is None or _LEVEL_RANK.get(v, -1) > _LEVEL_RANK.get(existing, -1):
                    tags[k] = v
            else:
                tags[k] = v

    return tags
