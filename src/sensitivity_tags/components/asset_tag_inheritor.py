"""Component that inherits asset-level sensitivity tags from upstream dependencies.

At definition load time, this component inspects its upstream deps' asset
specs (discovered via the component tree) and merges any `sensitivity/*` tags
onto its own asset spec. If multiple upstreams disagree on sensitivity/level,
the highest level wins (critical > high > medium > low).

No hardcoded imports or registries required — the component walks the defs
tree to find and build definitions for each upstream dependency.
"""

from pathlib import Path

import yaml

import dagster as dg

_LEVEL_RANK = {"low": 0, "medium": 1, "high": 2, "critical": 3}


def _find_defs_paths_for_keys(
    defs_root: Path,
    dep_keys: set[str],
    own_path: Path,
) -> set[Path]:
    """Scan defs.yaml files to find which defs paths define the given asset keys."""
    paths: set[Path] = set()
    for yaml_path in defs_root.rglob("defs.yaml"):
        if yaml_path.parent == own_path:
            continue
        try:
            docs = list(yaml.safe_load_all(yaml_path.read_text()))
        except Exception:
            continue
        for doc in docs:
            if not isinstance(doc, dict):
                continue
            key = (doc.get("attributes") or {}).get("spec", {}).get("key")
            if key and key in dep_keys:
                paths.add(yaml_path.parent)
    # Also include .py files directly under defs root (sources, etc.)
    for py_path in defs_root.rglob("*.py"):
        if py_path.name.startswith("_"):
            continue
        paths.add(py_path)
    return paths


class AssetTagInheritor(dg.Component, dg.Model, dg.Resolvable):
    """Asset that auto-inherits sensitivity/* tags from its upstream dependencies."""

    spec: dg.ResolvedAssetSpec

    def build_defs(self, context: dg.ComponentLoadContext) -> dg.Definitions:
        # Determine which dep keys we need to resolve
        dep_keys = set()
        for dep in self.spec.deps or []:
            dep_key = dep.asset_key if isinstance(dep, dg.AssetDep) else dep
            dep_keys.add(dep_key.to_user_string())

        # Find defs paths that define our deps (excluding our own path)
        defs_root = context.defs_module_path
        own_path = context.path
        upstream_paths = _find_defs_paths_for_keys(defs_root, dep_keys, own_path)

        # Build defs from each discovered path (tree caches results).
        # Only collect specs matching our dep keys, and prefer specs with
        # more tags to avoid untagged dependency stubs overwriting tagged ones.
        dep_asset_keys = set()
        for dep in self.spec.deps or []:
            dep_asset_keys.add(
                dep.asset_key if isinstance(dep, dg.AssetDep) else dep
            )

        upstream_specs: dict[dg.AssetKey, dg.AssetSpec] = {}
        for p in upstream_paths:
            rel = p.relative_to(defs_root)
            try:
                built = context.build_defs(rel)
            except Exception:
                continue
            for s in built.get_all_asset_specs():
                if s.key not in dep_asset_keys:
                    continue
                existing = upstream_specs.get(s.key)
                if existing is None or len(s.tags or {}) > len(existing.tags or {}):
                    upstream_specs[s.key] = s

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
