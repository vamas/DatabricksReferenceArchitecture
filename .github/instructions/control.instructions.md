---
applyTo: "**/*control*.*,**/*BI_Control*.*,docs/**/*.md"
---

# Control (BI_Control) Instructions

Control is the metadata and control layer for orchestration.

**Storage**: Delta tables in the `control` schema of environment-bound Unity Catalog (e.g., `{catalog}.control.*`)

**Access**: Use `NB_BI_BIControlConnector` notebook located in `./notebooks/control/`

It is responsible for:

- application/entity grouping
- active/inactive entity selection
- load context generation (via `connector.get_load_context()` and `connector.get_load_groups()`)
- source/target metadata
- watermarks (via `connector.write_watermark()`)
- runtime logging
- load status
- entity hierarchy

**Key Delta Tables**:
- `meta_EntityHierarchy`: Node hierarchy (Application → LoadEntity → StagingPhase)
- `meta_Parameters`: Configuration with inheritance
- `meta_IngestionTableMapping`, `meta_IngestionColumnMapping`: Schema metadata
- `state_EntityHierarchyWatermarks`: High-water marks
- `state_ExecutionLogs`: Execution history

Do not bypass BI_Control for orchestration decisions.

Do not query BI_Control Delta tables directly in business notebooks. Use the connector.

When adding entity-load behavior, consider whether metadata changes are required.

When changing runtime context shape, update documentation and tests.

Do not assume all entities use the same load pattern.

Keep a clean API boundary between orchestration notebooks and BI_Control.