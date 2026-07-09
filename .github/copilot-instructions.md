
---

## 2. `.github/copilot-instructions.md`

This is the main Copilot instruction file.

```md
# GitHub Copilot Instructions

This is a Databricks data engineering repository.

**Key Architecture Notes**:
- **BI_Control metadata** is stored in Delta tables in the `control` schema of Unity Catalog (not Azure SQL)
- Access BI_Control via `NB_BI_BIControlConnector` notebook using `%run`
- All code is environment-agnostic (DEV/QA/PROD use same notebooks with different configurations)

Follow the project architecture documented in:

- `AGENTS.md`
- `docs/architecture.md`
- `docs/orchestration.md`
- `docs/deployment.md`
- `docs/coding-standards.md`

## Primary Goal

Generate production-quality Databricks data engineering code that is:

- source-control friendly
- environment agnostic
- metadata driven
- testable where practical
- secure by default
- suitable for Databricks Asset Bundles / Declarative Automation Bundles

## Do Not Do These Things

Do not hardcode DEV, QA, or PROD catalog names in reusable code.

Do not hardcode workspace paths.

Do not duplicate bootstrap code in every notebook folder.

Do not store secrets in code.

Do not create large Databricks widget defaults.

Do not place business logic in orchestration notebooks unless explicitly required.

Do not bypass BI_Control metadata when the task relates to entity loading, grouping, watermarks, or orchestration.

Do not query BI_Control Delta tables directly in business notebooks. Use the `NB_BI_BIControlConnector` notebook.

## Preferred Patterns

Use thin notebooks and shared Python modules.

Use structured JSON notebook results.

Use Databricks Bundle variables and target overrides for environment-specific configuration.

Use Unity Catalog fully qualified names.

Use the `NB_BI_BIControlConnector` notebook (via `%run`) to access BI_Control metadata stored in Delta tables.

Use idempotent deployment resources.

Use explicit error handling and logging around entity execution.

Use small PR-sized changes.

## Expected Output Style

When proposing code changes, include:

1. Files changed.
2. Reason for each change.
3. Validation or test steps.
4. Databricks deployment impact.
5. Risks or assumptions.