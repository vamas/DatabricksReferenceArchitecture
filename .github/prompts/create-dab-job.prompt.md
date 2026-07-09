# Create Databricks Bundle Job

Create or update a Databricks Bundle job resource.

Follow these rules:

- Define the job under `resources/jobs/`.
- Use target-aware variables.
- Do not hardcode workspace-specific paths.
- Use stable job and task names.
- Prefer notebook tasks for orchestration entry points.
- Use parameters rather than duplicated YAML.
- Consider DEV, QA, and PROD deployment impact.

The job should be suitable for deployment through Databricks Bundles.

Include a short explanation of:

- job purpose
- tasks created or changed
- required parameters
- environment-specific assumptions
- validation command