# Temporary operations code

Put all new incident repairs, historical backfills, migration tools and temporary
operations scripts in `betalens-skills-public/betalens-maintenance/scripts/`.
Use its `SKILL.md` and runner for maintained entry points. Keep private task
inputs, source archives and execution receipts outside source repositories.

This business repository owns normal dataflow, validation and execution
contracts. Do not import the maintenance skill from business code. When a
repair needs a general contract fix, keep the general fix here and the
incident-specific orchestration in the skills repository.
