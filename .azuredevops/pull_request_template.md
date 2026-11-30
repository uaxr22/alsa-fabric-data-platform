## What & why
<!-- Link the work item: AB#1234 -->

## Type
- [ ] New source / entity (config only)   - [ ] Transformation   - [ ] DQ rule   - [ ] Fabric item   - [ ] Infra

## Checklist
- [ ] Unit tests added/updated and `make test` passes locally
- [ ] DQ rules added for any new silver columns (config/dq/silver_rules.yml)
- [ ] Reconciliation impact considered (new measures/control totals?)
- [ ] Lineage / docs updated (docs/02-data-model.md, data dictionary)
- [ ] No secrets, no real/OFFICIAL-SENSITIVE data in fixtures
- [ ] Backwards compatible for Direct Lake semantic model (no column renames without migration note)
