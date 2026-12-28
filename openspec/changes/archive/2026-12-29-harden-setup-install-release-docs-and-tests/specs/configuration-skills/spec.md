# Spec Delta

## ADDED Requirements

### Requirement: Public skill sanitization and schema documentation sync

Bundled skills, `README.md`, and `docs/` SHALL contain no hardcoded personal workstation paths and SHALL accurately document `conf.d/*.toml`, `--drop-in-dir`, `acporter reload`, `[limits]`, `[budgets]`, `[controllers]` (`droid`, `tern`, `zcode`), `[backends.omp-mesh]`, `[sources.<name>.{disabled,read_only}]`, `fallback_on`, fleet `mesh`/`mesh_scope`, and full MCP tool sets.

#### Scenario: No personal paths in bundled skill

- **WHEN** an operator inspects `skills/acporter-configure/SKILL.md`
- **THEN** placeholder paths (`<fx-worker-path>`, `<roles-dir>/...`) appear instead of `/home/zhuk/...`

#### Scenario: Documentation matches implemented config and CLI

- **WHEN** an operator follows `skills/acporter-configure/references/config-schema.md`, `docs/{agents,live-board,native-telemetry,skills,host-registration}.md`, or `README.md`
- **THEN** every documented table, flag, controller name, reload path, and MCP tool count matches current source code and `acporter help`
