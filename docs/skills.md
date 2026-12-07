# Skills

Both skills ship in the source checkout. The release binary, systemd user unit, and release installer do not install skills. `make install` does not install them either.

## Use from a checkout

Open the relevant `SKILL.md` in the checkout and follow it there. No skill installation is required.

| Skill | Use it to |
| --- | --- |
| [acporter-configure](../skills/acporter-configure/SKILL.md) | Validate registry and fleet changes before applying them. The procedure requires operator approval, private backups, and verification after restart. It includes recovery if the rollout fails. |
| [acporter-analyze](../skills/acporter-analyze/SKILL.md) | Investigate latency, session lifecycle, and telemetry gaps from read-only evidence. The procedure does not change configuration or drive sessions. |

## Check a registry offline

Run `acporter config check` to validate the user registry. If the registry is absent, the check uses packaged defaults. To validate a candidate instead, run:

```sh
acporter --json config check --file ./candidate.toml
```

The check does not contact the daemon or read telemetry. It rejects an oversized catalog or an unusable OTLP endpoint before restart. It reports the catalog, fleet counts, telemetry export mode, and executable warnings. Review the warnings even when validation succeeds. Executable checks use the calling process's `PATH`, not the daemon's. A successful check does not verify that a binding can launch.

## Install for host discovery (optional)

For omp project discovery, copy or symlink each whole skill directory from the checkout into the project where omp should discover it:

| Directory in the acporter checkout | Destination relative to the omp project root |
| --- | --- |
| `skills/acporter-configure/` | `.agents/skills/acporter-configure/` |
| `skills/acporter-analyze/` | `.agents/skills/acporter-analyze/` |

Create `.agents/skills/` if needed. Leave any existing destination in place until you decide how to update it. Keep each `references/` directory next to its `SKILL.md`. If you symlink, use the absolute path to the skill directory and keep the checkout at that path. Follow links to repository docs from the original checkout.

For another host, confirm its skill discovery directory before copying or linking. Host registration and skill discovery are separate.
