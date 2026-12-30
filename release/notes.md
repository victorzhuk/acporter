## acporter 0.2.2

Upgrade directly from 0.2.0 to 0.2.2. The 0.2.1 tag has no published release assets.

- Fleet policy changes take effect on reload. Registry drop-ins now override individual fields without replacing the rest of a source.
- Worker startup uses one deadline. The daemon checks read-only mounts and bounds memory use for MCP requests.
- History recovery and telemetry export now bound replay and shutdown work. The board keeps cached charts visible in narrow terminals.
- Host setup quotes registration commands. If rollback cannot safely restore a file, the installer preserves concurrent edits and reports the backup path.

Finish active sessions before upgrading. Restarting the daemon expires their handles. After upgrading, use `systemctl --user reload acporter` to reload configuration without restarting the daemon.

[Verify and install the release](https://github.com/victorzhuk/acporter/blob/v0.2.2/docs/release.md)
