# Chaos run results

One folder per run: `<UTC start>-<scenario>-<set>-r<N>`. Each set runs every
scenario 3 times (`scripts/chaos-suite.sh --set <set>`); `suite-<set>-*.log` is
the suite's own log.

Committed per run: `analysis.json` (what the tables are built from),
`meta.json` (settings, target, git commit and the image revision running in the
cluster), `alerts.json`, `burn.json`, `k8s-events.txt`, `pods-*.txt`,
`load.env.json`, `fault.log`.

Raw files (pod logs, per-request load events, Prometheus query results, port
forward logs) are in one archive per batch of sets (`raw-*.tar.xz`):

    for a in results/chaos/raw-*.tar.xz; do tar -xJf "$a" -C results/chaos; done

Rebuild a table from the saved analyses:

    python3 scripts/chaos_analyze.py table results/chaos/*-kill-follower-*-r[123]

`disk-final-*.log` is free disk space on the host and in the k3d node,
sampled every 60s during the final set by a separate sampler (the suite
itself does not record disk space). `docs/results.md` maps it to the runs.
