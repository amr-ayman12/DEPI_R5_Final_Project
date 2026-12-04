# Live link for the dashboard (Streamlit Community Cloud)

The dashboard (`dashboard/app.py`) runs in two modes:

| Mode | When | Data |
|---|---|---|
| **postgres** | local Docker stack (default) | live PostgreSQL warehouse, refreshes every 60 s |
| **snapshot** | PostgreSQL not reachable (e.g. Streamlit Cloud) | Parquet export in `dashboard/snapshot/`, queried with DuckDB |

The same SQL runs in both modes, so every page, chart and filter behaves the same.
The footer shows which mode is active (`warehouse snapshot of YYYY-MM-DD · read-only demo`).
`DASHBOARD_DATA=postgres|snapshot` forces a mode.

## Deploy (one time)

1. Sign in at <https://share.streamlit.io> with the GitHub account that can see `amr-ayman12/DEPI_R5_Final_Project`.
2. **Create app** → *Deploy a public app from GitHub*.
3. Repository `amr-ayman12/DEPI_R5_Final_Project`, branch `main`, main file path `dashboard/app.py`.
4. Optional: choose an app URL (e.g. `depi-customer-feedback`).
5. **Advanced settings → Python version 3.12** (the pinned numpy 1.26 has no wheels for 3.13).
6. **Deploy**. First build takes a few minutes; dependencies come from `dashboard/requirements.txt`.

Private repo: the app can still be deployed; under the app's **Settings → Sharing** you can
restrict viewers to specific e-mail addresses, otherwise anyone with the link can open it.

## Refresh the snapshot after a new pipeline run

```powershell
docker compose exec dashboard python /opt/project/dashboard/export_snapshot.py /tmp/snapshot
docker compose cp dashboard:/tmp/snapshot/. dashboard/snapshot/
git add dashboard/snapshot; git commit -m "Refresh dashboard snapshot"; git push
```

Streamlit Cloud redeploys automatically after the push.
