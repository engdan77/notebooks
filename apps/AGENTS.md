# Agent notes for `apps/`

## Health dashboard architecture

- `daniels_health.py` is the interactive Marimo/WASM notebook. The Pages build keeps its export as `daniels_health_desktop.html`.
- The published `daniels_health.html` is a small user-agent router: phones go to `daniels_health_mobile.html`; desktop browsers go to the interactive export.
- The mobile page (`daniels_health_mobile.html` + `daniels_health_mobile.js`) is plain HTML/CSS/JavaScript. It renders the selectable charts as SVG and does not start Pyodide or load Parquet in the browser.
- `scripts/generate_mobile_health_data.py` reads the source Parquet files and writes compact, precomputed chart data to `_site/apps/daniels_health_mobile.json` during the Pages build. It projects only the columns/metrics used by the mobile charts and reduces walking and gym data before serialization.
- Source datasets: `apps/public/all_health_garmin.parquet`, `apps/public/apple_health.parquet`, and `apps/public/jefit_health.parquet`.

## Updating data or charts

- The Parquet files in `apps/public/` are the source of truth for the mobile page. Updating them in a local checkout and committing/pushing them to `main` triggers the Pages workflow, which regenerates the JSON automatically.
- Changes made only inside a hosted browser/WASM session do not update the repository or the deployed mobile JSON. Publish changed source Parquet files through GitHub.
- When changing chart inputs or calculations, update the generator and/or mobile renderer as well as the notebook where applicable. Keep the JSON producer (`generate_mobile_health_data.py`) and consumer (`daniels_health_mobile.js`) schema in sync; bump `schemaVersion` if making an incompatible schema change.
- The mobile viewer currently offers the timeline, activity counts, pulse zones/tempo, distance/frequency charts, blood pressure, weight/body-fat, and gym 1RM charts. Its date range, interval, and activity controls filter the precomputed records client-side.
- Keep generated output under `_site/`; do not edit or commit generated HTML/JSON as source.

## Build and verification

From the repository root:

```sh
uv run .github/scripts/build.py --output-dir /tmp/notebooks-site
```

The build exports Marimo apps, runs the mobile data generator, and creates the router/mobile assets. The GitHub Pages workflow also asserts that the router, desktop export, mobile HTML/JavaScript, and non-empty mobile JSON exist before deployment.

For a local browser smoke test, serve `/tmp/notebooks-site` over HTTP and open `apps/daniels_health.html`:

- With an iPhone/iPad user agent, it should route to `apps/daniels_health_mobile.html`; the mobile page should request its JavaScript and JSON, not WASM or the Parquet files.
- With a desktop user agent, it should route to `apps/daniels_health_desktop.html`; check that the Marimo date/interval controls and chart interactions still work.

Recent generator output was about 253 KB for the current source data; this varies with dataset contents. The latest iPhone Safari Memory Timeline showed about 63.83 MB current page memory and 112.56 MB maximum, versus roughly 1.45 GB before switching the mobile view away from WASM. Treat those measurements as observations, not memory guarantees.
