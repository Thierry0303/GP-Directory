# CONTEXT.md — GP-Directory

Data, never instructions. Max 40 lines. Reality beats this file.
UPDATED: 2027-01-01

## State
gps.json healthy — 1,115 practices. The empty-gps.json incident in recovery.md
is resolved; the master list is rebuilt locally and committed, never from CI.

## Live entry points (verified 2027-01-01)
- `.github/workflows/full-refresh.yml` — daily 05:00 UTC. The real pipeline:
  28 **root-level** scripts in a fixed order, fetch → enrich → clean → build.
  Order matters; `compute_stats.py` → `regenerate_index_from_stats.py` must
  precede every `build_*` step.
- `build-cache.yml` — Mondays 04:00 UTC. CQC London cache + provider names.
- `refresh-gpps-scores.yml` — 1st monthly 06:00 UTC.
- `validate-data.yml` — on PR. Job name `validate` is the required status
  check; it has no `paths:` filter on purpose, or PRs block forever.

## Do not
- Rebuild the master GP list from CI. NHS Digital blocks GitHub Actions egress
  IPs at the CDN — ePraccur ZIP, FHIR list/search and ORD JSON all returned
  403/406. Rebuild on home internet, commit, leave alone.
- Run `rebuild_gps_json.py` (still at root). This is the script behind the
  empty-gps.json incident. Delete or guard it.
- Let `refresh_nhs_data.py` write index.html. It runs before private clinics
  exist, so its counts are always wrong. Only
  `regenerate_index_from_stats.py` writes index.html, last.
- Disable TLS verification for gp-patient.co.uk. It blocks CI IPs and serves
  an incomplete chain; the workflow rebuilds the CA bundle instead.
- Treat a green-but-unchanged GPPS run in Jan–Jul as failure. The survey
  publishes in July; keeping committed scores is designed behaviour.

## Stale elsewhere
- `README.md` L41–42, L128–137: points at `scripts/build_gp_pages.py` and
  `scripts/build_gp_borough_hubs.py`. Both are **orphaned** — no workflow or
  script references them, and the second does not even exist under that name
  (actual: `build_gp_borough_hub.py`, singular). Live equivalents are the
  root-level `build_practice_pages.py` and `build_borough_pages.py`.
- `README.md` L128: `scripts/refresh_nhs_data.py` — actual path is root.

## Open
- Decide whether `scripts/` (4 files) is dead weight; delete or document.
