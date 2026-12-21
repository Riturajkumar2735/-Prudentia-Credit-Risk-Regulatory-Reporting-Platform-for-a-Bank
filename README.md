# Prudentia

Educational credit-risk, loan-loss provisioning, ESG and regulatory-style reporting prototype for a **hypothetical** bank, built on public Lending Club loan records. It is a portfolio project, not a real bank's loan book, an official regulatory submission or a production lending system.

The full specification is in `Prudentia_Replit_Build_Guide.md`; agent working rules are in `replit.md`. Current progress, with evidence, is in `docs/build_status.md`.

## Implementation status

Part 0 (repository and environment) is implemented. Part 1 BA deliverables (BRD, FSD, process flows, 40-story backlog, Azure import file, traceability, decision log) are drafted and awaiting owner review and Azure Boards import. Part 2 is implemented: the real Lending Club accepted-loans file (2,260,668 loans, CC0) is loaded into a PostgreSQL star schema with an audit trail, rejected-row accounting and passing DQ/reconciliation checks (awaiting owner review). Part 3 is implemented: SQL views classify every loan into a versioned, owner-approved risk bucket, flag a status-based NPL proxy (Late 31-120 + Default) and calculate illustrative (not IFRS 9) provisions on outstanding principal, with 16 passing reconciliation checks (`docs/risk_report.md`, awaiting owner review). Part 4 is implemented: an illustrative climate overlay maps loan purposes to sector proxies with owner-approved US EPA spend-based factors, reporting mapped coverage (9.49% of exposure), high-emission share and gaps; financed emissions are deliberately Unavailable because the factor units are incompatible with loan exposure (`docs/esg_methodology.md`, awaiting owner review). No reporting features exist yet. See `docs/build_status.md` and `docs/resume_alignment.csv`.

## Stack (actual versions)

| Component | Version |
|---|---|
| Python | 3.11.14 |
| PostgreSQL (Replit managed, development) | 16.10 |
| psycopg | 3.3.9 |
| pytest | 9.2.0 |

Planned per guide (not yet installed/used): pandas, Pandera, Power BI Desktop (owner, Windows), Azure DevOps Boards (owner).

## Setup on Replit

1. Python dependencies are declared in `pyproject.toml` and installed via the Replit package manager.
2. The development database connection is read from the `DATABASE_URL` environment variable, which Replit supplies. Never paste it into code, chat or files; `.env.example` lists the names only.

## Commands

```bash
python -m src.db.smoke   # SELECT 1 against the development database; exit 0 = pass
python -m pytest -v      # unit + integration tests
python -m src.backlog.build_azure_import   # regenerate backlog/azure_import.csv

# Part 2 — real data (download per docs/data_sources.md into data/raw/ first)
python -m src.ingest.profile   # checksum + profile -> docs/source_manifest.json, docs/data_profile.md (~1 min)
python -m src.db.migrate       # apply versioned SQL migrations (--status to list)
python -m src.ingest.load      # chunked idempotent load + DQ + publish (~3 min; re-run is a recorded no-op)
python -m src.ingest.dq --write-report   # re-run DQ checks, regenerate docs/dq_report.md

# Part 3 — risk classification and illustrative provisioning (SQL views in schema risk)
python -m src.risk.rules --check          # validate config/status_mapping.csv + config/provision_rates.csv
python -m src.risk.rules                  # load new rule versions and activate latest approved
python -m src.risk.reconcile --write-report   # RK01-RK16 checks; regenerate docs/risk_report.md (~40 s)

# Part 4 — illustrative ESG climate overlay (SQL views in schema esg)
python -m src.esg.rules --check          # validate config/esg/*.csv and verify factors against the EPA file in data/reference/
python -m src.esg.rules                  # load new versions and activate latest approved
python -m src.esg.reconcile --write-report   # EC01-EC12 checks; regenerate docs/esg_report.md (~50 s)
```

There is no web interface or run workflow at this stage; the guide does not require one before Part 5.

## Layout

```text
src/db/           connection helper and smoke test command
src/backlog/      Azure DevOps import generator
src/ingest/       source definition, profiler, loader, DQ checks
sql/migrations/   versioned schema migrations (audit, staging, warehouse)
data/raw/         real source file (git-ignored)
backlog/          user stories (source) and Azure import file
tests/            pytest suites
docs/             BRD, FSD, process flows, traceability, decision log, build status, resume alignment, feature inventory
```

Further folders (`config/`, `powerbi/`, `qa/`) are added only when their part is approved.
