# Agent Project Context

This file gives coding agents the project context and the locations of the authoritative project materials. Read the relevant files before proposing or changing the architecture, schemas, or implementation.

## Project

- **Project name:** Global News Intelligence Platform
- **Project type:** Big data capstone project
- **Project root (Windows):**
  `C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2`

## Important locations

| Resource | Windows path | What it contains / how to use it |
|---|---|---|
| Capstone guidelines | `C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2\milestone_project_guidelines.md` | Course requirements, technical expectations, implementation requirements, and report requirements. Treat this as the authority for capstone compliance. |
| Architecture and technology stack | `C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2\gdelt_architecture_tech_stack.md` | The project's selected architecture, components, data flow, technology responsibilities, design decisions, and implementation order. Treat this as the project's architecture reference. |
| Raw data directory | `C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2\data\raw` | Original downloaded/source data files. Inspect filenames, formats, and samples before designing ingestion or parsing logic. Preserve raw source data; do not modify it in place. |
| Schema specification directory | `C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2\data\schema` | Data schema specifications and codebooks. Use these to define source-field meanings, types, parsing, validation, and downstream table schemas. |

## Architecture at a glance

The architecture document specifies a **Kappa architecture** for a GDELT 2.0 streaming analytics platform.

The documented technology stack is:

- **Data source:** GDELT 2.0
- **Ingestion:** Python
- **Message broker:** Apache Kafka
- **Stream processing:** Apache Spark Structured Streaming (PySpark)
- **Object storage:** MinIO
- **Table format:** Apache Iceberg
- **File format:** Apache Parquet
- **Catalog:** Iceberg REST catalog implementation (for example, Apache Polaris)
- **Analytical serving:** ClickHouse
- **Dashboards:** Apache Superset
- **Monitoring:** Prometheus and Grafana
- **Containerization:** Docker
- **Orchestration:** Kubernetes (Minikube for local development)

In the Kappa design, historical backfills and continuously arriving updates should pass through the same Kafka topics and Spark processing pipelines.

## Instructions for the agent

1. **Read before acting.** Before making project-level changes, inspect the capstone guidelines and architecture document. Before changing parsing, validation, or table definitions, inspect the relevant files in `data\schema` and representative files in `data\raw`.
2. **Follow the selected architecture.** Do not silently replace Kappa architecture or substitute major technologies. If a change appears necessary, explain why and identify its impact before implementing it.
3. **Use the guidelines as requirements.** Check proposed work against the capstone's technical, Spark-processing, deployment, and report requirements.
4. **Treat schema specifications as authoritative.** Do not guess field types, delimiters, timestamp semantics, enumerations, or null behavior. Verify them against the relevant schema/codebook and actual raw data.
5. **Preserve raw data.** Write transformed data to designated output locations or storage layers; do not overwrite source files under `data\raw`.
6. **Keep source and processing concerns separate.** Make ingestion, parsing, validation, streaming transformations, storage, serving, and visualization responsibilities explicit.
7. **Be careful with delivery guarantees.** Do not claim end-to-end exactly-once processing unless the source, Kafka, Spark checkpointing, and sink behavior together support it. Make external writes retry-safe/idempotent where appropriate.
8. **Call out conflicts or missing information.** If the guidelines, architecture document, schema specifications, and observed raw data disagree, report the discrepancy rather than silently choosing one.
9. **Avoid assuming files not listed here.** Inspect the repository and the directories above to discover actual filenames and current implementation status.

## Working directory

Use this project root as the base directory when running project commands:

`C:\Users\PC\Desktop\Class\global-news-intelligence-platform-2`

Prefer relative paths in project scripts and configuration where practical, so the project is not tied to one user's absolute Windows path.
