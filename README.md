# RoadVisionAI

**AI-powered road inspection and maintenance decision-support platform**

*General Directorate of Roads — Ministry of Equipment and Water, Kingdom of Morocco*
*Fourth-year engineering internship project — Digital Development and Information Systems, EMSI Rabat*

## Overview

RoadVisionAI is a functional prototype designed to assist road engineers in
pavement inspection and maintenance decision-making.

The platform analyzes road-inspection images using YOLO11, detects and
localizes pavement defects, estimates their severity, and computes an internal
simplified pavement-condition indicator.

It also presents the DGR visual-assessment rating separately and generates
preliminary, source-grounded maintenance recommendations that must be
validated, modified, or rejected by a road engineer.

> RoadVisionAI is a decision-support tool. It does not replace engineering
> expertise or produce an official DGR or ASTM pavement-condition rating.

## Project status

> **Status: Functional prototype**

The following components are currently integrated:

**Inspection and analysis**

- Authentication and role-based access control
- Inspection creation and management
- Multiple-image upload
- Controlled addition and removal of frames after analysis
- Asynchronous image analysis
- Analysis re-run with versioned results — previous versions are kept
- YOLO11 pavement-defect detection
- Bounding-box visualization
- Detection confidence and estimated severity

**Assessment and recommendation**

- Internal simplified pavement-condition indicator
- Separate DGR visual-assessment rating
- Rule-based preliminary maintenance recommendations
- RAG-based technical-source retrieval
- Recommendation traceability, bound to the analysis it came from
- Engineer validation, modification, or rejection

**Administration and reporting**

- Role-specific dashboards (administrator, inspection agent, road engineer)
- User administration
- Road-section reference data with archiving and restoration
- AI model registry with promotion to production
- Audit log
- PDF report generation and download

**Technical stack**

- Angular frontend and FastAPI backend
- PostgreSQL/PostGIS and MinIO integration
- ChromaDB vector index for technical references
- Docker Compose environment

Business validation, extended model evaluation, and production deployment
remain to be completed.

---

## Main workflow

```mermaid
flowchart TD
    A[Road inspection images] --> B[YOLO11 detection]
    B --> C[Defect type and severity]
    C --> D[Frame review by agent or administrator]
    D --> E[Condition assessment]
    E --> F[Rule Engine]
    F --> G[RAG source retrieval]
    G --> H[Preliminary recommendation]
    H --> I[Validation, modification or rejection by engineer]
    I --> J[Maintenance plan — created as a draft]
    J --> K[PDF report]
```

Frames can be added or removed before a decision is made; results are then
marked as requiring re-computation. Once the engineer has decided, or once a
maintenance plan exists, frames are locked.

The maintenance plan produced after validation starts as a **draft**. Reports
generated from a draft plan carry a provisional marking.

---

## Roles and permissions

| Role | Permissions |
|---|---|
| **Inspection agent** | Creates inspections, uploads images, starts analyses, deletes their own inspections before analysis |
| **Road engineer** | Reviews results, validates, modifies or rejects recommendations, generates reports |
| **Administrator** | All of the above, plus user administration, reference data, AI model registry, audit log |

Permissions are computed server-side and reflected by the interface. Hiding a
button is a convenience; the API enforces the rule.

---

## Prerequisites

| Software | Version |
|---|---|
| Docker Engine | 24.0 or later |
| Docker Compose | v2 |
| Git | any |

A Google Gemini API key is required for recommendation wording. Without a valid
key, the platform produces a deterministic fallback justification: computed
values are unchanged, only the wording differs.

---

## Installation

```bash
git clone <repository-url> roadvisionai
cd roadvisionai
cp .env.example .env
# edit .env — see the installation guide
docker compose up -d --build
docker compose exec backend alembic upgrade head
```

Create the first administrator — no account exists on a fresh database:

```bash
docker compose exec backend python scripts/create_admin.py \
    --username <username> --email <address>
```

The password is prompted without echo.

The interface is then available at `http://localhost`.

Full instructions, including AI model registration, technical-reference
ingestion and environment recovery, are in the installation guide.

---

## Documentation

| Document | Path |
|---|---|
| Installation guide | [`docs/GUIDE_INSTALLATION.md`](docs/GUIDE_INSTALLATION.md) |
| User guide | [`docs/GUIDE_UTILISATION.md`](docs/GUIDE_UTILISATION.md) |

---

## Testing

Automated tests live in `backend/tests/`. They run against a real PostgreSQL
instance and a fake storage backend.

```bash
cd backend
uv sync
POSTGRES_HOST=<host> .venv/bin/pytest tests/
```

Tests covering the administrator bootstrap script have been executed and pass.
The remaining suites have not been re-run against the current codebase and
should be verified before relying on them.

---

## Internal pavement-condition indicator — scope and limits

The indicator shown as *PCI interne simplifié* is computed by this prototype
from detection counts, estimated severity, and internal weights. It is
expressed on a 0–100 scale for readability.

**It is not**:

- an official DGR pavement-condition rating;
- an ASTM D6433 PCI computation;
- a substitute for on-site inspection.

The DGR visual-assessment rating (0/1/2 per damage family) is presented
separately, and is likewise computed by the prototype for guidance only.

Both figures are subject to review by a qualified road engineer.

---

## Demonstration data

`infrastructure/postgres/init/05_seed_gis.sql` contains approximate,
unofficial geographic data built from public road axes. It does not constitute
a reference validated by the DGR, and exists only so that the map has something
to display on a fresh installation.

The actual DGR reference data must be imported separately, through
**Administration → Road sections** or the `POST /api/road-sections` endpoint.

---

## Security

The repository must remain **private**. It must never contain passwords, API
keys, `.env` files, personal data, confidential operational imagery, or
database dumps.

---

## License and ownership

Internship project carried out for the General Directorate of Roads, Ministry
of Equipment and Water, Kingdom of Morocco.

Developed by Malak Bakhouti — EMSI Rabat.
