# PolyLitKG

Polymer Literature Knowledge Graph

## Overview

PolyLitKG is a research project focused on constructing
knowledge graphs from polymer science literature.

The project includes literature preprocessing, knowledge
extraction, concurrent batch processing, controlled
vocabularies, evidence review, graph fusion, embedding
generation, and Neo4j integration.

## Repository Structure

- `extraction/src/`: extraction and processing programs
- `extraction/config/`: controlled vocabularies
- `extraction/polylitkg_review.py`: review application
- `extraction/polylitkg_review.html`: review interface
- `extraction/requirements.txt`: extraction dependencies
- `extraction/requirements-embedding.txt`: embedding dependencies
- `extraction/README.md`: original project documentation

## Current Extraction Version

V9.4

Main extraction scripts:

- `extract_v94_general.py`
- `batch_extract_v94.py`
- `extract_v94_batch_worker.py`

Earlier extraction versions and LLM benchmark programs
are retained for research traceability.

## Python Environment

The original local experiments used Python 3.14.2.

Install the extraction dependencies in a dedicated
Python virtual environment:

    python -m venv .venv

On Windows PowerShell:

    .\.venv\Scripts\python.exe -m pip install -r requirements.txt

On Linux:

    .venv/bin/python -m pip install -r requirements.txt

Embedding dependencies are provided separately in
requirements-embedding.txt.

The dependency lists record direct dependencies identified
in the original environments. A fresh installation on
other platforms may require additional compatibility checks.

See the original documentation in extraction/README.md
and the corresponding program arguments for execution.

## Data and Credentials

Raw literature, generated extraction results, model weights,
database dumps, Docker images, passwords and API keys
are not included.

Users must supply their own authorized input documents,
API credentials, and model resources.

## Project Status

Research prototype under active development.

The knowledge graph has been deployed and locally validated
using Neo4j Community in Docker. The database deployment
package is distributed separately.

