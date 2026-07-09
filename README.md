# Low Adhesion Decoder

[![Python](https://img.shields.io/badge/Python-3.x-3776AB?logo=python&logoColor=white)](https://www.python.org/)
[![Snowflake](https://img.shields.io/badge/Snowflake-integration-29B5E8?logo=snowflake&logoColor=white)](https://www.snowflake.com/)
[![Watchdog](https://img.shields.io/badge/Watchdog-file%20monitoring-informational)]()
[![Status](https://img.shields.io/badge/status-portfolio--redacted-lightgrey)]()

Telemetry ingestion and decoding pipeline for a railway low-adhesion analysis system. This student portfolio project focuses on the backend data pipeline: monitoring incoming train-router JSONL files, validating payloads, decoding telemetry records, batching parsed data, and loading structured outputs into Snowflake.

> **Note on confidentiality:** Confidential Knorr-Bremse CAN decoding logic, exact bit masks, byte offsets, scaling factors, and derived mass/weight logic have been redacted. Public railway concepts, the pipeline architecture, Snowflake integration approach, and general engineering patterns remain visible. See [Public Redaction Notice](#public-redaction-notice) for specifics.

![Train Example](class_165.jpg)

## Table of Contents

- [Overview](#overview)
- [Problem](#problem)
- [Features](#features)
- [Data Flow](#data-flow)
- [Technical Architecture](#technical-architecture)
- [Technologies Used](#technologies-used)
- [My Contribution](#my-contribution)
- [Getting Started](#getting-started)
- [Relationship Between Projects](#relationship-between-projects)
- [Public Redaction Notice](#public-redaction-notice)

## Overview

Low Adhesion Decoder converts raw train-router telemetry files into structured records that can be queried by downstream analysis tools. It watches directories for new JSONL files, follows active files, validates incoming records, decodes base64 UDP payloads, applies CAN field extraction functions, and uploads batches to Snowflake.

The pipeline is designed to support low-adhesion investigation by preparing signals such as speed, braking state, wheel slide/spin indicators, WSP activity, and MURS-related fields for later analysis.

## Problem

Raw train telemetry is not immediately useful for engineering analysis. It arrives as high-volume router messages with encoded payloads, multiplexed CAN frames, and many fields that need consistent extraction before events can be analysed.

This project addresses the ingestion problem: turning raw telemetry streams into structured, queryable records while handling live file updates, batching, progress tracking, duplicate protection, and database upload.

## Features

- Watches configured router directories for new JSONL files
- Supports multi-router processing using worker threads
- Follows active files so live telemetry can be processed as it arrives
- Validates message shape and base64 payload format
- Dissects UDP payloads into CAN frame sections
- Applies extractor functions for configured telemetry groups
- Batches decoded rows with Pandas before upload
- Uploads structured records to Snowflake
- Tracks processing progress per router
- Provides a systemd service template and startup script for deployment
- Includes public placeholders where confidential decoding or derived-weight logic has been redacted

## Data Flow

End-to-end path from onboard train hardware to the analysis dashboard:

```mermaid
flowchart TB
    subgraph TRAIN["🚆 Train"]
        direction LR
        EZRA["EZRA System"]
        GPS["GPS Antenna"]
        ROUTER["On-Board Router"]
        EZRA -- ethernet --> ROUTER
        GPS -.-> ROUTER
    end

    subgraph VSERVER["☁️ Virtual Server"]
        direction TB
        VPC["Virtual PC"]
        SNOW[("Snowflake")]
        VPC --> SNOW
    end

    subgraph DASHBOARD["📊 Low Adhesion Dashboard"]
        direction TB
        BACKEND["Flask / Python Backend"]
        FRONTEND["HTML Front End"]
        ANALYSIS["Further Analysis"]
        BACKEND -- REST API --> FRONTEND
        FRONTEND --> ANALYSIS
    end

    subgraph CONTEXT["Contextual Data Sources"]
        direction TB
        RAIL["Network Rail Formation Data"]
        WEATHER["Weather Data"]
        ELEV["Elevation Data"]
        TRACK["Track Geometry (Network Rail)"]
    end

    ROUTER -- 4G --> VPC
    SNOW --> BACKEND
    RAIL --> BACKEND
    WEATHER --> BACKEND
    ELEV --> BACKEND
    TRACK --> BACKEND
```

**Reading the flow:** the EZRA system and GPS antenna feed the on-board router over Ethernet, which relays telemetry over 4G to a virtual PC that loads it into Snowflake. The Flask backend queries Snowflake and enriches it with Network Rail formation data, weather, elevation, and track geometry, then serves it to the HTML dashboard over a REST API for further analysis.

*This repository (`low_adhesion_decoder`) implements everything up to and including the Snowflake load. The Flask backend and dashboard are implemented in the companion [`low_adhesion_map`](#relationship-between-projects) repository.*

## Technical Architecture

```text
Router JSONL files
        |
        v
File watcher
  - detects new files
  - follows active files
  - tracks progress
        |
        v
Payload processing
  - JSON validation
  - base64 UDP payload decoding
  - CAN frame dissection
  - field extraction placeholders
        |
        v
Batch upload
  - Pandas DataFrame batching
  - duplicate-aware Snowflake insert flow
  - configurable batch size and upload interval
        |
        v
Snowflake telemetry table
```

| File | Description |
|---|---|
| `decoder_main_auto.py` | Entry point for the automated multi-router processing service |
| `decoder2.py` | JSON validation, file following, payload extraction, CAN dissection, and batch preparation |
| `maskshift_functions.py` | Public placeholder extractor functions; confidential bit-level decoding logic is redacted |
| `new_data_to_snwflk.py` | Snowflake connection, batching, duplicate checks, and upload handling |
| `MASS_CALCULATION_PRO.py` | Public placeholder for the redacted derived mass/weight Snowpark worksheet |
| `config.ini` | Redacted configuration template for Snowflake, directories, routers, and batch settings |
| `decoder.service` | systemd service template |
| `run_decoder.sh` | Service startup script template |

## Technologies Used

- Python
- Pandas
- Snowflake Connector for Python
- Snowpark Python
- Watchdog file monitoring
- JSON Lines
- Base64 payload handling
- systemd service deployment
- Shell scripting
- ConfigParser

## My Contribution

This project demonstrates student software engineering work in data ingestion and operational pipeline design:

- Built a file-watching ingestion flow for router telemetry files
- Implemented message validation, payload handling, CAN frame traversal, and record assembly
- Designed batch upload logic around Pandas and Snowflake
- Added progress tracking so processing can resume after restarts
- Structured the decoder as a service-oriented pipeline suitable for deployment
- Prepared a public portfolio version by replacing confidential Knorr-Bremse decoding and derived-calculation logic with explicit `REDACTED` placeholders

The public repository does not claim ownership of confidential company algorithms. It shows the surrounding software engineering, pipeline structure, and integration work.

## Getting Started

### Prerequisites

- Python 3.x
- Access to a Snowflake instance for live uploads (optional for exploring the code structure only)

### Install dependencies

```bash
python -m venv .venv
source .venv/bin/activate
pip install pandas snowflake-connector-python watchdog
```

### Configure

Update `config.ini` with local directories and Snowflake credentials. The committed values are redacted placeholders, so the pipeline will not connect to live infrastructure out of the box.

### Run the pipeline

```bash
python decoder_main_auto.py
```

### Deploy as a service

```bash
chmod +x /opt/low_adhesion_decoder/run_decoder.sh
sudo systemctl daemon-reload
sudo systemctl enable decoder.service
sudo systemctl start decoder.service
```

> No UI screenshot is included for this repository because it is a backend ingestion service. Its output is structured telemetry stored in Snowflake for use by downstream analysis tools — see [`low_adhesion_map`](#relationship-between-projects) for the visual dashboard.

## Relationship Between Projects

This repository is part of a larger low-adhesion analysis system. It represents the ingestion and decoding pipeline.

The companion repository, [`low_adhesion_map`](https://github.com/piotresh/low-adhesion-map), contains the FastAPI and Leaflet dashboard that consumes processed telemetry, groups low-adhesion events, enriches them with weather/elevation/railway context, and presents the results in an interactive map UI.

## Public Redaction Notice

This public portfolio version keeps the system design visible while protecting confidential company details. Redacted items include:

- Snowflake credentials and private key material
- Exact CAN bit masks, byte offsets, and scaling values
- Derived MURS logic
- Derived mass/weight logic