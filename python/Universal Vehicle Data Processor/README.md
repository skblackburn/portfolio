# Universal Vehicle Data Processor

A Python desktop application for standardizing, validating, enriching, and preparing vehicle buyer records through a GUI-driven processing workflow.

[Back to portfolio](../../README.md) · [Source code](gui_name_file_github.py) · [Screenshots](../../screenshots)

## Public example and scope

This folder provides application source, configuration examples, and a sample-data folder. It is not currently a self-contained end-to-end demo. A successful processing run requires compatible reference data and supporting inputs in addition to the sample input.

The public setup instructions below are based on source inspection, not a verified clean installation or a completed desktop test run. A tested Python version and pinned dependency versions have not yet been documented.

## Problem and approach

I designed this application to modernize a legacy vehicle-file preparation workflow involving SAS, manual file inspection, and repeated spreadsheet manipulation. The application brings input selection, processing controls, logs, and reporting into one desktop interface.

The design separates processing stages and uses configuration files for parts of the mapping logic. The public source shows a Tkinter/ThemedTk interface, background processing, queue-based progress handling, and a metrics tracker.

## Interface examples

- [Main application window](../../screenshots/GUI%20Image.jpg)
- [Processing-complete screenshot](../../screenshots/GUI%20Image%20-%20Processing%20Complete-Redacted.jpg)
- [Generated-output example](../../screenshots/GUI%20-%20Output%20Files%20Generated.jpg)

## Processing workflow

The source's run_pipeline method defines these 17 processing stages. This list describes the configured sequence, not a guarantee that every stage succeeds for arbitrary input.

1. Email validation and initial cleanup.
2. Address deduplication.
3. Sales-type filtering.
4. Geography filtering.
5. Business filtering.
6. VIN processing.
7. Deduplication.
8. UCC checks.
9. UCC merge.
10. Electric-vehicle merge.
11. Description merge.
12. Sequence assignment.
13. Combined rejection reporting.
14. Cell-code reporting.
15. Final outputs.
16. Panelization.
17. Metrics reporting.

## Local setup

Use a local Python environment with desktop GUI support. The script imports tkinter as well as the third-party packages listed in requirements.txt. Tkinter availability depends on the local Python installation.

From this project directory, create and activate a virtual environment using the method appropriate for your operating system, then install the direct dependencies:

```bash
python -m pip install -r requirements.txt
```

The dependency list is based on visible imports and is not a tested environment lockfile. Additional dependencies may be needed for particular input formats or processing paths.

### Configuration paths

The source sets its configuration directory to lowercase config beside the script. The repository currently stores the shared folder as uppercase Config. Before attempting a local run on a case-sensitive filesystem, make a local copy named config or adjust the source path consistently. This documentation update does not rename the repository folder or change application code.

The source looks for manufacturer VIN mappings under config/vin_mappings and column mappings under config/column_mapping. The shared Config directory currently exposes vin_mappings; do not assume that every required configuration file is included.

### Launch command

```bash
python gui_name_file_github.py
```

This is the filename present in the repository. The command is not evidence that a complete processing run has been verified.

### Inputs required by the interface

The input validation code requires:

- An input file.
- An existing output directory.
- A manufacturer selection populated from the VIN mapping files.
- Historical files.
- TrueCar files.
- A UCC master file.

The interface also exposes processing month, year, starting sequence, an electric-vehicle file, and a description file. Processing stages may impose further schema or reference-data requirements.

Use only synthetic or authorized data for local experiments. The sample input alone is not a complete test fixture, and its VIN-to-reference matching has not been verified by this documentation update.

## Outputs and review

The workflow includes rejection reporting, cell-code reporting, final output generation, panelization, and metrics reporting. Review the processing log and generated files rather than treating a launched interface as proof of a successful run. Output content depends on the supplied data and configuration.

## Known limitations and next validation steps

- Reconcile configuration-folder casing before a case-sensitive local run.
- Provide compatible configuration and reference files without publishing confidential material.
- Create a complete synthetic fixture covering all required inputs.
- Record a tested Python environment and expected outputs after an actual run.
- Add automated checks for representative validation, rejection, and mapping cases.

## My contribution

I defined the operational workflow, business rules, inputs, outputs, and interface behavior, using AI assistance to help implement the Python code and refining the tool through output review. See [my approach to building Python tools](../README.md).
