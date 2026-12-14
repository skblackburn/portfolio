# VIN Decoder — workflow overview

[Back to portfolio](../../README.md) · [Related processor project](../Universal%20Vehicle%20Data%20Processor)

## Public materials

This folder currently contains documentation only. A standalone decoder script, runnable example, and test suite are not included here.

## Purpose

The workflow enriches Vehicle Identification Numbers (VINs) with structured vehicle information such as make, model, and model year, reducing repeated manual lookups in vehicle-data operations.

## Workflow

1. Accept VINs from an input file or user-supplied records.
2. Obtain available vehicle attributes from a decoding source.
3. Return structured information for downstream processing and review.

This public write-up does not establish a specific API implementation or error-code contract. It should not be used as an integration guide.

## Related work

The [Universal Vehicle Data Processor](../Universal%20Vehicle%20Data%20Processor) includes public source for a broader vehicle-processing workflow. Its VIN mapping logic should not be assumed to be the same implementation as a standalone API decoder.

## Skills represented

- Defining a repeatable data-enrichment workflow.
- Structuring vehicle attributes for downstream processing.
- Identifying validation and review needs in operational data.
