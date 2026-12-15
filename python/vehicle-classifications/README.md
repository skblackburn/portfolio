# Vehicle Classifications

[Back to portfolio](../../README.md) · [Python development approach](../README.md)

## Overview

This portfolio entry covers vehicle classification and cell/segment-code assignment logic for vehicle records, as described in the main portfolio index. It sits within my broader automotive data-processing work.

## Purpose

The task is to connect vehicle records with the classification codes needed by a downstream research workflow. A useful explanation of this work distinguishes vehicle attributes, reference mapping rules, and the resulting classification rather than treating a code as a self-explanatory value.

## Illustrative example

The following table explains the concept only. All identifiers and codes are invented; these are not actual mapping rules, executed results, or a test of the unpublished implementation.

| Example record | Illustrative reference result | Illustrative classification output |
| --- | --- | --- |
| DEMO-001 | One matching classification | DEMO-SEGMENT-A |
| DEMO-002 | No matching classification | Unassigned; requires investigation |
| DEMO-003 | Conflicting classifications | Unassigned; requires investigation |

The unmatched and conflicting cases illustrate questions to resolve during validation; this table does not establish how the original tool currently handles them.

### Sample screenshot

![Sample vehicle classification screen showing one assigned demo record and two records held for research](../../screenshots/Vehicle%20Classification%20-%20Sample.png)

This is an illustrative mockup built with the same invented demo records as the table above. It is not a capture of the unpublished implementation and does not show actual mapping rules, reference tables, or results.

## Public materials and limits

This folder contains a documentation-only overview. Classification source code, reference tables, screenshots of the production tool, and a runnable fixture are not currently included; the sample screenshot above is an illustrative mockup. No accuracy or production-status claim is made by this page.

For a related public code example, see the [Universal Vehicle Data Processor](../Universal%20Vehicle%20Data%20Processor), which includes VIN processing, UCC checks, and cell-code reporting in its documented workflow. It is not a substitute for the standalone classification implementation.
