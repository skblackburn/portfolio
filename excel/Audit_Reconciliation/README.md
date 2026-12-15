# Audit & Reconciliation

[Back to portfolio](../../README.md) · [Universal Vehicle Data Processor](../../python/Universal%20Vehicle%20Data%20Processor)

## Overview

When I rebuilt a legacy SAS process in Python, the new pipeline had to produce the same survey email list the old one did. The first side-by-side run didn't match. This write-up covers how I found out why, record by record, and fixed the rules instead of just adjusting totals until they looked close.

The work is a mix of Python and Excel. Python produces the comparison files, and Excel is where I review them, filter them and hand them to other people.

## The problem

Each month, a manufacturer sends a raw file of new-car buyers. A filter pipeline removes records that shouldn't get a survey: blank or invalid names, dealership and manufacturer emails, business names, duplicate addresses, out-of-scope states and so on. Whatever is left becomes the email and mail lists.

For one monthly file of about 18,500 records, the Python pipeline and the SAS reference disagreed by more than a thousand records in their final email lists. Comparing filter totals step by step didn't explain much. The two systems ran filters in different orders, so the same record could be counted under "dealer email" in one and "blank name" in the other. For example, about 600 of the records SAS removed as dealership entries also had blank names.

## Approach

### 1. Compare records, not counts

I used VIN as the key and compared the final email lists directly, which gave two exception files:

- **In reference, not in Python:** records the new pipeline removed but the reference kept (1,645 records)
- **In Python, not in reference:** records the new pipeline kept but the reference removed (385 records)

Everything after this step worked from those two lists.

### 2. Attach the reason for every rejection

The Python pipeline writes a master rejection report that records which step removed each record and why. Joining the exception lists to that report on VIN showed the cause immediately. Of the 1,645 records the new pipeline removed wrongly, 1,623 came from one step: the business-name filter.

### 3. Trace each false positive to its rule

The business filter reads its patterns from a YAML file. Checking the rejected records against those patterns showed the problem: broad substring terms were matching ordinary people. "AUTO" matched street addresses, "TRUST" and "FAMILY" matched household names, and manufacturer names matched surnames. These rules were overly broad and needed to change.

### 4. Fix the rules and rerun

I rebuilt the business-term list to match the SAS logic term by term, so every pattern traces back to a line in the original code. I then narrowed or commented out the broad triggers and reran the full pipeline. Each rerun goes through the same record-level comparison, and the loop continues until every remaining difference has a documented explanation.

Some differences turned out to be correct behavior, not bugs. All 58 records removed by the geography filter, for example, had a Puerto Rico state code, which is out of scope by design. Confirming that from the output file closed a question that the step totals alone couldn't answer.

## Illustrative review workbook

The tables below show how the review workbook is laid out. The records are invented and are not taken from any real file.

**Summary sheet**

| Comparison | Records | Main cause |
| --- | ---: | --- |
| In reference, not in new pipeline | 4 | Business-name filter (3), blank name (1) |
| In new pipeline, not in reference | 2 | Duplicate address handling (2) |
| In both | 96 | — |

**Exceptions sheet**

| VIN (demo) | Side | Rejection step | Matched rule | Field matched | Review decision |
| --- | --- | --- | --- | --- | --- |
| DEMOVIN0000000001 | Reference only | Business filter | `AUTO` | Address line 1 | False positive: narrow the rule |
| DEMOVIN0000000002 | Reference only | Business filter | `TRUST` | Last name | False positive: narrow the rule |
| DEMOVIN0000000003 | Reference only | Blank name | — | First and last name | Expected: name is blank in the source |
| DEMOVIN0000000004 | Python only | — | — | — | Check the duplicate-address logic |

Each exception row keeps the original values, the matched rule and the review decision, so someone else can check the reasoning without rerunning anything.

## What this work shows

- **Record-level evidence over totals.** Matching counts can hide offsetting errors. Exception lists keyed on a stable ID can't.
- **Every rejection carries a reason.** A rejection report that names the step and the rule turns a mismatch into a short list of causes.
- **Rules stay auditable.** Filter terms live in YAML that maps back to the original logic, so changing a rule is a reviewable edit rather than a code change.
- **Some differences are correct.** The goal is to explain every difference, not to force the numbers to agree.

## Public scope

This folder contains a write-up only. The comparison scripts, review workbooks and buyer files are not included, because the files contain personal information. The record counts above come from one real monthly run. The workbook examples use invented data.
