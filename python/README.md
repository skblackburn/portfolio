# How I build Python tools

[Back to portfolio](../README.md)

My starting point is an operational problem: a repetitive process, inconsistent inputs, or a rule-heavy workflow that is difficult to check by hand. I define how the data should move, what the rules mean, and what the person running the tool needs to see.

I use AI to help translate those designs into Python code. My contribution includes defining inputs and outputs, designing workflow logic and data structures, reviewing results, investigating exceptions, and refining the implementation against the business process.

## My approach

- Understand the existing workflow before automating it.
- Define the rules, required inputs, outputs, and processing stages.
- Use configuration where rules need to be inspected or changed.
- Validate results and investigate unexpected differences.
- Make logs and exceptions useful to the person responsible for reviewing a run.
- Refine the interface around the people who use the workflow.

## Selected examples

- [Universal Vehicle Data Processor](Universal%20Vehicle%20Data%20Processor) — Python source and a GUI-based processing workflow, with setup limitations documented in its README.
- [VIN Decoder](vin-decoder) — documentation of a VIN enrichment workflow; standalone code is not included in that folder.
- [Vehicle Classifications](Vehicle%20Classifications%20) — classification and cell/segment-code work.

These examples are a selection rather than a verified count of every program I've built. Public examples should not be treated as complete copies of an internal production environment.
