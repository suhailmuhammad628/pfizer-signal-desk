# MongoDB document model and sample query

## Collections

- `faers_reports`: nested FAERS reports keyed by report ID. Loaded and validated.
- `drug_labels`: prepared for FDA label documents; content not verified.
- `rag_audit_log`: prepared for RAG auditing; content not verified.

## Illustrative report document structure

This is a schematic example, not an actual patient record. The loader preserves the input JSON and adds `_id` from `safetyreportid`.

```json
{
  "_id": "<report ID>",
  "safetyreportid": "<report ID>",
  "safetyreportversion": "<version>",
  "receiptdate": "<YYYYMMDD>",
  "serious": "<code>",
  "patient": {
    "drug": [{"medicinalproduct": "<drug name>", "drugcharacterization": "<role code>"}],
    "reaction": [{"reactionmeddrapt": "<reaction term>"}]
  }
}
```

## Q6: suspect drug drill-down

The following is the Q6 query from `mongo_queries.js` (initialize `reports` as shown below). It checks the suspect role and name in the same drug element, then deduplicates by report and reaction term.

```javascript
const reports = db.getSiblingDB("pfizer_safety").faers_reports;
const apixaban = /\b(apixaban|eliquis)\b/i;
printjson(reports.aggregate([
    { $match: { "patient.drug": { $elemMatch: {
        drugcharacterization: { $in: [1, "1"] },
        $or: [
            { medicinalproduct: apixaban },
            { "openfda.generic_name": apixaban },
            { "openfda.brand_name": apixaban }
        ]
    } } } },
    { $project: { reaction: "$patient.reaction.reactionmeddrapt" } },
    { $unwind: "$reaction" },
    { $match: { reaction: { $type: "string", $ne: "" } } },
    { $group: { _id: { report: "$_id", term: "$reaction" } } },
    { $group: { _id: "$_id.term", reports: { $sum: 1 } } },
    { $sort: { reports: -1, _id: 1 } },
    { $limit: 10 }
], { allowDiskUse: true }).toArray());
```

The measured result and storage statistics are shown in B05. For example, 3,070 reports contained Death, 686 Haemorrhage, and 664 Gastrointestinal haemorrhage. These counts do not establish drug causation or incidence. The complete six-query script is in `05_mongodb/mongo_queries.js`.
