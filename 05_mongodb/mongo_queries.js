// Purpose: Create FAERS lookup indexes and run six report-level queries.
// Input: pfizer_safety.faers_reports, loaded from scoped S3 JSON Lines.
// Output: Index list, query results, and database storage metrics.
// Run: mongosh -u pfizer_app --authenticationDatabase pfizer_safety --file mongo_queries.js --password

const safety = db.getSiblingDB("pfizer_safety");
const reports = safety.faers_reports;

print("[INFO] Report count: " + reports.countDocuments({}));

// Separate indexes on nested arrays avoid parallel-array compound indexes.
reports.createIndex({ safetyreportid: 1 });
reports.createIndex({ receiptdate: 1 });
reports.createIndex({ "patient.drug.medicinalproduct": 1 });
reports.createIndex({ "patient.reaction.reactionmeddrapt": 1 });

print("\n[INFO] FAERS indexes");
printjson(reports.getIndexes());

// Q1: Seriousness distribution. Missing or unexpected codes are retained as unknown.
print("\nQ1. Reports by seriousness");
printjson(reports.aggregate([
    { $project: { seriousness: { $switch: {
        branches: [
            { case: { $in: ["$serious", [1, "1"]] }, then: "Serious" },
            { case: { $in: ["$serious", [2, "2"]] }, then: "Non-serious" }
        ], default: "Unknown"
    } } } },
    { $group: { _id: "$seriousness", reports: { $sum: 1 } } },
    { $sort: { reports: -1 } }
]).toArray());

// Q2: Use receiptdate (latest information received by FDA), as agreed by the team.
print("\nQ2. Reports by receipt year and quarter");
printjson(reports.aggregate([
    { $project: { receipt: { $convert: {
        input: "$receiptdate", to: "string", onError: "", onNull: ""
    } } } },
    { $match: { receipt: /^[0-9]{4}(0[1-9]|1[0-2])[0-9]{2}$/ } },
    { $project: {
        year: { $substrBytes: ["$receipt", 0, 4] },
        quarter: { $ceil: { $divide: [
            { $toInt: { $substrBytes: ["$receipt", 4, 2] } }, 3
        ] } }
    } },
    { $group: { _id: { year: "$year", quarter: "$quarter" }, reports: { $sum: 1 } } },
    { $sort: { "_id.year": 1, "_id.quarter": 1 } }
]).toArray());

// Q3: Reporter source country, not necessarily the event's location.
print("\nQ3. Top 10 primary source countries");
printjson(reports.aggregate([
    { $match: { primarysourcecountry: { $type: "string", $ne: "" } } },
    { $group: { _id: "$primarysourcecountry", reports: { $sum: 1 } } },
    { $sort: { reports: -1, _id: 1 } },
    { $limit: 10 }
]).toArray());

// Q4: Count each reaction term only once per report.
print("\nQ4. Top 10 reported reactions");
printjson(reports.aggregate([
    { $project: { reaction: "$patient.reaction.reactionmeddrapt" } },
    { $unwind: "$reaction" },
    { $match: { reaction: { $type: "string", $ne: "" } } },
    { $group: { _id: { report: "$_id", term: "$reaction" } } },
    { $group: { _id: "$_id.term", reports: { $sum: 1 } } },
    { $sort: { reports: -1, _id: 1 } },
    { $limit: 10 }
], { allowDiskUse: true }).toArray());

// Q5: Reported suspect product names, not harmonized generic drug counts.
print("\nQ5. Top 15 reported suspect drug names");
printjson(reports.aggregate([
    { $project: { drug: "$patient.drug" } },
    { $unwind: "$drug" },
    { $match: { "drug.drugcharacterization": { $in: [1, "1"] },
                "drug.medicinalproduct": { $type: "string", $ne: "" } } },
    { $project: { drugName: { $toUpper: { $trim: { input: "$drug.medicinalproduct" } } } } },
    { $match: { drugName: { $ne: "" } } },
    { $group: { _id: { report: "$_id", drug: "$drugName" } } },
    { $group: { _id: "$_id.drug", reports: { $sum: 1 } } },
    { $sort: { reports: -1, _id: 1 } },
    { $limit: 15 }
], { allowDiskUse: true }).toArray());

// Q6: Example drill-down for one scoped drug; suspect role and name
// must occur in the same drug array element. This is a name-based match.
print("\nQ6. Top 10 reactions in reports with suspect apixaban/Eliquis");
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

const stats = safety.runCommand({ collStats: "faers_reports" });
print("\n[INFO] Collection storage metrics (bytes)");
printjson({ count: stats.count, logicalBytes: stats.size,
            allocatedBytes: stats.storageSize, indexBytes: stats.totalIndexSize });
print("[INFO] Query run complete. FAERS reports do not establish incidence or causation.");
