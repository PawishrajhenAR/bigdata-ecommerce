// MongoDB Shell Commands for Ecommerce Analysis
// =============================================
// 
// This file contains useful MongoDB shell commands for exploring
// the ecommerce analysis results.
//
// Usage: mongosh mongodb://127.0.0.1:27017 < mongodb_shell_commands.js
// Or copy-paste individual commands into mongosh

// Switch to ecommerce database
use ecommerce_db;

// Show all collections
print("📁 Available Collections:");
show collections;

// Display database stats
print("\n📊 Database Statistics:");
db.stats();

// =============================================
// SALES SUMMARY COLLECTION QUERIES
// =============================================

print("\n💰 Sales Summary Analysis:");
print("==========================");

// Find all sales summary documents
print("\n1. All Sales Summary Data:");
db.sales_summary.find().pretty();

// Find specific metrics
print("\n2. Total Orders:");
db.sales_summary.findOne({"metric": "total_orders"});

print("\n3. Average Order Value:");
db.sales_summary.findOne({"metric": "average_order_value"});

// =============================================
// ANALYSIS REPORT COLLECTION QUERIES
// =============================================

print("\n📈 Analysis Report:");
print("==================");

// Find the latest analysis report
print("\n1. Latest Analysis Report:");
db.analysis_report.find().sort({"analysis_date": -1}).limit(1).pretty();

// Find all analysis reports
print("\n2. All Analysis Reports:");
db.analysis_report.find().pretty();

// =============================================
// ADVANCED QUERIES
// =============================================

print("\n🔍 Advanced Analysis:");
print("====================");

// Count documents in each collection
print("\n1. Document Counts:");
print("Sales Summary:", db.sales_summary.countDocuments());
print("Analysis Reports:", db.analysis_report.countDocuments());

// Find recent analysis (last 24 hours)
print("\n2. Recent Analysis (Last 24 hours):");
var yesterday = new Date();
yesterday.setDate(yesterday.getDate() - 1);
db.analysis_report.find({"analysis_date": {"$gte": yesterday.toISOString()}}).pretty();

// =============================================
// DATA EXPORT COMMANDS
// =============================================

print("\n📤 Data Export Commands:");
print("========================");

print("\n1. Export Sales Summary to JSON:");
print("mongoexport --db=ecommerce_db --collection=sales_summary --out=sales_summary.json --pretty");

print("\n2. Export Analysis Report to JSON:");
print("mongoexport --db=ecommerce_db --collection=analysis_report --out=analysis_report.json --pretty");

print("\n3. Export All Collections:");
print("mongodump --db=ecommerce_db --out=./ecommerce_backup");

// =============================================
// CLEANUP COMMANDS (Use with caution!)
// =============================================

print("\n🧹 Cleanup Commands (Use with caution!):");
print("======================================");

print("\n1. Clear all collections:");
print("db.sales_summary.drop();");
print("db.analysis_report.drop();");

print("\n2. Clear specific collection:");
print("db.sales_summary.deleteMany({});");

// =============================================
// HELPFUL TIPS
// =============================================

print("\n💡 Helpful Tips:");
print("================");
print("1. Use .pretty() to format JSON output");
print("2. Use .limit(n) to limit results");
print("3. Use .sort({field: 1}) for ascending, -1 for descending");
print("4. Use .countDocuments() instead of .count()");
print("5. Use .findOne() for single document");
print("6. Use .find() for multiple documents");

print("\n🎉 MongoDB Shell Commands Complete!");
print("===================================");
