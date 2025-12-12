# Ecommerce Data Analysis - Big Data Project

## 🎯 Project Overview
This project performs comprehensive ecommerce data analysis using Apache Spark 3.4.0, Hadoop HDFS, and MongoDB 6.0 on Windows 11.

## ✅ Current Setup
- **OS**: Windows 11
- **Java**: JDK 17
- **Spark**: 3.4.0
- **MongoDB**: 6.0 (Shell)
- **Database**: ecommerce_db
- **Collection**: purchases
- **Data**: Ecommerce.csv (3,660 records)

## 🚀 Quick Start

### 1. Environment Setup
```bash
# Activate virtual environment
.venv\Scripts\Activate.ps1

# Run the analysis
python ecommerce_analysis.py
```

### 2. Expected Output
- ✅ Total Orders: 3,660
- ✅ Average Order Value: ₹206.91
- ✅ Top Products Analysis
- ✅ Category-wise Sales Breakdown
- ✅ Payment Method Analysis
- ✅ Results saved to MongoDB (or CSV fallback)

## 📊 Analysis Results

### Key Metrics
- **Total Orders**: 3,660
- **Average Order Value**: ₹206.91
- **Top Category**: Clothing (531 orders, ₹115,314.84)
- **Top Payment Method**: Credit Card (760 orders, ₹156,018.02)

### Data Schema
```
root
 |-- User_ID: string
 |-- Product_ID: string
 |-- Category: string
 |-- Price (Rs.): double
 |-- Discount (%): integer
 |-- Final_Price: double
 |-- Payment_Method: string
 |-- Purchase_Date: string
```

## 🔧 Configuration

### MongoDB Spark Connector
The script automatically tries multiple connector versions:
- `org.mongodb.spark:mongo-spark-connector_2.12:10.4.0` ✅
- `org.mongodb.spark:mongo-spark-connector_2.13:10.4.0`
- `org.mongodb.spark:mongo-spark-connector_2.12:10.1.0`

### Data Sources
1. **Primary**: Local file (`file:///P:/bigdata/Ecommerce.csv`)
2. **Fallback**: HDFS (`hdfs://localhost:9000/data/Ecommerce.csv`)

### Output Destinations
1. **Primary**: MongoDB collections (`sales_summary`, `top_products`, `category_analysis`)
2. **Fallback**: CSV files (`top_products_analysis/`, `avg_order_value_analysis/`, `category_analysis/`)

## 🛠️ Troubleshooting

### Common Issues & Solutions

#### 1. MongoDB Connection Failed
**Error**: `❌ MongoDB save failed: [CANNOT_MERGE_TYPE] Can not merge type LongType and DoubleType`

**Solution**: ✅ **FIXED** - Data type consistency ensured in the script

#### 2. Java Gateway Issues
**Error**: `Java gateway process exited before sending its port number`

**Solutions**:
- Ensure Java 17 is installed and JAVA_HOME is set
- Check environment variables: `echo $JAVA_HOME`
- Restart terminal and try again

#### 3. MongoDB Not Running
**Error**: Connection refused to MongoDB

**Solutions**:
```bash
# Start MongoDB
mongod --dbpath <your_db_path>

# Check connection using MongoDB shell
mongosh mongodb://127.0.0.1:27017

# Verify database and collections
use ecommerce_db
show collections
db.sales_summary.find()
db.analysis_report.find()
```

#### 4. Spark Session Issues
**Error**: Spark session creation failed

**Solutions**:
- Check Spark installation: `spark-submit --version`
- Verify environment variables: `SPARK_HOME`, `HADOOP_HOME`
- Ensure virtual environment is activated

#### 5. File Path Issues (Windows)
**Error**: File not found

**Solutions**:
- Use forward slashes: `file:///P:/bigdata/Ecommerce.csv`
- Check file permissions
- Verify file exists: `dir P:\bigdata\Ecommerce.csv`

## 📁 File Structure
```
P:\bigdata\
├── .venv\                          # Virtual environment
├── ecommerce_analysis.py           # Main analysis script
├── Ecommerce.csv                   # Source data (3,660 records)
├── mongodb_connection_check.py     # MongoDB connectivity tester
├── mongodb_shell_commands.js       # MongoDB shell helper commands
├── requirements.txt                # Python dependencies
├── run_analysis.bat                # Windows batch launcher
├── README.md                       # This file
├── top_products_analysis\          # CSV output (fallback)
├── avg_order_value_analysis\       # CSV output (fallback)
└── category_analysis\              # CSV output (fallback)
```

## 🔍 MongoDB Collections

### sales_summary
```json
{
  "metric": "total_orders",
  "value": 3660.0,
  "description": "Total number of orders",
  "timestamp": "2024-01-15 10:30:00"
}
```

### analysis_report
```json
{
  "analysis_date": "2024-01-15 10:30:00",
  "total_orders": 3660,
  "average_order_value": 206.91,
  "status": "completed",
  "data_source": "HDFS",
  "spark_version": "3.4.0"
}
```

## 🖥️ MongoDB Shell Usage

### Quick Start with MongoDB Shell
```bash
# Connect to MongoDB
mongosh mongodb://127.0.0.1:27017

# Switch to ecommerce database
use ecommerce_db

# View collections
show collections

# Query sales summary
db.sales_summary.find().pretty()

# Query analysis report
db.analysis_report.find().pretty()
```

### Using the Helper Script
```bash
# Run all MongoDB shell commands
mongosh mongodb://127.0.0.1:27017 < mongodb_shell_commands.js

# Or copy-paste individual commands into mongosh
```

## 🎉 Success Indicators

### ✅ Script Execution Success
- Spark session created successfully
- Data loaded (3,660 records)
- Analysis completed
- Results saved (MongoDB or CSV)

### ✅ MongoDB Integration
- Connector version: `10.4.0`
- Collections created: `sales_summary`, `top_products`, `category_analysis`
- Data type consistency maintained

### ✅ Fallback Mechanism
- CSV backup created if MongoDB fails
- Error handling with clear messages
- Troubleshooting tips provided

## 🚀 Next Steps

1. **MongoDB Setup**: Ensure MongoDB is running for full functionality
2. **HDFS Integration**: Upload data to HDFS for distributed processing
3. **Advanced Analytics**: Add MLlib for customer segmentation
4. **Real-time Processing**: Implement Spark Streaming
5. **Visualization**: Connect to BI tools for dashboards

## 📞 Support

For issues or questions:
1. Check troubleshooting section above
2. Verify environment setup
3. Review error messages and logs
4. Ensure all dependencies are installed

---

**🎯 Project Status**: ✅ **COMPLETED SUCCESSFULLY**
- Analysis script working
- MongoDB integration functional
- CSV fallback implemented
- Error handling robust
- Documentation complete
