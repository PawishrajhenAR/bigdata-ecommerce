from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, sum as spark_sum, avg
import os
import sys
import tempfile
import shutil
import atexit
import subprocess
import time

# --------------------------
# SAFE PRINT (Fix UnicodeEncodeError in Windows PowerShell)
# --------------------------

def safe_print(*args, **kwargs):
    """Print safely even if console encoding doesn't support Unicode (e.g., ❌, ✅)"""
    try:
        print(*args, **kwargs)
    except UnicodeEncodeError:
        # Replace unsupported characters and reprint
        new_args = []
        for arg in args:
            if isinstance(arg, str):
                arg = arg.encode('ascii', errors='replace').decode()
            new_args.append(arg)
        print(*new_args, **kwargs)


# --------------------------
# 1️⃣ HADOOP CONNECTION CHECK
# --------------------------

def check_hadoop_connection():
    """Check if Hadoop/HDFS is accessible"""
    try:
        # Try multiple approaches to find Hadoop
        commands_to_try = [
            ['hdfs', 'dfsadmin', '-report'],
            ['hadoop', 'dfsadmin', '-report'],
            ['hdfs', 'dfs', '-ls', '/']
        ]
        
        for cmd in commands_to_try:
            try:
                # Try from current directory first
                result = subprocess.run(
                    cmd,
                    capture_output=True,
                    text=True,
                    timeout=10,
                    shell=True
                )
                
                if result.returncode == 0:
                    print("✅ Hadoop Connected")
                    return True
                    
            except Exception:
                continue
        
        # If all commands failed, try with specific working directory
        try:
            result = subprocess.run(
                ['hdfs', 'dfsadmin', '-report'],
                capture_output=True,
                text=True,
                timeout=10,
                cwd=r'C:\Users\pawis',
                shell=True
            )
            
            if result.returncode == 0:
                print("✅ Hadoop Connected")
                return True
        except Exception:
            pass
            
        print("❌ Hadoop Not Connected")
        return False
            
    except Exception as e:
        print("❌ Hadoop Not Connected")
        return False

def check_hdfs_file():
    """Check if Ecommerce.csv exists in HDFS"""
    try:
        # Try from current directory first
        result = subprocess.run(
            ['hdfs', 'dfs', '-ls', '/data/ecommerce/Ecommerce.csv'],
            capture_output=True,
            text=True,
            timeout=10,
            shell=True
        )
        
        if result.returncode == 0:
            return True
            
        # Try with specific working directory
        result = subprocess.run(
            ['hdfs', 'dfs', '-ls', '/data/ecommerce/Ecommerce.csv'],
            capture_output=True,
            text=True,
            timeout=10,
            cwd=r'C:\Users\pawis',
            shell=True
        )
        
        return result.returncode == 0
            
    except Exception as e:
        return False

# --------------------------
# 2️⃣ MONGODB CONNECTION CHECK
# --------------------------

def check_mongodb_connection():
    """Check if MongoDB is accessible"""
    try:
        # Try PyMongo connection first (more reliable)
        import pymongo
        client = pymongo.MongoClient("mongodb://127.0.0.1:27017/", serverSelectionTimeoutMS=3000)
        client.server_info()
        client.close()
        print("✅ MongoDB Connected")
        return True
    except Exception as e:
        # Fallback to mongosh if PyMongo fails
        try:
            result = subprocess.run(
                ['mongosh', '--eval', 'db.runCommand("ping")'],
                capture_output=True,
                text=True,
                timeout=5
            )
            
            if result.returncode == 0:
                print("✅ MongoDB Connected")
                return True
            else:
                print("❌ MongoDB Not Connected")
                return False
        except Exception:
            print("❌ MongoDB Not Connected")
            return False

# --------------------------
# 3️⃣ Environment Setup & Spark Session Configuration
# --------------------------

# Set Java home for Windows (adjust path if needed)
os.environ["JAVA_HOME"] = r"C:\Program Files\Java\jdk-17"
os.environ["PATH"] += os.pathsep + os.path.join(os.environ["JAVA_HOME"], "bin")

# Set Spark temp directory to avoid cleanup issues
spark_temp_dir = tempfile.mkdtemp(prefix="spark_temp_")
os.environ["SPARK_LOCAL_DIRS"] = spark_temp_dir

# Cleanup function for temp directory
def cleanup_temp_dir():
    try:
        if os.path.exists(spark_temp_dir):
            shutil.rmtree(spark_temp_dir, ignore_errors=True)
    except:
        pass

# Register cleanup function
atexit.register(cleanup_temp_dir)

# Check connections
hadoop_connected = check_hadoop_connection()
hdfs_file_exists = check_hdfs_file() if hadoop_connected else False
mongodb_connected = check_mongodb_connection()

# Create SparkSession
spark = SparkSession.builder \
    .appName("EcommerceDataAnalysis") \
    .config("spark.sql.adaptive.enabled", "true") \
    .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
    .config("spark.local.dir", spark_temp_dir) \
    .config("spark.sql.warehouse.dir", spark_temp_dir) \
    .config("spark.ui.enabled", "true") \
    .config("spark.ui.port", "4040") \
    .config("spark.ui.killEnabled", "true") \
    .config("spark.driver.memory", "2g") \
    .config("spark.driver.maxResultSize", "1g") \
    .config("spark.executor.memory", "2g") \
    .config("spark.executor.memoryFraction", "0.8") \
    .config("spark.executor.cores", "2") \
    .config("spark.sql.execution.pyspark.udf.faulthandler.enabled", "true") \
    .config("spark.python.worker.faulthandler.enabled", "true") \
    .config("spark.sql.execution.arrow.pyspark.enabled", "false") \
    .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
    .config("spark.sql.execution.arrow.maxRecordsPerBatch", "1000") \
    .config("spark.sql.adaptive.skewJoin.enabled", "true") \
    .config("spark.sql.adaptive.localShuffleReader.enabled", "true") \
    .getOrCreate()

# Set log level to reduce verbosity
spark.sparkContext.setLogLevel("ERROR")

# --------------------------
# 4️⃣ Load CSV Data (HDFS with Local Fallback)
# --------------------------

def load_ecommerce_data():
    """Load Ecommerce CSV data from HDFS (with local fallback)"""
    hdfs_path = "hdfs://localhost:9000/data/ecommerce/Ecommerce.csv"
    local_path = "file:///P:/bigdata/Ecommerce.csv"
    
    # Only try HDFS if Hadoop is connected and file exists
    if hadoop_connected and hdfs_file_exists:
        try:
            df = spark.read.csv(hdfs_path, header=True, inferSchema=True)
            print(f"📊 Loaded {df.count()} records from HDFS")
        except Exception as hdfs_error:
            # Fallback to local file
            df = spark.read.csv(local_path, header=True, inferSchema=True)
            print(f"📊 Loaded {df.count()} records from local file")
    else:
        # Use local file directly
        df = spark.read.csv(local_path, header=True, inferSchema=True)
        print(f"📊 Loaded {df.count()} records from local file")
    
    # Clean column names
    if "Final_Price(Rs.)" in df.columns:
        df = df.withColumnRenamed("Final_Price(Rs.)", "Final_Price")
    
    return df

# Load the data
df = load_ecommerce_data()

# --------------------------
# 5️⃣ Ecommerce Data Analysis
# --------------------------

def perform_ecommerce_analysis(df):
    """Perform comprehensive ecommerce analysis"""
    try:
        df.cache()
        
        # 1. Total number of orders
        total_orders = df.count()
        print(f"📈 Total Orders: {total_orders:,}")
        
        # 2. Top 10 products by sales
        top_products = df.groupBy("Product_ID").agg(
            count("User_ID").alias("total_orders"),
            spark_sum("Final_Price").alias("total_sales")
        ).orderBy(col("total_sales").desc())
        
        top_products_list = top_products.limit(10).collect()
        print("Top 10 Products by Sales:")
        for i, row in enumerate(top_products_list, 1):
            print(f"{i:2d}. Product {row['Product_ID']}: ₹{row['total_sales']:.2f} ({row['total_orders']} orders)")
        
        # 3. Average order value
        avg_order_value = df.agg(avg("Final_Price").alias("average_order_value"))
        avg_value = avg_order_value.collect()[0]["average_order_value"]
        print(f"💰 Average Order Value: ₹{avg_value:.2f}")
        
        # 4. Sales by Category
        category_sales = df.groupBy("Category").agg(
            count("User_ID").alias("total_orders"),
            spark_sum("Final_Price").alias("total_sales"),
            avg("Final_Price").alias("avg_order_value")
        ).orderBy(col("total_sales").desc())
        
        category_list = category_sales.collect()
        print("Sales by Category:")
        for row in category_list:
            print(f"Category: {row['Category']} | Orders: {row['total_orders']} | Sales: ₹{row['total_sales']:.2f} | Avg: ₹{row['avg_order_value']:.2f}")
        
        # 5. Payment Method Analysis
        payment_analysis = df.groupBy("Payment_Method").agg(
            count("User_ID").alias("total_orders"),
            spark_sum("Final_Price").alias("total_sales")
        ).orderBy(col("total_sales").desc())
        
        payment_list = payment_analysis.collect()
        print("Payment Method Analysis:")
        for row in payment_list:
            print(f"Method: {row['Payment_Method']} | Orders: {row['total_orders']} | Sales: ₹{row['total_sales']:.2f}")
        
        df.unpersist()
        
        return {
            "total_orders": total_orders,
            "top_products": top_products,
            "avg_order_value": avg_order_value,
            "category_sales": category_sales,
            "payment_analysis": payment_analysis
        }
        
    except Exception as e:
        try:
            df.unpersist()
        except:
            pass
        raise e

# Perform the analysis
analysis_results = perform_ecommerce_analysis(df)

# --------------------------
# 6️⃣ Save Results to MongoDB
# --------------------------

def save_to_mongodb(analysis_results):
    """Save analysis results to MongoDB"""
    try:
        import pymongo
        client = pymongo.MongoClient("mongodb://127.0.0.1:27017/", serverSelectionTimeoutMS=5000)
        client.server_info()
        
        db = client["ecommerce_db"]
        
        # Save summary data
        summary_data = []
        summary_data.append({
            "metric": "total_orders",
            "value": float(analysis_results["total_orders"]),
            "description": "Total number of orders",
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
        })
        
        avg_value = analysis_results["avg_order_value"].collect()[0]["average_order_value"]
        summary_data.append({
            "metric": "average_order_value", 
            "value": float(avg_value),
            "description": "Average order value in ₹",
            "timestamp": time.strftime("%Y-%m-%d %H:%M:%S")
        })
        
        collection = db["sales_summary"]
        collection.drop()
        collection.insert_many(summary_data)
        
        # Save analysis report
        analysis_report = {
            "analysis_date": time.strftime("%Y-%m-%d %H:%M:%S"),
            "total_orders": int(analysis_results["total_orders"]),
            "average_order_value": float(avg_value),
            "status": "completed",
            "data_source": "HDFS" if hadoop_connected else "Local",
            "spark_version": spark.version
        }
        
        report_collection = db["analysis_report"]
        report_collection.drop()
        report_collection.insert_one(analysis_report)
        
        client.close()
        print("✅ Data saved to MongoDB")
        return True
        
    except Exception as e:
        print("❌ MongoDB save failed")
        return False

# Save results to MongoDB
mongodb_success = save_to_mongodb(analysis_results)

# --------------------------
# 7️⃣ Summary
# --------------------------

print(f"\n📊 Analysis Complete: {analysis_results['total_orders']:,} orders processed")
print(f"💰 Average Order Value: ₹{analysis_results['avg_order_value'].collect()[0]['average_order_value']:.2f}")
print(f"🔗 Hadoop: {'Connected' if hadoop_connected else 'Not Connected'}")
print(f"🔗 MongoDB: {'Connected' if mongodb_connected else 'Not Connected'}")
print(f"💾 MongoDB Save: {'Success' if mongodb_success else 'Failed'}")

# --------------------------
# 8️⃣ Main Execution
# --------------------------

def main():
    """Main execution function"""
    try:
        # Keep the script running for monitoring
        while True:
            time.sleep(60)
            
    except KeyboardInterrupt:
        try:
            spark.stop()
        except:
            pass
        return False
    except Exception as e:
        return False
    finally:
        try:
            cleanup_temp_dir()
        except:
            pass

if __name__ == "__main__":
    success = main()
    sys.exit(0 if success else 1)