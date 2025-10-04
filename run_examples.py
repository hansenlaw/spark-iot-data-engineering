#!/usr/bin/env python3
"""
Script untuk menjalankan semua contoh dalam portfolio Spark
"""

import subprocess
import sys
import os
import time

def run_command(command, description):
    """Menjalankan command dan menampilkan output"""
    print(f"\n{'='*60}")
    print(f"Running: {description}")
    print(f"Command: {command}")
    print(f"{'='*60}")
    
    try:
        result = subprocess.run(
            command, 
            shell=True, 
            capture_output=True, 
            text=True,
            cwd=os.path.dirname(os.path.abspath(__file__))
        )
        
        if result.stdout:
            print("OUTPUT:")
            print(result.stdout)
        
        if result.stderr:
            print("ERRORS:")
            print(result.stderr)
            
        if result.returncode != 0:
            print(f"Command failed with return code: {result.returncode}")
            return False
        else:
            print("✅ Command completed successfully!")
            return True
            
    except Exception as e:
        print(f"❌ Error running command: {str(e)}")
        return False

def main():
    """Main function untuk menjalankan semua contoh"""
    print("🚀 Starting Spark Portfolio Demo")
    print("This will run all examples in the portfolio")
    
    # Check if PySpark is installed
    try:
        import pyspark
        print(f"✅ PySpark version {pyspark.__version__} found")
    except ImportError:
        print("❌ PySpark not found. Please install it first:")
        print("pip install pyspark")
        return
    
    examples = [
        {
            "command": "python src/batch_processing/etl_pipeline.py",
            "description": "ETL Pipeline Demo",
            "wait": 2
        },
        {
            "command": "python src/sql/spark_sql_examples.py",
            "description": "Spark SQL Examples",
            "wait": 2
        },
        {
            "command": "python src/data_quality/data_validation.py",
            "description": "Data Quality Validation",
            "wait": 3
        },
        {
            "command": "python src/batch_processing/daily_batch_pipeline.py",
            "description": "Daily Batch Processing Pipeline",
            "wait": 2
        }
    ]
    
    successful = 0
    total = len(examples)
    
    for i, example in enumerate(examples, 1):
        print(f"\n🔄 Running example {i}/{total}")
        
        success = run_command(example["command"], example["description"])
        
        if success:
            successful += 1
        
        if i < total:  # Don't wait after the last example
            print(f"⏳ Waiting {example['wait']} seconds before next example...")
            time.sleep(example["wait"])
    
    print(f"\n{'='*60}")
    print(f"📊 SUMMARY")
    print(f"{'='*60}")
    print(f"✅ Successful: {successful}/{total}")
    print(f"❌ Failed: {total - successful}/{total}")
    
    if successful == total:
        print("🎉 All examples completed successfully!")
    else:
        print("⚠️  Some examples failed. Check the output above for details.")
    
    print("\n📝 Next steps:")
    print("1. Check the generated outputs in /tmp/spark_portfolio/")
    print("2. Open the Jupyter notebook: jupyter notebook notebooks/spark_portfolio_demo.ipynb")
    print("3. Explore individual examples in the src/ directory")

if __name__ == "__main__":
    main()