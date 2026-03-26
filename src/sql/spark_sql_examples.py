import sys
import os
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.sql import functions as F
from pyspark.sql.types import *
from pyspark.sql.window import Window
from config.spark_config import create_spark_session

def create_sample_datasets(spark):
    """Create employee and project sample datasets for SQL demonstration."""

    # Employee records
    employees_schema = StructType([
        StructField("emp_id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("salary", IntegerType(), True),
        StructField("hire_date", StringType(), True),
        StructField("manager_id", IntegerType(), True)
    ])
    
    employees_data = [
        (1, "John Doe", "Engineering", 75000, "2020-01-15", None),
        (2, "Jane Smith", "Engineering", 80000, "2019-03-20", 1),
        (3, "Bob Johnson", "Sales", 60000, "2021-06-10", None),
        (4, "Alice Brown", "Sales", 65000, "2020-11-05", 3),
        (5, "Charlie Wilson", "Marketing", 55000, "2022-02-14", None),
        (6, "Diana Davis", "Engineering", 85000, "2018-09-12", 1),
        (7, "Eve Miller", "HR", 50000, "2021-04-18", None),
        (8, "Frank Garcia", "Engineering", 70000, "2020-08-25", 2)
    ]
    
    employees_df = spark.createDataFrame(employees_data, employees_schema)
    
    # Project records
    projects_schema = StructType([
        StructField("project_id", IntegerType(), True),
        StructField("project_name", StringType(), True),
        StructField("department", StringType(), True),
        StructField("budget", IntegerType(), True),
        StructField("start_date", StringType(), True),
        StructField("status", StringType(), True)
    ])
    
    projects_data = [
        (101, "Web Platform", "Engineering", 500000, "2023-01-01", "Active"),
        (102, "Mobile App", "Engineering", 300000, "2023-03-15", "Active"),
        (103, "Marketing Campaign", "Marketing", 100000, "2023-02-01", "Completed"),
        (104, "Sales Analytics", "Sales", 150000, "2023-04-01", "Active"),
        (105, "HR System", "HR", 200000, "2023-05-01", "Planning")
    ]
    
    projects_df = spark.createDataFrame(projects_data, projects_schema)
    
    return employees_df, projects_df

def basic_sql_operations(spark, employees_df, projects_df):
    """Basic SQL operations: SELECT, WHERE, GROUP BY."""
    print("=== BASIC SQL OPERATIONS ===")
    
    # Register as temporary views
    employees_df.createOrReplaceTempView("employees")
    projects_df.createOrReplaceTempView("projects")
    
    # 1. Simple SELECT
    print("\n1. All employees:")
    spark.sql("SELECT * FROM employees").show()
    
    # 2. WHERE clause
    print("\n2. Engineering employees:")
    spark.sql("""
        SELECT name, salary 
        FROM employees 
        WHERE department = 'Engineering'
        ORDER BY salary DESC
    """).show()
    
    # 3. GROUP BY and aggregations
    print("\n3. Average salary by department:")
    spark.sql("""
        SELECT department, 
               AVG(salary) as avg_salary,
               COUNT(*) as emp_count,
               MAX(salary) as max_salary,
               MIN(salary) as min_salary
        FROM employees 
        GROUP BY department
        ORDER BY avg_salary DESC
    """).show()

def advanced_sql_operations(spark):
    """Advanced SQL: JOINs, window functions (RANK, ROW_NUMBER, LAG), and CTEs."""
    print("\n=== ADVANCED SQL OPERATIONS ===")
    
    # 4. JOINs
    print("\n4. Employees with their department projects:")
    spark.sql("""
        SELECT e.name, e.department, p.project_name, p.budget, p.status
        FROM employees e
        LEFT JOIN projects p ON e.department = p.department
        ORDER BY e.department, e.name
    """).show()
    
    # 5. Window functions
    print("\n5. Salary ranking within departments:")
    spark.sql("""
        SELECT name, department, salary,
               RANK() OVER (PARTITION BY department ORDER BY salary DESC) as salary_rank,
               ROW_NUMBER() OVER (PARTITION BY department ORDER BY salary DESC) as row_num,
               LAG(salary) OVER (PARTITION BY department ORDER BY salary DESC) as prev_salary
        FROM employees
        ORDER BY department, salary_rank
    """).show()
    
    # 6. CTEs (Common Table Expressions)
    print("\n6. Department statistics with CTEs:")
    spark.sql("""
        WITH dept_stats AS (
            SELECT department,
                   AVG(salary) as avg_salary,
                   COUNT(*) as emp_count
            FROM employees
            GROUP BY department
        ),
        dept_budgets AS (
            SELECT department,
                   SUM(budget) as total_budget
            FROM projects
            WHERE status = 'Active'
            GROUP BY department
        )
        SELECT ds.department,
               ds.avg_salary,
               ds.emp_count,
               COALESCE(db.total_budget, 0) as active_budget,
               ROUND(COALESCE(db.total_budget, 0) / ds.emp_count, 2) as budget_per_employee
        FROM dept_stats ds
        LEFT JOIN dept_budgets db ON ds.department = db.department
        ORDER BY ds.avg_salary DESC
    """).show()

def dataframe_api_examples(employees_df, projects_df):
    """DataFrame API equivalents: groupBy/agg and window functions without SQL strings."""
    print("\n=== DATAFRAME API EXAMPLES ===")
    
    # 7. DataFrame operations equivalent to SQL
    print("\n7. DataFrame API - Department salary analysis:")
    dept_analysis = employees_df \
        .groupBy("department") \
        .agg(
            F.avg("salary").alias("avg_salary"),
            F.count("*").alias("emp_count"),
            F.max("salary").alias("max_salary"),
            F.min("salary").alias("min_salary")
        ) \
        .orderBy(F.desc("avg_salary"))
    
    dept_analysis.show()
    
    # 8. Window functions with DataFrame API
    print("\n8. DataFrame API - Salary percentiles:")
    window_spec = Window.partitionBy("department").orderBy("salary")
    
    salary_percentiles = employees_df \
        .withColumn("salary_rank", F.rank().over(window_spec)) \
        .withColumn("salary_percentile", F.percent_rank().over(window_spec)) \
        .withColumn("running_avg", F.avg("salary").over(window_spec.rowsBetween(Window.unboundedPreceding, Window.currentRow))) \
        .select("name", "department", "salary", "salary_rank", 
                F.round("salary_percentile", 2).alias("percentile"),
                F.round("running_avg", 2).alias("running_avg"))
    
    salary_percentiles.show()

def complex_analytics(spark):
    """Complex analytics: cohort analysis, department performance with CASE and multi-join."""
    print("\n=== COMPLEX ANALYTICS ===")
    
    # 9. Cohort analysis simulation
    print("\n9. Employee hiring cohorts:")
    spark.sql("""
        SELECT 
            YEAR(TO_DATE(hire_date, 'yyyy-MM-dd')) as hire_year,
            department,
            COUNT(*) as hires,
            AVG(salary) as avg_starting_salary,
            ROUND(AVG(salary) / (SELECT AVG(salary) FROM employees) * 100, 2) as salary_index
        FROM employees
        GROUP BY YEAR(TO_DATE(hire_date, 'yyyy-MM-dd')), department
        ORDER BY hire_year, department
    """).show()
    
    # 10. Advanced aggregations
    print("\n10. Department performance metrics:")
    spark.sql("""
        SELECT 
            e.department,
            COUNT(DISTINCT e.emp_id) as total_employees,
            COUNT(DISTINCT p.project_id) as active_projects,
            COALESCE(SUM(p.budget), 0) as total_budget,
            AVG(e.salary) as avg_salary,
            CASE 
                WHEN COUNT(DISTINCT p.project_id) > 0 
                THEN ROUND(COALESCE(SUM(p.budget), 0) / COUNT(DISTINCT e.emp_id), 2)
                ELSE 0 
            END as budget_per_employee,
            CASE
                WHEN AVG(e.salary) > 70000 THEN 'High Pay'
                WHEN AVG(e.salary) > 60000 THEN 'Medium Pay'
                ELSE 'Standard Pay'
            END as pay_category
        FROM employees e
        LEFT JOIN projects p ON e.department = p.department AND p.status = 'Active'
        GROUP BY e.department
        ORDER BY total_budget DESC
    """).show()

def main():
    """Main SQL demonstration"""
    spark = create_spark_session("Spark_SQL_Demo")
    
    try:
        print("Starting Spark SQL Demonstration...")
        
        # Create sample data
        print("Creating sample datasets...")
        employees_df, projects_df = create_sample_datasets(spark)
        
        # Convert date columns
        employees_df = employees_df.withColumn("hire_date", F.to_date("hire_date", "yyyy-MM-dd"))
        projects_df = projects_df.withColumn("start_date", F.to_date("start_date", "yyyy-MM-dd"))
        
        # Basic SQL operations
        basic_sql_operations(spark, employees_df, projects_df)
        
        # Advanced SQL operations
        advanced_sql_operations(spark)
        
        # DataFrame API examples
        dataframe_api_examples(employees_df, projects_df)
        
        # Complex analytics
        complex_analytics(spark)
        
        print("\nSQL demonstration completed successfully!")
        
    except Exception as e:
        print(f"Error in SQL demonstration: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()