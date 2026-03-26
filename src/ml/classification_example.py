import sys
import os
import tempfile
sys.path.append(os.path.join(os.path.dirname(__file__), '../../'))

from pyspark.ml import Pipeline
from pyspark.ml.classification import RandomForestClassifier, LogisticRegression
from pyspark.ml.feature import VectorAssembler, StringIndexer, StandardScaler
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.sql import functions as F
from pyspark.sql.types import *
from config.spark_config import create_spark_session

def create_iris_dataset(spark):
    """Create a 16-sample Iris dataset to demonstrate the MLlib Pipeline API."""
    schema = StructType([
        StructField("sepal_length", DoubleType(), True),
        StructField("sepal_width", DoubleType(), True),
        StructField("petal_length", DoubleType(), True),
        StructField("petal_width", DoubleType(), True),
        StructField("species", StringType(), True)
    ])
    
    # Sample Iris data
    data = [
        (5.1, 3.5, 1.4, 0.2, "setosa"),
        (4.9, 3.0, 1.4, 0.2, "setosa"),
        (4.7, 3.2, 1.3, 0.2, "setosa"),
        (7.0, 3.2, 4.7, 1.4, "versicolor"),
        (6.4, 3.2, 4.5, 1.5, "versicolor"),
        (6.9, 3.1, 4.9, 1.5, "versicolor"),
        (6.3, 3.3, 6.0, 2.5, "virginica"),
        (5.8, 2.7, 5.1, 1.9, "virginica"),
        (7.1, 3.0, 5.9, 2.1, "virginica"),
        (6.3, 2.9, 5.6, 1.8, "virginica"),
        (5.0, 3.6, 1.4, 0.2, "setosa"),
        (5.4, 3.9, 1.7, 0.4, "setosa"),
        (6.0, 2.2, 4.0, 1.0, "versicolor"),
        (6.2, 2.2, 4.5, 1.5, "versicolor"),
        (6.7, 3.1, 5.6, 2.4, "virginica"),
        (6.9, 3.1, 5.1, 2.3, "virginica")
    ]
    
    return spark.createDataFrame(data, schema)

def prepare_features(df):
    """Set up feature engineering pipeline stages: StringIndexer, VectorAssembler, StandardScaler."""

    # Encode species string labels as numeric indices
    label_indexer = StringIndexer(inputCol="species", outputCol="label")

    # Combine all feature columns into a single vector
    feature_cols = ["sepal_length", "sepal_width", "petal_length", "petal_width"]
    vector_assembler = VectorAssembler(inputCols=feature_cols, outputCol="raw_features")

    # Normalize features to mean=0, std=1
    scaler = StandardScaler(inputCol="raw_features", outputCol="features")
    
    return label_indexer, vector_assembler, scaler

def train_random_forest(train_df):
    """Training Random Forest model"""
    print("Training Random Forest...")
    
    # Prepare features
    label_indexer, vector_assembler, scaler = prepare_features(train_df)
    
    # Random Forest classifier
    rf = RandomForestClassifier(
        featuresCol="features",
        labelCol="label",
        numTrees=10,
        maxDepth=5,
        seed=42
    )
    
    # Create pipeline
    pipeline = Pipeline(stages=[label_indexer, vector_assembler, scaler, rf])
    
    # Train model
    model = pipeline.fit(train_df)
    
    return model

def train_logistic_regression(train_df):
    """Training Logistic Regression model"""
    print("Training Logistic Regression...")
    
    # Prepare features
    label_indexer, vector_assembler, scaler = prepare_features(train_df)
    
    # Logistic Regression classifier
    lr = LogisticRegression(
        featuresCol="features",
        labelCol="label",
        maxIter=100,
        regParam=0.01
    )
    
    # Create pipeline
    pipeline = Pipeline(stages=[label_indexer, vector_assembler, scaler, lr])
    
    # Train model
    model = pipeline.fit(train_df)
    
    return model

def evaluate_model(model, test_df, model_name):
    """Evaluasi model"""
    print(f"\n=== Evaluating {model_name} ===")
    
    # Make predictions
    predictions = model.transform(test_df)
    
    # Show predictions
    predictions.select("species", "label", "prediction", "probability").show(10)
    
    # Evaluate accuracy
    evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="accuracy"
    )
    
    accuracy = evaluator.evaluate(predictions)
    print(f"{model_name} Accuracy: {accuracy:.4f}")
    
    # Precision and Recall
    precision_evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="weightedPrecision"
    )
    
    recall_evaluator = MulticlassClassificationEvaluator(
        labelCol="label",
        predictionCol="prediction",
        metricName="weightedRecall"
    )
    
    precision = precision_evaluator.evaluate(predictions)
    recall = recall_evaluator.evaluate(predictions)
    
    print(f"{model_name} Precision: {precision:.4f}")
    print(f"{model_name} Recall: {recall:.4f}")
    
    return accuracy, precision, recall

def feature_importance_analysis(model, model_name):
    """Analisis feature importance untuk Random Forest"""
    if model_name == "Random Forest":
        rf_model = model.stages[-1]  # Last stage is the RF model
        feature_names = ["sepal_length", "sepal_width", "petal_length", "petal_width"]
        
        print(f"\n=== Feature Importance - {model_name} ===")
        importances = rf_model.featureImportances.toArray()
        
        for i, importance in enumerate(importances):
            print(f"{feature_names[i]}: {importance:.4f}")

def main():
    """Main machine learning pipeline"""
    spark = create_spark_session("ML_Classification")
    
    try:
        print("Starting Machine Learning Pipeline...")
        
        # Load data
        print("1. Loading Iris dataset...")
        df = create_iris_dataset(spark)
        
        print("Dataset overview:")
        df.show()
        df.printSchema()
        
        # Data exploration
        print("\n2. Data Exploration:")
        df.groupBy("species").count().show()
        
        # Split data
        print("\n3. Splitting data...")
        train_df, test_df = df.randomSplit([0.8, 0.2], seed=42)
        
        print(f"Training set: {train_df.count()} samples")
        print(f"Test set: {test_df.count()} samples")
        
        # Train models
        print("\n4. Training models...")
        rf_model = train_random_forest(train_df)
        lr_model = train_logistic_regression(train_df)
        
        # Evaluate models
        print("\n5. Evaluating models...")
        rf_accuracy, rf_precision, rf_recall = evaluate_model(rf_model, test_df, "Random Forest")
        lr_accuracy, lr_precision, lr_recall = evaluate_model(lr_model, test_df, "Logistic Regression")
        
        # Feature importance
        feature_importance_analysis(rf_model, "Random Forest")
        
        # Model comparison
        print("\n=== Model Comparison ===")
        print(f"Random Forest - Accuracy: {rf_accuracy:.4f}, Precision: {rf_precision:.4f}, Recall: {rf_recall:.4f}")
        print(f"Logistic Regression - Accuracy: {lr_accuracy:.4f}, Precision: {lr_precision:.4f}, Recall: {lr_recall:.4f}")
        
        # Save best model
        best_model = rf_model if rf_accuracy > lr_accuracy else lr_model
        best_model_name = "Random Forest" if rf_accuracy > lr_accuracy else "Logistic Regression"
        
        print(f"\nBest model: {best_model_name}")
        model_path = os.path.join(tempfile.gettempdir(), "spark_portfolio", "best_model")
        try:
            best_model.write().overwrite().save(model_path)
            print(f"Model saved to: {model_path}")
        except Exception as save_err:
            print(f"Note: Model save skipped on this platform ({type(save_err).__name__})")
            print(f"Training and evaluation completed successfully - model persistence requires Hadoop native libs.")

        print("\nML Pipeline completed successfully!")
        
    except Exception as e:
        print(f"Error in ML pipeline: {str(e)}")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()