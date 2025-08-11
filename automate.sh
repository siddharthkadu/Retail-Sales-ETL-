#!/bin/bash

# ====== CONFIGURATION ======
S3_BUCKET="retail-etl-input"
S3_FILE="Online Retail.csv"     # Case-sensitive
LOCAL_PATH="/home/ubuntu"
LOCAL_FILE="$LOCAL_PATH/$S3_FILE"
OUTPUT_PATH="/home/ubuntu/output"  # Adjust to where etl.py writes output
PYSPARK_SCRIPT="/home/ubuntu/retail_etl.py"


# ====== STEP 0: Clean up existing data ======
echo "Cleaning up existing input and output..."

# Remove local input file if it exists
if [ -f "$LOCAL_FILE" ]; then
    rm "$LOCAL_FILE"
    echo "Deleted existing input file: $LOCAL_FILE"
fi

# Remove output directory if it exists
if [ -d "$OUTPUT_PATH" ]; then
    rm -rf "$OUTPUT_PATH"
    echo "Deleted existing output directory: $OUTPUT_PATH"
fi

# ====== STEP 1: Copy file from S3 to EC2 ======
echo "Downloading data from S3..."
aws s3 cp "s3://$S3_BUCKET/$S3_FILE" "$LOCAL_PATH"
if [ $? -ne 0 ]; then
    echo "Failed to download file from S3. Exiting."
    exit 1
fi
echo "File downloaded successfully to $LOCAL_PATH"

# ====== STEP 2: Run Spark job ======
echo "Running Spark job..."
spark-submit "$PYSPARK_SCRIPT"
if [ $? -ne 0 ]; then
    echo "Spark script failed."
    exit 1
fi

echo "Spark script completed successfully."
