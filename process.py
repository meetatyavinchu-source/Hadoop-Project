import pandas as pd
import os

# Get file from HDFS
os.system("hdfs dfs -get /input/amazon.csv amazon.csv")

# Load CSV
df = pd.read_csv("amazon.csv")

# Calculations
total_orders = len(df)
total_revenue = df['TotalAmount'].sum()
top_product = df['ProductName'].value_counts().idxmax()
top_city = df['City'].value_counts().idxmax()

# Create result
result = pd.DataFrame({
    'Metric': ['Total Orders', 'Total Revenue', 'Top Product', 'Top City'],
    'Value': [total_orders, total_revenue, top_product, top_city]
})

# Save result
result.to_csv("result.csv", index=False)

# Upload to HDFS
os.system("hdfs dfs -put -f result.csv /output/")

print("Processing Complete")
