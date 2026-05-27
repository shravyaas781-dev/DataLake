import pandas as pd
import matplotlib.pyplot as plt
import glob
import os

# 1. Find the CSV file in the gold layer (Spark names it randomly)
path = r'data/gold_layer/*.csv'
files = glob.glob(path)

if files:
    df = pd.read_csv(files[0])
    
    # 2. Create a bar chart
    plt.figure(figsize=(10, 6))
    plt.bar(df['diagnosis'], df['total_patients'], color=['skyblue', 'salmon'])
    
    plt.title('Medical Pipeline: Patient Diagnosis Distribution (Gold Layer)')
    plt.xlabel('Diagnosis')
    plt.ylabel('Number of Patients')
    plt.grid(axis='y', linestyle='--', alpha=0.7)
    
    # Save the report
    plt.savefig('final_report_chart.png')
    print("Dashboard Chart saved as 'final_report_chart.png'!")
    plt.show()
else:
    print("Gold layer CSV not found.")