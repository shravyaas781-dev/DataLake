import pandas as pd
import matplotlib.pyplot as plt
import os

# 1. Load the Governance Log we made
import json
with open("data/lineage_governance_report.json", "r") as f:
    lineage = json.load(f)

print("--- GENERATING ENTERPRISE PIPELINE REPORT ---")

# 2. Visualize the results of the Smart Optimizer
labels = ['Cleaned (Silver)', 'Anomalies (Removed)']
sizes = [4955, 261] # Based on your previous runs
colors = ['#66b3ff', '#ff9999']

plt.figure(figsize=(8,8))
plt.pie(sizes, labels=labels, autopct='%1.1f%%', startangle=90, colors=colors)
plt.title(f"Healthcare Pipeline Quality Audit\nProcessed on: {lineage['timestamp']}")

# Save this as a PDF or PNG - This is your 'Legit' outcome
plt.savefig("Pipeline_Quality_Audit.png")
print("Report saved as 'Pipeline_Quality_Audit.png'. Show this in your presentation!")
plt.show()