import os
import shutil

# Define our storage tiers
HOT_STORAGE = "data/silver_layer"
COLD_STORAGE = "data/archive_cold_storage"

if not os.path.exists(COLD_STORAGE):
    os.makedirs(COLD_STORAGE)

print("--- COST OPTIMIZER STARTING (Hot vs Cold Tiering) ---")

# Logic: Any file larger than 1MB is moved to 'Cold' storage to save on High-Performance disk costs
for root, dirs, files in os.walk(HOT_STORAGE):
    for file in files:
        file_path = os.path.join(root, file)
        size_mb = os.path.getsize(file_path) / (1024 * 1024)
        
        if size_mb > 0.8: # Threshold for 'Large' medical images
            print(f"Moving {file} to COLD STORAGE (Saving Storage Costs...)")
            # In a real cloud, this would trigger an AWS S3 Tier change
            shutil.copy(file_path, os.path.join(COLD_STORAGE, file))

print("--- Cost Optimization Complete ---")