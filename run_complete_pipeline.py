#!/usr/bin/env python
"""
Complete Pipeline Runner
Executes the entire Healthcare Data Lake pipeline in sequence
"""

import subprocess
import sys
import time
from datetime import datetime

def print_header(text):
    """Print formatted header"""
    print("\n" + "="*70)
    print(f"  {text}")
    print("="*70 + "\n")

def print_step(step_num, total_steps, description):
    """Print step information"""
    print(f"\n[Step {step_num}/{total_steps}] {description}")
    print("-" * 70)

def run_script(script_name, description):
    """Run a Python script and handle errors"""
    print(f"\n▶ Running: {script_name}")
    print(f"  {description}")
    
    start_time = time.time()
    
    try:
        result = subprocess.run(
            [sys.executable, script_name],
            capture_output=False,
            text=True,
            check=True
        )
        
        elapsed = time.time() - start_time
        print(f"\n✓ Completed in {elapsed:.1f} seconds")
        return True
        
    except subprocess.CalledProcessError as e:
        print(f"\n✗ Error running {script_name}")
        print(f"  Exit code: {e.returncode}")
        return False
    except FileNotFoundError:
        print(f"\n✗ Script not found: {script_name}")
        return False
    except Exception as e:
        print(f"\n✗ Unexpected error: {str(e)}")
        return False

def main():
    """Run complete pipeline"""
    print_header("HEALTHCARE DATA LAKE - COMPLETE PIPELINE RUNNER")
    print(f"Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    pipeline_start = time.time()
    
    # Define pipeline steps
    steps = [
        {
            'script': '01_bronze_ingestion.py',
            'description': 'Bronze Layer - Data Ingestion',
            'estimated': '5-10 minutes'
        },
        {
            'script': '02_silver_optimizer.py',
            'description': 'Silver Layer - Cleaning & ML',
            'estimated': '10-15 minutes'
        },
        {
            'script': '03_gold_consumer.py',
            'description': 'Gold Layer - Analytics',
            'estimated': '2-3 minutes'
        },
        {
            'script': 'query_optimizer_simple.py',
            'description': 'Query Optimization',
            'estimated': '15-20 minutes'
        },
        {
            'script': 'data_lake_visualizer.py',
            'description': 'Generate Visualizations',
            'estimated': '1-2 minutes'
        }
    ]
    
    total_steps = len(steps)
    completed_steps = 0
    
    # Run each step
    for i, step in enumerate(steps, 1):
        print_step(i, total_steps, step['description'])
        print(f"  Estimated time: {step['estimated']}")
        
        success = run_script(step['script'], step['description'])
        
        if success:
            completed_steps += 1
        else:
            print(f"\n⚠️  Pipeline stopped at step {i}/{total_steps}")
            print(f"   {completed_steps} steps completed successfully")
            print(f"\n   To continue, fix the error and run:")
            print(f"   python {step['script']}")
            return False
    
    # Pipeline completed
    pipeline_elapsed = time.time() - pipeline_start
    
    print_header("PIPELINE COMPLETE!")
    print(f"✓ All {completed_steps}/{total_steps} steps completed successfully")
    print(f"✓ Total time: {pipeline_elapsed/60:.1f} minutes")
    print(f"✓ Finished at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    
    print("\n" + "="*70)
    print("NEXT STEPS:")
    print("="*70)
    print("\n1. Launch Optimizer Dashboard:")
    print("   streamlit run optimizer_dashboard.py")
    print("\n2. Launch Main Dashboard:")
    print("   streamlit run 12_streamlit_app.py")
    print("\n3. Start ML API:")
    print("   python 07_ml_serving_api.py")
    print("\n4. View Visualizations:")
    print("   Open HTML files in: data/optimization/visualizations/")
    print("\n" + "="*70 + "\n")
    
    return True

if __name__ == "__main__":
    try:
        success = main()
        sys.exit(0 if success else 1)
    except KeyboardInterrupt:
        print("\n\n⚠️  Pipeline interrupted by user")
        sys.exit(1)
    except Exception as e:
        print(f"\n\n✗ Fatal error: {str(e)}")
        sys.exit(1)
