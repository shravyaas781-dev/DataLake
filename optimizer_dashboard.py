# optimizer_dashboard.py
"""
Query Optimizer Dashboard
Interactive Streamlit dashboard combining optimization results and visualizations
"""

import streamlit as st
import json
import os
import pandas as pd

# Page config
st.set_page_config(
    page_title="Data Lake Query Optimizer",
    page_icon="🚀",
    layout="wide"
)

# Custom CSS
st.markdown("""
<style>
    .big-metric {
        font-size: 3rem;
        font-weight: bold;
        color: #2E75B6;
    }
    .improvement {
        color: #28a745;
        font-weight: bold;
    }
</style>
""", unsafe_allow_html=True)

# Title
st.title("🚀 Data Lake Query Optimizer")
st.markdown("**Healthcare Data Lake Performance Analysis**")
st.markdown("---")

# Load results
results_file = "data/optimization/results.json"

if not os.path.exists(results_file):
    st.error("❌ No optimization results found!")
    st.info("""
    **To generate results, run:**
    ```bash
    python query_optimizer_simple.py
    ```
    """)
    st.stop()

with open(results_file, 'r') as f:
    results = json.load(f)

# Main metrics
st.header("📊 Performance Overview")

col1, col2, col3, col4 = st.columns(4)

with col1:
    speedup = results['improvement']['speedup_factor']
    st.metric(
        "Speedup Factor",
        f"{speedup:.2f}x",
        "faster"
    )

with col2:
    improvement = results['improvement']['avg_improvement_pct']
    st.metric(
        "Avg Improvement",
        f"{improvement:.1f}%",
        "query time reduced"
    )

with col3:
    time_saved = results['improvement']['time_saved_seconds']
    st.metric(
        "Time Saved",
        f"{time_saved:.1f}s",
        "across all queries"
    )

with col4:
    fast_increase = results['improvement']['fast_queries_increase']
    st.metric(
        "Fast Queries",
        f"+{fast_increase}",
        "queries under 1 second"
    )

st.markdown("---")

# Tabs
tab1, tab2, tab3, tab4 = st.tabs(["Performance Comparison", "Data Layout", "Visualizations", "Raw Data"])

with tab1:
    st.header("📈 Performance Comparison")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Before Optimization")
        baseline = results['baseline']
        st.write(f"**Average Time:** {baseline['avg_time']:.3f}s")
        st.write(f"**P95 Latency:** {baseline['p95_time']:.3f}s")
        st.write(f"**Fast Queries:** {baseline['fast_queries_count']}")
        st.write(f"**Total Time:** {baseline['total_time']:.2f}s")
    
    with col2:
        st.subheader("After Optimization")
        optimized = results['optimized']
        st.write(f"**Average Time:** {optimized['avg_time']:.3f}s")
        st.write(f"**P95 Latency:** {optimized['p95_time']:.3f}s")
        st.write(f"**Fast Queries:** {optimized['fast_queries_count']}")
        st.write(f"**Total Time:** {optimized['total_time']:.2f}s")
    
    st.markdown("---")
    
    # Performance breakdown
    st.subheader("Detailed Breakdown")
    
    comparison_df = pd.DataFrame({
        'Metric': ['Average Time', 'P50 Time', 'P95 Time', 'Min Time', 'Max Time'],
        'Before (s)': [
            baseline['avg_time'],
            baseline['p50_time'],
            baseline['p95_time'],
            baseline['min_time'],
            baseline['max_time']
        ],
        'After (s)': [
            optimized['avg_time'],
            optimized['p50_time'],
            optimized['p95_time'],
            optimized['min_time'],
            optimized['max_time']
        ]
    })
    
    comparison_df['Improvement %'] = ((comparison_df['Before (s)'] - comparison_df['After (s)']) / comparison_df['Before (s)'] * 100).round(1)
    
    st.dataframe(comparison_df, use_container_width=True)

with tab2:
    st.header("💾 Data Layout Analysis")
    
    before_layout = results['data_layout']['before']
    after_layout = results['data_layout']['after']
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.subheader("Before Optimization")
        st.write(f"**Partitions:** {before_layout['num_partitions']}")
        st.write(f"**Files:** {before_layout['num_files']}")
        st.write(f"**Size:** {before_layout['size_mb']:.2f} MB")
        st.write(f"**Records/Partition:** {before_layout['records_per_partition']:.0f}")
        
        st.markdown("**Data Distribution:**")
        for diagnosis, count in before_layout['diagnosis_distribution'].items():
            st.write(f"- {diagnosis}: {count} records")
    
    with col2:
        st.subheader("After Optimization")
        st.write(f"**Partitions:** {after_layout['num_partitions']}")
        st.write(f"**Files:** {after_layout['num_files']}")
        st.write(f"**Size:** {after_layout['size_mb']:.2f} MB")
        st.write(f"**Records/Partition:** {after_layout['records_per_partition']:.0f}")
        
        st.markdown("**Data Distribution:**")
        for diagnosis, count in after_layout['diagnosis_distribution'].items():
            st.write(f"- {diagnosis}: {count} records")

with tab3:
    st.header("📊 Interactive Visualizations")
    
    viz_dir = "data/optimization/visualizations"
    
    if not os.path.exists(viz_dir):
        st.warning("⚠️ Visualizations not generated yet.")
        st.info("""
        **To generate visualizations, run:**
        ```bash
        python data_lake_visualizer.py
        ```
        """)
    else:
        viz_files = [
            ('Partition Layout', 'partition_layout.html'),
            ('Query Performance Heatmap', 'query_heatmap.html'),
            ('Medallion Architecture', 'medallion_architecture.html'),
            ('Improvement Summary', 'improvement_summary.html')
        ]
        
        for title, filename in viz_files:
            file_path = os.path.join(viz_dir, filename)
            if os.path.exists(file_path):
                st.subheader(title)
                with open(file_path, 'r', encoding='utf-8') as f:
                    st.components.v1.html(f.read(), height=600, scrolling=True)
            else:
                st.warning(f"⚠️ {title} not found")

with tab4:
    st.header("📄 Raw Data")
    
    st.subheader("Complete Results JSON")
    st.json(results)
    
    st.subheader("Download Options")
    
    col1, col2 = st.columns(2)
    
    with col1:
        st.download_button(
            "Download Results JSON",
            data=json.dumps(results, indent=2),
            file_name="optimization_results.json",
            mime="application/json"
        )
    
    with col2:
        # Create CSV of detailed results
        if 'detailed_results' in results['baseline']:
            baseline_df = pd.DataFrame(results['baseline']['detailed_results'])
            optimized_df = pd.DataFrame(results['optimized']['detailed_results'])
            
            combined_df = baseline_df.merge(
                optimized_df,
                on='query_id',
                suffixes=('_before', '_after')
            )
            
            st.download_button(
                "Download Detailed CSV",
                data=combined_df.to_csv(index=False),
                file_name="query_comparison.csv",
                mime="text/csv"
            )

st.markdown("---")
st.markdown("*Query Optimizer Dashboard v1.0 - Healthcare Data Lake Project*")
