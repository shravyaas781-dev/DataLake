# data_lake_visualizer.py
"""
Data Lake Visualizer
Creates interactive visualizations of data organization and query patterns
"""

import json
import plotly.graph_objects as go
import plotly.express as px
from plotly.subplots import make_subplots
import networkx as nx
import os

class DataLakeVisualizer:
    def __init__(self, results_file="data/optimization/results.json"):
        self.results_file = results_file
        self.results = self.load_results()
        self.output_dir = "data/optimization/visualizations"
        os.makedirs(self.output_dir, exist_ok=True)
    
    def load_results(self):
        """Load optimization results"""
        with open(self.results_file, 'r') as f:
            return json.load(f)
    
    def create_partition_layout_viz(self):
        """Create before/after partition layout visualization"""
        before = self.results['data_layout']['before']
        after = self.results['data_layout']['after']
        
        # Create subplots
        fig = make_subplots(
            rows=1, cols=2,
            subplot_titles=('Before Optimization', 'After Optimization'),
            specs=[[{'type': 'domain'}, {'type': 'domain'}]]
        )
        
        # Before - partition visualization
        before_labels = list(before['diagnosis_distribution'].keys())
        before_values = list(before['diagnosis_distribution'].values())
        
        fig.add_trace(go.Pie(
            labels=before_labels,
            values=before_values,
            name="Before",
            marker=dict(colors=['#FF6B6B', '#4ECDC4', '#95E1D3']),
            hole=0.3
        ), row=1, col=1)
        
        # After - partition visualization
        after_labels = list(after['diagnosis_distribution'].keys())
        after_values = list(after['diagnosis_distribution'].values())
        
        fig.add_trace(go.Pie(
            labels=after_labels,
            values=after_values,
            name="After",
            marker=dict(colors=['#FF6B6B', '#4ECDC4', '#95E1D3']),
            hole=0.3
        ), row=1, col=2)
        
        fig.update_layout(
            title_text="Data Distribution Across Partitions",
            showlegend=True,
            height=500
        )
        
        # Add annotations
        fig.add_annotation(
            text=f"Partitions: {before['num_partitions']}<br>Files: {before['num_files']}<br>Size: {before['size_mb']:.1f}MB",
            xref="paper", yref="paper",
            x=0.2, y=-0.1, showarrow=False,
            font=dict(size=10)
        )
        
        fig.add_annotation(
            text=f"Partitions: {after['num_partitions']}<br>Files: {after['num_files']}<br>Size: {after['size_mb']:.1f}MB",
            xref="paper", yref="paper",
            x=0.8, y=-0.1, showarrow=False,
            font=dict(size=10)
        )
        
        output_file = f"{self.output_dir}/partition_layout.html"
        fig.write_html(output_file)
        print(f"[OK] Partition layout saved to: {output_file}")
        
        return output_file
    
    def create_query_heatmap(self):
        """Create heatmap of query performance"""
        baseline_results = self.results['baseline']['detailed_results']
        optimized_results = self.results['optimized']['detailed_results']
        
        # Group by query type
        query_types = ['diagnosis_filter', 'patient_lookup', 'aggregation']
        
        # Calculate average times
        baseline_by_type = {qt: [] for qt in query_types}
        optimized_by_type = {qt: [] for qt in query_types}
        
        for result in baseline_results:
            baseline_by_type[result['query_type']].append(result['execution_time'])
        
        for result in optimized_results:
            optimized_by_type[result['query_type']].append(result['execution_time'])
        
        # Prepare data for heatmap
        query_type_labels = ['Diagnosis Filter', 'Patient Lookup', 'Aggregation']
        
        baseline_avgs = [
            sum(baseline_by_type['diagnosis_filter']) / len(baseline_by_type['diagnosis_filter']) if baseline_by_type['diagnosis_filter'] else 0,
            sum(baseline_by_type['patient_lookup']) / len(baseline_by_type['patient_lookup']) if baseline_by_type['patient_lookup'] else 0,
            sum(baseline_by_type['aggregation']) / len(baseline_by_type['aggregation']) if baseline_by_type['aggregation'] else 0
        ]
        
        optimized_avgs = [
            sum(optimized_by_type['diagnosis_filter']) / len(optimized_by_type['diagnosis_filter']) if optimized_by_type['diagnosis_filter'] else 0,
            sum(optimized_by_type['patient_lookup']) / len(optimized_by_type['patient_lookup']) if optimized_by_type['patient_lookup'] else 0,
            sum(optimized_by_type['aggregation']) / len(optimized_by_type['aggregation']) if optimized_by_type['aggregation'] else 0
        ]
        
        # Create grouped bar chart
        fig = go.Figure()
        
        fig.add_trace(go.Bar(
            name='Before Optimization',
            x=query_type_labels,
            y=baseline_avgs,
            marker_color='#FF6B6B'
        ))
        
        fig.add_trace(go.Bar(
            name='After Optimization',
            x=query_type_labels,
            y=optimized_avgs,
            marker_color='#4ECDC4'
        ))
        
        fig.update_layout(
            title='Query Performance by Type',
            xaxis_title='Query Type',
            yaxis_title='Average Execution Time (seconds)',
            barmode='group',
            height=500
        )
        
        output_file = f"{self.output_dir}/query_heatmap.html"
        fig.write_html(output_file)
        print(f"[OK] Query heatmap saved to: {output_file}")
        
        return output_file
    
    def create_medallion_architecture_viz(self):
        """Create visualization of medallion architecture with query flow"""
        # Create directed graph
        G = nx.DiGraph()
        
        # Add nodes for medallion layers
        layers = {
            'Bronze': {'color': '#CD7F32', 'pos': (0, 1)},
            'Silver': {'color': '#C0C0C0', 'pos': (1, 1)},
            'Gold': {'color': '#FFD700', 'pos': (2, 1)},
            'Optimized\nSilver': {'color': '#4ECDC4', 'pos': (1, 0)}
        }
        
        # Add nodes
        for layer, attrs in layers.items():
            G.add_node(layer, color=attrs['color'], pos=attrs['pos'])
        
        # Add edges
        G.add_edge('Bronze', 'Silver', label='Ingest')
        G.add_edge('Silver', 'Gold', label='Analytics')
        G.add_edge('Silver', 'Optimized\nSilver', label='Optimize', style='dashed')
        
        # Get positions
        pos = nx.get_node_attributes(G, 'pos')
        
        # Create edge traces
        edge_x = []
        edge_y = []
        
        for edge in G.edges():
            x0, y0 = pos[edge[0]]
            x1, y1 = pos[edge[1]]
            edge_x.extend([x0, x1, None])
            edge_y.extend([y0, y1, None])
        
        edge_trace = go.Scatter(
            x=edge_x, y=edge_y,
            line=dict(width=2, color='#888'),
            hoverinfo='none',
            mode='lines'
        )
        
        # Create node traces
        node_x = []
        node_y = []
        node_colors = []
        node_text = []
        
        for node in G.nodes():
            x, y = pos[node]
            node_x.append(x)
            node_y.append(y)
            node_colors.append(G.nodes[node]['color'])
            node_text.append(node)
        
        node_trace = go.Scatter(
            x=node_x, y=node_y,
            mode='markers+text',
            text=node_text,
            textposition="middle center",
            marker=dict(
                size=80,
                color=node_colors,
                line=dict(width=2, color='white')
            ),
            textfont=dict(size=12, color='white', family='Arial Black'),
            hoverinfo='text'
        )
        
        # Create figure
        fig = go.Figure(data=[edge_trace, node_trace])
        
        fig.update_layout(
            title='Medallion Architecture with Query Optimization',
            showlegend=False,
            hovermode='closest',
            margin=dict(b=0, l=0, r=0, t=40),
            xaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
            yaxis=dict(showgrid=False, zeroline=False, showticklabels=False),
            height=400
        )
        
        output_file = f"{self.output_dir}/medallion_architecture.html"
        fig.write_html(output_file)
        print(f"[OK] Architecture diagram saved to: {output_file}")
        
        return output_file
    
    def create_improvement_summary(self):
        """Create summary visualization of improvements"""
        improvement = self.results['improvement']
        
        # Metrics to show
        metrics = {
            'Average\nQuery Time': {
                'before': self.results['baseline']['avg_time'],
                'after': self.results['optimized']['avg_time'],
                'unit': 's'
            },
            'P95\nLatency': {
                'before': self.results['baseline']['p95_time'],
                'after': self.results['optimized']['p95_time'],
                'unit': 's'
            },
            'Fast Queries\n(<1s)': {
                'before': self.results['baseline']['fast_queries_count'],
                'after': self.results['optimized']['fast_queries_count'],
                'unit': ''
            }
        }
        
        fig = make_subplots(
            rows=1, cols=3,
            subplot_titles=list(metrics.keys()),
            specs=[[{'type': 'indicator'}, {'type': 'indicator'}, {'type': 'indicator'}]]
        )
        
        for i, (metric_name, data) in enumerate(metrics.items(), 1):
            improvement_val = ((data['before'] - data['after']) / data['before'] * 100) if data['before'] > 0 else 0
            
            fig.add_trace(go.Indicator(
                mode="number+delta",
                value=data['after'],
                delta={'reference': data['before'], 'relative': True, 'valueformat': '.1%'},
                title={'text': f"After<br><span style='font-size:0.8em'>Before: {data['before']:.2f}{data['unit']}</span>"},
                number={'suffix': data['unit']},
                domain={'x': [0, 1], 'y': [0, 1]}
            ), row=1, col=i)
        
        fig.update_layout(
            title_text="Performance Improvement Summary",
            height=300
        )
        
        output_file = f"{self.output_dir}/improvement_summary.html"
        fig.write_html(output_file)
        print(f"[OK] Improvement summary saved to: {output_file}")
        
        return output_file
    
    def generate_all(self):
        """Generate all visualizations"""
        print("\n" + "="*70)
        print("GENERATING DATA LAKE VISUALIZATIONS")
        print("="*70 + "\n")
        
        files = []
        
        print("Creating partition layout visualization...")
        files.append(self.create_partition_layout_viz())
        
        print("\nCreating query performance heatmap...")
        files.append(self.create_query_heatmap())
        
        print("\nCreating medallion architecture diagram...")
        files.append(self.create_medallion_architecture_viz())
        
        print("\nCreating improvement summary...")
        files.append(self.create_improvement_summary())
        
        print("\n" + "="*70)
        print("ALL VISUALIZATIONS COMPLETE")
        print("="*70)
        print(f"\nGenerated {len(files)} interactive visualizations")
        print(f"Location: {self.output_dir}/")
        print("\nYou can open these HTML files in any web browser!")
        print("="*70 + "\n")
        
        return files


if __name__ == "__main__":
    visualizer = DataLakeVisualizer()
    visualizer.generate_all()
