import streamlit as st
import requests
import json
import os
from datetime import datetime
from pathlib import Path
import pandas as pd
import time
from typing import Dict, List, Any
import random

# Configuration
AIRFLOW_BASE_URL = "http://localhost:8080"  # Adjust based on your Airflow setup
AIRFLOW_USERNAME = "admin"
AIRFLOW_PASSWORD = "admin"

st.set_page_config(
    page_title="Agentic Workflow System",
    page_icon="🤖",
    layout="wide",
    initial_sidebar_state="expanded"
)

# Initialize session state
if 'chat_history' not in st.session_state:
    st.session_state.chat_history = []
if 'selected_client' not in st.session_state:
    st.session_state.selected_client = None
if 'workflow_results' not in st.session_state:
    st.session_state.workflow_results = {}

# Custom CSS
st.markdown("""
<style>
    .main-header {
        background: linear-gradient(90deg, #667eea 0%, #764ba2 100%);
        padding: 1rem;
        border-radius: 10px;
        margin-bottom: 2rem;
    }
    .agent-card {
        background: #f8f9fa;
        padding: 1rem;
        border-radius: 8px;
        border-left: 4px solid #667eea;
        margin-bottom: 1rem;
    }
    .client-card {
        background: #e3f2fd;
        padding: 1rem;
        border-radius: 8px;
        border-left: 4px solid #2196f3;
        margin-bottom: 1rem;
    }
    .chat-message {
        background: #f1f3f4;
        padding: 1rem;
        border-radius: 10px;
        margin-bottom: 1rem;
    }
    .user-message {
        background: #e3f2fd;
        margin-left: 2rem;
    }
    .bot-message {
        background: #f3e5f5;
        margin-right: 2rem;
    }
    .status-success {
        background: #d4edda;
        color: #155724;
        padding: 0.5rem;
        border-radius: 5px;
        border: 1px solid #c3e6cb;
    }
    .status-running {
        background: #fff3cd;
        color: #856404;
        padding: 0.5rem;
        border-radius: 5px;
        border: 1px solid #ffeaa7;
    }
    .status-failed {
        background: #f8d7da;
        color: #721c24;
        padding: 0.5rem;
        border-radius: 5px;
        border: 1px solid #f5c6cb;
    }
    .metric-card {
        background: white;
        padding: 1rem;
        border-radius: 8px;
        box-shadow: 0 2px 4px rgba(0,0,0,0.1);
        text-align: center;
    }
</style>
""", unsafe_allow_html=True)

# Helper functions
def get_airflow_session():
    """Create authenticated session for Airflow API"""
    session = requests.Session()
    session.auth = (AIRFLOW_USERNAME, AIRFLOW_PASSWORD)
    return session

def get_client_list():
    """Get list of available clients from sample data"""
    base_path = Path("testdata2/client_data")
    if not base_path.exists():
        return []
    return [d.name for d in base_path.iterdir() if d.is_dir()]

def get_client_info(client_name: str):
    """Get detailed information about a client"""
    base_path = Path("testdata2/client_data") / client_name
    if not base_path.exists():
        return None
    
    info = {
        'name': client_name,
        'meetings': [],
        'proposals': [],
        'uploads': [],
        'last_activity': None
    }
    
    # Get meetings
    meetings_path = base_path / 'meetings'
    if meetings_path.exists():
        info['meetings'] = [f.name for f in meetings_path.iterdir() if f.is_file()]
    
    # Get proposals
    proposals_path = base_path / 'proposals'
    if proposals_path.exists():
        info['proposals'] = [f.name for f in proposals_path.iterdir() if f.is_file()]
    
    # Get uploads
    uploads_path = base_path / 'uploads'
    if uploads_path.exists():
        info['uploads'] = [f.name for f in uploads_path.iterdir() if f.is_file()]
    
    return info

def trigger_dag(client_name: str):
    """Trigger the Airflow DAG for a specific client"""
    session = get_airflow_session()
    url = f"{AIRFLOW_BASE_URL}/api/v1/dags/agentic_workflow/dagRuns"
    
    payload = {
        "conf": {
            "client_name": client_name
        }
    }
    
    try:
        response = session.post(url, json=payload)
        if response.status_code == 200:
            return response.json()
        else:
            st.error(f"Failed to trigger DAG: {response.status_code} - {response.text}")
            return None
    except Exception as e:
        st.error(f"Error connecting to Airflow: {str(e)}")
        return None

def get_dag_runs():
    """Get DAG run status"""
    session = get_airflow_session()
    url = f"{AIRFLOW_BASE_URL}/api/v1/dags/agentic_workflow/dagRuns"
    
    try:
        response = session.get(url)
        if response.status_code == 200:
            return response.json()
        else:
            return None
    except Exception as e:
        st.error(f"Error getting DAG runs: {str(e)}")
        return None

def load_workflow_results():
    """Load workflow results from local storage"""
    results_path = Path("workflow_results")
    if not results_path.exists():
        return []
    
    results = []
    for file_path in results_path.glob("workflow_*.json"):
        try:
            with open(file_path, 'r') as f:
                data = json.load(f)
                results.append(data)
        except Exception as e:
            st.error(f"Error loading {file_path}: {str(e)}")
    
    return sorted(results, key=lambda x: x['timestamp'], reverse=True)

def process_chat_query(query: str, client_name: str) -> str:
    """Process chat query and return response"""
    query_lower = query.lower()
    
    # Load client info
    client_info = get_client_info(client_name)
    if not client_info:
        return f"I couldn't find information for client '{client_name}'. Please check if the client exists."
    
    # Load workflow results
    workflow_results = load_workflow_results()
    client_results = [r for r in workflow_results if r.get('client') == client_name]
    
    # Process different types of queries
    if any(word in query_lower for word in ['meeting', 'meetings']):
        if client_info['meetings']:
            return f"Client {client_name} has {len(client_info['meetings'])} meetings: {', '.join(client_info['meetings'][:3])}{'...' if len(client_info['meetings']) > 3 else ''}"
        else:
            return f"No meetings found for client {client_name}."
    
    elif any(word in query_lower for word in ['proposal', 'proposals']):
        if client_info['proposals']:
            return f"Client {client_name} has {len(client_info['proposals'])} proposals: {', '.join(client_info['proposals'][:3])}{'...' if len(client_info['proposals']) > 3 else ''}"
        else:
            return f"No proposals found for client {client_name}."
    
    elif any(word in query_lower for word in ['upload', 'uploads', 'file', 'files']):
        if client_info['uploads']:
            return f"Client {client_name} has {len(client_info['uploads'])} uploaded files: {', '.join(client_info['uploads'][:3])}{'...' if len(client_info['uploads']) > 3 else ''}"
        else:
            return f"No uploaded files found for client {client_name}."
    
    elif any(word in query_lower for word in ['workflow', 'status', 'results']):
        if client_results:
            latest_result = client_results[0]
            agents_completed = len(latest_result.get('agents_results', {}))
            return f"Latest workflow for {client_name} completed {agents_completed} agents. Workflow ID: {latest_result.get('workflow_id', 'N/A')}"
        else:
            return f"No workflow results found for client {client_name}."
    
    elif any(word in query_lower for word in ['rfp', 'analysis', 'analyze']):
        if client_results:
            latest_result = client_results[0]
            rfp_analysis = latest_result.get('agents_results', {}).get('proposal_analyzer', {})
            if rfp_analysis:
                requirements = len(rfp_analysis.get('rfp_analysis', {}).get('requirements', []))
                return f"RFP analysis for {client_name} found {requirements} requirements and analyzed {len(rfp_analysis.get('proposal_files', []))} proposal files."
            else:
                return f"No RFP analysis results found for client {client_name}."
        else:
            return f"No RFP analysis available for client {client_name}. Please run the workflow first."
    
    elif any(word in query_lower for word in ['summary', 'overview']):
        summary = f"**Client Overview: {client_name}**\n\n"
        summary += f"• Meetings: {len(client_info['meetings'])}\n"
        summary += f"• Proposals: {len(client_info['proposals'])}\n"
        summary += f"• Uploads: {len(client_info['uploads'])}\n"
        summary += f"• Workflow runs: {len(client_results)}\n"
        return summary
    
    elif any(word in query_lower for word in ['help', 'what can you do']):
        return """I can help you with:
• **Client information**: Ask about meetings, proposals, or uploads
• **Workflow status**: Check workflow results and progress
• **RFP analysis**: Get details about RFP analysis results
• **Summaries**: Get client overview and summaries
• **Agent results**: Information about specific agent outputs

Try asking: "What meetings does this client have?" or "Show me the workflow status" """
    
    else:
        return f"I'm not sure how to help with '{query}'. Try asking about meetings, proposals, workflows, or type 'help' for more options."

def display_agent_results(agent_name: str, results: Dict[str, Any]):
    """Display results from a specific agent"""
    st.markdown(f"""
    <div class="agent-card">
        <h4>🤖 {agent_name.replace('_', ' ').title()}</h4>
    </div>
    """, unsafe_allow_html=True)
    
    if not results:
        st.info("No results available yet")
        return
    
    # Display results based on agent type
    if agent_name == "proposal_analyzer":
        st.subheader("RFP Analysis Results")
        
        # Client metadata
        if 'client_metadata' in results:
            metadata = results['client_metadata']
            col1, col2, col3 = st.columns(3)
            with col1:
                st.metric("Meetings", metadata.get('meetings_count', 0))
            with col2:
                st.metric("Proposals", metadata.get('proposals_count', 0))
            with col3:
                st.metric("Uploads", metadata.get('uploads_count', 0))
        
        if 'rfp_analysis' in results:
            analysis = results['rfp_analysis']
            
            # Priority and complexity
            col1, col2 = st.columns(2)
            with col1:
                priority = analysis.get('priority_level', 'medium')
                st.metric("Priority Level", priority.upper())
            with col2:
                complexity = analysis.get('complexity_score', 0)
                st.metric("Complexity Score", complexity)
            
            # Requirements and deliverables
            col1, col2 = st.columns(2)
            with col1:
                st.write("**Requirements:**")
                for req in analysis.get('requirements', []):
                    st.write(f"• {req}")
            with col2:
                st.write("**Key Deliverables:**")
                for deliverable in analysis.get('key_deliverables', []):
                    st.write(f"• {deliverable}")
            
            # Technical requirements
            if analysis.get('technical_requirements'):
                st.write("**Technical Requirements:**")
                for tech_req in analysis['technical_requirements']:
                    st.write(f"• {tech_req}")
        
        # Content summary
        if 'content_summary' in results:
            st.subheader("Content Analysis")
            for filename, summary in results['content_summary'].items():
                with st.expander(f"📄 {filename}"):
                    st.write(f"**Word Count:** {summary.get('word_count', 0)}")
                    if summary.get('key_themes'):
                        st.write(f"**Key Themes:** {', '.join(summary['key_themes'])}")
                    if summary.get('urgency_indicators'):
                        st.write(f"**Urgency Indicators:** {', '.join(summary['urgency_indicators'])}")
    
    elif agent_name == "proposal_generator":
        st.subheader("Generated Proposal")
        
        # Proposal metadata
        if 'proposal_metadata' in results:
            metadata = results['proposal_metadata']
            col1, col2, col3, col4 = st.columns(4)
            with col1:
                st.metric("Complexity", metadata.get('complexity_score', 0))
            with col2:
                st.metric("Priority", metadata.get('priority_level', 'medium').upper())
            with col3:
                st.metric("Duration", metadata.get('estimated_duration', 'N/A'))
            with col4:
                st.metric("Team Size", metadata.get('team_size', 'N/A'))
        
        if 'proposal_sections' in results:
            sections = results['proposal_sections']
            for section, content in sections.items():
                with st.expander(f"📄 {section.replace('_', ' ').title()}"):
                    st.write(content)
    
    elif agent_name == "proposal_reviewer":
        st.subheader("Proposal Review")
        if 'quality_score' in results:
            score = results['quality_score']
            st.metric("Quality Score", f"{score}/100")
        
        if 'improvements' in results:
            st.write("**Suggested Improvements:**")
            for improvement in results['improvements']:
                st.write(f"• {improvement}")
        
        if 'approved_sections' in results:
            st.write("**Approved Sections:**")
            for section in results['approved_sections']:
                st.write(f"✅ {section.replace('_', ' ').title()}")
    
    elif agent_name == "meeting_assistant":
        st.subheader("Meeting Summaries")
        if 'recent_meetings' in results:
            for meeting in results['recent_meetings']:
                with st.expander(f"📅 Meeting {meeting['meeting_id']} - {meeting['date']}"):
                    st.write(f"**File:** {meeting['filename']}")
                    st.write(f"**Participants:** {', '.join(meeting['participants'])}")
                    st.write("**Key Points:**")
                    for point in meeting['key_points']:
                        st.write(f"• {point}")
                    st.write("**Action Items:**")
                    for action in meeting['action_items']:
                        st.write(f"• {action}")
    
    elif agent_name == "research_assistant":
        st.subheader("Research Results")
        col1, col2 = st.columns(2)
        with col1:
            if 'recommendations' in results:
                st.write("**Recommendations:**")
                for rec in results['recommendations']:
                    st.write(f"• {rec}")
        with col2:
            if 'tools_suggested' in results:
                st.write("**Suggested Tools:**")
                for tool in results['tools_suggested']:
                    st.write(f"• {tool}")
    
    elif agent_name == "faq_assistant":
        st.subheader("FAQ Results")
        if 'common_questions' in results:
            for qa in results['common_questions']:
                with st.expander(f"❓ {qa['question']}"):
                    st.write(f"**Answer:** {qa['answer']}")
                    st.write(f"**Source:** {qa['source']}")

def main():
    st.markdown("""
    <div class="main-header">
        <h1 style="color: white; margin: 0;">🤖 Agentic Workflow System</h1>
        <p style="color: white; margin: 0;">AI-Powered Client Management & Proposal Generation</p>
    </div>
    """, unsafe_allow_html=True)
    
    # Sidebar
    st.sidebar.title("🎛️ Control Panel")
    
    # Client selection
    clients = get_client_list()
    if not clients:
        st.sidebar.warning("No clients found. Please ensure testdata2 folder exists.")
        return
    
    selected_client = st.sidebar.selectbox(
        "Select Client", 
        clients, 
        index=clients.index(st.session_state.selected_client) if st.session_state.selected_client in clients else 0
    )
    st.session_state.selected_client = selected_client
    
    # Client information
    client_info = get_client_info(selected_client)
    if client_info:
        st.sidebar.markdown(f"""
        <div class="client-card">
            <h5>📊 {selected_client}</h5>
            <p><strong>Meetings:</strong> {len(client_info['meetings'])}</p>
            <p><strong>Proposals:</strong> {len(client_info['proposals'])}</p>
            <p><strong>