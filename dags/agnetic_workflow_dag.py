from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator
import os
import json
import logging
from typing import Dict, List, Any
import pandas as pd
from pathlib import Path

# Configuration
DEFAULT_ARGS = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'email_on_retry': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}

# Data processing functions
def load_client_data(client_name: str, data_type: str) -> Dict[str, Any]:
    """Load client data from the sample folder structure"""
    base_path = Path("testdata2/client_data")
    client_path = base_path / client_name / data_type
    
    data = {}
    if client_path.exists():
        for file_path in client_path.glob("*"):
            if file_path.is_file():
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        data[file_path.name] = f.read()
                except Exception as e:
                    logging.error(f"Error reading {file_path}: {e}")
    
    return data

def load_internal_docs() -> Dict[str, Any]:
    """Load internal documentation"""
    internal_docs_path = Path("testdata2/internal_docs")
    docs = {}
    
    if internal_docs_path.exists():
        for file_path in internal_docs_path.glob("*"):
            if file_path.is_file():
                try:
                    with open(file_path, 'r', encoding='utf-8') as f:
                        docs[file_path.name] = f.read()
                except Exception as e:
                    logging.error(f"Error reading {file_path}: {e}")
    
    return docs

def get_client_list() -> List[str]:
    """Get list of available clients"""
    base_path = Path("testdata2/client_data")
    if not base_path.exists():
        return []
    
    return [d.name for d in base_path.iterdir() if d.is_dir()]

def get_client_metadata(client_name: str) -> Dict[str, Any]:
    """Get metadata about a client"""
    base_path = Path("testdata2/client_data") / client_name
    if not base_path.exists():
        return {}
    
    metadata = {
        'name': client_name,
        'meetings_count': len(list((base_path / 'meetings').glob('*'))) if (base_path / 'meetings').exists() else 0,
        'proposals_count': len(list((base_path / 'proposals').glob('*'))) if (base_path / 'proposals').exists() else 0,
        'uploads_count': len(list((base_path / 'uploads').glob('*'))) if (base_path / 'uploads').exists() else 0,
        'last_activity': datetime.now().isoformat()  # In real implementation, get from file timestamps
    }
    
    return metadata

# Agent Functions
def proposal_analyzer(**context):
    """Agent 1: Analyze and summarize RFP details"""
    client_name = context['dag_run'].conf.get('client_name')
    if not client_name:
        raise ValueError("Client name not provided in DAG configuration")
    
    # Load client proposals and uploads
    proposals = load_client_data(client_name, 'proposals')
    uploads = load_client_data(client_name, 'uploads')
    
    # Get client metadata
    client_metadata = get_client_metadata(client_name)
    
    analysis_result = {
        'client': client_name,
        'client_metadata': client_metadata,
        'timestamp': datetime.now().isoformat(),
        'rfp_analysis': {
            'requirements': [],
            'timeline': None,
            'budget_range': None,
            'key_deliverables': [],
            'technical_requirements': [],
            'priority_level': 'medium',
            'complexity_score': 0
        },
        'proposal_files': list(proposals.keys()),
        'upload_files': list(uploads.keys()),
        'content_summary': {}
    }
    
    # Enhanced RFP analysis with actual content processing
    all_content = {**proposals, **uploads}
    total_complexity = 0
    
    for filename, content in all_content.items():
        if content:
            content_lower = content.lower()
            file_analysis = {
                'word_count': len(content.split()),
                'key_themes': [],
                'urgency_indicators': []
            }
            
            # Extract requirements
            if any(keyword in content_lower for keyword in ['requirement', 'must have', 'should have', 'need']):
                analysis_result['rfp_analysis']['requirements'].append(
                    f"Requirements identified in {filename}"
                )
                file_analysis['key_themes'].append('requirements')
            
            # Extract timeline information
            if any(keyword in content_lower for keyword in ['timeline', 'deadline', 'schedule', 'delivery']):
                analysis_result['rfp_analysis']['timeline'] = f"Timeline information found in {filename}"
                file_analysis['key_themes'].append('timeline')
            
            # Extract budget information
            if any(keyword in content_lower for keyword in ['budget', 'cost', 'price', 'investment', 'funding']):
                analysis_result['rfp_analysis']['budget_range'] = f"Budget information found in {filename}"
                file_analysis['key_themes'].append('budget')
            
            # Extract deliverables
            if any(keyword in content_lower for keyword in ['deliverable', 'output', 'result', 'milestone']):
                analysis_result['rfp_analysis']['key_deliverables'].append(
                    f"Deliverables mentioned in {filename}"
                )
                file_analysis['key_themes'].append('deliverables')
            
            # Extract technical requirements
            if any(keyword in content_lower for keyword in ['technical', 'technology', 'system', 'platform', 'api']):
                analysis_result['rfp_analysis']['technical_requirements'].append(
                    f"Technical requirements in {filename}"
                )
                file_analysis['key_themes'].append('technical')
            
            # Assess urgency
            if any(keyword in content_lower for keyword in ['urgent', 'asap', 'immediate', 'rush']):
                analysis_result['rfp_analysis']['priority_level'] = 'high'
                file_analysis['urgency_indicators'].append('urgent')
            
            # Calculate complexity score
            complexity_keywords = ['complex', 'integration', 'custom', 'advanced', 'enterprise']
            complexity_score = sum(1 for keyword in complexity_keywords if keyword in content_lower)
            total_complexity += complexity_score
            
            analysis_result['content_summary'][filename] = file_analysis
    
    # Set overall complexity score
    analysis_result['rfp_analysis']['complexity_score'] = total_complexity
    
    # Store result
    context['ti'].xcom_push(key='rfp_analysis', value=analysis_result)
    logging.info(f"RFP analysis completed for client: {client_name}")
    return analysis_result

def proposal_generator(**context):
    """Agent 2: Write a detailed and compelling proposal"""
    rfp_analysis = context['ti'].xcom_pull(key='rfp_analysis')
    client_name = context['dag_run'].conf.get('client_name')
    
    if not rfp_analysis:
        raise ValueError("RFP analysis not found")
    
    # Load meeting data for context
    meetings = load_client_data(client_name, 'meetings')
    
    # Generate proposal based on RFP analysis
    rfp_data = rfp_analysis.get('rfp_analysis', {})
    complexity_score = rfp_data.get('complexity_score', 0)
    priority_level = rfp_data.get('priority_level', 'medium')
    
    # Determine project duration based on complexity
    if complexity_score <= 2:
        duration = "3-6 months"
        team_size = "3-5 members"
    elif complexity_score <= 5:
        duration = "6-12 months"
        team_size = "5-8 members"
    else:
        duration = "12-18 months"
        team_size = "8-12 members"
    
    proposal_draft = {
        'client': client_name,
        'timestamp': datetime.now().isoformat(),
        'proposal_metadata': {
            'complexity_score': complexity_score,
            'priority_level': priority_level,
            'estimated_duration': duration,
            'team_size': team_size
        },
        'proposal_sections': {
            'executive_summary': f"Comprehensive solution proposal for {client_name} addressing their specific requirements with {priority_level} priority implementation approach.",
            'understanding': f"Based on our analysis of {len(rfp_analysis.get('proposal_files', []))} proposal documents and {len(rfp_analysis.get('upload_files', []))} supporting files, we understand the key requirements.",
            'technical_approach': f"Our technical approach leverages industry best practices suitable for {complexity_score}-level complexity projects.",
            'project_timeline': f"Estimated project duration: {duration} with phased delivery approach.",
            'team_structure': f"Proposed team: {team_size} including project manager, technical lead, developers, and QA specialists.",
            'budget_estimate': f"Investment proposal based on {priority_level} priority requirements and {duration} timeline.",
            'risk_management': "Comprehensive risk assessment and mitigation strategies.",
            'deliverables': "Detailed breakdown of project deliverables and milestones.",
            'success_metrics': "Key performance indicators and success criteria."
        },
        'based_on_rfp': rfp_data,
        'meeting_context': list(meetings.keys()) if meetings else [],
        'requirements_addressed': len(rfp_data.get('requirements', [])),
        'technical_requirements_count': len(rfp_data.get('technical_requirements', []))
    }
    
    context['ti'].xcom_push(key='proposal_draft', value=proposal_draft)
    logging.info(f"Proposal generated for client: {client_name}")
    return proposal_draft

def proposal_reviewer(**context):
    """Agent 3: Review and refine the proposal for quality"""
    proposal_draft = context['ti'].xcom_pull(key='proposal_draft')
    
    review_result = {
        'timestamp': datetime.now().isoformat(),
        'review_status': 'reviewed',
        'quality_score': 85,  # Simulated score
        'improvements': [
            "Strengthen executive summary",
            "Add more technical details",
            "Include risk mitigation strategies",
            "Enhance timeline clarity"
        ],
        'approved_sections': list(proposal_draft['proposal_sections'].keys()),
        'final_proposal': proposal_draft['proposal_sections']
    }
    
    context['ti'].xcom_push(key='reviewed_proposal', value=review_result)
    return review_result

def meeting_assistant(**context):
    """Agent 4: Summarize the latest meetings with specific client"""
    client_name = context['dag_run'].conf.get('client_name', 'client1')
    meetings = load_client_data(client_name, 'meetings')
    
    meeting_summaries = []
    for i, (filename, content) in enumerate(list(meetings.items())[:5]):
        summary = {
            'meeting_id': i + 1,
            'filename': filename,
            'date': datetime.now().strftime('%Y-%m-%d'),  # Simulated date
            'participants': ['Team Lead', 'Client Representative'],
            'key_points': [
                f"Key discussion point from {filename}",
                "Action items identified",
                "Next steps agreed upon"
            ],
            'action_items': [
                "Follow up on requirements",
                "Prepare technical documentation"
            ],
            'next_meeting': (datetime.now() + timedelta(days=7)).strftime('%Y-%m-%d')
        }
        meeting_summaries.append(summary)
    
    result = {
        'client': client_name,
        'timestamp': datetime.now().isoformat(),
        'total_meetings': len(meetings),
        'recent_meetings': meeting_summaries
    }
    
    context['ti'].xcom_push(key='meeting_summary', value=result)
    return result

def research_assistant(**context):
    """Agent 5: Get better ideas/methods for client requirements"""
    rfp_analysis = context['ti'].xcom_pull(key='rfp_analysis')
    client_name = context['dag_run'].conf.get('client_name', 'client1')
    
    research_result = {
        'client': client_name,
        'timestamp': datetime.now().isoformat(),
        'research_areas': [
            'Industry best practices',
            'Technology trends',
            'Competitive analysis',
            'Solution frameworks'
        ],
        'recommendations': [
            'Implement agile methodology',
            'Use cloud-native architecture',
            'Adopt microservices pattern',
            'Implement DevOps practices'
        ],
        'tools_suggested': [
            'Kubernetes for orchestration',
            'Docker for containerization',
            'Jenkins for CI/CD',
            'Prometheus for monitoring'
        ],
        'based_on_requirements': rfp_analysis['rfp_analysis'] if rfp_analysis else {}
    }
    
    context['ti'].xcom_push(key='research_results', value=research_result)
    return research_result

def faq_assistant(**context):
    """Agent 6: QA from internal documents for procedures or tools"""
    internal_docs = load_internal_docs()
    client_name = context['dag_run'].conf.get('client_name', 'client1')
    
    faq_result = {
        'client': client_name,
        'timestamp': datetime.now().isoformat(),
        'available_docs': list(internal_docs.keys()),
        'common_questions': [
            {
                'question': 'What is our standard development process?',
                'answer': 'We follow agile methodology with 2-week sprints',
                'source': 'development_process.md'
            },
            {
                'question': 'Which tools do we typically use?',
                'answer': 'Our standard stack includes Python, Docker, Kubernetes',
                'source': 'tech_stack.md'
            },
            {
                'question': 'What are our quality assurance procedures?',
                'answer': 'We implement automated testing with 90% code coverage',
                'source': 'qa_procedures.md'
            }
        ],
        'procedures': [
            'Project initiation checklist',
            'Code review process',
            'Deployment procedures',
            'Client communication protocols'
        ]
    }
    
    context['ti'].xcom_push(key='faq_results', value=faq_result)
    return faq_result

def consolidate_results(**context):
    """Consolidate all agent results"""
    rfp_analysis = context['ti'].xcom_pull(key='rfp_analysis')
    proposal_draft = context['ti'].xcom_pull(key='proposal_draft')
    reviewed_proposal = context['ti'].xcom_pull(key='reviewed_proposal')
    meeting_summary = context['ti'].xcom_pull(key='meeting_summary')
    research_results = context['ti'].xcom_pull(key='research_results')
    faq_results = context['ti'].xcom_pull(key='faq_results')
    
    consolidated = {
        'workflow_id': context['dag_run'].run_id,
        'client': context['dag_run'].conf.get('client_name', 'client1'),
        'timestamp': datetime.now().isoformat(),
        'agents_results': {
            'proposal_analyzer': rfp_analysis,
            'proposal_generator': proposal_draft,
            'proposal_reviewer': reviewed_proposal,
            'meeting_assistant': meeting_summary,
            'research_assistant': research_results,
            'faq_assistant': faq_results
        }
    }
    
    # Save consolidated results
    output_path = Path("workflow_results")
    output_path.mkdir(exist_ok=True)
    
    with open(output_path / f"workflow_{context['dag_run'].run_id}.json", 'w') as f:
        json.dump(consolidated, f, indent=2)
    
    context['ti'].xcom_push(key='consolidated_results', value=consolidated)
    return consolidated

# Define the DAG
dag = DAG(
    'agentic_workflow',
    default_args=DEFAULT_ARGS,
    description='Agentic workflow for client proposal and meeting management',
    schedule_interval=None,  # Triggered manually
    catchup=False,
    tags=['agents', 'proposals', 'meetings'],
)

# Define tasks
analyze_rfp = PythonOperator(
    task_id='analyze_rfp',
    python_callable=proposal_analyzer,
    dag=dag,
)

generate_proposal = PythonOperator(
    task_id='generate_proposal',
    python_callable=proposal_generator,
    dag=dag,
)

review_proposal = PythonOperator(
    task_id='review_proposal',
    python_callable=proposal_reviewer,
    dag=dag,
)

summarize_meetings = PythonOperator(
    task_id='summarize_meetings',
    python_callable=meeting_assistant,
    dag=dag,
)

conduct_research = PythonOperator(
    task_id='conduct_research',
    python_callable=research_assistant,
    dag=dag,
)

answer_faq = PythonOperator(
    task_id='answer_faq',
    python_callable=faq_assistant,
    dag=dag,
)

consolidate = PythonOperator(
    task_id='consolidate_results',
    python_callable=consolidate_results,
    dag=dag,
)

# Set task dependencies
analyze_rfp >> generate_proposal >> review_proposal
analyze_rfp >> conduct_research
analyze_rfp >> summarize_meetings
analyze_rfp >> answer_faq

[review_proposal, conduct_research, summarize_meetings, answer_faq] >> consolidate