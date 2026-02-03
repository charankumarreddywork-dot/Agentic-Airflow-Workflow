# Agentic Workflow System

An AI-powered workflow orchestration system built with **Apache Airflow** and **Streamlit** that automates client management, proposal generation, and meeting analysis using multiple intelligent agents.

## Table of Contents

- [Overview](#overview)
- [Key Features](#key-features)
- [Architecture](#architecture)
- [Agents](#agents)
- [Installation](#installation)
- [Usage](#usage)
- [Project Structure](#project-structure)
- [Configuration](#configuration)
- [API Reference](#api-reference)
- [Sample Data](#sample-data)
- [Future Enhancements](#future-enhancements)
- [License](#license)

## Overview

The Agentic Workflow System is a multi-agent orchestration platform designed for consulting firms and service providers to automate their client engagement processes. It leverages Apache Airflow for workflow orchestration and provides a beautiful Streamlit dashboard for real-time monitoring and interaction.

### Problem Statement

Consulting firms spend significant time on:
- Analyzing RFPs and client requirements
- Generating customized proposals
- Summarizing meeting notes and action items
- Researching best practices and tools
- Answering repetitive questions from internal documentation

This system automates these tasks using specialized AI agents that work together in a coordinated workflow.

## Key Features

- **Multi-Agent Orchestration**: 6 specialized agents working in parallel and sequence
- **Apache Airflow Integration**: Robust DAG-based workflow management
- **Real-time Dashboard**: Streamlit UI for monitoring and interaction
- **Intelligent Chatbot**: Natural language interface for querying results
- **Client Management**: Organize and track multiple client engagements
- **Meeting Transcription Support**: Process meeting transcripts with timestamps
- **Document Analysis**: Extract requirements from RFPs and proposals

## Architecture

```
┌─────────────────────────────────────────────────────────────────────────────┐
│                           STREAMLIT DASHBOARD                               │
│  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐  ┌─────────────┐        │
│  │   Client    │  │  Workflow   │  │   Agent     │  │   Chatbot   │        │
│  │  Selector   │  │   Status    │  │   Results   │  │  Interface  │        │
│  └─────────────┘  └─────────────┘  └─────────────┘  └─────────────┘        │
└───────────────────────────────┬─────────────────────────────────────────────┘
                                │
                    ┌───────────▼───────────┐
                    │    AIRFLOW REST API    │
                    │   (Trigger & Monitor)  │
                    └───────────┬───────────┘
                                │
┌───────────────────────────────▼─────────────────────────────────────────────┐
│                         APACHE AIRFLOW DAG                                  │
│                                                                             │
│  ┌─────────────────────────────────────────────────────────────────────┐   │
│  │                        analyze_rfp                                   │   │
│  │                    (Proposal Analyzer)                               │   │
│  └──────────┬──────────────┬──────────────┬──────────────┬─────────────┘   │
│             │              │              │              │                   │
│             ▼              ▼              ▼              ▼                   │
│  ┌──────────────┐ ┌──────────────┐ ┌──────────────┐ ┌──────────────┐       │
│  │  generate_   │ │  conduct_    │ │  summarize_  │ │   answer_    │       │
│  │  proposal    │ │  research    │ │  meetings    │ │     faq      │       │
│  └──────┬───────┘ └──────┬───────┘ └──────┬───────┘ └──────┬───────┘       │
│         │                │                │                │                 │
│         ▼                │                │                │                 │
│  ┌──────────────┐        │                │                │                 │
│  │   review_    │        │                │                │                 │
│  │   proposal   │        │                │                │                 │
│  └──────┬───────┘        │                │                │                 │
│         │                │                │                │                 │
│         └────────────────┴────────────────┴────────────────┘                 │
│                                   │                                          │
│                          ┌────────▼────────┐                                │
│                          │   consolidate   │                                │
│                          │    _results     │                                │
│                          └─────────────────┘                                │
└─────────────────────────────────────────────────────────────────────────────┘
                                   │
                          ┌────────▼────────┐
                          │  workflow_results/  │
                          │  (JSON Output)  │
                          └─────────────────┘
```

## Agents

### 1. Proposal Analyzer (`proposal_analyzer`)
Analyzes RFP documents and client uploads to extract:
- Requirements and specifications
- Timeline and deadline information
- Budget indicators
- Technical requirements
- Priority and complexity scoring

### 2. Proposal Generator (`proposal_generator`)
Creates comprehensive proposals based on RFP analysis:
- Executive summary
- Technical approach
- Project timeline
- Team structure recommendations
- Budget estimates
- Risk management strategies

### 3. Proposal Reviewer (`proposal_reviewer`)
Reviews and refines generated proposals:
- Quality scoring (0-100)
- Improvement suggestions
- Section-by-section approval
- Final proposal compilation

### 4. Meeting Assistant (`meeting_assistant`)
Processes client meeting transcripts:
- Key discussion points extraction
- Action item identification
- Participant tracking
- Next meeting scheduling

### 5. Research Assistant (`research_assistant`)
Provides contextual recommendations:
- Industry best practices
- Technology trends analysis
- Tool suggestions (Kubernetes, Docker, Jenkins, etc.)
- Solution frameworks

### 6. FAQ Assistant (`faq_assistant`)
Answers questions from internal documentation:
- Standard development processes
- Technology stack information
- Quality assurance procedures
- Project checklists

## Installation

### Prerequisites

- Python 3.8+
- Apache Airflow 2.0+
- Docker (optional, for containerized deployment)

### Quick Start

1. **Clone the repository**
```bash
git clone https://github.com/Sri-Karthik-Avala/Agentic-Airflow-Workflow.git
cd Agentic-Airflow-Workflow
```

2. **Create virtual environment**
```bash
python -m venv venv
source venv/bin/activate  # On Windows: venv\Scripts\activate
```

3. **Install dependencies**
```bash
pip install apache-airflow streamlit pandas requests pathlib
```

4. **Initialize Airflow**
```bash
export AIRFLOW_HOME=$(pwd)/airflow
airflow db init
airflow users create --username admin --password admin --firstname Admin --lastname User --role Admin --email admin@example.com
```

5. **Copy DAG to Airflow**
```bash
mkdir -p $AIRFLOW_HOME/dags
cp dags/agnetic_workflow_dag.py $AIRFLOW_HOME/dags/
```

6. **Start Airflow**
```bash
# Terminal 1: Start webserver
airflow webserver --port 8080

# Terminal 2: Start scheduler
airflow scheduler
```

7. **Launch Streamlit Dashboard**
```bash
streamlit run app.py
```

## Usage

### Running a Workflow

1. Open the Streamlit dashboard at `http://localhost:8501`
2. Select a client from the sidebar
3. Click "Run Workflow" to trigger the Airflow DAG
4. Monitor progress in real-time
5. View agent results in the dashboard

### Using the Chatbot

The integrated chatbot supports natural language queries:

```
"Tell me about client-1"
"What meetings does this client have?"
"Show me the workflow status"
"What are the RFP requirements?"
"Give me a summary"
```

### Triggering via API

```bash
curl -X POST "http://localhost:8080/api/v1/dags/agentic_workflow/dagRuns" \
  -H "Content-Type: application/json" \
  -u admin:admin \
  -d '{"conf": {"client_name": "client-1"}}'
```

## Project Structure

```
agentic_airflow/
├── app.py                          # Streamlit dashboard application
├── chatbot_agent.py                # Intelligent chatbot module
├── dags/
│   └── agnetic_workflow_dag.py     # Apache Airflow DAG definition
├── testdata2/
│   ├── client_data/
│   │   ├── client-1/
│   │   │   ├── meetings/           # Meeting transcripts (JSON)
│   │   │   └── proposals/          # Proposal documents (PDF)
│   │   ├── client-2/
│   │   │   ├── meetings/
│   │   │   └── proposals/
│   │   └── Others/                 # RFP templates
│   └── internal_docs/              # Internal documentation
│       ├── Deep-Tech Consultation.pdf
│       └── Mortgage Case Study.pdf
├── workflow_results/               # Output from workflow runs
└── README.md
```

## Configuration

### Airflow Configuration

Edit `app.py` to configure Airflow connection:

```python
AIRFLOW_BASE_URL = "http://localhost:8080"
AIRFLOW_USERNAME = "admin"
AIRFLOW_PASSWORD = "admin"
```

### DAG Configuration

Modify `dags/agnetic_workflow_dag.py`:

```python
DEFAULT_ARGS = {
    'owner': 'data_team',
    'depends_on_past': False,
    'start_date': datetime(2024, 1, 1),
    'email_on_failure': False,
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
}
```

## API Reference

### Airflow REST API Endpoints

| Endpoint | Method | Description |
|----------|--------|-------------|
| `/api/v1/dags/agentic_workflow/dagRuns` | POST | Trigger workflow |
| `/api/v1/dags/agentic_workflow/dagRuns` | GET | Get workflow runs |
| `/api/v1/dags/agentic_workflow/dagRuns/{run_id}` | GET | Get specific run |

### XCom Keys

| Key | Agent | Description |
|-----|-------|-------------|
| `rfp_analysis` | Proposal Analyzer | RFP analysis results |
| `proposal_draft` | Proposal Generator | Generated proposal |
| `reviewed_proposal` | Proposal Reviewer | Review results |
| `meeting_summary` | Meeting Assistant | Meeting summaries |
| `research_results` | Research Assistant | Research findings |
| `faq_results` | FAQ Assistant | FAQ responses |
| `consolidated_results` | Consolidate | All agent outputs |

## Sample Data

### Meeting Transcript Format (JSON)

```json
[
  {
    "participant": {
      "id": 101,
      "name": "Michael Vlad",
      "is_host": false
    },
    "words": [
      {
        "text": "I'm looking to build a new website...",
        "start_timestamp": {
          "relative": 0.0,
          "absolute": "2025-07-01T10:00:00Z"
        },
        "end_timestamp": {
          "relative": 10.0,
          "absolute": "2025-07-01T10:00:10Z"
        }
      }
    ]
  }
]
```

### Workflow Output Format (JSON)

```json
{
  "workflow_id": "manual__2024-01-15T10:30:00+00:00",
  "client": "client-1",
  "timestamp": "2024-01-15T10:35:00",
  "agents_results": {
    "proposal_analyzer": {...},
    "proposal_generator": {...},
    "proposal_reviewer": {...},
    "meeting_assistant": {...},
    "research_assistant": {...},
    "faq_assistant": {...}
  }
}
```

## Technologies Used

- **Apache Airflow**: Workflow orchestration
- **Streamlit**: Interactive dashboard
- **Python**: Core programming language
- **Pandas**: Data processing
- **JSON**: Data interchange format

## Future Enhancements

1. **LLM Integration**: Connect to OpenAI/Claude for intelligent text generation
2. **RAG Pipeline**: Implement vector search for document retrieval
3. **Email Automation**: Auto-send proposals and meeting summaries
4. **Calendar Integration**: Sync with Google Calendar/Outlook
5. **Multi-tenant Support**: Handle multiple organizations
6. **Authentication**: Add OAuth2/SAML support
7. **Advanced Analytics**: Dashboard with charts and KPIs
8. **Mobile App**: React Native companion app

## Contributing

1. Fork the repository
2. Create a feature branch (`git checkout -b feature/amazing-feature`)
3. Commit your changes (`git commit -m 'Add amazing feature'`)
4. Push to the branch (`git push origin feature/amazing-feature`)
5. Open a Pull Request

## License

This project is licensed under the MIT License - see the [LICENSE](LICENSE) file for details.

---

**Author**: Avala Sri Karthik
**Year**: 2025

For questions or collaborations, feel free to reach out!
