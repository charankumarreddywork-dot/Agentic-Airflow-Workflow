"""
Chatbot Agent for the Agentic Workflow System
This module handles intelligent chat interactions with the workflow system.
"""

import json
import re
from datetime import datetime, timedelta
from pathlib import Path
from typing import Dict, List, Any, Optional
import logging

class ChatbotAgent:
    """Intelligent chatbot agent for workflow system interactions."""
    
    def __init__(self, data_path: str = "testdata2"):
        """Initialize the chatbot agent."""
        self.data_path = Path(data_path)
        self.workflow_results_path = Path("workflow_results")
        self.setup_logging()
        
        # Initialize conversation context
        self.conversation_context = {
            'current_client': None,
            'last_query_type': None,
            'session_data': {}
        }
        
        # Define intent patterns
        self.intent_patterns = {
            'client_info': [
                r'(?:tell me about|info about|information on|details about|what do you know about)\s+(.+)',
                r'(?:client|customer)\s+(.+)',
                r'(?:who is|what is)\s+(.+)'
            ],
            'meetings': [
                r'(?:meeting|meetings|met with|discussed with)',
                r'(?:when did we meet|last meeting|recent meeting)',
                r'(?:meeting summary|meeting notes|meeting minutes)'
            ],
            'proposals': [
                r'(?:proposal|proposals|rfp|request for proposal)',
                r'(?:what proposals|show proposals|list proposals)',
                r'(?:proposal status|proposal progress)'
            ],
            'workflow_status': [
                r'(?:workflow|status|progress|results)',
                r'(?:what\'s the status|current status|workflow progress)',
                r'(?:agents|agent results|agent status)'
            ],
            'search': [
                r'(?:search|find|look for|locate)\s+(.+)',
                r'(?:contains|includes|has)\s+(.+)'
            ],
            'analytics': [
                r'(?:analytics|metrics|stats|statistics)',
                r'(?:how many|count|total|number of)',
                r'(?:summary|overview|dashboard)'
            ]
        }
        
        # Response templates
        self.response_templates = {
            'greeting': [
                "Hello! I'm your workflow assistant. How can I help you today?",
                "Hi there! I can help you with client information, meetings, proposals, and workflow status.",
                "Welcome! What would you like to know about your clients or workflows?"
            ],
            'client_not_found': [
                "I couldn't find information for that client. Here are the available clients: {clients}",
                "That client doesn't exist in our system. Available clients: {clients}"
            ],
            'no_data': [
                "I don't have any data for that request yet.",
                "No information available for that query."
            ],
            'help': [
                """I can help you with:
• **Client Information**: Ask about specific clients
• **Meetings**: Get meeting summaries and schedules
• **Proposals**: View proposal status and details
• **Workflow Status**: Check agent results and progress
• **Search**: Find specific information across all data
• **Analytics**: Get metrics and overviews

Try asking: "Tell me about [client name]" or "What's the workflow status for [client]?"
                """
            ]
        }
    
    def setup_logging(self):
        """Setup logging for the chatbot."""
        logging.basicConfig(
            level=logging.INFO,
            format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
        )
        self.logger = logging.getLogger(__name__)
    
    def get_client_list(self) -> List[str]:
        """Get list of available clients."""
        client_data_path = self.data_path / "client_data"
        if not client_data_path.exists():
            return []
        return [d.name for d in client_data_path.iterdir() if d.is_dir()]
    
    def get_client_data(self, client_name: str) -> Dict[str, Any]:
        """Get comprehensive client data."""
        client_path = self.data_path / "client_data" / client_name
        if not client_path.exists():
            return {}
        
        client_data = {
            'name': client_name,
            'meetings': [],
            'proposals': [],
            'uploads': [],
            'stats': {
                'total_meetings': 0,
                'total_proposals': 0,
                'total_uploads': 0,
                'last_activity': None
            }
        }
        
        # Load meetings
        meetings_path = client_path / "meetings"
        if meetings_path.exists():
            for file_path in meetings_path.glob("*"):
                if file_path.is_file():
                    try:
                        with open(file_path, 'r', encoding='utf-8') as f:
                            content = f.read()
                        client_data['meetings'].append({
                            'filename': file_path.name,
                            'content': content[:500] + "..." if len(content) > 500 else content,
                            'full_content': content,
                            'modified': datetime.fromtimestamp(file_path.stat().st_mtime).isoformat()
                        })
                    except Exception as e:
                        self.logger.error(f"Error reading meeting file {file_path}: {e}")
        
        # Load proposals
        proposals_path = client_path / "proposals"
        if proposals_path.exists():
            for file_path in proposals_path.glob("*"):
                if file_path.is_file():
                    try: