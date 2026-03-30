# src/plugins/clickup/customer_management_manager.py

import logging
import asyncio
import datetime
from typing import TYPE_CHECKING, Dict, Any, Optional, Set, Tuple, List as TypingList
import re
from dotenv import load_dotenv
import time
import os
import phonenumbers
import json
import inspect
from operator import itemgetter
if TYPE_CHECKING:
    try:
        import aiolimiter
    except ImportError:
        aiolimiter = None
try:
    from dateutil import parser as date_parser
    logger = logging.getLogger(__name__)
    logger.debug("Imported dateutil.parser for timestamp parsing.")
except ImportError:
    date_parser = None
    logger = logging.getLogger(__name__)
    logger.warning("python-dateutil not installed. Timestamp parsing/sorting will be less reliable. Run: pip install python-dateutil")
load_dotenv()

# --- Import necessary core components ---
try:
    from src.core.event_system import Event, EventBus
    from clixify.list import List
    from clixify.task import Task
    logger = logging.getLogger(__name__)
    logger.debug("[CustomerManagementManager] Successfully imported core and clixify components.")
except ImportError as e:
    logging.basicConfig(level=logging.WARNING)
    logger = logging.getLogger(__name__)
    logger.critical(f"[CustomerManagementManager] FATAL: Could not import core components or clixify List/Task: {e}. Ensure 'clixify' is installed and imports are correct.")
    raise

try:
    from clixify.client import ClickUpClient
    logger.debug("[CustomerManagementManager] Successfully imported ClickUpClient from clixify.")
except ImportError as e:
    logger = logging.getLogger(__name__)
    logger.critical(f"[CustomerManagementManager] FATAL: Could not import Clickup library client: {e}. Ensure 'clixify' is installed.")
    raise
# --- End Imports ---

BufferedMessage = Tuple[str, Optional[str]]
ParsedCommentLine = Tuple[Optional[datetime.datetime], str]
TaskMemoryInfo = Dict[str, Any]

def _parse_timestamp_from_log_line(line: str) -> Optional[datetime.datetime]:
    match = re.match(r"^\[(.*?)\]", line)
    if not match:
        return None
    timestamp_str = match.group(1).strip()
    if not timestamp_str:
        return None

    if date_parser:
        try:
            parsed_dt = date_parser.parse(timestamp_str, fuzzy=True)
            if parsed_dt.tzinfo is None:
                parsed_dt = parsed_dt.astimezone()
            return parsed_dt
        except (ValueError, OverflowError, TypeError):
            logger.warning(f"Could not parse timestamp string using dateutil: '{timestamp_str}'")
            return None
    else:
        possible_formats = [
            '%b %d, %I:%M %p %Z',
            '%b %d, %I:%M %p',
            '%Y-%m-%d %H:%M:%S',
        ]
        for fmt in possible_formats:
            try:
                naive_dt = datetime.datetime.strptime(timestamp_str, fmt)
                return naive_dt.astimezone()
            except ValueError:
                continue
        logger.warning(f"Could not parse timestamp string using strptime: '{timestamp_str}'")
        return None

class MultiTokenClickUpClient:
    """
    Wraps a ClickUpClient to support multiple API tokens and switch on rate limit.
    """
    def __init__(self, tokens, *args, **kwargs):
        from clixify.client import ClickUpClient
        self.tokens = [t for t in tokens if t]
        if not self.tokens:
            raise ValueError("At least one ClickUp API token must be provided.")
        self.current = 0
        self.client = ClickUpClient(token=self.tokens[self.current], *args, **kwargs)
        self._client_class = ClickUpClient
        self._args = args
        self._kwargs = kwargs

    def _switch_token(self):
        self.current = (self.current + 1) % len(self.tokens)
        self.client = self._client_class(token=self.tokens[self.current], *self._args, **self._kwargs)

    def __getattr__(self, name):
        return getattr(self.client, name)

    def get_current_token(self):
        return self.tokens[self.current]

async def run_sync_clickup_api_with_token_switch(limiter, func, *args, **kwargs):
    """
    Like run_sync_clickup_api, but switches tokens on 429 errors.
    """
    max_attempts = 2
    last_exc = None
    for attempt in range(max_attempts):
        try:
            if limiter:
                async with limiter:
                    return await asyncio.to_thread(func, *args, **kwargs)
            else:
                return await asyncio.to_thread(func, *args, **kwargs)
        except Exception as e:
            if '429' in str(e) or 'rate limit' in str(e).lower():
                last_exc = e
            else:
                raise
            client_obj = None
            if hasattr(func, '__self__'):
                client_obj = getattr(func.__self__, 'client', None)
                if isinstance(client_obj, MultiTokenClickUpClient):
                    client_obj._switch_token()
                elif isinstance(func.__self__, MultiTokenClickUpClient):
                    func.__self__._switch_token()
            elif hasattr(func, '__self__') and isinstance(func.__self__, MultiTokenClickUpClient):
                func.__self__._switch_token()
            else:
                break
            continue
    raise last_exc if last_exc else Exception("ClickUp API call failed after token switching.")

class CustomerManagementManager:
    """
    Manages business logic for customer interactions using ClickUp.
    Handles message buffering with deduplication, task creation/lookup,
    status updates, and posting conversation logs to ClickUp tasks on idle timeout.
    Includes concurrency protection for buffer processing.
    """
    # --- __init__ ---
    def __init__(self, clickup_client: 'ClickUpClient',
                 event_bus: 'EventBus',
                 limiter: Optional['aiolimiter.AsyncLimiter'],
                 config: Dict[str, Any] = None,
                 ):
        """ Initializes the manager, gets env vars, sets up state stores. """
        if not isinstance(clickup_client, (ClickUpClient, MultiTokenClickUpClient)):
            raise TypeError("Requires ClickUpClient or MultiTokenClickUpClient")
        if not isinstance(event_bus, EventBus): raise TypeError("Requires EventBus")

        tokens = [
            os.environ.get(f"CLICKUP_API_TOKEN_{i}") for i in range(1, 4)
        ]
        tokens = [t for t in tokens if t]
        if len(tokens) >= 2:
            self.clickup_client = MultiTokenClickUpClient(tokens)
            logger.info(f"[CMManager] Using MultiTokenClickUpClient with {len(tokens)} tokens for rate limit handling.")
        else:
            self.clickup_client = clickup_client

        self.event_bus = event_bus
        self.config = config or {}
        self.customer_management_list = None # Initialized later
        self._processing_conversations: Set[str] = set() # For locking _process_message_buffer
        self._linking_conversations: Set[str] = set() # NEW: For locking task lookup/creation
        # --- Get Env Vars ---
        self.cm_list_id = os.environ.get("DEV_CLICKUP__CMANAGER_LIST_ID") or os.environ.get("CLICKUP__CMANAGER_LIST_ID")
        self.operator_list_id = os.environ.get("CLICKUP__SCC_EMPLOYEES_LIST_ID") # NEW: Operator List ID
        self.operator_email_field_id = os.environ.get("CLICKUP__SCC_EMPLOYEES_CID_EMPLOYEE_MAIL") # NEW: Email Field ID
        self.operator_clickup_id_field_id = os.environ.get("CLICKUP__SCC_EMPLOYEES_CID_CLICKUP_ID") # NEW: ClickUp User ID Field ID
        self.customer_list_id = os.environ.get("CLICKUP__CLIST_LIST_ID") # Customer list for phone lookup
        self.phone_field_ids = [os.environ.get(key) for key in ["CLICKUP__CLIST_CID_PHONE", "CLICKUP__CLIST_CID_PHONE_2", "CLICKUP__CLIST_CID_PHONE_3"] if os.environ.get(key)]
        self.cm_old_new_field_id = os.environ.get("DEV_CLICKUP__CMANAGER_CID_O_N")
        self.cm_req_by_field_id = os.environ.get("DEV_CLICKUP__CMANAGER_CID_REQ_BY")
        self.cm_customer_link_field_id = os.environ.get("DEV_CLICKUP__CMANAGER_CID_CUS_LIST")
        self.cm_ticketid_field_id = os.environ.get("CLICKUP__CMANAGER_TICKETID")
        self.clickup_limiter = limiter


        # --- Critical Env Var Checks ---
        if not self.cm_list_id: raise ValueError("Management List ID env var not set.")
        # Log warnings for potentially missing non-critical env vars
        if not self.operator_list_id: logger.warning("Operator List ID env var missing.")
        if not self.operator_email_field_id: logger.warning("Operator Email Field ID env var missing.")
        if not self.operator_clickup_id_field_id: logger.warning("Operator ClickUp ID Field env var missing.")
        if not self.customer_list_id: logger.warning("Customer List ID env var missing (for phone lookup).")
        if not self.phone_field_ids: logger.warning("No Customer List phone field IDs (CLICKUP__CLIST_CID_PHONE*) set.")
        if not self.cm_old_new_field_id: logger.warning("DEV_CLICKUP__CMANAGER_CID_O_N not set.")
        if not self.cm_req_by_field_id: logger.warning("DEV_CLICKUP__CMANAGER_CID_REQ_BY not set.")
        if not self.cm_customer_link_field_id: logger.warning("DEV_CLICKUP__CMANAGER_CID_CUS_LIST (relationship field) not set.")

        # --- Config Values & Status Names ---
        self.default_general_list_id = self.config.get("default_general_list_id", "PLACEHOLDER") # Placeholder
        self._idle_timeout_seconds = int(self.config.get("message_idle_timeout_seconds", 60))
        self._idle_check_interval_seconds = int(self.config.get("idle_check_interval_seconds", 30))
        self._bot_sender_name = self.config.get("bot_sender_name", "Bot")
        self._message_log_header = self.config.get("message_log_header", "--- Conversation Message Log ---")
        # Store statuses in lowercase for consistent comparison
        self.status_new_request = os.environ.get("CLICKUP_STATUS_NEW_REQUEST", "New Request").lower()
        self.status_in_progress = os.environ.get("CLICKUP_STATUS_IN_PROGRESS", "In Progress").lower()
        self.status_waiting = os.environ.get("CLICKUP_STATUS_WAITING", "Waiting").lower()
        self.reusable_statuses = {self.status_waiting, self.status_in_progress, self.status_new_request} # Set of statuses allowing task reuse
        logger.info(f"[CMManager] Status mapping: New='{self.status_new_request}', Progress='{self.status_in_progress}', Waiting='{self.status_waiting}'")
        logger.info(f"[CMManager] Reusable statuses: {self.reusable_statuses}")
        logger.info(f"[CMManager] Idle timeout: {self._idle_timeout_seconds}s, Check interval: {self._idle_check_interval_seconds}s.")

        # --- State Stores ---
        self._conversation_task_map: Dict[str, str] = {} # conv_id -> task_id
        self._conversation_state: Dict[str, Dict[str, Any]] = {} # conv_id -> {'messages': List[BufferedMessage], 'last_message_timestamp': float}
        self._task_status_memory: Dict[str, TaskMemoryInfo] = {} # task_id -> {'name': str, 'status': str, 'type': str, 'assignees': List[int]}
        self._operator_email_to_id_map: Dict[str, int] = {} # email_lowercase -> clickup_user_id (int)
        logger.warning("[CMManager] Using non-persistent in-memory state.")

        # --- Task Reference & Lock Set ---
        self._idle_timeout_processing_task: Optional[asyncio.Task] = None
        self._processing_conversations: Set[str] = set() # For locking _process_message_buffer


    async def _load_operator_map(self):
        """Fetches tasks from the operator list and builds the email -> id map."""
        logger.info("[CMManager] Loading operator Email -> ClickUp ID map...")
        self._operator_email_to_id_map = {} # Clear existing map
        if not all([self.operator_list_id, self.operator_email_field_id, self.operator_clickup_id_field_id]):
            logger.error("[CMManager] Cannot load operator map: Operator List ID or Custom Field IDs not set.")
            return
        try:
            operator_list = List(self.clickup_client, list_id=self.operator_list_id)
            logger.debug(f"Fetching operators from list {self.operator_list_id}...")
            # Use thread for sync call, fetch open tasks only (assume active operators)
            operator_tasks = await run_sync_clickup_api_with_token_switch(
                self.clickup_limiter, operator_list.list_tasks, include_closed=False
            )

            if not operator_tasks: logger.warning(f"No tasks found in operator list {self.operator_list_id}."); return

            processed_count = 0
            for op_task in operator_tasks:
                email, clickup_user_id, task_id = None, None, getattr(op_task, 'id', 'N/A')
                custom_fields = getattr(op_task, 'custom_fields', [])
                for field in custom_fields:
                    field_id, field_value = field.get('id'), field.get('value')
                    if field_id == self.operator_email_field_id and isinstance(field_value, str): email = field_value.lower().strip()
                    elif field_id == self.operator_clickup_id_field_id:
                        try: clickup_user_id = int(field_value) # Expecting numeric user ID
                        except (ValueError, TypeError, AttributeError): logger.warning(f"Invalid ClickUp User ID format '{field_value}' op task {task_id}")
                if email and clickup_user_id is not None:
                    if email in self._operator_email_to_id_map: logger.warning(f"Duplicate email '{email}' found.")
                    self._operator_email_to_id_map[email] = clickup_user_id
                    processed_count += 1
                # else: logger.warning(f"Skipping op task {task_id}: Missing Email or ClickUp User ID.") # Optional: more verbose logging
            logger.info(f"[CMManager] Loaded {processed_count} operator mappings from {len(operator_tasks)} tasks.")
        except Exception as e: logger.error(f"Failed loading operator map: {e}", exc_info=True)

    # --- NEW Helper: Load Initial Task Statuses ---
    async def _load_initial_task_statuses(self):
        """Fetches tasks from the management list and populates memory."""
        logger.info(f"[CMManager] Loading initial task statuses from list {self.cm_list_id}...")
        self._task_status_memory = {} # Clear previous memory
        if not self.cm_list_id: logger.error("Cannot load task statuses: Management List ID missing."); return
        try:
            # Initialize the List object for the management list if not done already
            if not self.customer_management_list:
                 self.customer_management_list = List(self.clickup_client, list_id=self.cm_list_id)

            logger.debug(f"Fetching initial tasks from list {self.cm_list_id}...")
            # Use thread for sync call
            all_tasks = await run_sync_clickup_api_with_token_switch(
                self.clickup_limiter, self.customer_management_list.list_tasks, include_closed=True
            )

            if all_tasks:
                for task in all_tasks:
                    task_id, task_name, status_info = getattr(task, 'id', None), getattr(task, 'name', None), getattr(task, 'status', None)
                    assignees_info = getattr(task, 'assignees', []) # Get assignees list

                    if task_id and task_name and isinstance(status_info, dict):
                        task_id_str = str(task_id)
                        status_name = status_info.get('status', 'N/A').lower()
                        status_type = status_info.get('type', 'N/A').lower()
                        # Extract assignee IDs
                        assignee_ids = [int(a['id']) for a in assignees_info if isinstance(a, dict) and 'id' in a]

                        self._task_status_memory[task_id_str] = {
                             'name': task_name,
                             'status': status_name,
                             'type': status_type,
                             'assignees': assignee_ids # Store list of assignee IDs
                        }
                    else: logger.warning(f"[Task Init] Skipping task due to missing id/name/status: {task}")
            logger.info(f"[CMManager] Populated task status memory with {len(self._task_status_memory)} tasks.")
        except Exception as e: logger.error(f"Failed fetching initial tasks: {e}", exc_info=True)

    # --- initialize_task_memory (Calls Helpers) ---
    async def initialize_task_memory(self):
        """Initializes operator map and task status store."""
        logger.info("[CMManager] Initializing internal memory...")
        # Run loaders concurrently if desired, or sequentially
        await self._load_operator_map()
        await self._load_initial_task_statuses()
        logger.info("[CMManager] Internal memory initialization complete.")

    # --- start_idle_timeout_processing Method ---
    def start_idle_timeout_processing(self):
        """Starts the background task checking for idle conversations."""
        if self._idle_timeout_processing_task is None or self._idle_timeout_processing_task.done():
            logger.info("[CMManager] Starting idle timeout processing task.")
            # Create and store the asyncio task
            self._idle_timeout_processing_task = asyncio.create_task(
                self._run_idle_timeout_processing(self._idle_check_interval_seconds)
            )
        else:
            logger.warning("[CMManager] Idle timeout processing task is already running.")
    # --- End start_idle_timeout_processing ---

    # --- stop_idle_timeout_processing Method ---
    def stop_idle_timeout_processing(self):
        """Stops the background task checking for idle conversations."""
        if self._idle_timeout_processing_task and not self._idle_timeout_processing_task.done():
            logger.info("[CMManager] Cancelling idle timeout processing task.")
            self._idle_timeout_processing_task.cancel()
            # Note: Actual cancellation happens on the next loop iteration in asyncio
        else:
            logger.debug("[CMManager] Idle timeout processing task is not running or already done.")
    # --- End stop_idle_timeout_processing ---

    # --- _run_idle_timeout_processing ---
    async def _run_idle_timeout_processing(self, interval: int):
        """ Background task loop checking for idle conversations. """
        logger.info("[CMManager] Idle timeout processing task started.")
        while True:
            try:
                # Wait for the specified interval
                await asyncio.sleep(interval)
                current_time = time.time()
                logger.debug(f"[Idle Check] Running at {datetime.datetime.now()}")

                # Get a snapshot of conversations to check to avoid issues if dict changes during iteration
                conversations_to_process_candidates = list(self._conversation_state.keys())

                for conversation_id in conversations_to_process_candidates:
                    # Double-check if the conversation state still exists
                    if conversation_id not in self._conversation_state:
                        logger.debug(f"[Idle Check] Conv '{conversation_id}' state disappeared during check loop.")
                        continue # Skip if state was removed (e.g., by webhook)

                    state = self._conversation_state[conversation_id]
                    last_message_time = state.get('last_message_timestamp', 0)
                    is_idle = (current_time - last_message_time) > self._idle_timeout_seconds
                    has_messages = bool(state.get('messages')) # Check if message list is non-empty
                    task_id = self._conversation_task_map.get(conversation_id) # Check if linked to a task

                    # Condition: Conversation is idle AND (it has buffered messages OR has a linked task for status check)
                    if is_idle and (has_messages or task_id):
                        # Log the reason for triggering the action
                        log_reason = []
                        if has_messages: log_reason.append("has messages")
                        if task_id: log_reason.append("task status check needed")
                        logger.info(f"[Idle Check] Conv '{conversation_id}' is idle ({' and '.join(log_reason)}). Triggering action task.")

                        # Launch the actual processing as a background task.
                        # This prevents one slow conversation from blocking the check for others.
                        # The helper function handles its own locking for buffer processing.
                        asyncio.create_task(self._check_status_and_process_buffer_on_idle(conversation_id))
                    # else: # Optional debug logging for conversations that are NOT idle/triggering
                    #    logger.debug(f"[Idle Check] Conv '{conversation_id}': Idle={is_idle}, HasMsg={has_messages}, Task={task_id}. No action.")

            except asyncio.CancelledError:
                # Expected when stop_idle_timeout_processing is called
                logger.info("[CMManager] Idle timeout processing task cancelled.")
                break # Exit the loop cleanly
            except Exception as e:
                # Catch unexpected errors in the loop itself
                logger.error(f"[CMManager] Unhandled error in idle timeout processing task loop: {e}", exc_info=True)
                # Wait before the next check cycle to avoid tight loop on persistent error
                await asyncio.sleep(interval)
    # --- End _run_idle_timeout_processing ---

    # --- _check_status_and_process_buffer_on_idle ---
    async def _check_status_and_process_buffer_on_idle(self, conversation_id: str):
        """
        Checks task status (if linked) and processes the message buffer
        for a specific conversation identified as idle by the main loop.
        Synchronizes memory with API status *before* applying idle logic.
        Updates internal memory after successful status changes by idle action.
        """
        # Re-check if state still exists right before processing
        if conversation_id not in self._conversation_state:
            logger.debug(f"[Idle Action] Skipping Conv '{conversation_id}', state removed before action task started.")
            return

        task_id = self._conversation_task_map.get(conversation_id)
        task_id_str = str(task_id) if task_id else None # Use string form if exists
        # Check buffer state *now* before potentially long status update call
        has_messages_now = bool(self._conversation_state.get(conversation_id, {}).get('messages'))

        # --- Status Check/Update (if task exists) ---
        if task_id_str: # Check if we have a task ID string
            try:
                logger.debug(f"[Idle Action] Checking status for task {task_id_str} (Conv: {conversation_id})")
                # Create a Task object to interact with the specific task
                task_obj = Task(self.clickup_client, task_id=task_id_str)

                # --- Step 1: Fetch the task fresh from the API ---
                try:
                    await run_sync_clickup_api_with_token_switch(self.clickup_limiter, task_obj.get)
                    logger.debug(f"[Idle Action] Fetched task object for {task_id_str}")
                except Exception as fetch_err:
                    # Handle fetch errors, especially 'Not Found'
                    error_message = str(fetch_err); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                    if is_not_found_error:
                        logger.warning(f"[Idle Action] Task {task_id_str} not found during idle status check (fetch). Removing map/state.")
                        self._conversation_task_map.pop(conversation_id, None)
                        self._conversation_state.pop(conversation_id, None)
                        self._task_status_memory.pop(task_id_str, None)
                        # No point continuing if task not found
                        return
                    else:
                        # Re-raise other fetch errors to be caught by the outer try/except
                        logger.error(f"[Idle Action] Error fetching task {task_id_str} details: {fetch_err}", exc_info=True)
                        # Depending on policy, might want to return or proceed carefully
                        return # Exit if we couldn't fetch task details

                # --- Step 2: Extract current status details from API response ---
                task_status_info = getattr(task_obj, 'status', None)
                current_status_name_api = 'unknown'
                current_status_type_api = 'unknown'
                if isinstance(task_status_info, dict):
                    current_status_name_api = task_status_info.get('status', '').lower()
                    current_status_type_api = task_status_info.get('type', '').lower()
                else:
                    logger.warning(f"[Idle Action] Could not determine status info for task {task_id_str}. Status attribute was not a dict: {task_status_info}")
                    # Cannot reliably proceed without status info
                    return

                logger.debug(f"[Idle Action] Task {task_id_str} current status name (API): '{current_status_name_api}', Type (API): '{current_status_type_api}'")

                # --- Step 3: Synchronize internal memory with fetched API data (BEFORE idle logic) ---
                memory_updated_by_sync = False # Flag to track if sync changed something
                if task_id_str in self._task_status_memory:
                    memory_status = self._task_status_memory[task_id_str].get('status', 'unknown')
                    memory_type = self._task_status_memory[task_id_str].get('type', 'unknown')
                    memory_assignees = self._task_status_memory[task_id_str].get('assignees', [])

                    # Fetch current assignees from API response
                    assignees_info_api = getattr(task_obj, 'assignees', [])
                    assignee_ids_api = sorted([int(a['id']) for a in assignees_info_api if isinstance(a, dict) and 'id' in a]) # Sort for consistent comparison

                    # Check if anything in memory differs from API
                    status_differs = memory_status != current_status_name_api
                    type_differs = memory_type != current_status_type_api
                    # Compare sorted lists of assignees for consistency
                    assignees_differs = sorted(memory_assignees) != assignee_ids_api

                    if status_differs or type_differs or assignees_differs:
                        logger.info(f"[Idle Action Sync] Updating memory for task {task_id_str} to match API (Status: '{current_status_name_api}', Type: '{current_status_type_api}', Assignees: {assignee_ids_api}). Was (Status: '{memory_status}', Type: '{memory_type}', Assignees: {memory_assignees})")
                        self._task_status_memory[task_id_str]['status'] = current_status_name_api
                        self._task_status_memory[task_id_str]['type'] = current_status_type_api
                        # Store the unsorted list as fetched from API
                        self._task_status_memory[task_id_str]['assignees'] = [int(a['id']) for a in assignees_info_api if isinstance(a, dict) and 'id' in a]
                        memory_updated_by_sync = True
                else:
                    # Task exists in API but not memory? Add it.
                    logger.warning(f"[Idle Action Sync] Task {task_id_str} found via API but missing from memory. Adding/Updating memory entry.")
                    assignees_info_api = getattr(task_obj, 'assignees', [])
                    assignee_ids_api = [int(a['id']) for a in assignees_info_api if isinstance(a, dict) and 'id' in a]
                    task_name_api = getattr(task_obj, 'name', 'Unknown - Idle Sync') # Get name if available
                    self._task_status_memory[task_id_str] = {
                        'name': task_name_api,
                        'status': current_status_name_api,
                        'type': current_status_type_api,
                        'assignees': assignee_ids_api
                    }
                    memory_updated_by_sync = True


                # --- Step 4: Apply specific idle action (In Progress -> Waiting) based on API status ---
                # Check if the status fetched directly from the API is 'In Progress'
                if current_status_name_api == self.status_in_progress.lower():
                    logger.info(f"[Idle Action] Task {task_id_str} API status is '{self.status_in_progress}'. Updating status to '{self.status_waiting}'.")
                    try:
                        # Perform the synchronous update via API to set status to Waiting
                        response = await run_sync_clickup_api_with_token_switch(
                            self.clickup_limiter, task_obj.update, status=self.status_waiting
                        )
                        logger.info(f"[Idle Action] Update task {task_id_str} status to Waiting response: {response}")

                        # Update memory AGAIN after the specific idle action succeeded
                        if task_id_str in self._task_status_memory:
                            logger.debug(f"[Idle Action] Updating memory for task {task_id_str} status to '{self.status_waiting}' after successful idle action.")
                            self._task_status_memory[task_id_str]['status'] = self.status_waiting
                            # Assuming 'Waiting' is still an 'open' type status in ClickUp
                            self._task_status_memory[task_id_str]['type'] = 'open'
                        else:
                            # This case should be very rare if sync worked above
                            logger.warning(f"[Idle Action] Task {task_id_str} not found in memory *after* successful status update to Waiting.")

                    except Exception as update_err:
                        # Handle errors during the status update API call specifically
                        logger.error(f"[Idle Action] Failed to update task {task_id_str} status to Waiting: {update_err}", exc_info=True)
                        # Do not proceed to buffer processing if the intended status change failed

                # Optional: Log if no action was taken because status wasn't 'in progress'
                # Avoid logging if memory was just synced (to reduce noise)
                elif not memory_updated_by_sync:
                    logger.debug(f"[Idle Action] Task {task_id_str} API status ('{current_status_name_api}') is not '{self.status_in_progress}'. No specific idle status change needed.")


            except Exception as e:
                # Catch any other unexpected errors during the process
                # Error handling for 'Not Found' during fetch is handled in the inner try/except
                logger.error(f"[Idle Action] Unexpected error during idle processing for task {task_id_str}: {e}", exc_info=True)
                # Depending on the error, you might want to return or continue to buffer processing
                # return # Example: prevent buffer processing on unexpected errors

        # --- End Status Check ---

        # --- Process Message Buffer (if messages exist) ---
        # This runs regardless of status check outcome, unless an error caused an early return
        if has_messages_now:
            logger.info(f"[Idle Action] Triggering buffer processing for Conv '{conversation_id}' (Task ID: {task_id_str or 'N/A'}).")
            # Buffer processing handles its own locking
            # Run as a background task to avoid blocking the idle check loop if posting is slow
            asyncio.create_task(self._process_message_buffer_for_conversation(conversation_id))
        elif task_id_str: # Only log if buffer was checked but empty for an existing task
            logger.debug(f"[Idle Action] Idle check complete for Conv '{conversation_id}'. Buffer was already empty.")
        # else: # No task and no messages - nothing to do
        #      logger.debug(f"[Idle Action] Idle check complete for Conv '{conversation_id}'. No task linked and buffer empty.")

    # --- END _check_status_and_process_buffer_on_idle ---


    # --- handle_customer_message_event ---
    async def handle_customer_message_event(self, message_text: str, sender_context: Dict[str, Any]):
        """
        Handles incoming Wati messages. Includes locking to prevent concurrent task creation.
        Buffers messages, verifies status of existing mapped tasks via API, searches for
        reusable tasks (verifying via API), creates new tasks if necessary, updates status
        ('Waiting' -> 'In Progress'), and triggers buffer processing appropriately.
        """
        conversation_id = sender_context.get("conversationId")
        wati_message_id = sender_context.get('wati_message_id') # Expects handler to add this
        ticket_id = sender_context.get("ticketId")

        if not conversation_id:
            logger.error("Incoming Wati message missing conversationId!")
            return

        logger.info(f"[CMManager] Handling INCOMING for Conv ID: '{conversation_id}' (WatiMsgID: {wati_message_id}).")
        if not wati_message_id:
            logger.warning(f"Incoming Conv '{conversation_id}' missing Wati message ID field. Dedupe unreliable.")

        # --- Step 1: Buffer message (Always buffer first, outside the lock) ---
        await self._buffer_message(conversation_id, sender_context, message_text, is_outgoing=False, wati_msg_id=wati_message_id)

        # === Step 2: Task Linking / Status Update Logic ===

        # Check if another instance is already linking this conversation
        if conversation_id in self._linking_conversations:
            logger.warning(f"[Task Link Lock] SKIPPED for Conv '{conversation_id}'. Already linking/checking task.")
            return # Exit early, message is buffered, let the first instance handle linking

        # --- Attempt to acquire lock ---
        logger.debug(f"[Task Link Lock] Attempting LOCK for Conv '{conversation_id}'.")
        self._linking_conversations.add(conversation_id)

        link_to_task_id = None # Final Task ID to associate with the conversation
        task_created_now = False
        reused_existing_task = False
        proceed_to_create_new = False # Flag if existing link is invalid

        try: # Use try...finally to ensure lock release
            # --- Check memory map AGAIN (after lock) ---
            existing_task_id_from_map = self._conversation_task_map.get(conversation_id)

            if existing_task_id_from_map:
                # --- Conversation IS ALREADY MAPPED: VERIFY STATUS VIA API ---
                logger.debug(f"Conv '{conversation_id}' linked to Task '{existing_task_id_from_map}' in map. Verifying status via API...")
                task_id_str = str(existing_task_id_from_map)
                try:
                    verify_mapped_task_obj = Task(self.clickup_client, task_id=task_id_str)
                    await run_sync_clickup_api_with_token_switch(self.clickup_limiter, verify_mapped_task_obj.get)

                    status_info_api = getattr(verify_mapped_task_obj, 'status', {})
                    status_name_api = status_info_api.get('status', 'unknown').lower() if isinstance(status_info_api, dict) else 'unknown'
                    status_type_api = status_info_api.get('type', 'unknown').lower() if isinstance(status_info_api, dict) else 'unknown'
                    logger.info(f"[Mapped Task API Verify] Task {task_id_str} current API status: '{status_name_api}', Type: '{status_type_api}'.")

                    # --- Sync memory with verified data ---
                    task_name_api = getattr(verify_mapped_task_obj, 'name', 'Unknown')
                    assignees_info_api = getattr(verify_mapped_task_obj, 'assignees', [])
                    assignee_ids_api = [int(a['id']) for a in assignees_info_api if isinstance(a, dict) and 'id' in a]

                    if task_id_str in self._task_status_memory:
                        self._task_status_memory[task_id_str]['status'] = status_name_api
                        self._task_status_memory[task_id_str]['type'] = status_type_api
                        self._task_status_memory[task_id_str]['assignees'] = assignee_ids_api
                        self._task_status_memory[task_id_str]['name'] = task_name_api # Sync name too
                    else:
                        logger.warning(f"[Mapped Task API Verify] Task {task_id_str} found via API but missing from memory. Adding.")
                        self._task_status_memory[task_id_str] = {
                            'name': task_name_api, 'status': status_name_api,
                            'type': status_type_api, 'assignees': assignee_ids_api}

                    # --- Check if VERIFIED status is reusable ---
                    if status_name_api in self.reusable_statuses:
                        # Status is reusable, keep the link
                        link_to_task_id = task_id_str # Confirm this is the task to use
                        reused_existing_task = True # Mark as reused (from map verification)
                        logger.debug(f"[Mapped Task API Verify] Task {task_id_str} status '{status_name_api}' is reusable.")

                        # Check if it needs update from Waiting -> In Progress
                        if status_name_api == self.status_waiting:
                            logger.info(f"[Status Update - Mapped Task] Task {link_to_task_id} is '{self.status_waiting}'. Updating to '{self.status_in_progress}' via API.")
                            try:
                                # Use the same task object we just fetched
                                update_response = await run_sync_clickup_api_with_token_switch(
                                self.clickup_limiter, verify_mapped_task_obj.update, status=self.status_in_progress
                            )
                                logger.info(f"[Status Update - Mapped Task] Update task {link_to_task_id} status response: {update_response}")
                                # Update memory again after successful API call
                                if link_to_task_id in self._task_status_memory:
                                    self._task_status_memory[link_to_task_id]['status'] = self.status_in_progress
                                    self._task_status_memory[link_to_task_id]['type'] = 'open'
                            except Exception as status_update_err_reuse:
                                logger.error(f"[Status Update - Mapped Task] Error updating status API for waiting task {link_to_task_id}: {status_update_err_reuse}", exc_info=True)

                    else: # Status is NOT reusable
                        logger.warning(f"[Mapped Task API Verify] Task {task_id_str} status '{status_name_api}' is NOT reusable. Unmapping and creating new.")
                        self._conversation_task_map.pop(conversation_id, None)
                        # Optionally remove closed task from active memory if desired
                        # if status_type_api == 'closed': self._task_status_memory.pop(task_id_str, None)
                        link_to_task_id = None # Clear the link
                        proceed_to_create_new = True # Signal to skip memory search and create new

                except Exception as verify_err:
                    # Handle errors during verification API call
                    error_message = str(verify_err); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                    if is_not_found_error:
                        logger.warning(f"[Mapped Task API Verify] Mapped Task {task_id_str} not found via API. Removing stale map/memory.")
                        self._conversation_task_map.pop(conversation_id, None)
                        self._task_status_memory.pop(task_id_str, None)
                    else:
                        logger.error(f"[Mapped Task API Verify] Error verifying mapped task {task_id_str}: {verify_err}", exc_info=True)
                    link_to_task_id = None # Ensure no linking if verification failed
                    proceed_to_create_new = True # Force creation attempt

            # --- Execute this block if:
            # 1. Conversation was NOT initially mapped OR
            # 2. Conversation WAS mapped, but API verification found task closed/invalid (proceed_to_create_new is True)
            if link_to_task_id is None:
                # Only search memory if we didn't explicitly decide to create new from the mapped task check
                if not proceed_to_create_new:
                    logger.info(f"Conv '{conversation_id}' not linked or link invalid. Checking memory/API for reusable task before creating.")
                    customer_id_stripped = sender_context.get("customer_id_stripped")

                    # --- Step 3a: Check internal task memory for candidate task by NAME ---
                    candidate_task_id = None
                    if customer_id_stripped and customer_id_stripped != "CUSXXXX":
                        logger.debug(f"[Task Mem Check] Checking memory for task named '{customer_id_stripped}'...")
                        for task_id_mem, task_info_mem in self._task_status_memory.items():
                            mem_task_name = task_info_mem.get('name')
                            if mem_task_name and mem_task_name.lower() == customer_id_stripped.lower():
                                candidate_task_id = task_id_mem
                                logger.info(f"[Task Mem Check] Found candidate task {candidate_task_id} named '{customer_id_stripped}' in memory.")
                                break # Use first match by name

                    # --- Step 3b: VERIFY CANDIDATE TASK STATUS VIA API (if found in memory) ---
                    if candidate_task_id:
                        logger.info(f"[Task API Verify] Verifying status of candidate task {candidate_task_id} (found in memory) via API...")
                        try:
                            verify_candidate_obj = Task(self.clickup_client, task_id=candidate_task_id)
                            await run_sync_clickup_api_with_token_switch(self.clickup_limiter, verify_candidate_obj.get)

                            status_info_api = getattr(verify_candidate_obj, 'status', {})
                            status_name_api = status_info_api.get('status', 'unknown').lower() if isinstance(status_info_api, dict) else 'unknown'
                            status_type_api = status_info_api.get('type', 'unknown').lower() if isinstance(status_info_api, dict) else 'unknown'
                            logger.info(f"[Task API Verify] Candidate Task {candidate_task_id} current API status: '{status_name_api}', Type: '{status_type_api}'.")

                            # Sync memory with verified data for the candidate
                            task_name_api = getattr(verify_candidate_obj, 'name', customer_id_stripped)
                            assignees_info_api = getattr(verify_candidate_obj, 'assignees', [])
                            assignee_ids_api = [int(a['id']) for a in assignees_info_api if isinstance(a, dict) and 'id' in a]

                            if candidate_task_id in self._task_status_memory:
                                self._task_status_memory[candidate_task_id]['status'] = status_name_api
                                self._task_status_memory[candidate_task_id]['type'] = status_type_api
                                self._task_status_memory[candidate_task_id]['assignees'] = assignee_ids_api
                                if self._task_status_memory[candidate_task_id].get('name') != task_name_api:
                                    logger.info(f"[Task API Verify Sync] Updating name in memory for {candidate_task_id} to '{task_name_api}'.")
                                    self._task_status_memory[candidate_task_id]['name'] = task_name_api
                            else:
                                logger.warning(f"[Task API Verify] Candidate task {candidate_task_id} found via API but was missing from memory. Adding.")
                                self._task_status_memory[candidate_task_id] = {
                                    'name': task_name_api, 'status': status_name_api,
                                    'type': status_type_api, 'assignees': assignee_ids_api}

                            # Check if the VERIFIED status is reusable
                            if status_name_api in self.reusable_statuses:
                                logger.info(f"[Task Reuse] Reusing task {candidate_task_id} (verified API status: '{status_name_api}').")
                                link_to_task_id = candidate_task_id # Task verified and reusable
                                reused_existing_task = True

                                if status_name_api == self.status_waiting:
                                    logger.info(f"[Status Update - Reused Task] Task {link_to_task_id} is '{self.status_waiting}'. Updating to '{self.status_in_progress}' via API.")
                                    try:
                                        update_response = await run_sync_clickup_api_with_token_switch(
                                        self.clickup_limiter, verify_candidate_obj.update, status=self.status_in_progress
                                    )
                                        logger.info(f"[Status Update - Reused Task] Update task {link_to_task_id} status response: {update_response}")
                                        if link_to_task_id in self._task_status_memory:
                                            self._task_status_memory[link_to_task_id]['status'] = self.status_in_progress
                                            self._task_status_memory[link_to_task_id]['type'] = 'open'
                                    except Exception as status_update_err_reuse:
                                        logger.error(f"[Status Update - Reused Task] Error updating status API reused task {link_to_task_id}: {status_update_err_reuse}", exc_info=True)
                            else: # Verified status is not reusable
                                logger.info(f"[Task Reuse] Candidate task {candidate_task_id} verified via API, but status '{status_name_api}' not reusable. Creating new task.")
                                # link_to_task_id remains None

                        except Exception as verify_err: # Error verifying candidate
                            error_message = str(verify_err); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                            if is_not_found_error:
                                logger.warning(f"[Task API Verify] Candidate task {candidate_task_id} (from memory) not found via API. Removing from memory.")
                                self._task_status_memory.pop(candidate_task_id, None)
                            else:
                                logger.error(f"[Task API Verify] Error verifying candidate task {candidate_task_id}: {verify_err}", exc_info=True)
                            # link_to_task_id remains None, proceed to create new

                    elif candidate_task_id is None and customer_id_stripped and customer_id_stripped != "CUSXXXX":
                        logger.info(f"[Task Mem Check] No candidate task found in memory by name '{customer_id_stripped}'.")


                # --- Step 4: If no suitable task identified/verified OR if proceed_to_create_new, CREATE NEW ---
                if link_to_task_id is None:
                    if proceed_to_create_new:
                        logger.info(f"[CMManager] Proceeding to create new task for Conv '{conversation_id}' as previously mapped task was invalid/closed.")
                    else:
                        logger.info(f"[CMManager] No existing reusable task verified/found for Conv '{conversation_id}'. Creating new task.")

                    # --- Phone Parsing (for info) ---
                    phone_for_search = None; raw_wa_id = sender_context.get('waId')
                    if raw_wa_id and isinstance(raw_wa_id, str):
                        try:
                            parse_num_str = raw_wa_id if raw_wa_id.startswith('+') else "+" + raw_wa_id
                            parsed_phone = phonenumbers.parse(parse_num_str, None)
                            if phonenumbers.is_valid_number(parsed_phone):
                                phone_for_search = phonenumbers.format_number(parsed_phone, phonenumbers.PhoneNumberFormat.INTERNATIONAL)
                        except Exception as phone_err: logger.warning(f"Error parsing phone '{raw_wa_id}': {phone_err}")

                    # --- Customer Task Search by Phone ---
                    customer_tasks = []
                    if phone_for_search and self.customer_list_id and self.phone_field_ids:
                        logger.info(f"[Customer Search] Searching Customer List ({self.customer_list_id}) for phone: {phone_for_search}")
                        try:
                            if not hasattr(self, 'customer_list_obj') or not self.customer_list_obj:
                                self.customer_list_obj = List(self.clickup_client, list_id=self.customer_list_id)
                            for field_id in self.phone_field_ids:
                                if not field_id: continue
                                filter_item = {"field_id": field_id, "operator": "=", "value": phone_for_search}
                                try:
                                    tasks_found = await run_sync_clickup_api_with_token_switch(
                                self.clickup_limiter, self.customer_list_obj.list_tasks, custom_fields=json.dumps([filter_item])
                            )
                                    if tasks_found: customer_tasks.extend(tasks_found); logger.info(f"[Customer Search] Found {len(tasks_found)} task(s) using field ID {field_id}.")
                                except Exception as search_err: logger.error(f"[Customer Search] Error field {field_id}: {search_err}")
                            logger.debug(f"[Customer Search] Final: Found {len(customer_tasks)} total task(s) by phone.")
                        except Exception as e: logger.error(f"[Customer Search] Error during setup: {e}", exc_info=True)

                    # --- Determine Task Name ---
                    task_name = None
                    if customer_tasks and hasattr(customer_tasks[0], 'custom_id') and customer_tasks[0].custom_id:
                        task_name = str(customer_tasks[0].custom_id).replace("-", "")
                    elif customer_id_stripped and customer_id_stripped != "CUSXXXX":
                        task_name = customer_id_stripped
                    else:
                        sender_name_display = sender_context.get("senderName", "Unknown Sender")
                        sender_name_cleaned = re.sub(r'[^\w\s\-]', '', sender_name_display).strip() or "Unknown"
                        phone_display = phone_for_search or raw_wa_id or 'N/A'; task_name = f"Wati Conv - {sender_name_cleaned} ({phone_display})"
                    logger.info(f"[Task Name] Determined name for new task: '{task_name}'")

                    # --- Prepare Description ---
                    task_description = f"Wati Conversation\nSender: {sender_context.get('senderName', 'N/A')} ({raw_wa_id or 'N/A'})\nConv ID: {conversation_id}\nCust ID (Parsed): {sender_context.get('customer_id_stripped', 'N/A')}\nCust ID (Dashed): {sender_context.get('customer_id_dashed', 'N/A')}\nFormatted Phone: {phone_for_search or 'N/A'}"
                    if customer_tasks and hasattr(customer_tasks[0], 'id'): cust_task_id = customer_tasks[0].id; cust_task_custom_id = getattr(customer_tasks[0], 'custom_id', 'N/A'); task_description += f"\n---\nLinked Customer Task (found by phone): {cust_task_id} ({cust_task_custom_id})"

                    # --- Prepare Custom Fields ---
                    custom_fields_payload = []; is_new_customer_interaction = not bool(customer_tasks)
                    if self.cm_old_new_field_id: custom_fields_payload.append({"id": self.cm_old_new_field_id, "value": 0 if is_new_customer_interaction else 1})
                    if self.cm_req_by_field_id: custom_fields_payload.append({"id": self.cm_req_by_field_id, "value": 0})
                    custom_fields_payload.append({"id" : self.cm_ticketid_field_id, "value" : ticket_id}) # for ticket id creation

                    # --- Assemble Task Creation Args ---
                    task_creation_args = { "name": task_name, "description": task_description, "custom_fields": custom_fields_payload, "status": self.status_new_request }

                    # --- Create Task API Call ---
                    new_task_id = None; new_task_url = None
                    try:
                        if not self.customer_management_list: self.customer_management_list = List(self.clickup_client, list_id=self.cm_list_id)
                        logger.info(f"Creating NEW task in List ({self.cm_list_id}) args: {json.dumps(task_creation_args)}")
                        created_task_response = await run_sync_clickup_api_with_token_switch(
                         self.clickup_limiter, self.customer_management_list.create_task, **task_creation_args
                    )
                        logger.info(f"Create task API response: {created_task_response}")

                        if isinstance(created_task_response, dict): new_task_id = created_task_response.get("id"); new_task_url = created_task_response.get("url")
                        elif hasattr(created_task_response, 'id'): new_task_id = created_task_response.id; new_task_url = getattr(created_task_response, 'url', None)

                        if new_task_id:
                            new_task_id_str = str(new_task_id)
                            link_to_task_id = new_task_id_str; task_created_now = True
                            logger.info(f"[CMManager] NEW Task created: ID={new_task_id_str}.")
                            self._task_status_memory[new_task_id_str] = { 'name': task_name, 'status': self.status_new_request, 'type': 'open', 'assignees': [] }
                            logger.debug(f"[Task Mem Update] Added new task {new_task_id_str} to memory.")

                            if customer_tasks and hasattr(customer_tasks[0], 'id') and self.cm_customer_link_field_id:
                                customer_task_id_to_link = customer_tasks[0].id
                                task_obj_for_linking = Task(self.clickup_client, task_id=new_task_id_str)
                                if hasattr(task_obj_for_linking, 'add_relationship_link'):
                                    logger.info(f"Attempting relationship link: {new_task_id_str} -> {customer_task_id_to_link} (Field: {self.cm_customer_link_field_id})")
                                    try:
                                        link_response = await run_sync_clickup_api_with_token_switch(
                                           self.clickup_limiter, task_obj_for_linking.add_relationship_link,
                                           customer_task_id_to_link, field_id=self.cm_customer_link_field_id
                                       )
                                        logger.info(f"Relationship link API response: {link_response}")
                                    except Exception as link_err: logger.error(f"Rel link failed: {link_err}", exc_info=True)
                                else: logger.warning("Task object lacks 'add_relationship_link'.")

                            # Optional: Publish event
                            # if self.event_bus:
                            #    await self.event_bus.publish(Event('clickup.task.created_from_message', data={'task_id': new_task_id_str, ...}))
                        else: logger.error(f"Task creation failed. Resp: {created_task_response}"); link_to_task_id = None
                    except Exception as e: logger.error(f"Error during task creation API call: {e}", exc_info=True); link_to_task_id = None
                # --- End Create New Task Block ---

                # --- Step 5: Link Map & Process Buffer ---
                if link_to_task_id:
                    # Ensure link_to_task_id is a string before storing
                    link_to_task_id_str = str(link_to_task_id)
                    self._conversation_task_map[conversation_id] = link_to_task_id_str
                    logger.debug(f"[Map Update] Linked Conv '{conversation_id}' to Task '{link_to_task_id_str}'.")

                    # Process buffer immediately if a NEW task was created OR if we REUSED an existing task
                    if task_created_now or reused_existing_task:
                        if conversation_id in self._conversation_state and self._conversation_state[conversation_id].get('messages'):
                            log_reason = "newly created task" if task_created_now else "reused task"
                            logger.info(f"[CMManager] Triggering buffer process for {log_reason} {link_to_task_id_str}.")
                            # Run in background to avoid blocking lock release
                            asyncio.create_task(self._process_message_buffer_for_conversation(conversation_id, task_reused=reused_existing_task))
                        else:
                            logger.debug(f"[CMManager] Task {link_to_task_id_str} {'created' if task_created_now else 'reused'}, but buffer is empty. No immediate processing needed.")

                else: # Failed to link/create/verify task
                    logger.error(f"Failed to link/create/verify task for Conv '{conversation_id}'. Message buffered, but no task association established.")


        finally:
            # --- Release lock ---
            logger.debug(f"[Task Link Lock] Releasing LOCK for Conv '{conversation_id}'.")
            self._linking_conversations.discard(conversation_id)

# ==============================================================================
# --- End handle_customer_message_event ---
# ==============================================================================

    # --- handle_outgoing_message_event ---
    async def handle_outgoing_message_event(self, message_data: Dict[str, Any]):
     """ Handles outgoing message. Buffers, updates status, assigns operator. """
     origin_context = message_data.get('origin_context', {})
     conversation_id = origin_context.get("conversationId")
     message_text = message_data.get("text", "")
     # Get data from origin_context passed by the handler
     operator_email = origin_context.get("operatorEmail")
     operator_name = origin_context.get("operatorName", "Unknown")
     wati_message_id = origin_context.get('wati_message_id')

     if not conversation_id:
         logger.warning("Outgoing event missing Conv ID.")
         return

     logger.info(f"[CMManager] Handling OUTGOING Conv ID: '{conversation_id}' (Op: {operator_name}, WatiMsgID: {wati_message_id}).")

     # --- Buffer message ---
     if message_text:
          await self._buffer_message(conversation_id, origin_context, message_text, is_outgoing=True, wati_msg_id=wati_message_id)
     else:
          logger.debug(f"Outgoing non-text Conv '{conversation_id}'. Skipping buffer.")

     # --- Get Linked Task ID ---
     task_id = self._conversation_task_map.get(conversation_id)
     if not task_id:
         logger.warning(f"No task linked Conv '{conversation_id}'. Cannot update.")
         return
     task_id_str = str(task_id)

     # --- Update Assignee ---
     assignee_updated_or_not_needed = False
     new_assignee_id = None
     # Check if operator email is provided and the map/config is available
     if operator_email and self._operator_email_to_id_map and self.operator_clickup_id_field_id:
          logger.info(f"[Assignee Check] Looking up operator email: '{operator_email.lower().strip()}' in map.")
          clickup_user_id = self._operator_email_to_id_map.get(operator_email.lower().strip())
          logger.info(f"[Assignee Check] Found ClickUp User ID: {clickup_user_id}")

          if clickup_user_id:
               new_assignee_id = clickup_user_id
               current_assignees = self._task_status_memory.get(task_id_str, {}).get('assignees', [])
               logger.info(f"[Assignee Check] Task {task_id_str} current assignees (memory): {current_assignees}. Checking against new ID: {new_assignee_id}")

               if new_assignee_id not in current_assignees:
                    logger.info(f"[Assignee Update] Task {task_id_str} needs assign to {new_assignee_id} ({operator_email}). Updating.")
                    try:
                         # Use raw client request to ADD assignee
                         payload = {
                             "assignees": {
                                 "add": [new_assignee_id]
                                 # "rem": [] # Can add users to remove if needed
                             }
                         }
                         # Use thread for sync API call
                         response = await run_sync_clickup_api_with_token_switch(
                                    self.clickup_limiter, self.clickup_client.request,
                                    method="PUT", endpoint=f"/task/{task_id_str}", json=payload
                                )
                         logger.info(f"[Assignee Update] RAW Assignee update API response task {task_id_str}: {response}")

                         # Update memory optimistically - ADD to list if not present
                         if task_id_str in self._task_status_memory:
                              if new_assignee_id not in self._task_status_memory[task_id_str]['assignees']:
                                  self._task_status_memory[task_id_str]['assignees'].append(new_assignee_id)
                         assignee_updated_or_not_needed = True
                    except Exception as assign_err:
                         error_message = str(assign_err); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                         if is_not_found_error:
                              logger.warning(f"Task {task_id_str} not found during assign. Removing map/state."); self._conversation_task_map.pop(conversation_id, None); self._conversation_state.pop(conversation_id, None); self._task_status_memory.pop(task_id_str, None)
                         else:
                              logger.error(f"Error assigning task {task_id_str}: {assign_err}", exc_info=True)
               else:
                    logger.info(f"Task {task_id_str} already assigned to user {new_assignee_id}. No API call needed.")
                    assignee_updated_or_not_needed = True # Still considered "done" for this flow
          else:
               logger.warning(f"Could not find ClickUp ID for operator '{operator_email}'. Map keys: {list(self._operator_email_to_id_map.keys())}")
     else:
          logger.debug(f"Skipping assignee update for Task {task_id_str}: No operator email provided or operator map/config unavailable.")

     # --- Update Task Status (New Request -> In Progress) ---
     try:
         # Check current status from memory first
         current_status_mem = self._task_status_memory.get(task_id_str, {}).get('status', 'unknown')
         logger.debug(f"[Outgoing Status Check] Task {task_id_str} current status (memory): '{current_status_mem}'")

         if current_status_mem == self.status_new_request:
              logger.info(f"Task {task_id_str} is '{self.status_new_request}'. Updating to '{self.status_in_progress}' via API.")
              task_obj_status = Task(self.clickup_client, task_id=task_id_str)
              # Use thread for sync call
              response = await run_sync_clickup_api_with_token_switch(
                              self.clickup_limiter, task_obj_status.update, status=self.status_in_progress
                          )
              logger.info(f"Update task {task_id_str} status response: {response}")
              # Update memory optimistically
              if task_id_str in self._task_status_memory:
                  self._task_status_memory[task_id_str]['status'] = self.status_in_progress
                  self._task_status_memory[task_id_str]['type'] = 'open'
         else:
              logger.debug(f"Task {task_id_str} status '{current_status_mem}' does not need update to In Progress.")

     except Exception as e:
          error_message = str(e); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
          if is_not_found_error:
               logger.warning(f"[Outgoing Status] Task {task_id_str} not found. Removing map/state."); self._conversation_task_map.pop(conversation_id, None); self._conversation_state.pop(conversation_id, None); self._task_status_memory.pop(task_id_str, None)
          else:
               logger.error(f"[Outgoing Status] Error checking/updating status task {task_id_str}: {e}", exc_info=True)

# --- End handle_outgoing_message_event ---

    async def _buffer_message(self, conversation_id: str, context: Dict[str, Any], message_text: str, is_outgoing: bool, wati_msg_id: Optional[str] = None):
        """ Adds message tuple (formatted_string, wati_msg_id) to buffer, prevents duplicates. """
        if not conversation_id: logger.error("..."); return
        current_unix_time = time.time()
        if conversation_id not in self._conversation_state: self._conversation_state[conversation_id] = {'messages': [], 'last_message_timestamp': 0}; logger.debug(f"[Buffer] Created state Conv '{conversation_id}'.")

        if message_text and isinstance(message_text, str) and message_text.strip():
            self._conversation_state[conversation_id]['last_message_timestamp'] = current_unix_time; logger.debug(f"[Buffer] Updated timestamp Conv '{conversation_id}'.")
            # Deduplication Check
            if wati_msg_id:
                message_buffer = self._conversation_state[conversation_id].get('messages', [])
                if message_buffer and message_buffer[-1][1] == wati_msg_id: logger.warning(f"[Buffer] Duplicate skipped Conv '{conversation_id}' ID '{wati_msg_id}'."); return
            # Format Timestamp
            dt_object = datetime.datetime.fromtimestamp(current_unix_time).astimezone(); timestamp_from_context = context.get("timestamp")
            if timestamp_from_context: # Try parsing Wati timestamp
                try: ts_float = float(timestamp_from_context); ts_seconds = ts_float / 1000.0 if ts_float > 2_000_000_000 else ts_float; dt_object = datetime.datetime.fromtimestamp(ts_seconds, tz=datetime.timezone.utc).astimezone()
                except Exception as ts_err: logger.warning(f"[Buffer] TS Error '{timestamp_from_context}': {ts_err}.")
            formatted_timestamp = dt_object.strftime('%b %d, %I:%M %p %Z')
            # Correct Sender Name Logic
            log_sender_name = context.get("operatorName") or self._bot_sender_name if is_outgoing else context.get("senderName") or "Unknown Sender"
            direction_arrow = "->" if is_outgoing else ""; log_sender_name = ' '.join(log_sender_name.split())
            # Format Message
            formatted_message_str = f"[{formatted_timestamp}] {log_sender_name}{direction_arrow}: {message_text.strip()}"
            # Append Tuple
            message_tuple: BufferedMessage = (formatted_message_str, wati_msg_id)
            try: self._conversation_state[conversation_id]['messages'].append(message_tuple); logger.debug(f"[Buffer] Appended tuple Conv '{conversation_id}'. Size: {len(self._conversation_state[conversation_id]['messages'])}")
            except KeyError: logger.error(f"[Buffer] CRITICAL: State disappeared Conv '{conversation_id}'!")
        else: logger.debug(f"[Buffer] Skipping empty msg Conv '{conversation_id}'.")
    # --- End _buffer_message ---

    # --- _process_message_buffer_for_conversation (With LOCKING and tuple handling) ---
     # --- Method 2: Replace your existing _process_message_buffer_for_conversation method with this ---
    async def _process_message_buffer_for_conversation(self, conversation_id: str, task_reused: bool = False):
        """
        Posts buffered message tuples, sorts, clears buffer on success. Includes locking and reuse note.
        Corrected indentation for API call exception handling and improved API response check.
        """
        # --- Concurrency Lock Check ---
        if conversation_id in self._processing_conversations:
            logger.warning(f"[Buffer Processing] SKIPPED LOCK for Conv '{conversation_id}'. Already processing.")
            return
        logger.debug(f"[Buffer Processing] Attempting LOCK for Conv '{conversation_id}'."); self._processing_conversations.add(conversation_id)
        # --- Lock Acquired ---

        try: # Wrap the entire operation in try...finally to guarantee lock release
            logger.debug(f"[Buffer Processing] Locked. Starting buffer processing for Conv '{conversation_id}'.")

            # --- Get State & Messages (Re-check state after lock) ---
            if conversation_id not in self._conversation_state:
                logger.warning(f"[Buffer Processing] Conv '{conversation_id}' state disappeared after lock acquired. Aborting.")
                return
            state = self._conversation_state[conversation_id]; messages_to_post_tuples = state.get('messages', [])[:]; # Copy!
            if not messages_to_post_tuples:
                logger.debug(f"[Buffer Processing] No messages in buffer for Conv '{conversation_id}' upon processing start. Nothing to post.")
                return
            logger.info(f"[Buffer Processing] Found {len(messages_to_post_tuples)} message tuples for Conv '{conversation_id}'.")

            # --- Get Task ID ---
            clickup_task_id = self._conversation_task_map.get(conversation_id)
            if not clickup_task_id:
                logger.error(f"[Buffer Processing] Cannot post buffer Conv '{conversation_id}': Task ID missing. DISCARDING messages.")
                if conversation_id in self._conversation_state: self._conversation_state[conversation_id]['messages'].clear(); logger.info("...Cleared buffer unlinked Conv.")
                return
            clickup_task_id_str = str(clickup_task_id) # Use string form

            # --- Get Existing Comment ---
            existing_comment_id, existing_comment_text = None, ""
            task_object_for_comments = None # Initialize here
            try:
                 task_object_for_comments = Task(self.clickup_client, task_id=clickup_task_id_str) # Assign here
                 comments = await run_sync_clickup_api_with_token_switch(
                     self.clickup_limiter, task_object_for_comments.get_comments
                 )
                 if comments:
                      for comment in reversed(comments):
                           comment_text, comment_id = "", None
                           if isinstance(comment, dict): comment_text, comment_id = comment.get('comment_text', ''), comment.get('id')
                           elif hasattr(comment, 'comment_text'): comment_text, comment_id = getattr(comment, 'comment_text', ''), getattr(comment, 'id', None)
                           if comment_text and isinstance(comment_text, str) and comment_text.startswith(self._message_log_header): existing_comment_id, existing_comment_text = comment_id, comment_text; break
            except Exception as e: # Handle NotFound or other errors
                 error_message = str(e); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                 if is_not_found_error: logger.warning(f"Task {clickup_task_id_str} not found getting comments. Removing map/state."); self._conversation_task_map.pop(conversation_id, None); self._conversation_state.pop(conversation_id, None); self._task_status_memory.pop(clickup_task_id_str, None)
                 else: logger.error(f"Error getting comments task {clickup_task_id_str}: {e}"); logger.warning("Aborting post.")
                 return # Exit this function if we can't get comments or task doesn't exist

            # Ensure task_object_for_comments is valid before proceeding (it should be unless exception above)
            if not task_object_for_comments:
                logger.error(f"[Buffer Processing] Task object for comments is unexpectedly None for task {clickup_task_id_str}. Aborting.")
                return

            # --- Parse, Combine, Sort, Reformat ---
            parsed_lines: TypingList[ParsedCommentLine] = []; updated_comment_content = "" # Renamed variable
            # 1. Parse existing
            if existing_comment_text:
                lines = existing_comment_text.splitlines(); parse_start_index = 1 if lines and lines[0].strip() == self._message_log_header else 0
                for line in lines[parse_start_index:]:
                     if line.strip(): ts = _parse_timestamp_from_log_line(line); parsed_lines.append((ts, line))
            # 2. Parse new
            new_parsed_lines: TypingList[ParsedCommentLine] = []
            current_time_for_fallback = datetime.datetime.now(datetime.timezone.utc)
            for msg_tuple in messages_to_post_tuples:
                 formatted_line = msg_tuple[0]; ts = _parse_timestamp_from_log_line(formatted_line)
                 if ts is None: ts = current_time_for_fallback
                 if ts.tzinfo is None or ts.tzinfo.utcoffset(ts) is None: ts = ts.astimezone() # Ensure timezone aware
                 new_parsed_lines.append((ts, formatted_line))
            # 3. Combine Unique New Lines
            existing_line_texts = {item[1] for item in parsed_lines}
            unique_new_parsed_lines = [item for item in new_parsed_lines if item[1] not in existing_line_texts]
            if len(unique_new_parsed_lines) < len(new_parsed_lines): logger.warning(f"Filtered {len(new_parsed_lines) - len(unique_new_parsed_lines)} duplicate lines.")
            combined_lines = parsed_lines + unique_new_parsed_lines
            if not combined_lines or not unique_new_parsed_lines: # Check if combined is empty OR no new unique lines were added
                logger.info("[Buffer Processing] No new unique lines to post after filtering.")
                # Clear the original buffer content if it only contained duplicates
                if conversation_id in self._conversation_state and len(unique_new_parsed_lines) == 0:
                    self._conversation_state[conversation_id]['messages'] = []
                    logger.debug("[Buffer Processing] Cleared buffer as no unique new lines found.")
                return # Exit, nothing new to post
            # 4. Sort
            try:
                 min_aware_dt = datetime.datetime.min.replace(tzinfo=datetime.timezone.utc)
                 # Ensure item[0] is a datetime object or None before comparison
                 combined_lines.sort(key=lambda item: item[0] if isinstance(item[0], datetime.datetime) else min_aware_dt)
                 # 5. Reformat
                 sorted_message_strings = [item[1] for item in combined_lines]
                 updated_comment_content = self._message_log_header + "\n" + "\n".join(sorted_message_strings) # Use correct variable name
            except TypeError as sort_err: # Fallback on sort error
                 logger.error(f"Error sorting comments: {sort_err}"); new_unique_log_block = "\n".join([item[1] for item in unique_new_parsed_lines])
                 if existing_comment_text: updated_comment_content = f"{existing_comment_text.rstrip()}\n{new_unique_log_block}"
                 else: updated_comment_content = f"{self._message_log_header}\n{new_unique_log_block}"
                 logger.warning("Using unsorted append due to sorting error.")

            # Add reuse note if applicable
            if task_reused:
                 reuse_note = f"\n[System Note: Continued conversation in existing task {clickup_task_id_str}]"
                 # Avoid adding duplicate notes if processing happens multiple times before buffer clear
                 if reuse_note not in updated_comment_content:
                     updated_comment_content += reuse_note
                     logger.info(f"Added reuse note to comment for task {clickup_task_id_str}.")

            # --- Update or Add Comment ---
            api_call_successful = False
            response_data = None

            # *** CORRECTED TRY/EXCEPT BLOCK ***
            try:
                logger.debug(f"[Buffer Processing] Attempting to post/update comment content (length {len(updated_comment_content)}) to task {clickup_task_id_str}. ExistingCommentID: {existing_comment_id}")
                # logger.debug(f"[Buffer Processing] Comment Content:\n{updated_comment_content}") # Uncomment for full content debugging if needed

                if existing_comment_id: # Update existing comment
                    logger.info(f"[Buffer Processing] Updating comment {existing_comment_id} on task {clickup_task_id_str}...")
                    # Use the client's raw request method for PUT, ensuring it handles JSON correctly
                    response_data = await run_sync_clickup_api_with_token_switch(
                          self.clickup_limiter, self.clickup_client.request,
                          method="PUT", endpoint=f"/comment/{existing_comment_id}", json={"comment_text": updated_comment_content}
                      )
                    # logger.info(f"[Buffer Processing] RAW Update Comment API Response: {response_data}")

                else: # Add new comment
                    logger.info(f"[Buffer Processing] Adding new log comment to task {clickup_task_id_str}...")
                    # Use the Task object's add_comment method
                    response_data = await run_sync_clickup_api_with_token_switch(
                          self.clickup_limiter, task_object_for_comments.add_comment, comment_text=updated_comment_content
                      )
                    # logger.info(f"[Buffer Processing] RAW Add Comment API Response: {response_data}")

                # *** IMPROVED SUCCESS CHECK ***
                if isinstance(response_data, dict):
                    if response_data.get('err'):
                        logger.error(f"[Buffer Processing] ClickUp API returned error dict: {response_data.get('err')} (ECODE: {response_data.get('ECODE')}) for task {clickup_task_id_str}")
                        api_call_successful = False
                    else:
                        # Assume success if it's a dict and no 'err' key (adjust if API returns empty dict on success)
                        api_call_successful = True
                        logger.info(f"[Buffer Processing] ClickUp API call appears successful for task {clickup_task_id_str}.")
                elif response_data is None and existing_comment_id: # PUT often returns None or 204 No Content on success
                     logger.info(f"[Buffer Processing] ClickUp API PUT request returned None, assuming success for task {clickup_task_id_str}.")
                     api_call_successful = True
                else:
                     # Handle unexpected response types if necessary
                     logger.warning(f"[Buffer Processing] Unexpected API response type: {type(response_data)} for task {clickup_task_id_str}. Response: {response_data}")
                     api_call_successful = False

            except Exception as api_err: # Catch errors DURING the API call execution
                 logger.error(f"[Buffer Processing] EXCEPTION during ClickUp comment API call for task {clickup_task_id_str}: {api_err}", exc_info=True)
                 api_call_successful = False # Ensure failure on exception
                 # Check if it was a NotFound error to clean up map/state
                 error_message = str(api_err); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message) or ("Comment not found" in error_message)
                 if is_not_found_error:
                      logger.warning(f"[Buffer Processing] Task/Comment not found during post/update: {error_message}. Removing map/state.")
                      self._conversation_task_map.pop(conversation_id, None)
                      self._conversation_state.pop(conversation_id, None)
                      self._task_status_memory.pop(clickup_task_id_str, None)
                      # Prevent buffer clearing attempt below if task/comment gone
                      messages_to_post_tuples = [] # Ensure buffer clearing doesn't run by emptying the list we check against

            # --- Buffer Clearing Logic ---
            if api_call_successful:
                logger.info(f"[Buffer Processing] API successful for task {clickup_task_id_str}. Attempting to clear buffer.")
                # Check state exists *again* before modifying
                if conversation_id in self._conversation_state:
                    current_buffer_tuples = self._conversation_state[conversation_id]['messages']
                    num_posted = len(messages_to_post_tuples) # How many did we *try* to post?

                    # Verify the messages we tried to post are still at the start of the buffer
                    if current_buffer_tuples[:num_posted] == messages_to_post_tuples:
                        self._conversation_state[conversation_id]['messages'] = current_buffer_tuples[num_posted:]
                        logger.info(f"[Buffer Processing] Cleared {num_posted} posted tuples. Conv '{conversation_id}' remaining: {len(self._conversation_state[conversation_id]['messages'])}")
                    else:
                        logger.warning(f"[Buffer Processing] Buffer for Conv '{conversation_id}' changed during API call. Messages processed this time: {num_posted}, Current buffer start differs. NOT clearing buffer to prevent data loss.")
                else:
                    logger.warning(f"[Buffer Processing] Conv state for '{conversation_id}' disappeared before buffer clear could occur.")
            else:
                logger.error(f"[Buffer Processing] API call FAILED or check failed for task {clickup_task_id_str}. BUFFER NOT CLEARED.")

        finally: # Release Lock
            logger.debug(f"[Buffer Processing] Releasing LOCK Conv '{conversation_id}'.")
            self._processing_conversations.discard(conversation_id)
# --- End _process_message_buffer_for_conversation ---


    # --- process_clickup_webhook_payload ---
    async def process_clickup_webhook_payload(self, clickup_payload: Dict[str, Any]):
        """ Processes webhooks to update task memory store and clear stale conversation links. """
        logger.info("[Webhook Handler] Processing Clickup webhook payload...")
        try:
            clickup_event_type = clickup_payload.get("event", "N/A")
            webhook_id = clickup_payload.get("webhook_id", "N/A") # For debugging
            task_id_from_payload = clickup_payload.get("task_id")
            task_info_from_payload = clickup_payload.get("task")
            history_items = clickup_payload.get("history_items", [])
            if not task_id_from_payload and isinstance(task_info_from_payload, dict): task_id_from_payload = task_info_from_payload.get("id")
            if not task_id_from_payload: logger.warning(f"Webhook event '{clickup_event_type}' missing task_id."); return

            task_id_str = str(task_id_from_payload)
            should_clear_conv_mapping = False # Flag to remove from _conversation_task_map/_conversation_state
            logger.info(f"[Webhook Handler] WebhookID: {webhook_id}, Event: {clickup_event_type}, TaskID: {task_id_str}")

            # --- Logic based on event type ---
            if clickup_event_type == "taskDeleted":
                should_clear_conv_mapping = True
                removed_info = self._task_status_memory.pop(task_id_str, None)
                logger.info(f"Task {task_id_str} deleted. Removed from memory: {removed_info is not None}")

            elif clickup_event_type in ["taskStatusUpdated", "taskPriorityUpdated", "taskDueDateUpdated", "taskTagUpdated",
                                       "taskAssigneeUpdated", "taskMoved", "taskUpdated"]:
                 # For any update event, refresh the task state in memory from API
                 logger.debug(f"[Webhook Handler] Event '{clickup_event_type}' received for {task_id_str}. Refreshing task state.")
                 try:
                      task_obj = Task(self.clickup_client, task_id=task_id_str)
                      # Use thread for sync call
                      await asyncio.to_thread(task_obj.get)

                      # Update memory with fetched data
                      task_name = getattr(task_obj, 'name', self._task_status_memory.get(task_id_str, {}).get('name', 'Unknown - Webhook Update'))
                      status_info = getattr(task_obj, 'status', {})
                      status_name = status_info.get('status', 'N/A').lower() if isinstance(status_info, dict) else 'n/a'
                      status_type = status_info.get('type', 'N/A').lower() if isinstance(status_info, dict) else 'n/a'
                      assignees_info = getattr(task_obj, 'assignees', [])
                      assignee_ids = [int(a['id']) for a in assignees_info if isinstance(a, dict) and 'id' in a]

                      self._task_status_memory[task_id_str] = {
                           'name': task_name,
                           'status': status_name,
                           'type': status_type,
                           'assignees': assignee_ids
                      }
                      logger.info(f"[Webhook Handler] Updated memory for task {task_id_str}: Status='{status_name}', Assignees={assignee_ids}")

                      # Check if closed based on fetched status type
                      if status_type in {'closed', 'done', 'complete'}:
                           logger.info(f"Task {task_id_str} confirmed closed. Marking for conv cleanup.")
                           should_clear_conv_mapping = True

                 except Exception as e: # Handle NotFound or other errors during fetch
                      error_message = str(e); is_not_found_error = ("Task not found" in error_message and '"ECODE":"ITEM_013"' in error_message)
                      if is_not_found_error:
                           logger.warning(f"Task {task_id_str} not found during webhook state fetch: {error_message}. Removing from memory/map.")
                           should_clear_conv_mapping = True
                           self._task_status_memory.pop(task_id_str, None)
                      else: logger.error(f"Error fetching task {task_id_str} state during webhook: {e}", exc_info=True)

            elif clickup_event_type == "taskCreated":
                  task_name = "Unknown - Webhook Create"; status_name = 'n/a'; status_type = 'n/a'; assignees = []
                  if isinstance(task_info_from_payload, dict):
                       task_name = task_info_from_payload.get('name', task_name)
                       status_info = task_info_from_payload.get('status', {})
                       if isinstance(status_info, dict): status_name, status_type = status_info.get('status', 'N/A').lower(), status_info.get('type', 'N/A').lower()
                       assignees = [int(a['id']) for a in task_info_from_payload.get('assignees', []) if isinstance(a, dict) and 'id' in a]
                  self._task_status_memory[task_id_str] = {'name': task_name, 'status': status_name, 'type': status_type, 'assignees': assignees}
                  logger.info(f"Task {task_id_str} created via webhook. Added to memory.")

            # else: logger.debug(f"Webhook event type '{clickup_event_type}' not processed for memory update.")

            # --- Perform Conversation Link Cleanup ---
            if should_clear_conv_mapping:
                 conv_id_to_remove = next((conv_id for conv_id, mapped_task_id in self._conversation_task_map.items() if mapped_task_id == task_id_str), None)
                 if conv_id_to_remove:
                      map_pop = self._conversation_task_map.pop(conv_id_to_remove, None)
                      state_pop = self._conversation_state.pop(conv_id_to_remove, None)
                      logger.info(f"Webhook cleanup: Removed map ({map_pop is not None}) and state ({state_pop is not None}) for Conv '{conv_id_to_remove}' linked to Task '{task_id_str}'.")
                 # else: logger.debug(f"Task {task_id_str} deleted/closed, but no conv mapping found.")

        except Exception as e: logger.error(f"Error processing webhook payload: {e}", exc_info=True)
    # --- End process_clickup_webhook_payload ---

# --- End of CustomerManagementManager class ---
