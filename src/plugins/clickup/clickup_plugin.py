# src/plugins/clickup/clickup_plugin.py
# The main Clickup plugin class. Coordinates internal components.

import logging
import os
import asyncio
from typing import Dict, Any, Optional # Import Optional



# Import core components
from src.core.plugin_base import BasePlugin
# from src.core.event_system import Event # Not directly used here currently

# --- ClickUp Client Import (Directly from Library or Dummy Fallback) ---
try:
    # Replace 'clixify' with your actual library name if different
    from clixify.client import ClickUpClient
    # from clixify.list import List # Import if needed directly here
    # from clixify.task import Task # Import if needed directly here
    logger = logging.getLogger(__name__) # Define logger after successful import
    logger.info("[ClickupPlugin] Successfully imported ClickUpClient from external library 'clixify'.")
except ImportError as e:
    logger = logging.getLogger(__name__) # Define logger even on failure
    logger.critical(f"[ClickupPlugin] FATAL: Could not import ClickUpClient from 'clixify'. Ensure it's installed (`pip install clixify`). Using dummy client: {e}")


    # --- Dummy ClickUpClient for testing without the real library ---
    class ClickUpClient:
        def __init__(self, token: str): # Match expected init signature
            self.api_key = token
            logger.info("[ClickupPlugin] Dummy ClickUpClient initialized.")
            # Add dummy methods used by CustomerManagementManager if needed for basic structural tests
            # e.g., request method if manager uses it directly
            def request(self, method, endpoint, **kwargs):
                 logger.info(f"[Dummy Client] Request: {method} {endpoint} {kwargs}")
                 # Return plausible dummy data based on endpoint if needed
                 if endpoint.startswith("/comment/"): # PUT /comment/{id}
                      return {} # Simulate successful update
                 return {} # Default dummy response

        async def close(self): # Ensure async close if base plugin expects it
            logger.info("[ClickupPlugin] Dummy ClickUpClient closing.")
    # --- End Dummy Client ---

    # Ensure the name is defined for the rest of the file
    ClickUpClient = ClickUpClient # Assign dummy class to the name

try:
    import aiolimiter
except ImportError:
    logger.critical("[ClickupPlugin] FATAL: aiolimiter is not installed. Run: pip install aiolimiter")
    aiolimiter = None # Set to None to allow checks later


# --- Import Local Plugin Components ---
try:
    from .customer_management_manager import CustomerManagementManager # Business Logic Manager
    from .clickup_event_handler import ( # Event Handlers
        WatiMessageToCustomerManagerHandler,
        ClickupWebhookHandler,
        GenericTestHandler,
        WatiOutgoingMessageLogger
    )
    from .customer_management_manager import MultiTokenClickUpClient
except ImportError as e:
     logger = logging.getLogger(__name__) # Ensure logger exists
     logger.critical(f"[ClickupPlugin] FATAL: Failed to import local components (Manager, Handlers): {e}. Check file structure within src/plugins/clickup/.", exc_info=True)
     raise # Cannot proceed without local components
# --- End Local Imports ---


logger = logging.getLogger(__name__) # Re-affirm logger for the rest of the class


CLICKUP_RATE_LIMIT = 95  # Requests
CLICKUP_RATE_PERIOD = 60 # Seconds


class ClickupPlugin(BasePlugin):
    """
    Clickup integration plugin.
    Coordinates the Clickup API client, Customer Management Manager, and event handlers.
    Manages their initialization and lifecycle.
    """

    def __init__(self, event_bus=None):
        """Initializes the Clickup plugin and its components."""
        super().__init__(event_bus=event_bus)
        logger.debug(f"[{self.name}] instance creating...")

        # Validate essential dependencies
        if self.event_bus is None:
             logger.critical(f"[{self.name}] FATAL: EventBus is None. Cannot initialize Clickup components.")
             # Depending on strictness, you might raise an error or allow degraded functionality
             raise ValueError("EventBus must be provided to ClickupPlugin")

        # --- Initialize Dependencies ---
        # Get API Key (Example: from environment variable)
        tokens = [
            os.environ.get(f"CLICKUP_API_TOKEN_{i}") for i in range(1, 6)
        ]
        tokens = [t for t in tokens if t]
        if len(tokens) >= 2:
            self.clickup_client = MultiTokenClickUpClient(tokens)
            logger.info(f"[{self.name}] Using MultiTokenClickUpClient with {len(tokens)} tokens for rate limit handling.")
        else:
            clickup_api_key = os.environ.get("CLICKUP_TOKEN")
            if not clickup_api_key:
                 logger.critical(f"[{self.name}] FATAL: CLICKUP_TOKEN environment variable not set. Cannot initialize ClickUp client.")
                 raise ValueError("CLICKUP_TOKEN environment variable is required.")
            self.clickup_client = ClickUpClient(token=clickup_api_key)
            logger.info(f"[{self.name}] ClickUp Client initialized.")

        # --- Plugin-Specific Configuration ---
        # Example structure, ideally loaded from a central config system/file passed to Bot
        clickup_plugin_config = {
            "customer_management": {
                # Manager needs List IDs - get from env with fallbacks
                "customer_management_list_id": os.environ.get("DEV_CLICKUP__CMANAGER_LIST_ID") or os.environ.get("CLICKUP__CMANAGER_LIST_ID"),
                "default_general_list_id": os.environ.get("DEV_CLICKUP_DEFAULT_GENERAL_LIST_ID", "YOUR_DEFAULT_GENERAL_LIST_ID_PLACEHOLDER"),
                # Add other config keys the manager might need
            },
            "handlers": {
                "test": {
                    # Config specific to the GenericTestHandler
                }
            },
            "message_logging": {
                # Default idle time now 60s (set in manager's init default)
                # "message_idle_timeout_seconds": os.environ.get("CLICKUP_MESSAGE_IDLE_TIMEOUT", 60),
                "idle_check_interval_seconds": os.environ.get("CLICKUP_IDLE_CHECK_INTERVAL", 30), # Check interval remains configurable
                "bot_sender_name": os.environ.get("BOT_SENDER_NAME", "Bot")
            }
        }
        # Log warnings for missing optional config
        if clickup_plugin_config["customer_management"]["default_general_list_id"] == "YOUR_DEFAULT_GENERAL_LIST_ID_PLACEHOLDER":
             logger.warning(f"[{self.name}] Optional: DEV_CLICKUP_DEFAULT_GENERAL_LIST_ID not set, using placeholder.")
        if not clickup_plugin_config["customer_management"]["customer_management_list_id"]:
             logger.critical(f"[{self.name}] FATAL: Customer Management List ID missing (checked DEV_CLICKUP__CMANAGER_LIST_ID and CLICKUP__CMANAGER_LIST_ID).")
             raise ValueError("Customer Management List ID is required.")

        self.clickup_limiter: Optional[aiolimiter.AsyncLimiter] = None # Initialize as Optional
        if aiolimiter: # Only create if library is installed
             try:
                 self.clickup_limiter = aiolimiter.AsyncLimiter(CLICKUP_RATE_LIMIT, CLICKUP_RATE_PERIOD)
                 logger.info(f"[{self.name}] ClickUp API Rate Limiter created ({CLICKUP_RATE_LIMIT} req / {CLICKUP_RATE_PERIOD}s).")
             except Exception as limiter_err:
                  logger.error(f"[{self.name}] Failed to create aiolimiter instance: {limiter_err}", exc_info=True)
        else:
             logger.warning(f"[{self.name}] aiolimiter not installed. Proceeding WITHOUT ClickUp rate limiting.")
        # --- Initialize Manager ---
        try:
            # Pass the client, event bus, and specific sub-configs to the manager
            self.customer_manager = CustomerManagementManager(
                clickup_client=self.clickup_client,
                event_bus=self.event_bus,
                config={ # Pass merged config relevant to the manager
                    **clickup_plugin_config.get("customer_management", {}),
                    **clickup_plugin_config.get("message_logging", {})
                },
                limiter=self.clickup_limiter
            )
            logger.info(f"[{self.name}] Customer Management Manager initialized.")
        except Exception as manager_init_err:
             logger.critical(f"[{self.name}] FATAL: Failed to initialize CustomerManagementManager: {manager_init_err}", exc_info=True)
             raise # Stop plugin load if manager fails


        # --- Initialize Event Handlers ---
        # Pass EventBus and the relevant Manager(s) or Config to each handler
        try:
            self.wati_handler = WatiMessageToCustomerManagerHandler(
                event_bus=self.event_bus,
                manager=self.customer_manager
            )
            self.webhook_handler = ClickupWebhookHandler( # Handles incoming ClickUp webhooks
                 event_bus=self.event_bus,
                 manager=self.customer_manager
            )
            self.test_handler = GenericTestHandler( # Handles manual test events
                 event_bus=self.event_bus,
                 manager=self.customer_manager,
                 config=clickup_plugin_config.get("handlers", {}).get("test", {})
            )
            self.wati_outgoing_logger = WatiOutgoingMessageLogger( # Logs outgoing Wati messages
                event_bus=self.event_bus,
                manager=self.customer_manager
            )
            logger.info(f"[{self.name}] All Event Handlers initialized.")
        except Exception as handler_init_err:
             logger.critical(f"[{self.name}] FATAL: Failed to initialize one or more Event Handlers: {handler_init_err}", exc_info=True)
             raise # Stop plugin load if handlers fail


        # --- Initialize Task References ---
        # Reference to the manager's background task for idle processing
        self._idle_timeout_processing_task: Optional[asyncio.Task] = None

        logger.debug(f"[{self.name}] instance creation complete.")
        # --- End Initialize Dependencies ---


    async def load(self):
        """
        Loads the Clickup plugin: Initializes task memory, starts event handlers,
        and launches background tasks (like the idle checker).
        """
        await super().load() # Call parent load if it does anything
        logger.info(f"[{self.name}] Loading plugin...")

        # --- Initialize Task Memory (Fetch initial state) ---
        if hasattr(self, 'customer_manager') and self.customer_manager:
             logger.info(f"[{self.name}] Initializing task memory...")
             # This needs to be awaited as it now involves an API call (via asyncio.to_thread)
             await self.customer_manager.initialize_task_memory()
        else:
             # This case should ideally not happen due to checks in __init__
             logger.error(f"[{self.name}] Cannot initialize task memory: Customer manager not available during load.")


        # --- Start Event Handlers ---
        # Ask the handlers to start, which includes them subscribing to events via EventBus
        logger.info(f"[{self.name}] Starting event handlers...")
        try:
            # Check if handlers were successfully initialized before starting
            if hasattr(self, 'wati_handler') and self.wati_handler: self.wati_handler.start()
            if hasattr(self, 'webhook_handler') and self.webhook_handler: self.webhook_handler.start()
            if hasattr(self, 'test_handler') and self.test_handler: self.test_handler.start()
            if hasattr(self, 'wati_outgoing_logger') and self.wati_outgoing_logger: self.wati_outgoing_logger.start()
            logger.info(f"[{self.name}] All event handlers started.")
        except Exception as handler_start_err:
             logger.error(f"[{self.name}] Error starting one or more event handlers: {handler_start_err}", exc_info=True)
             # Consider if plugin should fail to load completely here


        # --- Start Periodic Background Tasks ---
        logger.info(f"[{self.name}] Starting background tasks...")
        if hasattr(self, 'customer_manager') and self.customer_manager:
            try:
                # Ask the manager to start its idle timeout processing task
                self.customer_manager.start_idle_timeout_processing()
                # Store the task reference from the manager if needed for explicit cancellation here
                self._idle_timeout_processing_task = self.customer_manager._idle_timeout_processing_task
                logger.info(f"[{self.name}] Idle timeout processing task started.")
            except Exception as task_start_err:
                 logger.error(f"[{self.name}] Error starting idle timeout processing task: {task_start_err}", exc_info=True)
        else:
             logger.error(f"[{self.name}] Cannot start background tasks: Customer manager not available.")


        logger.info(f"[{self.name}] LOADED successfully.")


    async def unload(self):
        """
        Unloads the Clickup plugin: Stops background tasks, stops event handlers,
        and cleans up resources like API client connections.
        """
        logger.info(f"[{self.name}] UNLOADING plugin...")

        # --- Stop Periodic Tasks First ---
        logger.info(f"[{self.name}] Stopping background tasks...")
        if hasattr(self, 'customer_manager') and self.customer_manager:
            try:
                self.customer_manager.stop_idle_timeout_processing()
                # Await the task cancellation if it was running and reference stored
                if self._idle_timeout_processing_task and not self._idle_timeout_processing_task.done():
                    try:
                        logger.debug(f"[{self.name}] Awaiting cancellation of idle timeout processing task...")
                        await asyncio.wait_for(self._idle_timeout_processing_task, timeout=5.0) # Wait with timeout
                    except asyncio.CancelledError:
                        logger.debug(f"[{self.name}] Idle timeout processing task cancelled successfully.")
                    except asyncio.TimeoutError:
                        logger.warning(f"[{self.name}] Timeout waiting for idle task cancellation.")
                    except Exception as e:
                        logger.error(f"[{self.name}] Error awaiting cancelled idle task: {e}", exc_info=True)
                else:
                    logger.debug(f"[{self.name}] Idle task was not running or already done.")
            except Exception as task_stop_err:
                logger.error(f"[{self.name}] Error stopping idle timeout task: {task_stop_err}", exc_info=True)

        # --- Stop Event Handlers (Unsubscribe) ---
        logger.info(f"[{self.name}] Stopping event handlers...")
        # Use hasattr and check for None as initialization might have failed
        try:
            if hasattr(self, 'wati_handler') and self.wati_handler: self.wati_handler.stop()
            if hasattr(self, 'webhook_handler') and self.webhook_handler: self.webhook_handler.stop()
            if hasattr(self, 'test_handler') and self.test_handler: self.test_handler.stop()
            if hasattr(self, 'wati_outgoing_logger') and self.wati_outgoing_logger: self.wati_outgoing_logger.stop()
            logger.info(f"[{self.name}] All event handlers stopped.")
        except Exception as handler_stop_err:
            logger.error(f"[{self.name}] Error stopping one or more handlers: {handler_stop_err}", exc_info=True)


        # --- Call Parent Unload ---
        await super().unload() # Important if base class has unload logic

        # --- Clean Up Resources (e.g., close API client) ---
        logger.info(f"[{self.name}] Cleaning up resources...")
        if hasattr(self, 'clickup_client') and self.clickup_client:
             # Check if the client instance has a close method (sync or async)
             if hasattr(self.clickup_client, 'close') and callable(self.clickup_client.close):
                 try:
                     if asyncio.iscoroutinefunction(self.clickup_client.close):
                         logger.debug(f"[{self.name}] Closing ClickUpClient (async)...")
                         await self.clickup_client.close()
                     else: # Handle synchronous close method
                         logger.debug(f"[{self.name}] Closing ClickUpClient (sync)...")
                         self.clickup_client.close()
                     logger.info(f"[{self.name}] ClickUpClient closed.")
                 except Exception as client_close_err:
                     logger.error(f"[{self.name}] Error closing ClickUpClient: {client_close_err}", exc_info=True)
             else:
                 logger.debug(f"[{self.name}] ClickUpClient instance has no callable 'close' method.")
        else:
             logger.debug(f"[{self.name}] No ClickUpClient instance to close.")

        logger.info(f"[{self.name}] UNLOAD complete.")

    # --- Handler Methods Removed ---
    # Event handling logic is now delegated to separate handler classes
    # initialized in __init__ and started/stopped in load/unload.