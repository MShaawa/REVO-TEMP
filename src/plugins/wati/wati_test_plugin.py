# src/plugins/wati/wati_test_plugin.py

import logging
from src.core.plugin_base import BasePlugin
from src.core.event_system import Event # Import Event
from typing import Dict, Any, Optional # Import Dict, Any, Optional
# Import the utility function from its new location
from src.utils.customer_id_processor import process_customer_id_from_sender_name # <--- IMPORT FROM UTILS


logger = logging.getLogger(__name__)

class WatiPlugin(BasePlugin):
    """Wati integration plugin."""

    def __init__(self, event_bus=None):
        super().__init__(event_bus=event_bus)
        logger.debug(f"[{self.name}] instance created.")
        # Initialize Wati specific things (like API clients)


    async def load(self):
        """
        Loads the Wati plugin and subscribes to relevant events.
        """
        await super().load()
        logger.info(f"[{self.name}] LOADED successfully.")

        if self.event_bus:
            # Subscribe to the manual test event (from main.py - Step B)
            logger.info(f"[{self.name}] subscribing to 'test.event'")
            self.event_bus.subscribe('test.event', self.on_test_event)

            # --- Subscribe to specific Wati event types published by the webhook handler ---
            # The types here MUST match the 'internal_event_type' names used in src/webhooks/api.py
            logger.info(f"[{self.name}] subscribing to 'wati.message'")
            self.event_bus.subscribe('wati.message', self.on_wati_message_event) # Subscribe to Wati message event

            logger.info(f"[{self.name}] subscribing to 'wati.conversation.status_update'")
            self.event_bus.subscribe('wati.conversation.status_update', self.on_wati_status_update_event) # Subscribe to Wati status update event

            # Add subscriptions for other specific Wati event types if you added them in api.py

        else:
            logger.warning(f"[{self.name}] could not subscribe to events: EventBus not provided.")

        # Connect to Wati API, set up webhooks, etc.


    async def unload(self):
        """
        Unloads the Wati plugin and unsubscribes from events.
        """
        logger.info(f"[{self.name}] unsubscribing from events.")
        if self.event_bus:
             self.event_bus.unsubscribe('test.event', self.on_test_event)
             self.event_bus.unsubscribe('wati.message', self.on_wati_message_event)
             self.event_bus.unsubscribe('wati.conversation.status_update', self.on_wati_status_update_event)
             # Unsubscribe other specific Wati events here

        await super().unload()
        logger.info(f"[{self.name}] UNLOADING! ***")
        # Clean up Wati connections/resources


    # Handler for the manual test event (from main.py - Step B)
    async def on_test_event(self, event: Event):
        """Handles incoming 'test.event' events."""
        logger.info(f"[{self.name}] Received 'test.event' with data: {event.data}")
        # Logic for test events in Wati plugin context

    # Handler for Wati message event (Matches 'wati.message' type)
    async def on_wati_message_event(self, event: Event): # <-- Handler for 'wati.message'
        """
        Handles incoming 'wati.message' events.
        Processes customer ID using shared utility and logs info.
        """
        logger.info(f"[{self.name}] Received 'wati.message' event.")
        wati_payload: Dict[str, Any] = event.data # The Wati payload for a "message" event

        try:
            # --- Extract fields from payload ---
            message_text = wati_payload.get("text", "N/A") # Direct access
            message_type = wati_payload.get("type", "N/A") # Direct access
            sender_number = wati_payload.get("waId", "N/A") # Use waId for the number
            sender_name = wati_payload.get("senderName") # Get senderName - could be None or empty string
            conversation_id = wati_payload.get("conversationId", "N/A") # Correct

            # --- Process Customer ID using shared utility ---
            processed_ids = process_customer_id_from_sender_name(sender_name) # <--- CALL UTILITY
            # Use the stripped version for logging here, with a fallback default if None
            customer_id_for_log = processed_ids.get("customer_id_stripped") or "ID_N/A"

            # Log processed information
            logger.info(f"[{self.name}] Message from {sender_name or 'Unknown Sender'} ({sender_number}) [ID: {customer_id_for_log}, Type: {message_type}, Conv ID: {conversation_id}]: '{message_text}'")

            # --- Original simplified ID processing logic REMOVED ---


            # --- Add your Wati-plugin specific logic here! ---
            # This logic is independent of the Clickup plugin's actions.
            # You might use the processed IDs for internal Wati-related tasks.
            # Example: Check if customer_id_for_log is known in a Wati contact list
            # if customer_id_for_log != "ID_N/A":
            #     # Check Wati contact details maybe?
            #     pass


        except Exception as e:
             logger.error(f"[{self.name}] Error processing 'wati.message' payload: {e}", exc_info=True)

    # Handler for Wati status update event (Matches 'wati.conversation.status_update' type)
    async def on_wati_status_update_event(self, event: Event): # <-- Handler for 'wati.conversation.status_update'
        """
        Handles incoming 'wati.conversation.status_update' events.
        Processes the Wati status update payload data.
        """
        logger.info(f"[{self.name}] Received 'wati.conversation.status_update' event.")
        status_payload: Dict[str, Any] = event.data # The Wati payload for this event type

        try:
             conversation_id = status_payload.get("conversationId", "N/A")
             status = status_payload.get("status", "N/A")
             assigned_to = status_payload.get("assignedTo", "N/A")
             logger.info(f"[{self.name}] Conversation ID {conversation_id} status updated to '{status}', assigned to '{assigned_to}'")
             # Add logic specific to status updates here
             # Example: Update status in your internal database, notify someone
        except Exception as e:
             logger.error(f"[{self.name}] Error processing 'wati.conversation.status_update' payload: {e}", exc_info=True)

    # Add other handlers for specific Wati event types if you added them in api.py