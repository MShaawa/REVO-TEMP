# src/plugins/clickup/clickup_event_handler.py
# **FIXED**: WatiOutgoingMessageLogger now calls handle_outgoing_message_event.

import logging
import asyncio
from typing import Dict, Any, Optional

# Import necessary core components
from src.core.event_system import Event, EventBus
# Import the utility function
from src.utils.customer_id_processor import process_customer_id_from_sender_name

# Import the Customer Management Manager for type hinting
from typing import TYPE_CHECKING
if TYPE_CHECKING:
    from .customer_management_manager import CustomerManagementManager

logger = logging.getLogger(__name__)

# --- Base Handler Class ---
class BaseClickHandler:
    def __init__(self, event_bus: EventBus, manager: 'CustomerManagementManager', config: Dict[str, Any] = None):
        if not isinstance(event_bus, EventBus):
            raise TypeError("Handler requires a valid EventBus instance.")
        if manager is None:
             raise TypeError("Handler requires a valid Manager instance.")

        self.event_bus = event_bus
        self.manager = manager
        self.config = config or {}
        logger.debug(f"[{self.__class__.__name__}] initialized.")

    def start(self):
        logger.info(f"[{self.__class__.__name__}] Starting...")
        self._subscribe_events()
        logger.info(f"[{self.__class__.__name__}] Subscribed to events.")

    def stop(self):
        logger.info(f"[{self.__class__.__name__}] Stopping...")
        self._unsubscribe_events()
        logger.info(f"[{self.__class__.__name__}] Unsubscribed from events.")

    def _subscribe_events(self):
        pass # Override in subclasses

    def _unsubscribe_events(self):
        pass # Override in subclasses

# --- Specific Handler Implementations ---

class WatiMessageToCustomerManagerHandler(BaseClickHandler):
    """
    Handles 'wati.message' events.
    Processes customer ID using shared utility.
    Routes context and message to the CustomerManagementManager's main handler.
    """
    def __init__(self, event_bus: EventBus, manager: 'CustomerManagementManager'):
        super().__init__(event_bus=event_bus, manager=manager)

    def _subscribe_events(self):
        self.event_bus.subscribe('wati.message', self._on_wati_message)

    def _unsubscribe_events(self):
        self.event_bus.unsubscribe('wati.message', self._on_wati_message)

    async def _on_wati_message(self, event: Event):
        """
        Receives 'wati.message' events. Extracts data, processes customer ID,
        and passes data to the manager's handle_customer_message_event method.
        """
        logger.info("[WatiMessageToCustomerManagerHandler] Received 'wati.message' event.")
        wati_payload: Dict[str, Any] = event.data

        # --- Extract data needed for context ---
        message_text = wati_payload.get("text", "")
        sender_name = wati_payload.get("senderName")
        sender_number = wati_payload.get("waId", "N/A")
        conversation_id = wati_payload.get("conversationId")
        timestamp_ms = wati_payload.get("timestamp") # Get timestamp for potential use in context
        ticketId = wati_payload.get("ticketId")

        # --- Process Customer ID using shared utility ---
        processed_ids = process_customer_id_from_sender_name(sender_name)

        # --- Create sender_context for the manager ---
        sender_context = {
            "waId": sender_number,
            "senderName": sender_name,
            "conversationId": conversation_id,
            "timestamp": timestamp_ms, # Pass timestamp (manager expects 'timestamp')
            "customer_id_dashed": processed_ids.get("customer_id_dashed"),
            "customer_id_stripped": processed_ids.get("customer_id_stripped"),
            "ticketId" : ticketId
        }

        # --- Pass Data to the CustomerManagementManager ---
        await self.manager.handle_customer_message_event(
            message_text=message_text,
            sender_context=sender_context
        )

        logger.debug(f"[{self.__class__.__name__}] Finished processing 'wati.message' for ConvID: {conversation_id}")


class ClickupWebhookHandler(BaseClickHandler):
    """ Handles 'clickup.event.received'. Passes payload to manager. """
    def __init__(self, event_bus: EventBus, manager: 'CustomerManagementManager'):
        super().__init__(event_bus=event_bus, manager=manager)
        # No specific init needed here currently

    def _subscribe_events(self):
        """Subscribes to the generic ClickUp event."""
        logger.info(f"[{self.__class__.__name__}] subscribing to 'clickup.event.received'")
        self.event_bus.subscribe('clickup.event.received', self._on_clickup_webhook)

    def _unsubscribe_events(self):
        """Unsubscribes from the generic ClickUp event."""
        logger.info(f"[{self.__class__.__name__}] unsubscribing from 'clickup.event.received'")
        self.event_bus.unsubscribe('clickup.event.received', self._on_clickup_webhook)

    async def _on_clickup_webhook(self, event: Event):
        """Receives the generic event and passes the payload to the manager."""
        logger.info("[ClickupWebhookHandler] Received 'clickup.event.received' event.")
        clickup_payload: Dict[str, Any] = event.data # The full payload from ClickUp
        # Pass the entire payload to the manager for detailed processing
        await self.manager.process_clickup_webhook_payload(clickup_payload)
        logger.debug(f"[{self.__class__.__name__}] Finished passing 'clickup.event.received' payload to manager.")

class GenericTestHandler(BaseClickHandler):
    """ Handles manual 'test.event'. """
    def __init__(self, event_bus: EventBus, manager: 'CustomerManagementManager', config: Dict[str, Any] = None):
        super().__init__(event_bus=event_bus, manager=manager, config=config)

    def _subscribe_events(self):
        logger.info(f"[{self.__class__.__name__}] subscribing to 'test.event'")
        self.event_bus.subscribe('test.event', self._on_test_event)

    def _unsubscribe_events(self):
        self.event_bus.unsubscribe('test.event', self._on_test_event)

    async def _on_test_event(self, event: Event):
        logger.info(f"[{self.__class__.__name__}] Received 'test.event' with data: {event.data}")
        pass


class WatiOutgoingMessageLogger(BaseClickHandler):
    """
    Handles 'wati.session_message_sent' events to log outgoing messages
    and trigger status updates via the manager.
    """
    def __init__(self, event_bus: EventBus, manager: 'CustomerManagementManager'):
        super().__init__(event_bus=event_bus, manager=manager)

    def _subscribe_events(self):
        logger.info(f"[{self.__class__.__name__}] subscribing to 'wati.session_message_sent'")
        self.event_bus.subscribe('wati.session_message_sent', self._on_wati_outgoing_message)

    def _unsubscribe_events(self):
        self.event_bus.unsubscribe('wati.session_message_sent', self._on_wati_outgoing_message)

    async def _on_wati_outgoing_message(self, event: Event):
        """
        Receives 'wati.session_message_sent'. Extracts data and passes it to the
        manager's handle_outgoing_message_event method. Uses 'operatorName'.
        """
        logger.info(f"[{self.__class__.__name__}] Received 'wati.session_message_sent' event.")
        outgoing_payload: Dict[str, Any] = event.data
        operator_name = outgoing_payload.get('operatorName', 'Unknown Operator') # Get operator name
        operator_email = outgoing_payload.get('operatorEmail') # Get operator email
        wati_message_id = outgoing_payload.get('id') or outgoing_payload.get('whatsappMessageId')

        # --- Prepare data structure expected by manager's methods ---
        # The manager's _buffer_message expects 'senderName' in the context,
        # so we map 'operatorName' to 'senderName' here.
        message_data_for_manager = {
        'to': outgoing_payload.get('waId'), # The recipient's WA ID
        'text': outgoing_payload.get('text', 'N/A'), # The message text
        'origin_context': { # Pass necessary context
            'conversationId': outgoing_payload.get('conversationId'),
            # Pass BOTH name and email explicitly
            'senderName': operator_name, # For buffer formatting (_buffer_message uses this)
            'operatorName': operator_name, # Pass for manager method if needed directly
            'operatorEmail': operator_email, # Pass for assignee lookup
            'timestamp': outgoing_payload.get('timestamp'), # Use Wati timestamp
            # Pass the extracted Wati Message ID
            'wati_message_id': wati_message_id,
            # Add other fields if needed by the manager (e.g., assigneeId from payload?)
            'assigneeId': outgoing_payload.get('assigneeId')
        }
    }

        # *** FIXED: Call the correct manager method ***
        # Call the manager method that handles buffering AND status updates
        await self.manager.handle_outgoing_message_event(message_data_for_manager)
        # ---------------------------------------------

        logger.debug(f"[{self.__class__.__name__}] Finished processing 'wati.session_message_sent'")

