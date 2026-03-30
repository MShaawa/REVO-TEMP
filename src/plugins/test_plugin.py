# src/plugins/test_plugin.py

import logging
from src.core.plugin_base import BasePlugin
# Import the Event class to type hint the event parameter in handlers
from src.core.event_system import Event # Import Event

logger = logging.getLogger(__name__)

class TestPlugin(BasePlugin):
    """
    A simple test plugin to verify the loading mechanism and event subscription.
    """

    # Accept event_bus in init and pass to parent
    def __init__(self, event_bus=None):
        super().__init__(event_bus=event_bus) # <-- Pass event_bus to parent
        logger.debug(f"TestPlugin '{self.name}' instance created.")

    async def load(self):
        """
        Loads the test plugin and subscribes to a test event.
        """
        await super().load() # Call parent load (optional if parent has no logic)
        logger.info(f"*** Test Plugin '{self.name}' has been successfully LOADED! ***")

        # Subscribe this plugin's method to a specific event type
        if self.event_bus:
            logger.info(f"[{self.name}] subscribing to 'test.event'")
            self.event_bus.subscribe('test.event', self.on_test_event) # <-- Subscribe here
        else:
            logger.warning(f"[{self.name}] could not subscribe to 'test.event': EventBus not provided.")


    async def unload(self):
        """
        Unloads the test plugin and unsubscribes from events.
        """
        logger.info(f"[{self.name}] unsubscribing from events.")
        if self.event_bus:
             # It's good practice to unsubscribe during unload
             self.event_bus.unsubscribe('test.event', self.on_test_event) # <-- Unsubscribe here
        await super().unload() # Call parent unload (optional)
        logger.info(f"*** Test Plugin '{self.name}' is now UNLOADING! ***")

    # Define a new asynchronous method to handle the specific event
    async def on_test_event(self, event: Event): # <-- Add event handler method
        """
        Handles incoming 'test.event' events.
        """
        logger.info(f"[{self.name}] Received 'test.event' with data: {event.data}")
        # Add plugin-specific logic to process the event data here