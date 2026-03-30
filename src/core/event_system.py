# src/core/event_system.py

import logging
import typing as t
import asyncio

logger = logging.getLogger(__name__)

# Define a type hint for event handlers
# An event handler is an awaitable function that takes one argument (the event)
EventHandler = t.Callable[[object], t.Awaitable[None]]

class Event:
    """
    Represents an internal event within the bot.
    """
    def __init__(self, type: str, data: t.Any = None):
        """
        Initializes an Event.

        Args:
            type (str): The type of the event (e.g., 'wati.message', 'clickup.task_updated').
            data (t.Any): The payload or data associated with the event.
        """
        if not isinstance(type, str) or not type:
             raise ValueError("Event type must be a non-empty string")
        self.type = type
        self.data = data
        # You could add timestamps, correlation IDs, etc. here

    def __str__(self):
        return f"Event(type='{self.type}', data={self.data!r})" # !r uses repr for data

    def __repr__(self):
        return self.__str__()

class EventBus:
    """
    An in-memory asynchronous event bus for internal bot communication.
    Allows components (like plugins or webhook handlers) to publish
    and subscribe to events.
    """
    def __init__(self):
        """
        Initializes the EventBus.
        """
        logger.info("Initializing EventBus...")
        # Dictionary to store subscribers: {event_type: [handler1, handler2, ...]}
        self._subscribers: t.Dict[str, t.List[EventHandler]] = {}
        logger.info("EventBus initialized.")

    def subscribe(self, event_type: str, handler: EventHandler):
        """
        Subscribes a handler to a specific event type.

        Args:
            event_type (str): The type of event to subscribe to.
            handler (EventHandler): An awaitable function/method to call
                                    when an event of this type is published.
        """
        if not asyncio.iscoroutinefunction(handler):
            logger.error(f"Handler for event type '{event_type}' is not an awaitable function!")
            # Depending on strictness, you might raise an error here
            # raise TypeError("Event handler must be an awaitable function (async def)")
            return # Don't register non-async handlers

        if event_type not in self._subscribers:
            self._subscribers[event_type] = []

        if handler not in self._subscribers[event_type]: # Prevent duplicate subscriptions
             self._subscribers[event_type].append(handler)
             logger.debug(f"Handler {handler.__name__} subscribed to event type '{event_type}'.")
        else:
             logger.warning(f"Handler {handler.__name__} already subscribed to event type '{event_type}'.")


    def unsubscribe(self, event_type: str, handler: EventHandler):
        """
        Unsubscribes a handler from a specific event type.

        Args:
            event_type (str): The type of event to unsubscribe from.
            handler (EventHandler): The handler function/method to remove.
        """
        if event_type in self._subscribers and handler in self._subscribers[event_type]:
            self._subscribers[event_type].remove(handler)
            logger.debug(f"Handler {handler.__name__} unsubscribed from event type '{event_type}'.")
            if not self._subscribers[event_type]: # Clean up empty lists
                del self._subscribers[event_type]


    async def publish(self, event: Event):
        """
        Publishes an event to the bus. All subscribed handlers for the
        event's type will be asynchronously called.

        Args:
            event (Event): The event object to publish.
        """
        logger.info(f"Publishing event: {event}")
        event_type = event.type

        if event_type in self._subscribers:
            handlers = list(self._subscribers[event_type]) # Iterate over a copy
            logger.debug(f"Found {len(handlers)} handlers for event type '{event_type}'. Calling handlers...")
            # Run handlers sequentially, handling errors per handler
            for handler in handlers:
                try:
                    # Await the handler function/method
                    await handler(event)
                    logger.debug(f"Handler {handler.__name__} successfully processed event type '{event_type}'.")
                except Exception as e:
                    # Log the error but allow other handlers to run
                    logger.error(f"Handler {handler.__name__} failed to process event type '{event_type}': {e}", exc_info=True)
        else:
            logger.debug(f"No subscribers for event type '{event_type}'.")

    # Optional: Add a shutdown method if the bus needed cleanup
    # async def shutdown(self):
    #     logger.info("EventBus shutting down.")
    #     self._subscribers.clear()
    #     logger.info("EventBus shut down.")