# src/core/plugin_base.py

import logging
import typing as t

# We need EventBus type hint, but importing it here might cause a circular dependency
# if EventBus implementation details later require importing from a plugin.
# Using 'object' or a forward reference with TYPE_CHECKING is safer.
# from .event_system import EventBus # Use this if no circular dep, or with typing.TYPE_CHECKING


# Basic logging setup (already there)
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

class BasePlugin:
    """
    The abstract base class from which all operational plugins must inherit.
    It defines the standard interface for plugin lifecycle management
    and provides access to core components like the EventBus.
    """

    # Accept event_bus in init
    # Using object for type hint to avoid potential circular import with EventBus
    def __init__(self, event_bus: object = None): # Use object or remove hint if circular import issues
        """
        Initializes the base plugin with core components.

        Args:
            event_bus: The instance of the EventBus.
        """
        self.name = self.__class__.__name__
        self.event_bus = event_bus # Store the event bus instance
        logger.debug(f"Initializing BasePlugin for '{self.name}' with EventBus.")


    async def load(self):
        """
        Asynchronously loads the plugin. This method is called by the bot
        during startup for each discovered plugin.
        Concrete plugin implementations should override this method
        to perform necessary setup (e.g., connect to services, register handlers,
        and **subscribe to events using self.event_bus**).
        """
        logger.info(f"Plugin '{self.name}' is loading...")
        # Derived classes should implement their specific loading logic here.
        # Calling super().load() is optional unless base load() adds functionality.
        pass # Placeholder for base class load logic


    async def unload(self):
        """
        Asynchronously unloads the plugin. This method is called when the bot
        is shutting down or the plugin is being reloaded/removed.
        Concrete plugin implementations should override this method
        to perform cleanup (e.g., close connections, save state,
        and **unsubscribe from events using self.event_bus**).
        """
        logger.info(f"Plugin '{self.name}' is unloading...")
        # Derived classes should implement their specific unloading logic here.
        # Calling super().unload() is optional.
        pass # Placeholder for base class unload logic

    # Future methods for event handling can be suggested, but plugins will
    # define their specific handlers and subscribe them in load().


    def __str__(self):
        return f"<Plugin: {self.name}>"

    def __repr__(self):
        return self.__str__()