# src/core/bot.py

import logging
import asyncio
import uvicorn # Import uvicorn
from typing import Optional # Import Optional for type hints

# Import the PluginManager from utilities
from src.utils.plugin_manager import PluginManager
# Import the EventBus and Event
from src.core.event_system import EventBus, Event
# Import the FastAPI app factory
# Ensure this file exists at src/webhooks/api.py
try:
    from src.webhooks.api import create_app
except ImportError as e:
    logging.critical(f"FATAL: Could not import webhook API factory. Ensure src/webhooks/api.py exists: {e}")
    raise # Cannot start without the webhook API definition


# Use the logger configured in plugin_base.py or central setup
logger = logging.getLogger(__name__)

class Bot:
    """
    The main bot class that orchestrates the application.
    It initializes core components, manages the plugin lifecycle,
    and runs the webhook server (added in Step C).
    """

    def __init__(self):
        """
        Initializes the bot and its core components.
        """
        logger.info("Initializing bot...")
        # Initialize the EventBus FIRST
        self.event_bus = EventBus()
        logger.debug("EventBus initialized.")

        # Initialize the PluginManager, PASSING THE EVENT_BUS instance
        self.plugin_manager = PluginManager(event_bus=self.event_bus)

        # Attributes to hold the web server and its task (Added in Step C)
        self._webserver: Optional[uvicorn.Server] = None # Use Optional for older Python versions
        self._server_task: Optional[asyncio.Task] = None # Use Optional for older Python versions


        # Other core components (like Config, etc.) will be initialized here later
        logger.info("Bot initialization complete.")


    async def run(self):
        """
        Starts the bot's main operation loop.
        This includes loading plugins and starting the webhook server (in Step C).
        """
        logger.info("Bot is starting up...")
        try:
            # 1. Load plugins (they subscribe to events here)
            # This should complete before the server starts so plugins are ready
            await self.plugin_manager.load_plugins()
            logger.info("All plugins loaded.")

            # 2. Start the web server (in the background as a task) (Added in Step C)
            # The server will listen for webhooks and publish events to self.event_bus
            logger.info("Starting webhook server...")
            # Create the FastAPI app using the factory, passing THIS bot instance
            app = create_app(self)
            # Configure Uvicorn server
            # Change the port here
            config = uvicorn.Config(app, host="127.0.0.1", port=6993, log_level="info") # <-- Port changed to 8080
            server = uvicorn.Server(config)
            self._webserver = server # Store server instance for graceful shutdown

            # Run the server as a background task within the current asyncio loop
            # asyncio.create_task schedules the coroutine to run.
            self._server_task = asyncio.create_task(server.serve())
            logger.info("Webhook server task created.")

            logger.info(f"Bot startup complete. Webhook server running on http://{config.host}:{config.port}")
            logger.info("Bot is now running. Press Ctrl+C to stop.")

            # 3. Keep the main run() task alive while the server runs (Added in Step C)
            # Await the server task. This line blocks until the server task finishes (e.g., on shutdown).
            await self._server_task

        except asyncio.CancelledError:
             # This exception is raised if the task is cancelled (e.g., by stop() or main's signal handler)
             logger.info("Bot server task was cancelled.")
        except Exception as e:
            logger.critical(f"An error occurred during bot startup or runtime: {e}", exc_info=True)
            # Attempt to stop gracefully if startup or runtime error occurs
            # Note: If the server task itself raised the exception, awaiting it above might already
            # cause us to land here. Stopping again is safe due to checks in stop().
            await self.stop()


    async def stop(self):
        """
        Initiates a graceful shutdown of the bot.
        This includes stopping the webhook server and unloading plugins (Added in Step C).
        """
        logger.info("Bot is stopping...")

        # 1. Signal the webserver to shut down (Added in Step C)
        # Uvicorn's shutdown is graceful; it stops accepting new connections
        # and waits for existing ones to finish before the server.serve() await completes.
        if self._webserver:
            logger.info("Shutting down webhook server...")
            await self._webserver.shutdown()
            logger.info("Webhook server shut down.")

        # 2. Cancel the server task if it's still running (shutdown() should handle this, but defensive) (Added in Step C)
        if self._server_task and not self._server_task.done():
             logger.debug("Cancelling server task...")
             self._server_task.cancel()
             try:
                 # Await the task to finish cancelling and cleaning up
                 await self._server_task
             except asyncio.CancelledError:
                 logger.debug("Server task cancelled successfully.")

        # 3. Unload plugins (they unsubscribe from events here)
        await self.plugin_manager.unload_plugins()
        logger.info("All plugins unloaded.")

        # Optional: Shutdown event bus etc. if needed

        logger.info("Bot stopped.")


    def get_plugin_manager(self):
         """
         Returns the plugin manager instance. Useful for testing or access.
         """
         return self.plugin_manager

    def get_event_bus(self):
         """
         Returns the event bus instance.
         """
         return self.event_bus

    # Future methods here: connect to other services, schedule tasks, etc.
    # async def start_webserver(self, host="127.0.0.1", port=8000): # Method integrated into run()
    #    pass # This method is no longer needed as server startup is in run()
