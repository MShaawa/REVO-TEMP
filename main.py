# main.py

import asyncio
import logging
import sys
import os

# --- Configure Logging Early for Debugging ---
# Ensure level is DEBUG to see path logs from plugin_manager etc.
# If you had a central logging setup utility (e.g., in src/utils), you'd call it here first.
if not logging.getLogger('').handlers: # Prevent re-configuring if already done
     logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')

logger = logging.getLogger(__name__) # Logger for the main script

logger.debug(f"Script launched from: {os.getcwd()}")
project_root = os.path.abspath(os.path.dirname(__file__))
logger.debug(f"Calculated project root: {project_root}")
logger.debug(f"Initial sys.path: {sys.path}")

# --- Sys.path adjustment for development ---
# This helps Python find the 'src' package when you run main.py directly
# from the project root directory.
if project_root not in sys.path:
     sys.path.insert(0, project_root)
     logger.debug(f"Added '{project_root}' to sys.path.")
else:
     logger.debug(f"Project root '{project_root}' already in sys.path.")

logger.debug(f"Sys.path AFTER adjustment: {sys.path}")
# --- End Sys.path adjustment ---


# Import core components
try:
    from src.core.bot import Bot
    # No need to import Event here anymore as we removed the manual publishing test from main.py
    # from src.core.event_system import Event
    logger.debug("Successfully imported src.core.bot")

except ImportError as e:
     # This FATAL log is hit if the import fails
     logger.critical(f"FATAL: Could not import core components. Ensure the 'src' directory structure is correct and accessible: {e}")
     # Log sys.path again on failure for debugging
     logger.debug(f"Final sys.path at import failure: {sys.path}")
     sys.exit(1)


async def main():
    """
    The main asynchronous function that sets up and runs the bot.
    This function is the entry point for the asyncio event loop.
    """
    logger.info("Main application starting...")

    # Instantiate the Bot
    bot = Bot()

    try:
        # Run the bot's startup sequence and keep it running.
        # bot.run() includes loading plugins and starting the webhook server task (in Step C).
        # This call will now block/await the server task until it stops (e.g., on shutdown).
        await bot.run()

    except asyncio.CancelledError:
        # This exception is raised in main() when asyncio.run() handles a signal like Ctrl+C
        # by cancelling the main() task.
        logger.info("Main run task cancelled (e.g., via Ctrl+C). Initiating graceful stop.")
        # Call the bot's stop method for graceful shutdown
        await bot.stop()
    except Exception as e:
        logger.critical(f"An unhandled exception occurred during bot runtime: {e}", exc_info=True)
        # Also stop gracefully if other unexpected errors occur during runtime
        await bot.stop()
    finally:
         # Cleanup logs after stop()
         logger.info("Main application execution finished.")


# --- Entry Point ---
# This block runs when the script is executed directly.
if __name__ == "__main__":
    # Ensure logging is configured if it hasn't been already (fallback)
    # The DEBUG config earlier is more important for seeing path logs
    if not logging.getLogger('').handlers:
         logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s')
         # logger.warning("Fallback INFO logging configured in __main__ block.")

    logger.info("Starting asyncio event loop...")
    try:
        # asyncio.run() starts the event loop, runs the main() coroutine,
        # and handles basic signal processing (like Ctrl+C) by cancelling the main() task.
        # We catch CancelledError in main() to trigger bot.stop().
        asyncio.run(main())
    except KeyboardInterrupt:
         # This specific KeyboardInterrupt catch is often not strictly necessary
         # when asyncio.run is used as it handles it, but can be kept for clarity.
         logger.info("KeyboardInterrupt received. Graceful shutdown handled by asyncio.run and main().")
    except SystemExit:
         # Catch SystemExit to prevent it from just closing without final logs
         logger.info("SystemExit received.")
    finally:
         logger.info("Asyncio event loop finished.")