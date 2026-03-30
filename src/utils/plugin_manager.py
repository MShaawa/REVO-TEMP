# src/utils/plugin_manager.py

import os
import importlib
import inspect
import logging
import sys

# Import the BasePlugin class.
try:
    from src.core.plugin_base import BasePlugin
    # We also need the EventBus type hint here.
    from src.core.event_system import EventBus # Assuming direct import is OK for now
except ImportError:
    # This handles the case when src is not initially in sys.path
    project_root = os.path.abspath(os.path.join(os.path.dirname(__file__), '..', '..'))
    if project_root not in sys.path:
        sys.path.insert(0, project_root)
        logging.basicConfig(level=logging.DEBUG, format='%(asctime)s - %(name)s - %(levelname)s - %(message)s') # Ensure DEBUG is on
        logging.warning(f"Added '{project_root}' to sys.path for dynamic imports.")
    try:
        # Try importing again after adjusting sys.path
        from src.core.plugin_base import BasePlugin
        from src.core.event_system import EventBus # Try importing EventBus too
    except ImportError as e:
         logging.critical(f"FATAL: Failed to import core components (BasePlugin or EventBus) even after adjusting sys.path: {e}")
         raise # Re-raise the error

logger = logging.getLogger(__name__)


class PluginManager:
    """
    Manages the discovery, loading, and lifecycle of plugins
    located in a specified directory and its subdirectories.
    Provides core components like the EventBus to plugins.
    """

    # Accept event_bus in init
    def __init__(self, plugin_dir="src/plugins", event_bus: EventBus = None):
        """
        Initializes the PluginManager.

        Args:
            plugin_dir (str): The path to the directory containing plugin files.
            event_bus (EventBus): The instance of the EventBus to provide to plugins.
        """
        self.plugin_dir = plugin_dir
        self.event_bus = event_bus # Store the event bus
        self.loaded_plugins = [] # List to hold instances of loaded plugins
        logger.debug(f"PluginManager initialized with directory: {self.plugin_dir} and EventBus: {bool(event_bus)}")


    async def load_plugins(self):
        """
        Asynchronously discovers plugin files in the plugin directory and its subdirectories,
        imports their modules, finds valid plugin classes (inheriting from BasePlugin),
        instantiates them (passing the event_bus), and calls their async load() method.
        """
        logger.info(f"Starting plugin discovery and loading from: {self.plugin_dir} (including subfolders)")

        if not os.path.exists(self.plugin_dir):
            logger.error(f"Plugin directory not found: {self.plugin_dir}")
            return

        if self.event_bus is None:
             logger.warning("PluginManager initialized without an EventBus. Plugins will not receive the EventBus.")
             # Decide if this should be an error or warning based on requirements.
             # For now, allow loading but warn.

        loaded_count = 0

        # Use os.walk to traverse the directory tree rooted at self.plugin_dir
        # For each directory encountered (dirpath), it yields its path, a list
        # of subdirectories in dirpath, and a list of files in dirpath.
        for dirpath, dirnames, filenames in os.walk(self.plugin_dir):
            # Optional: you can modify dirnames in place to skip subdirectories
            # For example, to skip any directory named 'temp':
            # if 'temp' in dirnames: dirnames.remove('temp')

            # Calculate the Python package path for the current directory being visited.
            # This path will be relative to the project root because self.plugin_dir is.
            # Example: if self.plugin_dir is "src/plugins" and dirpath is "src/plugins/wati",
            # package_path will become "src.plugins.wati".
            # Replace both forward and backslashes with dots to form a valid Python package path.
            package_path = dirpath.replace('/', '.').replace('\\', '.')


            for filename in filenames:
                # We are only interested in Python files that are not __init__.py
                if filename.endswith('.py') and filename != '__init__.py':
                    module_name = filename[:-3] # Remove the '.py' extension
                    # Construct the full module name: package_path + module_name
                    full_module_name = f"{package_path}.{module_name}"
                    logger.debug(f"Attempting to import module: '{full_module_name}'")

                    try:
                        module = importlib.import_module(full_module_name)
                        # Consider importlib.reload(module) here for hot-reloading modified files (more advanced)

                        # logger.info(f"Successfully imported module: {full_module_name}") # Too noisy for INFO

                        # Inspect the imported module to find classes
                        # Use inspect.getmodule to ensure the class is defined directly in this file
                        for name, obj in inspect.getmembers(module, inspect.isclass):
                            # Check if:
                            # 1. It's a class
                            # 2. It's a subclass of BasePlugin
                            # 3. It's not the BasePlugin class itself
                            # 4. It is defined directly in THIS module (not just imported into it)
                            if (inspect.isclass(obj) and
                                issubclass(obj, BasePlugin) and
                                obj is not BasePlugin and
                                inspect.getmodule(obj) == module):

                                logger.info(f"Found valid Plugin class '{name}' in module {full_module_name}")

                                # Instantiate the plugin class, PASSING THE EVENT_BUS
                                try:
                                    plugin_instance = obj(event_bus=self.event_bus) # <-- Pass the event_bus here
                                    self.loaded_plugins.append(plugin_instance)
                                    loaded_count += 1 # Increment counter
                                    # logger.info(f"Instantiated plugin: {plugin_instance.name}") # Too noisy

                                    # Call the asynchronous load method
                                    await plugin_instance.load()
                                    logger.info(f"Plugin '{plugin_instance.name}' loaded successfully.")

                                except Exception as e:
                                    logger.error(f"Error instantiating or loading plugin '{name}' from {full_module_name}: {e}", exc_info=True)
                                    if plugin_instance in self.loaded_plugins:
                                         self.loaded_plugins.remove(plugin_instance)
                                         loaded_count -= 1 # Decrement counter if removing
                                    # Continue to try loading other plugins


                    except ImportError as e:
                        # This can happen if a file imports something that doesn't exist
                        logger.error(f"Failed to import module {full_module_name}: {e}")
                    except Exception as e:
                        # Catch any other unexpected errors during processing this specific file
                        logger.error(f"Unexpected error processing file {filename} / module {full_module_name}: {e}", exc_info=True)


        logger.info(f"Finished plugin loading phase. Successfully loaded {loaded_count} plugins.")


    async def unload_plugins(self):
        """
        Asynchronously calls the unload() method for all currently loaded plugins.
        Designed for graceful shutdown.
        """
        logger.info("Starting plugin unloading...")
        for plugin in list(self.loaded_plugins): # Iterate over a copy
            try:
                # logger.info(f"Unloading plugin '{plugin.name}'...") # Too noisy
                await plugin.unload()
                logger.info(f"Plugin '{plugin.name}' unloaded successfully.")
            except Exception as e:
                 logger.error(f"Error unloading plugin '{plugin.name}': {e}", exc_info=True)

        self.loaded_plugins = []


    def get_plugins(self):
        """
        Returns the list of currently loaded plugin instances.
        """
        return self.loaded_plugins