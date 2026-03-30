# src/webhooks/api.py

import logging
from typing import Dict, Any, TYPE_CHECKING
import json

# Import FastAPI and related components
from fastapi import FastAPI, Request, HTTPException
from fastapi.responses import JSONResponse, PlainTextResponse

# Import core components needed by the webhook handlers
# Use TYPE_CHECKING to avoid a circular import at runtime with src.core.bot
# This allows type hinting for bot_instance without causing runtime import issues.
if TYPE_CHECKING:
    from src.core.bot import Bot # Import Bot only for type checking

# Import the Event class to create new event objects
try:
    from src.core.event_system import Event
except ImportError:
    # Handle potential import errors if structure is wrong or file missing
    logging.getLogger(__name__).critical("FATAL: Could not import Event from src.core.event_system. Check structure.")
    raise

# Get a logger for this module
logger = logging.getLogger(__name__)


# --- FastAPI App Factory ---
def create_app(bot_instance: 'Bot') -> FastAPI:
    """
    Factory function to create the FastAPI application instance.
    Sets up endpoints and shares the bot instance via app state.

    Args:
        bot_instance ('Bot'): The main bot instance (type hinted as a string),
                              which holds the EventBus.

    Returns:
        FastAPI: The configured FastAPI application.
    """
    logger.info("Creating FastAPI app...")
    app = FastAPI(
        title="Bot Webhook Listener",
        description="Receives webhooks and publishes internal events to the bot's EventBus.",
        version="0.1.0",
        # Add exception handlers for better error responses
        # exception_handlers={
        #     HTTPException: http_exception_handler,
        #     RequestValidationError: validation_exception_handler,
        # }
    )

    # --- Middleware (Optional) ---
    # Example: Add logging middleware if needed
    # @app.middleware("http")
    # async def log_requests(request: Request, call_next):
    #     logger.info(f"Incoming request: {request.method} {request.url}")
    #     response = await call_next(request)
    #     logger.info(f"Outgoing response: {response.status_code}")
    #     return response

    # --- Store Bot Instance ---
    # Store the bot instance in the app's state for access within endpoints.
    if bot_instance is None:
        logger.critical("FATAL: Bot instance provided to create_app is None.")
        raise ValueError("Bot instance cannot be None")
    app.state.bot = bot_instance
    logger.debug("Bot instance stored in FastAPI app state.")

    # --- Health Check Endpoint ---
    @app.get("/health", response_class=PlainTextResponse)
    async def health_check():
        """ Basic health check endpoint. """
        logger.debug("Health check endpoint called.")
        return "OK"

    # --- Test Webhook Endpoint ---
    @app.post("/webhooks/test", tags=["Test"])
    async def handle_test_webhook(request: Request):
        """
        Handles `/webhooks/test`. Publishes a 'webhook.test.received' event.
        Accepts any JSON payload or raw body.
        """
        logger.info("Received request at /webhooks/test")
        try:
            # Retrieve bot instance and event bus from app state
            bot: 'Bot' = request.app.state.bot
            event_bus = bot.get_event_bus()
            if not event_bus:
                 logger.error("EventBus not found in bot instance from state!")
                 raise HTTPException(status_code=500, detail="Internal server error: EventBus missing")

            # Try to parse JSON, fallback to raw body
            payload: Any = None
            try:
                payload = await request.json()
                logger.debug(f"Received JSON payload: {payload}")
            except json.JSONDecodeError:
                logger.warning("Could not decode JSON payload at /webhooks/test, attempting raw body.")
                try:
                    raw_body = await request.body()
                    payload = {"raw_body": raw_body.decode(errors='ignore')}
                    logger.debug(f"Received raw body payload: {payload}")
                except Exception as body_err:
                     logger.error(f"Error reading raw body at /webhooks/test: {body_err}")
                     payload = {"error": "Could not read request body"}
            except Exception as json_err: # Catch other potential errors during json()
                 logger.error(f"Unexpected error processing JSON at /webhooks/test: {json_err}", exc_info=True)
                 payload = {"error": "Error processing JSON payload"}


            # Create and publish the event
            event = Event(type='webhook.test.received', data=payload)
            logger.info(f"Publishing internal event: {event.type}")
            await event_bus.publish(event)
            logger.info(f"Event '{event.type}' published successfully.")

            return {"status": "success", "message": "Test webhook received", "event_published": True}

        except Exception as e:
            logger.error(f"An error occurred handling /webhooks/test: {e}", exc_info=True)
            # Return a generic server error response
            return JSONResponse(
                status_code=500,
                content={"status": "error", "message": "Internal server error processing test webhook"}
            )

    # --- Wati Webhook Endpoint ---
    @app.post("/wati/", tags=["Wati"])
    async def handle_wati_webhook(request: Request):
        """
        Handles incoming POST requests from Wati webhooks.
        Reads the payload, inspects 'eventType', and publishes specific internal events like
        'wati.message', 'wati.session_message_sent', etc.
        """
        logger.info("Received request at /wati/")
        published_event_type = None # Track which event type was published

        try:
            # Retrieve bot instance and event bus
            bot: 'Bot' = request.app.state.bot
            event_bus = bot.get_event_bus()
            if not event_bus:
                 logger.error("EventBus not found in bot instance from state!")
                 raise HTTPException(status_code=500, detail="Internal server error: EventBus missing")

            # Parse request body as JSON
            try:
                body = await request.body()
                # Decode safely, handling potential encoding issues
                payload: Dict[str, Any] = json.loads(body.decode('utf-8', errors='replace'))
                logger.debug(f"Received Wati JSON payload: {json.dumps(payload, indent=2)}") # Pretty print debug
            except json.JSONDecodeError:
                raw_body = body.decode(errors='ignore') # Log raw body if JSON fails
                logger.error(f"Invalid JSON received at /wati/. Raw body: {raw_body}")
                raise HTTPException(status_code=400, detail="Invalid JSON payload received") # Use HTTPException for client error
            except Exception as e:
                 raw_body = body.decode(errors='ignore')
                 logger.error(f"Error processing request body at /wati/: {e}. Raw body: {raw_body}", exc_info=True)
                 raise HTTPException(status_code=500, detail="Error processing request body")


            # --- Inspect eventType and Determine Internal Event Type ---
            wati_event_type_from_payload = payload.get("eventType")
            internal_event_type = None # Initialize

            # Map Wati event types to internal event types
            if wati_event_type_from_payload == "message":
                internal_event_type = 'wati.message'
            elif wati_event_type_from_payload == "conversationStatusUpdate":
                internal_event_type = 'wati.conversation.status_update'
            elif wati_event_type_from_payload in ["sessionMessageSent"]:
                # Map both v1 and v2 sent events to the same internal type
                internal_event_type = 'wati.session_message_sent'
            # Add other elif blocks for other Wati eventType values you need to handle
            # elif wati_event_type_from_payload == "newSession":
            #     internal_event_type = 'wati.session.new'
            # elif wati_event_type_from_payload in ["sentMessageDELIVERED", "sentMessageDELIVERED_v2"]:
            #      internal_event_type = 'wati.message.delivered' # Example
            # elif wati_event_type_from_payload in ["sentMessageREAD", "sentMessageREAD_v2"]:
            #      internal_event_type = 'wati.message.read' # Example

            # --- Publish Event if Type Recognized ---
            if internal_event_type:
                event = Event(type=internal_event_type, data=payload)
                logger.info(f"Publishing internal event: {event.type} (from Wati eventType: '{wati_event_type_from_payload}')")
                await event_bus.publish(event)
                logger.info(f"Event '{event.type}' published successfully.")
                published_event_type = event.type
            else:
                # Log unhandled event types
                logger.warning(f"Received Wati webhook with unhandled eventType: '{wati_event_type_from_payload}'. Payload keys: {list(payload.keys())}")
                # Optionally publish a generic event for these:
                # await event_bus.publish(Event('wati.event.unhandled', data=payload))


            # Return a success response
            return {
                "status": "success",
                "message": f"Wati webhook event '{wati_event_type_from_payload}' received.",
                "internal_event_published": published_event_type # Null if not handled
            }

        except HTTPException as http_exc:
             # Re-raise HTTPExceptions to let FastAPI handle them (e.g., 400 Bad Request)
             raise http_exc
        except Exception as e:
            logger.error(f"An error occurred handling /wati/ webhook: {e}", exc_info=True)
            # Return a generic server error response
            return JSONResponse(
                status_code=500,
                content={"status": "error", "message": "Internal server error processing Wati webhook"}
            )
    # --- End Wati Webhook Endpoint ---


    # --- ClickUp Webhook Endpoint ---
    @app.post("/clickup/", tags=["ClickUp"])
    async def handle_clickup_webhook(request: Request):
        """
        Handles incoming POST requests from ClickUp webhooks.
        Publishes a generic 'clickup.event.received' event with the full payload.
        (Further processing happens in ClickupPlugin/Manager based on event type inside payload).
        """
        logger.critical("!!!!!!!!!! /clickup/ ENDPOINT HIT !!!!!!!!!!")
        try:
            # Retrieve bot instance and event bus
            bot: 'Bot' = request.app.state.bot
            event_bus = bot.get_event_bus()
            if not event_bus:
                 logger.error("EventBus not found in bot instance from state!")
                 raise HTTPException(status_code=500, detail="Internal server error: EventBus missing")

            # Parse JSON payload
            payload: Dict[str, Any] = {}
            try:
                payload = await request.json()
                logger.debug(f"Received ClickUp JSON payload: {json.dumps(payload, indent=2)}")
            except json.JSONDecodeError:
                raw_body = await request.body()
                logger.error(f"Invalid JSON received at /clickup/. Raw body: {raw_body.decode(errors='ignore')}")
                raise HTTPException(status_code=400, detail="Invalid JSON payload received")
            except Exception as e:
                 logger.error(f"Error processing request body at /clickup/: {e}", exc_info=True)
                 raise HTTPException(status_code=500, detail="Error processing request body")

            # Create and publish a generic event for ClickUp
            # Specific event handling (e.g., taskDeleted) will happen in the CustomerManagementManager
            # based on the 'event' field within the payload.
            event = Event(type='clickup.event.received', data=payload)
            logger.info(f"Publishing internal event: {event.type}")
            await event_bus.publish(event)
            logger.info(f"Event '{event.type}' published successfully.")

            # Return a success response to ClickUp
            # ClickUp often expects a 2xx response to confirm webhook receipt.
            return {"status": "success", "message": "ClickUp event received"}

        except HTTPException as http_exc:
            # Re-raise HTTPExceptions
            raise http_exc
        except Exception as e:
            logger.error(f"An error occurred handling /clickup/ webhook: {e}", exc_info=True)
            # Return a generic server error response
            return JSONResponse(
                status_code=500,
                content={"status": "error", "message": "Internal server error processing ClickUp webhook"}
            )
    # --- End Clickup Webhook Endpoint ---


    logger.info("FastAPI app creation complete with endpoints: /health, /webhooks/test, /wati/, /clickup/")
    return app

# --- Optional: Define custom exception handlers here if needed ---
# from fastapi.exceptions import RequestValidationError
# from fastapi.responses import JSONResponse
# from starlette.exceptions import HTTPException as StarletteHTTPException
#
# async def http_exception_handler(request: Request, exc: StarletteHTTPException):
#     logger.warning(f"HTTP Exception: {exc.status_code} - {exc.detail}")
#     return JSONResponse(
#         status_code=exc.status_code,
#         content={"message": exc.detail},
#     )
#
# async def validation_exception_handler(request: Request, exc: RequestValidationError):
#     logger.error(f"Request Validation Error: {exc.errors()}")
#     return JSONResponse(
#         status_code=422,
#         content={"detail": exc.errors()},
#     )