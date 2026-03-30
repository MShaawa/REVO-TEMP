# src/utils/customer_id_processor.py

import logging
import re
from typing import Dict, Any, Optional

# Use a logger specific to this utility module
logger = logging.getLogger(__name__)

def process_customer_id_from_sender_name(sender_name: Optional[str]) -> Dict[str, Optional[str]]:
    """
    Standardizes the customer ID from the senderName using regex.
    Handles CUST/CUS prefixes and optional hyphens found in Wati senderName field.

    Args:
        sender_name (Optional[str]): The senderName string from Wati payload.

    Returns:
        Dict[str, Optional[str]]: A dictionary containing:
            'customer_id_dashed': ID in CUS-123 format or None if no match.
            'customer_id_stripped': ID in CUS123 format or None if no match.
    """
    processed_id_stripped = "CUSXXXX"
    processed_id_dashed = "CUS-XXXX"

    # Check if senderName exists, is a string, and is not just whitespace
    if sender_name and isinstance(sender_name, str) and sender_name.strip():
        original_id = sender_name.strip()
        logger.debug(f"Processing senderName for ID: '{original_id}'")

        # Regex explanation:
        # ^(CUST|CUS) - Matches CUST or CUS at the start (case-insensitive due to flag)
        # -?          - Matches an optional hyphen
        # (\d+)       - Matches one or more digits (captured in group 2)
        match = re.search(r"^(CUST|CUS)-?(\d+)", original_id, re.IGNORECASE)

        if match:
            # prefix = match.group(1).upper() # Prefix not strictly needed for output format
            digits = match.group(2)
            processed_id_stripped = f"CUS{digits}" # Standardize to CUS prefix
            processed_id_dashed = f"CUS-{digits}" # Standardize to CUS- prefix
            logger.debug(f"Processed ID: stripped='{processed_id_stripped}', dashed='{processed_id_dashed}'")
        else:
            # Log if senderName exists but doesn't match the expected pattern
            logger.warning(f"SenderName '{original_id}' does not match CUS/CUST + digits pattern.")
    elif sender_name is not None:
         # Log if senderName was provided but was empty/whitespace or not a string
         logger.warning(f"senderName ('{sender_name}') is empty, whitespace, or not a string type.")
    # else: sender_name was None, no warning needed specifically for None input

    return {
        "customer_id_dashed": processed_id_dashed,
        "customer_id_stripped": processed_id_stripped
    }