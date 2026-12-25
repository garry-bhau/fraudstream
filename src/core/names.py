"""Names of stored things, shared by every service."""

CARDS = "cards"  # Firestore: card_id -> {state, last_event_time, updated_at}
DECISIONS = "decisions"  # Firestore: transaction_id -> saved decision

TOPIC_SCORED = "scored-payments"
TOPIC_DEAD_LETTER = "dead-letter-payments"
SUBSCRIPTION_PIPELINE = "scored-payments-pipeline"
SUBSCRIPTION_DEAD_LETTER = "dead-letter-payments-inspect"
