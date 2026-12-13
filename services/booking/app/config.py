import os

PRIMARY_DSN = os.getenv("PRIMARY_DSN", "postgresql://booking:booking@pg-primary:5432/booking_db")
REPLICA_DSN = os.getenv("REPLICA_DSN", "postgresql://booking:booking@pg-replica:5432/booking_db")
RESERVATION_TTL_SECONDS = int(os.getenv("RESERVATION_TTL_SECONDS", "120"))
EXPIRER_INTERVAL_SECONDS = 5
MAX_NIGHTS = 30
