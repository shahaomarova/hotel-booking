// notification_db
db = db.getSiblingDB("notification_db");

db.notifications.createIndex({ guest_email: 1, created_at: -1 });
db.notifications.createIndex({ reservation_id: 1 });
db.reservation_timeline.createIndex({ guest_email: 1 });
