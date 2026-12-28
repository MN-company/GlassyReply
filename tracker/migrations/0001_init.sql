CREATE TABLE messages (
  id TEXT PRIMARY KEY,
  sent_at INTEGER NOT NULL
);
CREATE INDEX idx_messages_sent_at ON messages (sent_at);

CREATE TABLE events (
  id INTEGER PRIMARY KEY AUTOINCREMENT,
  message_id TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
  at INTEGER NOT NULL,
  layer TEXT NOT NULL,
  kind TEXT NOT NULL,
  user_agent TEXT NOT NULL,
  referer TEXT NOT NULL,
  fetch_dest TEXT NOT NULL,
  asn INTEGER
);
CREATE INDEX idx_events_message ON events (message_id, at);

CREATE TABLE self_views (
  message_id TEXT NOT NULL REFERENCES messages(id) ON DELETE CASCADE,
  at INTEGER NOT NULL
);
CREATE INDEX idx_self_views_message ON self_views (message_id, at);
