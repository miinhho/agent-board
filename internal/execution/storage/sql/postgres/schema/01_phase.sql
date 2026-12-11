CREATE TABLE IF NOT EXISTS execution_installed_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    phase VARCHAR(12) COLLATE "C" NOT NULL CHECK (phase = 'ready')
);
