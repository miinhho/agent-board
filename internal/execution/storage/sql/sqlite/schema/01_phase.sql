CREATE TABLE execution_installed_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    phase TEXT NOT NULL CHECK (phase IN ('initializing', 'ready'))
);
INSERT INTO execution_installed_format (id, phase) VALUES (1, 'initializing');
