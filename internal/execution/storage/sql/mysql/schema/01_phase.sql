CREATE TABLE IF NOT EXISTS execution_installed_format (
    id INTEGER PRIMARY KEY CHECK (id = 1),
    phase VARCHAR(12) CHARACTER SET ascii COLLATE ascii_bin NOT NULL CHECK (phase = 'ready')
) ENGINE=InnoDB;
