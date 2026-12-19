-- Fixture for the mock ERP service. Rebuilt from scratch on every start.
-- Names and numbers are placeholders; nothing here models a real business.

CREATE TABLE items (
    id            TEXT PRIMARY KEY,
    name          TEXT NOT NULL,
    reorder_point INTEGER NOT NULL,
    unit_price    REAL NOT NULL
);

CREATE TABLE stock (
    item_id  TEXT NOT NULL REFERENCES items(id),
    location TEXT NOT NULL,
    on_hand  INTEGER NOT NULL
);

CREATE TABLE invoices (
    id       TEXT PRIMARY KEY,
    customer TEXT NOT NULL,
    amount   REAL NOT NULL,
    due_date TEXT NOT NULL,
    status   TEXT NOT NULL CHECK (status IN ('open', 'paid', 'overdue', 'void')),
    lines    TEXT,
    root_id  TEXT
);

CREATE TABLE work_orders (
    id            TEXT PRIMARY KEY,
    description   TEXT NOT NULL,
    status        TEXT NOT NULL CHECK (status IN ('scheduled', 'in_progress', 'done')),
    scheduled_for TEXT NOT NULL,
    assigned_to   TEXT NOT NULL,
    root_id       TEXT
);

-- Written by dispatched missions (src/dispatch). root_id ties every row to the
-- mission that created it, so a verifier can check outcomes per mission.
CREATE TABLE reservations (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    root_id  TEXT NOT NULL,
    item_id  TEXT NOT NULL REFERENCES items(id),
    location TEXT NOT NULL,
    qty      INTEGER NOT NULL
);

CREATE TABLE notifications (
    id       INTEGER PRIMARY KEY AUTOINCREMENT,
    root_id  TEXT NOT NULL,
    customer TEXT NOT NULL,
    message  TEXT NOT NULL
);

-- Write safety. Every write carries an idempotency key and the fencing token of
-- the lease it was made under. A replayed key returns the stored response; a
-- token lower than the highest seen for that mission is refused.
CREATE TABLE write_fences (
    mission_id TEXT PRIMARY KEY,
    token      INTEGER NOT NULL,
    expires_at REAL NOT NULL DEFAULT 0   -- lease deadline on the gate's own clock; 0 = revoked
);

CREATE TABLE idempotency (
    key        TEXT PRIMARY KEY,
    mission_id TEXT NOT NULL,
    status     INTEGER NOT NULL,
    response   TEXT NOT NULL
);

INSERT INTO items VALUES
    ('SKU-1001', 'Bracket, small',  50,  4.20),
    ('SKU-1002', 'Bracket, large',  40,  7.80),
    ('SKU-1003', 'Hex bolt M8',     500, 0.35),
    ('SKU-1004', 'Hex bolt M10',    500, 0.55),
    ('SKU-1005', 'Steel plate 2mm', 20,  18.00),
    ('SKU-1006', 'Rubber gasket',   200, 1.10);

INSERT INTO stock VALUES
    ('SKU-1001', 'Warehouse A', 120),
    ('SKU-1001', 'Warehouse B', 35),
    ('SKU-1002', 'Warehouse A', 12),
    ('SKU-1002', 'Warehouse B', 8),
    ('SKU-1003', 'Warehouse A', 2400),
    ('SKU-1004', 'Warehouse A', 310),
    ('SKU-1005', 'Warehouse B', 14),
    ('SKU-1006', 'Warehouse A', 900),
    ('SKU-1006', 'Warehouse B', 150);

INSERT INTO invoices (id, customer, amount, due_date, status) VALUES
    ('INV-2001', 'Customer One',   1250.00, '2026-08-15', 'overdue'),
    ('INV-2002', 'Customer Two',   480.50,  '2026-08-30', 'overdue'),
    ('INV-2003', 'Customer Three', 3100.00, '2026-09-20', 'open'),
    ('INV-2004', 'Customer One',   760.00,  '2026-07-31', 'paid'),
    ('INV-2005', 'Customer Four',  92.75,   '2026-09-05', 'overdue'),
    ('INV-2006', 'Customer Two',   2200.00, '2026-10-01', 'open');

INSERT INTO work_orders (id, description, status, scheduled_for, assigned_to) VALUES
    ('WO-3001', 'Replace conveyor belt, line 2', 'scheduled',   '2026-09-11', 'Team Red'),
    ('WO-3002', 'Calibrate press 4',             'in_progress', '2026-09-09', 'Team Blue'),
    ('WO-3003', 'Quarterly boiler inspection',   'scheduled',   '2026-09-14', 'Team Red'),
    ('WO-3004', 'Repaint floor markings',        'done',        '2026-09-02', 'Team Green'),
    ('WO-3005', 'Install shelving, Warehouse B', 'scheduled',   '2026-09-18', 'Team Green');
