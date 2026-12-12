-- Wallets hold balances in the smallest unit of the currency (e.g. satoshi
-- or wei) as INTEGER, never as floating point.
--
-- The CHECK constraint is the safety net for overdrafts: an UPDATE that
-- would take a balance below zero fails, and the whole transaction it is
-- part of rolls back.
CREATE TABLE wallets
(
    id         TEXT    NOT NULL PRIMARY KEY,
    owner      TEXT    NOT NULL,
    balance    INTEGER NOT NULL CHECK (balance >= 0),
    nonce      INTEGER NOT NULL DEFAULT 0,
    created_at INTEGER NOT NULL
) STRICT;

-- An append-only ledger of transfers between wallets.
CREATE TABLE transfers
(
    id          INTEGER NOT NULL PRIMARY KEY AUTOINCREMENT,
    from_wallet TEXT    NOT NULL REFERENCES wallets (id),
    to_wallet   TEXT    NOT NULL REFERENCES wallets (id),
    amount      INTEGER NOT NULL CHECK (amount > 0),
    nonce       INTEGER NOT NULL,
    created_at  INTEGER NOT NULL
) STRICT;

CREATE INDEX idx_transfers_from ON transfers (from_wallet);
CREATE INDEX idx_transfers_to ON transfers (to_wallet);
