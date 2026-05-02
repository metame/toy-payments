CREATE TABLE transactions (
    id      INTEGER PRIMARY KEY NOT NULL,
    status  TEXT    NOT NULL,
    client  INTEGER NOT NULL,
    amount  TEXT    NOT NULL
);
