# ClickHouse schema rules for the ingestion agent

Condensed from ClickHouse's official agent skill `clickhouse-best-practices`
(https://github.com/ClickHouse/agent-skills, Apache-2.0), plus rules specific to
audit data. `core/schema.py` enforces the rules marked [checked].

## Sorting key (ORDER BY): plan it first
1. ORDER BY cannot be changed after the table exists. Choose it from how the data
   will be queried, before creating the table. [checked: must not be empty]
2. Put the columns auditors filter on in ORDER BY. For audit data that usually is:
   a category (source / type / department), then a date, then an identifier
   (person, supplier, entry). Columns not in ORDER BY force full table scans.
3. Order ORDER BY columns from LOW to HIGH cardinality: few distinct values first,
   then a date, then IDs. A unique ID first prevents the index from skipping data.
   [checked: warning]
4. ORDER BY columns must not be Nullable. [checked]
5. Keep ORDER BY short: 2 to 4 columns.

## Data types
6. Use the smallest type that fits the data (UInt8 < UInt16 < UInt32 < UInt64; use
   unsigned when there are no negatives). [checked against profile min/max]
7. Money is always Decimal(P, S), never Float. Take S from the profile scale (usually 2)
   and give P some headroom (e.g. 18). [checked: role amount/debit/credit/balance]
8. Repeating text with fewer than 10,000 distinct values -> LowCardinality(String).
   More than 10,000 -> String. [checked]
9. Avoid Nullable. Use it only when "empty" means something different from a default
   value (e.g. an approval date that does not exist yet). An empty text cell can simply
   be ''. [checked: warning when a Nullable column has no empty values]
10. Dates -> Date (or DateTime if the data has a time). Always give the parse format
    from the profile (e.g. %m/%d/%Y). [checked: format must parse the data]
11. Identifiers stay text, even when they look like numbers with leading zeros
    ("007"). Numbers that are real quantities become numeric types.
12. A column with a single constant value can be kept, but say so in its description.

## Partitioning
13. Start WITHOUT partitioning. Our datasets are small enough. Only partition by month
    (toYYYYMM(date)) if a table has many millions of rows; never by a high-cardinality
    column. [checked: partition key must have < 1,000 distinct values]

## Inserts
14. Load in batches of 10,000-100,000 rows, never row by row. (Handled by the loader.)
15. Never plan UPDATE/DELETE mutations; tables are loaded once and then read.

## Naming and meaning (for the other agents)
16. Table and column names: lower snake_case, letters/digits/underscore, start with a
    letter (e.g. "Approver ID" -> approver_id). [checked]
17. Give every column a role from the fixed list so other agents can find it, and a
    one-line reason for its type. Every source column must be mapped or explicitly
    skipped with a reason. [checked]
